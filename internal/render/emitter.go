package render

import (
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"strings"
	"sync"
	"time"
	"unicode/utf8"

	"github.com/codefarmer4GDP/tokendos-worker/internal/ingress"
	edgepb "github.com/codefarmer4GDP/tokendos-worker/internal/proto"
)

type declaredToolKey struct {
	namespace string
	name      string
}

// ToolCallBuffer 聚合单个工具调用的增量参数与元信息
type ToolCallBuffer struct {
	CallID          string
	ToolName        string
	ToolNamespace   string
	ToolType        string
	Index           int
	OutputIndex     int
	ResponsesClosed bool
	Arguments       strings.Builder
}

// Emitter 消费 CanonicalEvent 流并实时渲染为三种标准协议的 SSE 或非流式 JSON
type Emitter struct {
	mu sync.Mutex

	ingressProtocol     string
	modelName           string
	requestID           string
	stream              bool
	writer              io.Writer
	flusher             http.Flusher
	stopSequences       []string
	maxStopSeqLen       int
	declaredToolsByKey  map[declaredToolKey]*edgepb.ToolDef
	declaredToolsByName map[string]*edgepb.ToolDef
	onStopCancel        func()
	onBeforeFirstWrite  func()

	textContent       strings.Builder
	thinkingContent   strings.Builder
	thinkingSignature string
	pendingTextWindow strings.Builder
	stoppedBySequence bool
	cancelFired       bool

	toolCalls     []*ToolCallBuffer
	toolCallsByID map[string]*ToolCallBuffer

	finalUsage  *edgepb.UsageReceipt
	errorDetail *edgepb.ErrorDetail
	stopReason  string
	finished    bool
	writtenSSE  bool
	lastWriteAt time.Time

	// Anthropic SSE 状态
	anthropicMessageStarted bool
	anthropicBlockIndex     int
	anthropicOpenBlockType  string

	// OpenAI Chat SSE 状态
	chatRoleSent      bool
	chatToolCallIndex int

	// OpenAI Responses SSE 状态
	responsesCreatedSent        bool
	responsesSeq                uint64
	responsesID                 string
	responsesNextOutputIdx      int
	responsesReasoningItemID    string
	responsesReasoningAdded     bool
	responsesReasoningClosed    bool
	responsesReasoningOutputIdx int
	responsesMessageItemID      string
	responsesMessageItemAdded   bool
	responsesMessageItemClosed  bool
	responsesMessageOutputIdx   int
}

// NewEmitter 创建响应渲染器；onBeforeFirstWrite 在写出第一帧 SSE 之前回调一次
func NewEmitter(ingressProtocol,
	modelName,
	requestID string,
	stream bool,
	w io.Writer,
	flusher http.Flusher,
	stopSequences []string,
	declaredTools []*edgepb.ToolDef,
	onStopCancel func(),
	onBeforeFirstWrite func()) *Emitter {

	if strings.TrimSpace(modelName) == "" {
		modelName = "unknown"
	}
	if strings.TrimSpace(requestID) == "" {
		requestID = "req_td"
	}
	cleanID := ingress.NormalizeExternalCallID(requestID)

	var stops []string
	maxLen := 0
	for _, s := range stopSequences {
		if s != "" {
			stops = append(stops, s)
			if len(s) > maxLen {
				maxLen = len(s)
			}
		}
	}

	toolMapByKey := make(map[declaredToolKey]*edgepb.ToolDef, len(declaredTools))
	toolMapByName := make(map[string]*edgepb.ToolDef, len(declaredTools))
	for _, t := range declaredTools {
		if t != nil && t.Name != "" {
			toolMapByKey[declaredToolKey{namespace: t.NamespaceName, name: t.Name}] = t
			// 顶层同名工具（NamespaceName==""）优先，避免命名空间子工具（如 mcp__cua_repl.exec）覆盖顶层 custom 工具 exec
			if existing, ok := toolMapByName[t.Name]; !ok || (existing.NamespaceName != "" && t.NamespaceName == "") {
				toolMapByName[t.Name] = t
			}
		}
	}

	return &Emitter{
		ingressProtocol:          ingress.NormalizeIngressProtocol(ingressProtocol),
		modelName:                modelName,
		requestID:                requestID,
		stream:                   stream,
		writer:                   w,
		flusher:                  flusher,
		stopSequences:            stops,
		maxStopSeqLen:            maxLen,
		declaredToolsByKey:       toolMapByKey,
		declaredToolsByName:      toolMapByName,
		onStopCancel:             onStopCancel,
		onBeforeFirstWrite:       onBeforeFirstWrite,
		toolCallsByID:            make(map[string]*ToolCallBuffer),
		anthropicBlockIndex:      -1,
		chatToolCallIndex:        -1,
		responsesID:              "resp_" + cleanID,
		responsesReasoningItemID: "rs_" + cleanID,
		responsesMessageItemID:   "msg_" + cleanID,
	}
}

func (e *Emitter) HasWrittenSSE() bool {
	e.mu.Lock()
	defer e.mu.Unlock()
	return e.writtenSSE
}

func (e *Emitter) ErrorDetail() *edgepb.ErrorDetail {
	e.mu.Lock()
	defer e.mu.Unlock()
	return e.errorDetail
}

func (e *Emitter) FinalUsage() *edgepb.UsageReceipt {
	e.mu.Lock()
	defer e.mu.Unlock()
	return e.finalUsage
}

func (e *Emitter) Finished() bool {
	e.mu.Lock()
	defer e.mu.Unlock()
	return e.finished
}

func (e *Emitter) StoppedBySequence() bool {
	e.mu.Lock()
	defer e.mu.Unlock()
	return e.stoppedBySequence
}

// WriteKeepalive 在流式 SSE 已输出首帧且距离上次写出超过 minIdle 时，发送标准 SSE 注释心跳帧 `: ping\n\n`，
// 防止中间代理或严格客户端在长思考/等待期间因 60s 空闲超时主动切断连接。
func (e *Emitter) WriteKeepalive(minIdle time.Duration) error {
	e.mu.Lock()
	defer e.mu.Unlock()
	if !e.stream || !e.writtenSSE || e.finished || e.writer == nil {
		return nil
	}
	if minIdle > 0 && !e.lastWriteAt.IsZero() && time.Since(e.lastWriteAt) < minIdle {
		return nil
	}
	return e.writeRawSSE(": ping\n\n")
}

// WriteInternalComment 在流已开流后向网关写出单行 SSE 内部标记注释（如续跳标记），对客户端透明。
func (e *Emitter) WriteInternalComment(comment string) error {
	if comment == "" {
		return nil
	}
	e.mu.Lock()
	defer e.mu.Unlock()
	if !e.stream || !e.writtenSSE || e.finished || e.writer == nil {
		return nil
	}
	return e.writeRawSSE(comment + "\n\n")
}

// Accept 消费单个 CanonicalEvent 并按协议写出流式或累积非流式状态
func (e *Emitter) Accept(ev *edgepb.CanonicalEvent) error {
	e.mu.Lock()
	defer e.mu.Unlock()
	if ev == nil || e.finished {
		return nil
	}
	switch ev.EventType {
	case edgepb.EventThinkingDelta:
		return e.handleThinkingDelta(ev)
	case edgepb.EventTextDelta:
		return e.handleTextDelta(ev.Text)
	case edgepb.EventToolCallStart:
		return e.handleToolCallStart(ev)
	case edgepb.EventToolCallArgsDelta:
		return e.handleToolCallArgsDelta(ev)
	case edgepb.EventToolCallEnd:
		return e.handleToolCallEnd(ev)
	case edgepb.EventFinish:
		return e.handleFinish(ev)
	case edgepb.EventError:
		return e.handleError(ev)
	default:
		return nil
	}
}

func (e *Emitter) handleThinkingDelta(ev *edgepb.CanonicalEvent) error {
	if e.stoppedBySequence {
		return nil
	}
	sig := ev.Signature
	if sig != "" {
		e.thinkingSignature = sig
	}
	deltaText := ev.Text
	if deltaText == "" {
		deltaText = ev.Summary
	}
	if deltaText == "" && sig == "" {
		return nil
	}
	e.thinkingContent.WriteString(deltaText)
	if !e.stream || e.writer == nil {
		return nil
	}

	switch e.ingressProtocol {
	case edgepb.IngressAnthropicMessages:
		if err := e.ensureAnthropicStarted(); err != nil {
			return err
		}
		if err := e.ensureAnthropicBlockOpen("thinking", nil); err != nil {
			return err
		}
		if deltaText != "" {
			if err := e.writeAnthropicSSE("content_block_delta", map[string]any{
				"type":  "content_block_delta",
				"index": e.anthropicBlockIndex,
				"delta": map[string]any{"type": "thinking_delta", "thinking": deltaText},
			}); err != nil {
				return err
			}
		}
		if sig != "" {
			if err := e.writeAnthropicSSE("content_block_delta", map[string]any{
				"type":  "content_block_delta",
				"index": e.anthropicBlockIndex,
				"delta": map[string]any{"type": "signature_delta", "signature": sig},
			}); err != nil {
				return err
			}
		}
	case edgepb.IngressOpenAIResponses:
		if deltaText != "" {
			if err := e.ensureResponsesStarted(); err != nil {
				return err
			}
			if err := e.ensureResponsesReasoningAdded(); err != nil {
				return err
			}
			return e.writeResponsesSSE("response.reasoning_summary_text.delta", map[string]any{
				"type":          "response.reasoning_summary_text.delta",
				"item_id":       e.responsesReasoningItemID,
				"output_index":  e.responsesReasoningOutputIdx,
				"summary_index": 0,
				"delta":         deltaText,
			})
		}
	default:
		if deltaText != "" {
			return e.writeOpenAIChatDelta(map[string]any{"reasoning_content": deltaText}, nil)
		}
	}
	return nil
}

func (e *Emitter) handleTextDelta(rawDelta string) error {
	if e.stoppedBySequence || rawDelta == "" {
		return nil
	}
	if len(e.stopSequences) == 0 {
		return e.emitTextChunk(rawDelta)
	}
	e.pendingTextWindow.WriteString(rawDelta)
	windowStr := e.pendingTextWindow.String()

	earliestPos := -1
	for _, seq := range e.stopSequences {
		if pos := strings.Index(windowStr, seq); pos >= 0 && (earliestPos < 0 || pos < earliestPos) {
			earliestPos = pos
		}
	}
	if earliestPos >= 0 {
		before := windowStr[:earliestPos]
		e.pendingTextWindow.Reset()
		e.stoppedBySequence = true
		if before != "" {
			if err := e.emitTextChunk(before); err != nil {
				return err
			}
		}
		e.fireStopCancelCallback()
		return nil
	}

	keepTail := e.maxStopSeqLen - 1
	if keepTail < 0 {
		keepTail = 0
	}
	safeEmitLen := len(windowStr) - keepTail
	if safeEmitLen > 0 {
		// 对齐到 UTF-8 字符边界，避免多字节字符从中间截断输出
		for safeEmitLen > 0 && !utf8.RuneStart(windowStr[safeEmitLen]) {
			safeEmitLen--
		}
	}
	if safeEmitLen > 0 {
		safeChunk := windowStr[:safeEmitLen]
		rem := windowStr[safeEmitLen:]
		e.pendingTextWindow.Reset()
		e.pendingTextWindow.WriteString(rem)
		return e.emitTextChunk(safeChunk)
	}
	return nil
}

func (e *Emitter) flushPendingTextWindow() error {
	if e.stoppedBySequence || e.pendingTextWindow.Len() == 0 {
		e.pendingTextWindow.Reset()
		return nil
	}
	remaining := e.pendingTextWindow.String()
	e.pendingTextWindow.Reset()

	earliestPos := -1
	for _, seq := range e.stopSequences {
		if pos := strings.Index(remaining, seq); pos >= 0 && (earliestPos < 0 || pos < earliestPos) {
			earliestPos = pos
		}
	}
	if earliestPos >= 0 {
		e.stoppedBySequence = true
		before := remaining[:earliestPos]
		if before != "" {
			if err := e.emitTextChunk(before); err != nil {
				return err
			}
		}
		e.fireStopCancelCallback()
		return nil
	}
	return e.emitTextChunk(remaining)
}

func (e *Emitter) fireStopCancelCallback() {
	if !e.cancelFired && e.onStopCancel != nil {
		e.cancelFired = true
		e.onStopCancel()
	}
}

func (e *Emitter) emitTextChunk(chunk string) error {
	if chunk == "" {
		return nil
	}
	e.textContent.WriteString(chunk)
	if !e.stream || e.writer == nil {
		return nil
	}

	switch e.ingressProtocol {
	case edgepb.IngressAnthropicMessages:
		if err := e.ensureAnthropicStarted(); err != nil {
			return err
		}
		if err := e.ensureAnthropicBlockOpen("text", nil); err != nil {
			return err
		}
		return e.writeAnthropicSSE("content_block_delta", map[string]any{
			"type":  "content_block_delta",
			"index": e.anthropicBlockIndex,
			"delta": map[string]any{"type": "text_delta", "text": chunk},
		})
	case edgepb.IngressOpenAIResponses:
		if err := e.ensureResponsesStarted(); err != nil {
			return err
		}
		if err := e.ensureResponsesMessageItemAdded(); err != nil {
			return err
		}
		return e.writeResponsesSSE("response.output_text.delta", map[string]any{
			"type":          "response.output_text.delta",
			"item_id":       e.responsesMessageItemID,
			"output_index":  e.responsesMessageOutputIdx,
			"content_index": 0,
			"delta":         chunk,
		})
	default:
		return e.writeOpenAIChatDelta(map[string]any{"content": chunk}, nil)
	}
}

func (e *Emitter) lookupDeclaredTool(namespace, name string) *edgepb.ToolDef {
	if def, ok := e.declaredToolsByKey[declaredToolKey{namespace: namespace, name: name}]; ok && def != nil {
		return def
	}
	if namespace == "" {
		if def, ok := e.declaredToolsByName[name]; ok && def != nil {
			return def
		}
	}
	return nil
}

func responsesToolItemID(buf *ToolCallBuffer) string {
	if buf != nil && buf.ToolType == "custom" {
		return "ctc_" + buf.CallID
	}
	return "fc_" + buf.CallID
}

func (e *Emitter) handleToolCallStart(ev *edgepb.CanonicalEvent) error {
	if err := e.flushPendingTextWindow(); err != nil {
		return err
	}
	callID := ingress.NormalizeExternalCallID(ev.CallID)
	toolName := ev.ToolName
	def := e.lookupDeclaredTool(ev.ToolNamespace, toolName)
	ns := ev.ToolNamespace
	if ns == "" && def != nil {
		ns = def.NamespaceName
	}
	toolType := "function"
	if def != nil && def.ToolType != "" {
		toolType = def.ToolType
	}

	e.chatToolCallIndex++
	buf := &ToolCallBuffer{
		CallID:        callID,
		ToolName:      toolName,
		ToolNamespace: ns,
		ToolType:      toolType,
		Index:         e.chatToolCallIndex,
	}
	if ev.ArgsJSONChunk != "" {
		buf.Arguments.WriteString(ev.ArgsJSONChunk)
	}
	e.toolCalls = append(e.toolCalls, buf)
	e.toolCallsByID[callID] = buf

	if !e.stream || e.writer == nil {
		return nil
	}

	switch e.ingressProtocol {
	case edgepb.IngressAnthropicMessages:
		if err := e.ensureAnthropicStarted(); err != nil {
			return err
		}
		if err := e.closeAnthropicBlockIfOpen(); err != nil {
			return err
		}
		if err := e.ensureAnthropicBlockOpen("tool_use", buf); err != nil {
			return err
		}
		if buf.Arguments.Len() > 0 {
			return e.writeAnthropicSSE("content_block_delta", map[string]any{
				"type":  "content_block_delta",
				"index": e.anthropicBlockIndex,
				"delta": map[string]any{"type": "input_json_delta", "partial_json": buf.Arguments.String()},
			})
		}
	case edgepb.IngressOpenAIResponses:
		if err := e.ensureResponsesStarted(); err != nil {
			return err
		}
		if err := e.closeResponsesReasoningIfOpen(); err != nil {
			return err
		}
		if err := e.closeResponsesMessageIfOpen(); err != nil {
			return err
		}
		buf.OutputIndex = e.allocResponsesOutputIndex()
		itemID := responsesToolItemID(buf)
		item := map[string]any{
			"id":      itemID,
			"call_id": buf.CallID,
			"name":    buf.ToolName,
			"status":  "in_progress",
		}
		if buf.ToolType == "custom" {
			item["type"] = "custom_tool_call"
			item["input"] = ""
		} else {
			item["type"] = "function_call"
			if buf.ToolNamespace != "" {
				item["namespace"] = buf.ToolNamespace
			}
			item["arguments"] = ""
		}
		if err := e.writeResponsesSSE("response.output_item.added", map[string]any{
			"type":         "response.output_item.added",
			"output_index": buf.OutputIndex,
			"item":         item,
		}); err != nil {
			return err
		}
		// custom_tool_call 参数在内部是 JSON 包装 `{"input":"..."}`，不在流中发原始包装 delta，
		// 在 tool_call_end / completed 阶段解包后统一发出 custom_tool_call_input.done + output_item.done。
		if buf.ToolType != "custom" && buf.Arguments.Len() > 0 {
			return e.emitResponsesToolArgsDelta(buf, buf.OutputIndex, buf.Arguments.String())
		}
	default:
		fn := map[string]any{
			"name":      buf.ToolName,
			"arguments": buf.Arguments.String(),
		}
		tc := map[string]any{
			"index":    buf.Index,
			"id":       buf.CallID,
			"type":     "function",
			"function": fn,
		}
		return e.writeOpenAIChatDelta(map[string]any{"tool_calls": []any{tc}}, nil)
	}
	return nil
}

func (e *Emitter) handleToolCallArgsDelta(ev *edgepb.CanonicalEvent) error {
	chunk := ev.ArgsJSONChunk
	if chunk == "" {
		return nil
	}
	callID := "call_td_0"
	if ev.CallID != "" {
		callID = ingress.NormalizeExternalCallID(ev.CallID)
	} else if len(e.toolCalls) > 0 {
		callID = e.toolCalls[len(e.toolCalls)-1].CallID
	}

	buf := e.toolCallsByID[callID]
	if buf == nil {
		if len(e.toolCalls) > 0 {
			buf = e.toolCalls[len(e.toolCalls)-1]
			buf.Arguments.WriteString(chunk)
		} else {
			return e.handleToolCallStart(&edgepb.CanonicalEvent{
				CallID:        callID,
				ToolName:      ev.ToolName,
				ToolNamespace: ev.ToolNamespace,
				ArgsJSONChunk: chunk,
			})
		}
	} else {
		buf.Arguments.WriteString(chunk)
	}

	if !e.stream || e.writer == nil {
		return nil
	}

	switch e.ingressProtocol {
	case edgepb.IngressAnthropicMessages:
		if err := e.ensureAnthropicStarted(); err != nil {
			return err
		}
		return e.writeAnthropicSSE("content_block_delta", map[string]any{
			"type":  "content_block_delta",
			"index": e.anthropicBlockIndex,
			"delta": map[string]any{"type": "input_json_delta", "partial_json": chunk},
		})
	case edgepb.IngressOpenAIResponses:
		if buf.ToolType == "custom" {
			return nil
		}
		return e.emitResponsesToolArgsDelta(buf, buf.OutputIndex, chunk)
	default:
		tc := map[string]any{
			"index":    buf.Index,
			"function": map[string]any{"arguments": chunk},
		}
		return e.writeOpenAIChatDelta(map[string]any{"tool_calls": []any{tc}}, nil)
	}
}

func (e *Emitter) emitResponsesToolArgsDelta(buf *ToolCallBuffer, outIdx int, chunk string) error {
	return e.writeResponsesSSE("response.function_call_arguments.delta", map[string]any{
		"type":         "response.function_call_arguments.delta",
		"item_id":      responsesToolItemID(buf),
		"output_index": outIdx,
		"delta":        chunk,
	})
}

func (e *Emitter) handleToolCallEnd(ev *edgepb.CanonicalEvent) error {
	if !e.stream || e.writer == nil {
		return nil
	}
	switch e.ingressProtocol {
	case edgepb.IngressAnthropicMessages:
		return e.closeAnthropicBlockIfOpen()
	case edgepb.IngressOpenAIResponses:
		var target *ToolCallBuffer
		if ev != nil && ev.CallID != "" {
			target = e.toolCallsByID[ingress.NormalizeExternalCallID(ev.CallID)]
		}
		if target == nil && len(e.toolCalls) > 0 {
			for i := len(e.toolCalls) - 1; i >= 0; i-- {
				if !e.toolCalls[i].ResponsesClosed {
					target = e.toolCalls[i]
					break
				}
			}
		}
		if target != nil {
			return e.closeResponsesToolCallIfOpen(target)
		}
	}
	return nil
}

func (e *Emitter) handleFinish(ev *edgepb.CanonicalEvent) error {
	if err := e.flushPendingTextWindow(); err != nil {
		return err
	}
	if ev.Usage != nil {
		e.finalUsage = ev.Usage
	} else {
		e.finalUsage = &edgepb.UsageReceipt{}
	}
	e.stopReason = ev.StopReason
	e.finished = true

	if !e.stream || e.writer == nil {
		return nil
	}

	switch e.ingressProtocol {
	case edgepb.IngressAnthropicMessages:
		if err := e.ensureAnthropicStarted(); err != nil {
			return err
		}
		if err := e.closeAnthropicBlockIfOpen(); err != nil {
			return err
		}
		anthroStop := toAnthropicStopReason(e.stopReason, len(e.toolCalls) > 0, e.stoppedBySequence)
		if err := e.writeAnthropicSSE("message_delta", map[string]any{
			"type": "message_delta",
			"delta": map[string]any{
				"stop_reason":   anthroStop,
				"stop_sequence": nil,
			},
			"usage": BuildAnthropicUsageMap(e.finalUsage),
		}); err != nil {
			return err
		}
		return e.writeAnthropicSSE("message_stop", map[string]any{"type": "message_stop"})
	case edgepb.IngressOpenAIResponses:
		if err := e.ensureResponsesStarted(); err != nil {
			return err
		}
		return e.writeResponsesCompletedSSE()
	default:
		chatFinish := toOpenAIChatFinishReason(e.stopReason, len(e.toolCalls) > 0, e.stoppedBySequence)
		if err := e.writeOpenAIChatDelta(map[string]any{}, &chatFinish); err != nil {
			return err
		}
		if hasEmittableUsage(e.finalUsage) {
			if err := e.writeOpenAIChatUsageChunk(e.finalUsage); err != nil {
				return err
			}
		}
		return e.writeRawSSE("data: [DONE]\n\n")
	}
}

func (e *Emitter) handleError(ev *edgepb.CanonicalEvent) error {
	if ev.Error != nil {
		e.errorDetail = ev.Error
	} else {
		e.errorDetail = &edgepb.ErrorDetail{Code: "edge_error", HTTPStatus: 502, Message: "Edge worker error"}
	}
	e.finished = true

	// 若尚未写出任何 SSE 帧，交由 HTTP 层返回标准非 200 错误 JSON
	if !e.stream || !e.writtenSSE || e.writer == nil {
		return nil
	}

	// 已进入 SSE 流后再报错，则按入站协议写出流内错误帧并优雅收尾
	msg := e.errorDetail.Message
	if msg == "" {
		msg = "Upstream worker error"
	}
	code := e.errorDetail.Code
	if code == "" {
		code = "api_error"
	}
	switch e.ingressProtocol {
	case edgepb.IngressAnthropicMessages:
		return e.writeAnthropicSSE("error", map[string]any{
			"type": "error",
			"error": map[string]any{
				"type":    code,
				"message": msg,
			},
		})
	case edgepb.IngressOpenAIResponses:
		return e.writeResponsesSSE("error", map[string]any{
			"type":    "error",
			"code":    code,
			"message": msg,
		})
	default:
		errJSON, _ := json.Marshal(map[string]any{
			"error": map[string]any{
				"type":    code,
				"code":    code,
				"message": msg,
			},
		})
		if err := e.writeRawSSE("data: " + string(errJSON) + "\n\n"); err != nil {
			return err
		}
		return e.writeRawSSE("data: [DONE]\n\n")
	}
}

// BuildNonStreamJSON 构建非流式完整响应体
func (e *Emitter) BuildNonStreamJSON() ([]byte, error) {
	e.mu.Lock()
	defer e.mu.Unlock()
	usage := e.finalUsage
	if usage == nil {
		usage = &edgepb.UsageReceipt{}
	}
	var payload any
	switch e.ingressProtocol {
	case edgepb.IngressAnthropicMessages:
		payload = e.buildAnthropicNonStreamMap(usage)
	case edgepb.IngressOpenAIResponses:
		payload = e.buildResponsesObjectMap(usage, "completed")
	default:
		payload = e.buildOpenAIChatNonStreamMap(usage)
	}
	return json.Marshal(payload)
}

func (e *Emitter) buildAnthropicNonStreamMap(usage *edgepb.UsageReceipt) map[string]any {
	var content []any
	if e.thinkingContent.Len() > 0 {
		tb := map[string]any{
			"type":     "thinking",
			"thinking": e.thinkingContent.String(),
		}
		if e.thinkingSignature != "" {
			tb["signature"] = e.thinkingSignature
		}
		content = append(content, tb)
	}
	if e.textContent.Len() > 0 || (len(e.toolCalls) == 0 && e.thinkingContent.Len() == 0) {
		content = append(content, map[string]any{
			"type": "text",
			"text": e.textContent.String(),
		})
	}
	for _, tc := range e.toolCalls {
		content = append(content, map[string]any{
			"type":  "tool_use",
			"id":    tc.CallID,
			"name":  tc.ToolName,
			"input": parseJSONOrEmptyMap(tc.Arguments.String()),
		})
	}
	return map[string]any{
		"id":            "msg_" + ingress.NormalizeExternalCallID(e.requestID),
		"type":          "message",
		"role":          "assistant",
		"model":         e.modelName,
		"content":       content,
		"stop_reason":   toAnthropicStopReason(e.stopReason, len(e.toolCalls) > 0, e.stoppedBySequence),
		"stop_sequence": nil,
		"usage":         BuildAnthropicUsageMap(usage),
	}
}

func (e *Emitter) buildOpenAIChatNonStreamMap(usage *edgepb.UsageReceipt) map[string]any {
	message := map[string]any{
		"role": "assistant",
	}
	if e.textContent.Len() == 0 && len(e.toolCalls) > 0 {
		message["content"] = nil
	} else {
		message["content"] = e.textContent.String()
	}
	if e.thinkingContent.Len() > 0 {
		message["reasoning_content"] = e.thinkingContent.String()
	}
	if len(e.toolCalls) > 0 {
		tcs := make([]any, 0, len(e.toolCalls))
		for _, tc := range e.toolCalls {
			args := tc.Arguments.String()
			if args == "" {
				args = "{}"
			}
			tcs = append(tcs, map[string]any{
				"id":   tc.CallID,
				"type": "function",
				"function": map[string]any{
					"name":      tc.ToolName,
					"arguments": args,
				},
			})
		}
		message["tool_calls"] = tcs
	}
	choice := map[string]any{
		"index":         0,
		"message":       message,
		"finish_reason": toOpenAIChatFinishReason(e.stopReason, len(e.toolCalls) > 0, e.stoppedBySequence),
	}
	resp := map[string]any{
		"id":      "chatcmpl-" + ingress.NormalizeExternalCallID(e.requestID),
		"object":  "chat.completion",
		"created": time.Now().Unix(),
		"model":   e.modelName,
		"choices": []any{choice},
	}
	if hasEmittableUsage(usage) {
		resp["usage"] = BuildOpenAIChatUsageMap(usage)
	}
	return resp
}

func (e *Emitter) buildResponsesObjectMap(usage *edgepb.UsageReceipt, status string) map[string]any {
	var output []any
	if e.thinkingContent.Len() > 0 {
		output = append(output, map[string]any{
			"id":     e.responsesReasoningItemID,
			"type":   "reasoning",
			"status": "completed",
			"summary": []any{map[string]any{
				"type": "summary_text",
				"text": e.thinkingContent.String(),
			}},
		})
	}
	if e.textContent.Len() > 0 || len(e.toolCalls) == 0 {
		output = append(output, map[string]any{
			"id":     e.responsesMessageItemID,
			"type":   "message",
			"status": "completed",
			"role":   "assistant",
			"content": []any{map[string]any{
				"type":        "output_text",
				"text":        e.textContent.String(),
				"annotations": []any{},
				"logprobs":    []any{},
			}},
		})
	}
	for _, tc := range e.toolCalls {
		argsStr := tc.Arguments.String()
		if argsStr == "" {
			argsStr = "{}"
		}
		fc := map[string]any{
			"id":      responsesToolItemID(tc),
			"call_id": tc.CallID,
			"name":    tc.ToolName,
			"status":  "completed",
		}
		if tc.ToolType == "custom" {
			fc["type"] = "custom_tool_call"
			fc["input"] = extractCustomToolInput(argsStr)
		} else {
			fc["type"] = "function_call"
			if tc.ToolNamespace != "" {
				fc["namespace"] = tc.ToolNamespace
			}
			fc["arguments"] = argsStr
		}
		output = append(output, fc)
	}
	resp := map[string]any{
		"id":         e.responsesID,
		"object":     "response",
		"created_at": time.Now().Unix(),
		"status":     status,
		"model":      e.modelName,
		"output":     output,
	}
	if hasEmittableUsage(usage) {
		resp["usage"] = BuildOpenAIResponsesUsageMap(usage)
	}
	return resp
}

// hasEmittableUsage 判断用量回执是否包含可对外上报的真实计量。
// 当上游未返回 usage（UsageAvailable=false 且各 token 桶均为 0）时，
// OpenAI Responses / Chat 省略 usage 字段，避免伪造全 0 usage 绕过网关缺量估算与 billing_anomaly 兜底。
func hasEmittableUsage(u *edgepb.UsageReceipt) bool {
	if u == nil {
		return false
	}
	if u.UsageAvailable {
		return true
	}
	return u.UncachedInputTokens > 0 || u.CacheReadTokens > 0 ||
		u.CacheWrite5mTokens > 0 || u.CacheWrite1hTokens > 0 ||
		u.OutputTokens > 0 || u.ReasoningTokens > 0
}

// ── 5 字段非重叠 Usage 映射（与服务端完全对齐） ──

// BuildAnthropicUsageMap Anthropic input_tokens 不含缓存读写
func BuildAnthropicUsageMap(u *edgepb.UsageReceipt) map[string]any {
	uncached, cacheRead, cw5m, cw1h, cwTotal, out, _ := extractUsageParts(u)
	return map[string]any{
		"input_tokens":                uncached,
		"cache_creation_input_tokens": cwTotal,
		"cache_read_input_tokens":     cacheRead,
		"cache_creation": map[string]any{
			"ephemeral_5m_input_tokens": cw5m,
			"ephemeral_1h_input_tokens": cw1h,
		},
		"output_tokens": out,
	}
}

// BuildOpenAIChatUsageMap OpenAI Chat prompt_tokens 包含 uncached + cache_read + cache_write
func BuildOpenAIChatUsageMap(u *edgepb.UsageReceipt) map[string]any {
	uncached, cacheRead, _, _, cwTotal, out, reasoning := extractUsageParts(u)
	promptTokens := uncached + cacheRead + cwTotal
	return map[string]any{
		"prompt_tokens":     promptTokens,
		"completion_tokens": out,
		"total_tokens":      promptTokens + out,
		"prompt_tokens_details": map[string]any{
			"cached_tokens":               cacheRead,
			"cache_creation_input_tokens": cwTotal,
		},
		"completion_tokens_details": map[string]any{
			"reasoning_tokens": reasoning,
		},
	}
}

// BuildOpenAIResponsesUsageMap OpenAI Responses input_tokens 包含 uncached + cache_read + cache_write
func BuildOpenAIResponsesUsageMap(u *edgepb.UsageReceipt) map[string]any {
	uncached, cacheRead, _, _, cwTotal, out, reasoning := extractUsageParts(u)
	inputTokens := uncached + cacheRead + cwTotal
	return map[string]any{
		"input_tokens":  inputTokens,
		"output_tokens": out,
		"total_tokens":  inputTokens + out,
		"input_tokens_details": map[string]any{
			"cached_tokens": cacheRead,
		},
		"output_tokens_details": map[string]any{
			"reasoning_tokens": reasoning,
		},
	}
}

func extractUsageParts(u *edgepb.UsageReceipt) (uncached, cacheRead, cw5m, cw1h, cwTotal, out, reasoning int32) {
	if u == nil {
		return
	}
	if u.UncachedInputTokens > 0 {
		uncached = u.UncachedInputTokens
	}
	if u.CacheReadTokens > 0 {
		cacheRead = u.CacheReadTokens
	}
	if u.CacheWrite5mTokens > 0 {
		cw5m = u.CacheWrite5mTokens
	}
	if u.CacheWrite1hTokens > 0 {
		cw1h = u.CacheWrite1hTokens
	}
	cwTotal = cw5m + cw1h
	if u.OutputTokens > 0 {
		out = u.OutputTokens
	}
	if u.ReasoningTokens > 0 {
		reasoning = u.ReasoningTokens
	}
	return
}

// ── SSE 写出辅助 ──

func (e *Emitter) ensureAnthropicStarted() error {
	if e.anthropicMessageStarted {
		return nil
	}
	e.anthropicMessageStarted = true
	msg := map[string]any{
		"id":            "msg_" + ingress.NormalizeExternalCallID(e.requestID),
		"type":          "message",
		"role":          "assistant",
		"model":         e.modelName,
		"content":       []any{},
		"stop_reason":   nil,
		"stop_sequence": nil,
		"usage":         BuildAnthropicUsageMap(nil),
	}
	return e.writeAnthropicSSE("message_start", map[string]any{
		"type":    "message_start",
		"message": msg,
	})
}

func (e *Emitter) ensureAnthropicBlockOpen(blockType string, toolBuf *ToolCallBuffer) error {
	if blockType == e.anthropicOpenBlockType && blockType != "tool_use" {
		return nil
	}
	if err := e.closeAnthropicBlockIfOpen(); err != nil {
		return err
	}
	e.anthropicBlockIndex++
	e.anthropicOpenBlockType = blockType

	cb := map[string]any{"type": blockType}
	switch blockType {
	case "thinking":
		cb["thinking"] = ""
	case "tool_use":
		callID := "call_td_0"
		toolName := ""
		if toolBuf != nil {
			callID = toolBuf.CallID
			toolName = toolBuf.ToolName
		}
		cb["id"] = callID
		cb["name"] = toolName
		cb["input"] = map[string]any{}
	default:
		cb["text"] = ""
	}
	return e.writeAnthropicSSE("content_block_start", map[string]any{
		"type":          "content_block_start",
		"index":         e.anthropicBlockIndex,
		"content_block": cb,
	})
}

func (e *Emitter) closeAnthropicBlockIfOpen() error {
	if e.anthropicOpenBlockType == "" {
		return nil
	}
	e.anthropicOpenBlockType = ""
	return e.writeAnthropicSSE("content_block_stop", map[string]any{
		"type":  "content_block_stop",
		"index": e.anthropicBlockIndex,
	})
}

func (e *Emitter) writeAnthropicSSE(eventName string, data map[string]any) error {
	rawJSON, err := json.Marshal(data)
	if err != nil {
		return err
	}
	return e.writeRawSSE(fmt.Sprintf("event: %s\ndata: %s\n\n", eventName, string(rawJSON)))
}

func (e *Emitter) writeOpenAIChatDelta(deltaFields map[string]any, finishReason *string) error {
	delta := make(map[string]any, len(deltaFields)+1)
	if !e.chatRoleSent {
		e.chatRoleSent = true
		delta["role"] = "assistant"
	}
	for k, v := range deltaFields {
		delta[k] = v
	}
	var fr any
	if finishReason != nil {
		fr = *finishReason
	}
	choice := map[string]any{
		"index":         0,
		"delta":         delta,
		"finish_reason": fr,
	}
	chunk := map[string]any{
		"id":      "chatcmpl-" + ingress.NormalizeExternalCallID(e.requestID),
		"object":  "chat.completion.chunk",
		"created": time.Now().Unix(),
		"model":   e.modelName,
		"choices": []any{choice},
	}
	rawJSON, err := json.Marshal(chunk)
	if err != nil {
		return err
	}
	return e.writeRawSSE("data: " + string(rawJSON) + "\n\n")
}

func (e *Emitter) writeOpenAIChatUsageChunk(usage *edgepb.UsageReceipt) error {
	chunk := map[string]any{
		"id":      "chatcmpl-" + ingress.NormalizeExternalCallID(e.requestID),
		"object":  "chat.completion.chunk",
		"created": time.Now().Unix(),
		"model":   e.modelName,
		"choices": []any{},
		"usage":   BuildOpenAIChatUsageMap(usage),
	}
	rawJSON, err := json.Marshal(chunk)
	if err != nil {
		return err
	}
	return e.writeRawSSE("data: " + string(rawJSON) + "\n\n")
}

func (e *Emitter) allocResponsesOutputIndex() int {
	idx := e.responsesNextOutputIdx
	e.responsesNextOutputIdx++
	return idx
}

func (e *Emitter) ensureResponsesStarted() error {
	if e.responsesCreatedSent {
		return nil
	}
	e.responsesCreatedSent = true
	nowUnix := time.Now().Unix()
	resp := map[string]any{
		"id":         e.responsesID,
		"object":     "response",
		"created_at": nowUnix,
		"status":     "in_progress",
		"model":      e.modelName,
		"output":     []any{},
	}
	if err := e.writeResponsesSSE("response.created", map[string]any{
		"type":     "response.created",
		"response": resp,
	}); err != nil {
		return err
	}
	return e.writeResponsesSSE("response.in_progress", map[string]any{
		"type":     "response.in_progress",
		"response": resp,
	})
}

func (e *Emitter) ensureResponsesReasoningAdded() error {
	if e.responsesReasoningAdded {
		return nil
	}
	e.responsesReasoningAdded = true
	e.responsesReasoningOutputIdx = e.allocResponsesOutputIndex()
	item := map[string]any{
		"id":      e.responsesReasoningItemID,
		"type":    "reasoning",
		"status":  "in_progress",
		"summary": []any{},
	}
	if err := e.writeResponsesSSE("response.output_item.added", map[string]any{
		"type":         "response.output_item.added",
		"output_index": e.responsesReasoningOutputIdx,
		"item":         item,
	}); err != nil {
		return err
	}
	return e.writeResponsesSSE("response.reasoning_summary_part.added", map[string]any{
		"type":          "response.reasoning_summary_part.added",
		"item_id":       e.responsesReasoningItemID,
		"output_index":  e.responsesReasoningOutputIdx,
		"summary_index": 0,
		"part": map[string]any{
			"type": "summary_text",
			"text": "",
		},
	})
}

func (e *Emitter) closeResponsesReasoningIfOpen() error {
	if !e.responsesReasoningAdded || e.responsesReasoningClosed {
		return nil
	}
	e.responsesReasoningClosed = true
	fullSummary := e.thinkingContent.String()
	if err := e.writeResponsesSSE("response.reasoning_summary_text.done", map[string]any{
		"type":          "response.reasoning_summary_text.done",
		"item_id":       e.responsesReasoningItemID,
		"output_index":  e.responsesReasoningOutputIdx,
		"summary_index": 0,
		"text":          fullSummary,
	}); err != nil {
		return err
	}
	part := map[string]any{
		"type": "summary_text",
		"text": fullSummary,
	}
	if err := e.writeResponsesSSE("response.reasoning_summary_part.done", map[string]any{
		"type":          "response.reasoning_summary_part.done",
		"item_id":       e.responsesReasoningItemID,
		"output_index":  e.responsesReasoningOutputIdx,
		"summary_index": 0,
		"part":          part,
	}); err != nil {
		return err
	}
	return e.writeResponsesSSE("response.output_item.done", map[string]any{
		"type":         "response.output_item.done",
		"output_index": e.responsesReasoningOutputIdx,
		"item": map[string]any{
			"id":      e.responsesReasoningItemID,
			"type":    "reasoning",
			"status":  "completed",
			"summary": []any{part},
		},
	})
}

func (e *Emitter) ensureResponsesMessageItemAdded() error {
	if e.responsesMessageItemAdded {
		return nil
	}
	if err := e.closeResponsesReasoningIfOpen(); err != nil {
		return err
	}
	e.responsesMessageItemAdded = true
	e.responsesMessageOutputIdx = e.allocResponsesOutputIndex()
	item := map[string]any{
		"id":      e.responsesMessageItemID,
		"type":    "message",
		"status":  "in_progress",
		"role":    "assistant",
		"content": []any{},
	}
	if err := e.writeResponsesSSE("response.output_item.added", map[string]any{
		"type":         "response.output_item.added",
		"output_index": e.responsesMessageOutputIdx,
		"item":         item,
	}); err != nil {
		return err
	}
	return e.writeResponsesSSE("response.content_part.added", map[string]any{
		"type":          "response.content_part.added",
		"item_id":       e.responsesMessageItemID,
		"output_index":  e.responsesMessageOutputIdx,
		"content_index": 0,
		"part": map[string]any{
			"type":        "output_text",
			"text":        "",
			"annotations": []any{},
			"logprobs":    []any{},
		},
	})
}

func (e *Emitter) closeResponsesMessageIfOpen() error {
	if !e.responsesMessageItemAdded || e.responsesMessageItemClosed {
		return nil
	}
	e.responsesMessageItemClosed = true
	fullText := e.textContent.String()
	if err := e.writeResponsesSSE("response.output_text.done", map[string]any{
		"type":          "response.output_text.done",
		"item_id":       e.responsesMessageItemID,
		"output_index":  e.responsesMessageOutputIdx,
		"content_index": 0,
		"text":          fullText,
	}); err != nil {
		return err
	}
	part := map[string]any{
		"type":        "output_text",
		"text":        fullText,
		"annotations": []any{},
		"logprobs":    []any{},
	}
	if err := e.writeResponsesSSE("response.content_part.done", map[string]any{
		"type":          "response.content_part.done",
		"item_id":       e.responsesMessageItemID,
		"output_index":  e.responsesMessageOutputIdx,
		"content_index": 0,
		"part":          part,
	}); err != nil {
		return err
	}
	return e.writeResponsesSSE("response.output_item.done", map[string]any{
		"type":         "response.output_item.done",
		"output_index": e.responsesMessageOutputIdx,
		"item": map[string]any{
			"id":      e.responsesMessageItemID,
			"type":    "message",
			"status":  "completed",
			"role":    "assistant",
			"content": []any{part},
		},
	})
}

func (e *Emitter) closeResponsesToolCallIfOpen(tc *ToolCallBuffer) error {
	if tc == nil || tc.ResponsesClosed {
		return nil
	}
	tc.ResponsesClosed = true
	itemID := responsesToolItemID(tc)
	argsStr := tc.Arguments.String()
	if argsStr == "" {
		argsStr = "{}"
	}
	if tc.ToolType == "custom" {
		plainInput := extractCustomToolInput(argsStr)
		if err := e.writeResponsesSSE("response.custom_tool_call_input.done", map[string]any{
			"type":         "response.custom_tool_call_input.done",
			"item_id":      itemID,
			"output_index": tc.OutputIndex,
			"call_id":      tc.CallID,
			"name":         tc.ToolName,
			"input":        plainInput,
		}); err != nil {
			return err
		}
		return e.writeResponsesSSE("response.output_item.done", map[string]any{
			"type":         "response.output_item.done",
			"output_index": tc.OutputIndex,
			"item": map[string]any{
				"id":      itemID,
				"type":    "custom_tool_call",
				"call_id": tc.CallID,
				"name":    tc.ToolName,
				"input":   plainInput,
				"status":  "completed",
			},
		})
	}

	if err := e.writeResponsesSSE("response.function_call_arguments.done", map[string]any{
		"type":         "response.function_call_arguments.done",
		"item_id":      itemID,
		"output_index": tc.OutputIndex,
		"name":         tc.ToolName,
		"arguments":    argsStr,
	}); err != nil {
		return err
	}
	item := map[string]any{
		"id":        itemID,
		"type":      "function_call",
		"call_id":   tc.CallID,
		"name":      tc.ToolName,
		"arguments": argsStr,
		"status":    "completed",
	}
	if tc.ToolNamespace != "" {
		item["namespace"] = tc.ToolNamespace
	}
	return e.writeResponsesSSE("response.output_item.done", map[string]any{
		"type":         "response.output_item.done",
		"output_index": tc.OutputIndex,
		"item":         item,
	})
}

func (e *Emitter) writeResponsesCompletedSSE() error {
	if err := e.closeResponsesReasoningIfOpen(); err != nil {
		return err
	}
	if err := e.closeResponsesMessageIfOpen(); err != nil {
		return err
	}
	for _, tc := range e.toolCalls {
		if err := e.closeResponsesToolCallIfOpen(tc); err != nil {
			return err
		}
	}
	completedResp := e.buildResponsesObjectMap(e.finalUsage, "completed")
	return e.writeResponsesSSE("response.completed", map[string]any{
		"type":     "response.completed",
		"response": completedResp,
	})
}

func (e *Emitter) writeResponsesSSE(eventName string, payload map[string]any) error {
	withSeq := make(map[string]any, len(payload)+1)
	for k, v := range payload {
		withSeq[k] = v
	}
	e.responsesSeq++
	withSeq["sequence_number"] = e.responsesSeq
	rawJSON, err := json.Marshal(withSeq)
	if err != nil {
		return err
	}
	return e.writeRawSSE(fmt.Sprintf("event: %s\ndata: %s\n\n", eventName, string(rawJSON)))
}

func (e *Emitter) writeRawSSE(raw string) error {
	if !e.writtenSSE {
		e.writtenSSE = true
		if e.onBeforeFirstWrite != nil {
			e.onBeforeFirstWrite()
		}
	}
	if e.writer != nil {
		if _, err := io.WriteString(e.writer, raw); err != nil {
			return err
		}
		if e.flusher != nil {
			e.flusher.Flush()
		}
		e.lastWriteAt = time.Now()
	}
	return nil
}

func parseJSONOrEmptyMap(raw string) any {
	if strings.TrimSpace(raw) == "" {
		return map[string]any{}
	}
	var out any
	if err := json.Unmarshal([]byte(raw), &out); err != nil {
		return map[string]any{}
	}
	return out
}

func extractCustomToolInput(argsStr string) string {
	if strings.TrimSpace(argsStr) == "" {
		return ""
	}
	var obj map[string]any
	if err := json.Unmarshal([]byte(argsStr), &obj); err == nil {
		if in, ok := obj["input"].(string); ok {
			return in
		}
	}
	return argsStr
}

func toAnthropicStopReason(rawReason string, hasToolCalls, stoppedBySeq bool) string {
	if stoppedBySeq {
		return "stop_sequence"
	}
	if hasToolCalls {
		return "tool_use"
	}
	lower := strings.ToLower(strings.TrimSpace(rawReason))
	if lower == "" {
		return "end_turn"
	}
	if strings.Contains(lower, "tool") {
		return "tool_use"
	}
	if strings.Contains(lower, "max_tokens") || strings.Contains(lower, "length") {
		return "max_tokens"
	}
	if strings.Contains(lower, "stop_sequence") {
		return "stop_sequence"
	}
	return "end_turn"
}

func toOpenAIChatFinishReason(rawReason string, hasToolCalls, stoppedBySeq bool) string {
	if stoppedBySeq {
		return "stop"
	}
	if hasToolCalls {
		return "tool_calls"
	}
	lower := strings.ToLower(strings.TrimSpace(rawReason))
	if lower == "" {
		return "stop"
	}
	if strings.Contains(lower, "tool") {
		return "tool_calls"
	}
	if strings.Contains(lower, "max_tokens") || strings.Contains(lower, "length") {
		return "length"
	}
	return "stop"
}
