package render

import (
	"bytes"
	"encoding/json"
	"strings"
	"testing"
	"time"

	edgepb "github.com/codefarmer4GDP/tokendos-worker/internal/proto"
)

func TestEmitterAnthropicStreamAndStopSequenceCancel(t *testing.T) {
	var buf bytes.Buffer
	cancelled := false
	headerSet := false
	em := NewEmitter(
		edgepb.IngressAnthropicMessages,
		"claude-sonnet-4-5",
		"req_a1",
		true,
		&buf,
		nil,
		[]string{"\nEND"},
		[]*edgepb.ToolDef{{Name: "read", ToolType: "function"}},
		func() { cancelled = true },
		func() { headerSet = true },
	)

	events := []*edgepb.CanonicalEvent{
		{EventType: edgepb.EventThinkingDelta, Text: "step1", Signature: "sig1"},
		{EventType: edgepb.EventTextDelta, Text: "hello "},
		{EventType: edgepb.EventTextDelta, Text: "world\nEND ignored"},
		{EventType: edgepb.EventFinish, Usage: &edgepb.UsageReceipt{UncachedInputTokens: 10, CacheReadTokens: 20, OutputTokens: 5}},
	}
	for _, ev := range events {
		if err := em.Accept(ev); err != nil {
			t.Fatalf("Accept failed: %v", err)
		}
	}
	if !headerSet || !cancelled || !em.StoppedBySequence() {
		t.Fatalf("expected sse started, stop cancel fired, got header=%v cancelled=%v stopped=%v", headerSet, cancelled, em.StoppedBySequence())
	}
	out := buf.String()
	if !strings.Contains(out, "event: message_start") || !strings.Contains(out, `"stop_reason":"stop_sequence"`) || !strings.Contains(out, "event: message_stop") {
		t.Fatalf("unexpected Anthropic SSE: %s", out)
	}
	if strings.Contains(out, "ignored") {
		t.Fatalf("expected text after stop sequence truncated, got: %s", out)
	}
}

func TestEmitterOpenAINonStreamToolCallsAndUsage(t *testing.T) {
	em := NewEmitter(edgepb.IngressOpenAIChat, "gpt-6.2-sol", "req_o1", false, nil, nil, nil, nil, nil, nil)
	_ = em.Accept(&edgepb.CanonicalEvent{EventType: edgepb.EventToolCallStart, CallID: "c1", ToolName: "bash"})
	_ = em.Accept(&edgepb.CanonicalEvent{EventType: edgepb.EventToolCallArgsDelta, CallID: "c1", ArgsJSONChunk: `{"cmd":"ls"}`})
	_ = em.Accept(&edgepb.CanonicalEvent{EventType: edgepb.EventToolCallEnd, CallID: "c1"})
	_ = em.Accept(&edgepb.CanonicalEvent{EventType: edgepb.EventFinish, Usage: &edgepb.UsageReceipt{
		UncachedInputTokens: 100, CacheReadTokens: 50, CacheWrite5mTokens: 25, OutputTokens: 30, ReasoningTokens: 10,
	}})

	raw, err := em.BuildNonStreamJSON()
	if err != nil {
		t.Fatalf("BuildNonStreamJSON failed: %v", err)
	}
	var obj map[string]any
	if err := json.Unmarshal(raw, &obj); err != nil {
		t.Fatalf("unmarshal failed: %v", err)
	}
	usage := obj["usage"].(map[string]any)
	if int(usage["prompt_tokens"].(float64)) != 175 || int(usage["completion_tokens"].(float64)) != 30 {
		t.Fatalf("unexpected OpenAI usage: %+v", usage)
	}
}

func TestEmitterOpenAIResponsesStreamToolLifecycleAndKeepalive(t *testing.T) {
	var buf bytes.Buffer
	declared := []*edgepb.ToolDef{
		// 故意把命名空间子工具 mcp__cua_repl.exec 放在顶层 custom 工具 exec 前面，验证不会互相覆盖
		{Name: "exec", NamespaceName: "mcp__cua_repl", ToolType: "function"},
		{Name: "exec", NamespaceName: "", ToolType: "custom"},
	}
	em := NewEmitter(
		edgepb.IngressOpenAIResponses,
		"gpt-6.2-sol",
		"req_resp_1",
		true,
		&buf,
		nil,
		nil,
		declared,
		nil,
		nil,
	)

	// 未写出首帧前不得发 keepalive，确保首包前错误仍可映射非 200 HTTP 状态码
	if err := em.WriteKeepalive(0); err != nil {
		t.Fatalf("WriteKeepalive before first write failed: %v", err)
	}
	if buf.Len() != 0 || em.HasWrittenSSE() {
		t.Fatalf("expected no keepalive before first SSE frame, got %q", buf.String())
	}

	events := []*edgepb.CanonicalEvent{
		{EventType: edgepb.EventThinkingDelta, Text: "inspecting code"},
		{EventType: edgepb.EventTextDelta, Text: "Checking files."},
		{EventType: edgepb.EventToolCallStart, CallID: "call_custom_1", ToolName: "exec"},
		{EventType: edgepb.EventToolCallArgsDelta, CallID: "call_custom_1", ToolName: "exec", ArgsJSONChunk: `{"input":"await tools.read_file('a.go')"}`},
		{EventType: edgepb.EventToolCallEnd, CallID: "call_custom_1", ToolName: "exec"},
		{EventType: edgepb.EventToolCallStart, CallID: "call_fn_2", ToolName: "exec", ToolNamespace: "mcp__cua_repl"},
		{EventType: edgepb.EventToolCallArgsDelta, CallID: "call_fn_2", ToolName: "exec", ToolNamespace: "mcp__cua_repl", ArgsJSONChunk: `{"code":"1+1"}`},
		{EventType: edgepb.EventToolCallEnd, CallID: "call_fn_2", ToolName: "exec"},
	}
	for _, ev := range events {
		if err := em.Accept(ev); err != nil {
			t.Fatalf("Accept %v failed: %v", ev.EventType, err)
		}
	}

	// 已写出 SSE 且未结束时，空闲超阈值应写出 `: ping\n\n`
	if err := em.WriteKeepalive(0); err != nil {
		t.Fatalf("WriteKeepalive during stream failed: %v", err)
	}
	if err := em.WriteKeepalive(time.Hour); err != nil {
		t.Fatalf("WriteKeepalive within idle threshold failed: %v", err)
	}

	if err := em.Accept(&edgepb.CanonicalEvent{
		EventType:  edgepb.EventFinish,
		StopReason: "tool_use",
		Usage:      &edgepb.UsageReceipt{UncachedInputTokens: 100, CacheReadTokens: 20, OutputTokens: 30, ReasoningTokens: 5},
	}); err != nil {
		t.Fatalf("Accept finish failed: %v", err)
	}

	out := buf.String()
	if strings.Count(out, ": ping\n\n") != 1 {
		t.Fatalf("expected exactly 1 keepalive ping frame, got %d in:\n%s", strings.Count(out, ": ping\n\n"), out)
	}
	if strings.Contains(out, "response.custom_tool_call_input.delta") {
		t.Fatalf("custom_tool_call should not stream JSON-wrapped input delta:\n%s", out)
	}

	// 解析所有 SSE event/data 帧并校验 output_item.added / output_item.done 配对与 output_index
	var doneTypes []string
	var doneIndices []int
	var customDoneInput string
	var fnDoneNS string
	for _, frame := range strings.Split(out, "\n\n") {
		frame = strings.TrimSpace(frame)
		if frame == "" || strings.HasPrefix(frame, ":") {
			continue
		}
		var evName, dataStr string
		for _, line := range strings.Split(frame, "\n") {
			if strings.HasPrefix(line, "event: ") {
				evName = strings.TrimPrefix(line, "event: ")
			} else if strings.HasPrefix(line, "data: ") {
				dataStr = strings.TrimPrefix(line, "data: ")
			}
		}
		var payload map[string]any
		if err := json.Unmarshal([]byte(dataStr), &payload); err != nil {
			t.Fatalf("invalid JSON in event %s: %v (%s)", evName, err, dataStr)
		}
		if evName == "response.output_item.done" {
			item := payload["item"].(map[string]any)
			typ := item["type"].(string)
			doneTypes = append(doneTypes, typ)
			doneIndices = append(doneIndices, int(payload["output_index"].(float64)))
			if typ == "custom_tool_call" {
				customDoneInput = item["input"].(string)
				if item["id"] != "ctc_call_custom_1" || item["call_id"] != "call_custom_1" {
					t.Fatalf("unexpected custom_tool_call done item: %+v", item)
				}
			}
			if typ == "function_call" {
				fnDoneNS, _ = item["namespace"].(string)
				if item["id"] != "fc_call_fn_2" || item["arguments"] != `{"code":"1+1"}` {
					t.Fatalf("unexpected function_call done item: %+v", item)
				}
			}
		}
	}

	wantTypes := []string{"reasoning", "message", "custom_tool_call", "function_call"}
	if strings.Join(doneTypes, ",") != strings.Join(wantTypes, ",") {
		t.Fatalf("expected output_item.done types %v, got %v", wantTypes, doneTypes)
	}
	for i, idx := range doneIndices {
		if idx != i {
			t.Fatalf("expected monotonic output_index %d, got %v", i, doneIndices)
		}
	}
	if customDoneInput != "await tools.read_file('a.go')" {
		t.Fatalf("expected unwrapped custom_tool_call input, got %q", customDoneInput)
	}
	if fnDoneNS != "mcp__cua_repl" {
		t.Fatalf("expected function_call namespace mcp__cua_repl, got %q", fnDoneNS)
	}
}

func TestEmitterOmitsUnavailableZeroUsageForOpenAIProtocols(t *testing.T) {
	unavailable := &edgepb.UsageReceipt{
		EngineType:          "CODEX_APP_SERVER",
		UpstreamModel:       "gpt-6.2-astra",
		IsSuspendedToolTurn: true,
		UsageAvailable:      false,
	}

	// 1. OpenAI Responses 流式：response.completed 不应携带伪造全 0 usage
	var respBuf bytes.Buffer
	respEm := NewEmitter(edgepb.IngressOpenAIResponses, "gpt-6.2-astra", "req-unavail-resp", true, &respBuf, nil, nil, nil, nil, nil)
	if err := respEm.Accept(&edgepb.CanonicalEvent{
		EventType:  edgepb.EventFinish,
		StopReason: "tool_use",
		Usage:      unavailable,
	}); err != nil {
		t.Fatalf("Responses Accept finish failed: %v", err)
	}
	if strings.Contains(respBuf.String(), `"usage"`) {
		t.Fatalf("expected unavailable usage to be omitted from Responses SSE, got:\n%s", respBuf.String())
	}

	// 2. OpenAI Responses 非流式：同样省略 usage
	respNonStream := NewEmitter(edgepb.IngressOpenAIResponses, "gpt-6.2-astra", "req-unavail-resp-ns", false, nil, nil, nil, nil, nil, nil)
	_ = respNonStream.Accept(&edgepb.CanonicalEvent{EventType: edgepb.EventFinish, StopReason: "tool_use", Usage: unavailable})
	nsBytes, err := respNonStream.BuildNonStreamJSON()
	if err != nil {
		t.Fatalf("BuildNonStreamJSON failed: %v", err)
	}
	var nsObj map[string]any
	if err := json.Unmarshal(nsBytes, &nsObj); err != nil {
		t.Fatalf("unmarshal non-stream Responses JSON failed: %v", err)
	}
	if _, exists := nsObj["usage"]; exists {
		t.Fatalf("expected unavailable usage to be omitted from non-stream Responses JSON: %s", string(nsBytes))
	}

	// 3. OpenAI Chat 流式：跳过全 0 usage chunk
	var chatBuf bytes.Buffer
	chatEm := NewEmitter(edgepb.IngressOpenAIChat, "gpt-6.2-astra", "req-unavail-chat", true, &chatBuf, nil, nil, nil, nil, nil)
	if err := chatEm.Accept(&edgepb.CanonicalEvent{
		EventType:  edgepb.EventFinish,
		StopReason: "tool_use",
		Usage:      unavailable,
	}); err != nil {
		t.Fatalf("Chat Accept finish failed: %v", err)
	}
	if strings.Contains(chatBuf.String(), `"usage"`) {
		t.Fatalf("expected unavailable usage chunk to be omitted from Chat SSE, got:\n%s", chatBuf.String())
	}
}
