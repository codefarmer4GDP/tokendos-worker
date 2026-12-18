package claude

import (
	"bufio"
	"bytes"
	"context"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"log"
	"net"
	"net/http"
	"os"
	"os/exec"
	"path/filepath"
	"sort"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"github.com/codefarmer4GDP/tokendos-worker/internal/auth"
	"github.com/codefarmer4GDP/tokendos-worker/internal/config"
	"github.com/codefarmer4GDP/tokendos-worker/internal/engine"
	edgepb "github.com/codefarmer4GDP/tokendos-worker/internal/proto"
	tdruntime "github.com/codefarmer4GDP/tokendos-worker/internal/runtime"
	"github.com/codefarmer4GDP/tokendos-worker/internal/sanitize"
)

const (
	DefaultToolBatchDebounce    = 40 * time.Millisecond
	DefaultOrphanToolTTL        = 300 * time.Second
	DefaultClaudeModel          = "claude-sonnet-4-5"
	DefaultClaudeEffort         = "medium"
	DefaultMaxSessions          = 8
	DefaultSessionIdleTTL       = 15 * time.Minute
	DefaultAuxSessionIdleTTL    = 90 * time.Second
	DefaultSessionSweepInterval = 30 * time.Second
	MCPPrefix                   = "mcp__td__"
)

// BuildClaudeCLIArgs 构建常驻 Claude stream-json 启动参数（严禁包含 --safe-mode 或 --bare）
func BuildClaudeCLIArgs(mcpURL, model, effort string, extraArgs []string) []string {
	if strings.TrimSpace(model) == "" {
		model = DefaultClaudeModel
	}
	if strings.TrimSpace(effort) == "" {
		effort = DefaultClaudeEffort
	}
	mcpConfigJSON := fmt.Sprintf(`{"mcpServers":{"td":{"type":"http","url":%q}}}`, mcpURL)
	args := []string{
		"-p",
		"--input-format", "stream-json",
		"--output-format", "stream-json",
		"--verbose",
		"--include-partial-messages",
		"--tools", "",
		"--strict-mcp-config",
		"--mcp-config", mcpConfigJSON,
		"--disable-slash-commands",
		"--no-session-persistence",
		"--exclude-dynamic-system-prompt-sections",
		"--permission-mode", "bypassPermissions",
		"--setting-sources", "user",
		"--model", model,
		"--effort", strings.ToLower(strings.TrimSpace(effort)),
	}
	for _, ext := range extraArgs {
		trimmed := strings.TrimSpace(ext)
		// 硬性拦截禁止携带的冲突标志
		if trimmed == "--safe-mode" || trimmed == "--bare" {
			continue
		}
		args = append(args, ext)
	}
	return args
}

type mcpToolResultPayload struct {
	Content []map[string]any `json:"content"`
	IsError bool             `json:"isError,omitempty"`
}

type pendingMCPTool struct {
	rpcID          any
	engineCallID   string
	externalCallID string
	toolName       string
	toolNamespace  string
	sanitizedArgs  string
	respCh         chan mcpToolResultPayload
	orphanTimer    *time.Timer
}

// turnUsageLedger 记录单条 Claude turn 内前序挂起跳已上报的 stream_event token，用于终态 result.usage 防重算核销
type turnUsageLedger struct {
	uncached     int32
	cacheRead    int32
	cacheWrite5m int32
	cacheWrite1h int32
	output       int32
	reasoning    int32
}

type claudeRound struct {
	mu              sync.Mutex
	sess            *claudeSession
	requestID       string
	model           string
	emit            engine.EventEmitter
	seq             uint64
	stopFilter         *engine.StopSequenceFilter
	stepUsage          turnUsageLedger
	expectedToolIDs    map[string]bool
	interceptedToolIDs map[string]bool
	toolStopSeen       bool
	capturedTools      []*pendingMCPTool
	debounceTimer   *time.Timer
	settled         bool
	doneCh          chan error
}

func (r *claudeRound) nextSeqLocked() uint64 {
	r.seq++
	return r.seq
}

func (r *claudeRound) scheduleFlushLocked(batchDebounce time.Duration) {
	if r.settled || len(r.capturedTools) == 0 {
		return
	}
	if r.debounceTimer != nil {
		r.debounceTimer.Stop()
	}
	// 若 stream_event 已观察到 stop_reason == "tool_use" 且已收齐全部预期 tool_use.id，立即刷出
	if r.toolStopSeen && len(r.expectedToolIDs) > 0 && len(r.capturedTools) >= len(r.expectedToolIDs) {
		go func() {
			if r.sess != nil {
				r.sess.flushSuspendedTools(r)
			}
		}()
		return
	}
	r.debounceTimer = time.AfterFunc(batchDebounce, func() {
		if r.sess != nil {
			r.sess.flushSuspendedTools(r)
		}
	})
}

func (r *claudeRound) fail(err error) {
	r.mu.Lock()
	if r.settled {
		r.mu.Unlock()
		return
	}
	r.settled = true
	if r.debounceTimer != nil {
		r.debounceTimer.Stop()
		r.debounceTimer = nil
	}
	r.mu.Unlock()
	select {
	case r.doneCh <- err:
	default:
	}
}

type sseClient struct {
	w       http.ResponseWriter
	flusher http.Flusher
	doneCh  chan struct{}
}

// claudeSession 封装单个 convKey 的隔离常驻 claude 进程、专属 MCP 端点与工具挂起队列
type claudeSession struct {
	engine     *Engine
	id         string
	convKey    string
	sandboxDir string
	mcpURL     string
	hasTools   bool

	mu               sync.Mutex
	cmd              *exec.Cmd
	stdin            io.WriteCloser
	procExitCh       chan struct{}
	procRunning      bool
	procUsed         bool
	procModel        string
	procEffort       string
	procAuthFP       string
	procProxy        string
	procCredEpoch    uint64
	forceAuthRestart bool
	cliSessionID     string

	clientHint        string
	snapshot          *engine.ConversationSnapshot
	currentTools      []*edgepb.ToolDef
	currentToolsSig   string
	dispatchedPending map[string]*pendingMCPTool // 已下发给消费端等待回填的工具
	queuedTools       []*pendingMCPTool          // round.settled 后到达但尚未下发给消费端的排队工具
	activeRound       *claudeRound
	reportedInTurn    turnUsageLedger // 同一 Claude turn 内前序挂起跳已上报的累计 token
	sseClients        map[*sseClient]bool
	lastUsedAt        time.Time
	inFlight          bool
	closed            bool
}

// RateLimitsCallback 收到 Claude CLI stream-json 推送 rate_limit_event 时的回调
type RateLimitsCallback func(slotID string, rawRateLimitInfo json.RawMessage)

// Engine 常驻 claude stream-json 多会话池 + 内嵌 Streamable HTTP 虚拟 MCP 引擎
// 锁层级约定：inferMu -> Engine.mu -> claudeSession.mu -> claudeRound.mu
type Engine struct {
	slot              config.SlotConfig
	sandboxDir        string
	toolBatchDebounce time.Duration
	orphanToolTTL     time.Duration
	maxSessions       int
	sessionIdleTTL    time.Duration
	auxSessionIdleTTL time.Duration

	mu                  sync.Mutex
	httpLn              net.Listener
	httpSrv             *http.Server
	mcpURL              string
	sessions            map[string]*claudeSession // convKey -> session
	sessionsByID        map[string]*claudeSession // sessionID -> session
	sessionSeq          atomic.Uint64
	stopCh              chan struct{}
	closed              bool
	onRateLimitsUpdated RateLimitsCallback

	callIDMapper    *sanitize.CallIDMapper
	inferSem        chan struct{} // 单槽位单并发信号量（支持 ctx.Done 取消等待，避免客户端断开后泄漏在途并发）
	activeStreams   atomic.Int32
	credEpoch       atomic.Uint64
	builtinAttempts atomic.Int64
	rewrittenPaths  atomic.Int64
	lastErr         atomic.Value
}

// SetOnRateLimitsUpdated 设置被动接收 Claude CLI rate_limit_event 通知的回调
func (e *Engine) SetOnRateLimitsUpdated(cb RateLimitsCallback) {
	e.mu.Lock()
	defer e.mu.Unlock()
	e.onRateLimitsUpdated = cb
}

func New(slot config.SlotConfig) *Engine {
	slot.ApplyDefaults()
	sandbox := filepath.Join(os.TempDir(), "tokendos-claude-sandbox", slot.SlotID)
	e := &Engine{
		slot:              slot,
		sandboxDir:        sandbox,
		toolBatchDebounce: DefaultToolBatchDebounce,
		orphanToolTTL:     DefaultOrphanToolTTL,
		maxSessions:       DefaultMaxSessions,
		sessionIdleTTL:    DefaultSessionIdleTTL,
		auxSessionIdleTTL: DefaultAuxSessionIdleTTL,
		sessions:          make(map[string]*claudeSession),
		sessionsByID:      make(map[string]*claudeSession),
		stopCh:            make(chan struct{}),
		callIDMapper:      sanitize.NewCallIDMapper(),
		inferSem:          make(chan struct{}, 1),
	}
	go e.sweepIdleSessionsLoop()
	return e
}

func (e *Engine) acquireInferLock(ctx context.Context) (func(), error) {
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	select {
	case e.inferSem <- struct{}{}:
		if err := ctx.Err(); err != nil {
			<-e.inferSem
			return nil, err
		}
		return func() { <-e.inferSem }, nil
	case <-ctx.Done():
		return nil, ctx.Err()
	}
}

// SetTimers 供单元测试覆盖微批窗口与孤儿超时 TTL
func (e *Engine) SetTimers(batchDebounce, orphanTTL time.Duration) {
	e.mu.Lock()
	defer e.mu.Unlock()
	if batchDebounce > 0 {
		e.toolBatchDebounce = batchDebounce
	}
	if orphanTTL > 0 {
		e.orphanToolTTL = orphanTTL
	}
}

// SetSessionLimits 供单元测试覆盖多会话池上限与空闲 TTL
func (e *Engine) SetSessionLimits(maxSessions int, idleTTL, auxIdleTTL time.Duration) {
	e.mu.Lock()
	defer e.mu.Unlock()
	if maxSessions > 0 {
		e.maxSessions = maxSessions
	}
	if idleTTL > 0 {
		e.sessionIdleTTL = idleTTL
	}
	if auxIdleTTL > 0 {
		e.auxSessionIdleTTL = auxIdleTTL
	}
}

// SandboxDir 返回槽位空只读沙箱目录
func (e *Engine) SandboxDir() string {
	return e.sandboxDir
}

// MCPURL 返回内嵌虚拟 MCP HTTP Server 的基准监听端点 URL
func (e *Engine) MCPURL() string {
	e.mu.Lock()
	defer e.mu.Unlock()
	return e.mcpURL
}

func (e *Engine) Start(ctx context.Context) error {
	e.mu.Lock()
	if e.closed {
		e.mu.Unlock()
		return errors.New("claude: 引擎已关闭")
	}
	if e.httpLn != nil {
		e.mu.Unlock()
		return nil
	}
	e.mu.Unlock()

	if err := os.MkdirAll(e.sandboxDir, 0o755); err != nil {
		return err
	}

	ln, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		return fmt.Errorf("claude: 启动虚拟 MCP 监听失败: %w", err)
	}

	mux := http.NewServeMux()
	pathPrefix := "/mcp/" + e.slot.SlotID
	mux.HandleFunc(pathPrefix, e.handleMCPHTTP)
	mux.HandleFunc(pathPrefix+"/", e.handleMCPHTTP)

	srv := &http.Server{
		Handler:      mux,
		ReadTimeout:  0, // 保持长耗时工具调用挂起不超时
		WriteTimeout: 0,
	}

	e.mu.Lock()
	if e.httpLn != nil {
		e.mu.Unlock()
		_ = ln.Close()
		return nil
	}
	e.httpLn = ln
	e.httpSrv = srv
	e.mcpURL = fmt.Sprintf("http://%s%s", ln.Addr().String(), pathPrefix)
	e.mu.Unlock()

	go func() {
		_ = srv.Serve(ln)
	}()

	return nil
}

// NotifyToolsListChanged 向所有活跃会话的 SSE 通道推送 notifications/tools/list_changed 热刷新工具集
func (e *Engine) NotifyToolsListChanged() int {
	e.mu.Lock()
	sessions := make([]*claudeSession, 0, len(e.sessions))
	for _, s := range e.sessions {
		sessions = append(sessions, s)
	}
	e.mu.Unlock()

	sent := 0
	for _, s := range sessions {
		sent += s.notifyToolsListChanged()
	}
	return sent
}

func (s *claudeSession) notifyToolsListChanged() int {
	s.mu.Lock()
	clients := make([]*sseClient, 0, len(s.sseClients))
	for c := range s.sseClients {
		clients = append(clients, c)
	}
	s.mu.Unlock()

	payload := `{"jsonrpc":"2.0","method":"notifications/tools/list_changed"}`
	sent := 0
	for _, c := range clients {
		_, err := fmt.Fprintf(c.w, "event: message\ndata: %s\n\n", payload)
		if err == nil {
			c.flusher.Flush()
			sent++
		}
	}
	return sent
}

func (e *Engine) resolveMCPTargetSession(path string) (*claudeSession, bool) {
	prefix := "/mcp/" + e.slot.SlotID
	if !strings.HasPrefix(path, prefix) {
		return nil, false
	}
	rel := strings.TrimPrefix(path, prefix)
	rel = strings.TrimPrefix(rel, "/")
	if rel == "" {
		return nil, true
	}
	sessID := strings.SplitN(rel, "/", 2)[0]
	e.mu.Lock()
	sess := e.sessionsByID[sessID]
	e.mu.Unlock()
	if sess == nil {
		return nil, false
	}
	return sess, true
}

func (e *Engine) handleMCPHTTP(w http.ResponseWriter, r *http.Request) {
	sess, matchedPrefix := e.resolveMCPTargetSession(r.URL.Path)
	if !matchedPrefix {
		http.NotFound(w, r)
		return
	}

	sessionIDHeader := e.slot.SlotID
	if sess != nil {
		sessionIDHeader = sess.id
	}

	switch r.Method {
	case http.MethodGet:
		flusher, ok := w.(http.Flusher)
		if !ok {
			http.Error(w, "streaming unsupported", http.StatusInternalServerError)
			return
		}
		w.Header().Set("Content-Type", "text/event-stream")
		w.Header().Set("Cache-Control", "no-cache")
		w.Header().Set("Connection", "keep-alive")
		w.Header().Set("mcp-session-id", sessionIDHeader)
		w.WriteHeader(http.StatusOK)
		_, _ = w.Write([]byte(": ok\n\n"))
		flusher.Flush()

		if sess == nil {
			<-r.Context().Done()
			return
		}

		client := &sseClient{
			w:       w,
			flusher: flusher,
			doneCh:  make(chan struct{}),
		}
		sess.mu.Lock()
		if sess.closed {
			sess.mu.Unlock()
			return
		}
		sess.sseClients[client] = true
		sess.mu.Unlock()

		<-r.Context().Done()
		sess.mu.Lock()
		delete(sess.sseClients, client)
		sess.mu.Unlock()
		return

	case http.MethodDelete:
		w.WriteHeader(http.StatusNoContent)
		return

	case http.MethodPost:
		// 继续下方 JSON-RPC 处理
	default:
		w.WriteHeader(http.StatusMethodNotAllowed)
		return
	}

	rawBody, err := io.ReadAll(io.LimitReader(r.Body, 4*1024*1024))
	if err != nil {
		w.WriteHeader(http.StatusBadRequest)
		return
	}

	var msg struct {
		JSONRPC string          `json:"jsonrpc"`
		ID      any             `json:"id"`
		Method  string          `json:"method"`
		Params  json.RawMessage `json:"params"`
	}
	if err := json.Unmarshal(rawBody, &msg); err != nil {
		w.WriteHeader(http.StatusBadRequest)
		return
	}

	w.Header().Set("Content-Type", "application/json")
	w.Header().Set("mcp-session-id", sessionIDHeader)

	switch msg.Method {
	case "initialize":
		_ = json.NewEncoder(w).Encode(map[string]any{
			"jsonrpc": "2.0",
			"id":      msg.ID,
			"result": map[string]any{
				"protocolVersion": "2025-03-26",
				"capabilities": map[string]any{
					"tools": map[string]any{"listChanged": true},
				},
				"serverInfo": map[string]any{
					"name":    "tokendos-virtual-mcp",
					"version": "2.0.0",
				},
			},
		})

	case "notifications/initialized":
		w.WriteHeader(http.StatusAccepted)

	case "tools/list":
		var tools []map[string]any
		if sess != nil {
			sess.mu.Lock()
			tools = formatMCPToolsLocked(sess.currentTools)
			sess.mu.Unlock()
		} else {
			tools = []map[string]any{}
		}
		_ = json.NewEncoder(w).Encode(map[string]any{
			"jsonrpc": "2.0",
			"id":      msg.ID,
			"result": map[string]any{
				"tools": tools,
			},
		})

	case "tools/call":
		if sess == nil {
			_ = json.NewEncoder(w).Encode(map[string]any{
				"jsonrpc": "2.0",
				"id":      msg.ID,
				"result": mcpToolResultPayload{
					Content: []map[string]any{{"type": "text", "text": "No active client session waiting for this tool call."}},
					IsError: true,
				},
			})
			return
		}
		sess.handleMCPToolsCall(w, r, msg.ID, msg.Params)

	default:
		if msg.ID == nil {
			w.WriteHeader(http.StatusAccepted)
			return
		}
		_ = json.NewEncoder(w).Encode(map[string]any{
			"jsonrpc": "2.0",
			"id":      msg.ID,
			"result":  map[string]any{},
		})
	}
}

func formatMCPToolsLocked(currentTools []*edgepb.ToolDef) []map[string]any {
	out := make([]map[string]any, 0, len(currentTools))
	wireNames := engine.BuildVirtualMCPToolWireNames(currentTools)
	for i, t := range currentTools {
		if t == nil || strings.TrimSpace(t.Name) == "" {
			continue
		}
		wireName := ""
		if i < len(wireNames) {
			wireName = wireNames[i]
		}
		if wireName == "" {
			continue
		}
		schema := map[string]any{"type": "object", "properties": map[string]any{}}
		if strings.TrimSpace(t.InputSchemaJSON) != "" {
			if err := json.Unmarshal([]byte(t.InputSchemaJSON), &schema); err == nil && schema != nil {
				delete(schema, "$schema")
				if _, ok := schema["type"]; !ok {
					schema["type"] = "object"
				}
			}
		}
		out = append(out, map[string]any{
			"name":        wireName,
			"description": t.Description,
			"inputSchema": schema,
		})
	}
	return out
}

func (s *claudeSession) handleMCPToolsCall(w http.ResponseWriter, r *http.Request, rpcID any, rawParams json.RawMessage) {
	var params struct {
		Name      string          `json:"name"`
		Arguments json.RawMessage `json:"arguments"`
		Meta      map[string]any  `json:"_meta"`
	}
	_ = json.Unmarshal(rawParams, &params)

	rawToolName := strings.TrimSpace(params.Name)
	var toolUseID string
	if params.Meta != nil {
		if v, ok := params.Meta["claudecode/toolUseId"].(string); ok && v != "" {
			toolUseID = v
		}
	}

	s.engine.mu.Lock()
	ttl := s.engine.orphanToolTTL
	batchDebounce := s.engine.toolBatchDebounce
	s.engine.mu.Unlock()

	s.mu.Lock()
	if s.closed {
		s.mu.Unlock()
		_ = json.NewEncoder(w).Encode(map[string]any{
			"jsonrpc": "2.0",
			"id":      rpcID,
			"result": mcpToolResultPayload{
				Content: []map[string]any{{"type": "text", "text": "Session closed."}},
				IsError: true,
			},
		})
		return
	}
	clientHint := s.clientHint
	convKey := s.convKey
	cliSessionID := s.cliSessionID
	currentTools := s.currentTools
	resolvedTool := engine.ResolveVirtualMCPTool(currentTools, rawToolName)
	s.mu.Unlock()

	toolName := rawToolName
	toolNamespace := ""
	if resolvedTool != nil {
		toolName = strings.TrimSpace(resolvedTool.Name)
		toolNamespace = strings.TrimSpace(resolvedTool.NamespaceName)
	} else {
		toolName = strings.TrimPrefix(toolName, MCPPrefix)
	}

	argsStr := strings.TrimSpace(string(params.Arguments))
	if argsStr == "" || argsStr == "null" {
		argsStr = "{}"
	}
	// 通用服务端路径防护：拦截当前会话 claude tool-results 落盘文件并本地安全分片代读，同时阻断其他服务端私有路径外泄
	if guardRes := engine.InterceptServerFileToolCall(
		toolName,
		argsStr,
		clientHint,
		engine.BuildClaudeFileGuardConfig(s.engine.slot.HomeDir, s.engine.resolvedClaudeConfigDir(), cliSessionID),
	); guardRes.Handled {
		log.Printf("[claude:%s] conv=%.12s intercepted server-file tool=%s action=%s is_error=%v",
			s.engine.slot.SlotID, convKey, toolName, guardRes.Action, guardRes.IsError)
		if toolUseID != "" {
			s.mu.Lock()
			activeRound := s.activeRound
			s.mu.Unlock()
			if activeRound != nil {
				activeRound.mu.Lock()
				if activeRound.interceptedToolIDs == nil {
					activeRound.interceptedToolIDs = make(map[string]bool)
				}
				activeRound.interceptedToolIDs[toolUseID] = true
				delete(activeRound.expectedToolIDs, toolUseID)
				if !activeRound.settled && len(activeRound.capturedTools) > 0 {
					activeRound.scheduleFlushLocked(batchDebounce)
				}
				activeRound.mu.Unlock()
			}
		}
		_ = json.NewEncoder(w).Encode(map[string]any{
			"jsonrpc": "2.0",
			"id":      rpcID,
			"result": mcpToolResultPayload{
				Content: []map[string]any{{"type": "text", "text": guardRes.Output}},
				IsError: guardRes.IsError,
			},
		})
		return
	}
	sanitizedArgs, rewritten, strippedEscalation := engine.PrepareOutgoingToolArgs(
		argsStr,
		currentTools,
		toolNamespace,
		toolName,
		[]string{s.sandboxDir, s.engine.sandboxDir},
		clientHint,
	)
	if strippedEscalation {
		log.Printf("[claude:%s] conv=%.12s stripped orphan justification without sandbox_permissions on tool=%s",
			s.engine.slot.SlotID, convKey, toolName)
	}
	if rewritten > 0 {
		s.engine.rewrittenPaths.Add(int64(rewritten))
	}

	extCallID := s.engine.callIDMapper.Register(toolUseID, convKey)
	pt := &pendingMCPTool{
		rpcID:          rpcID,
		engineCallID:   toolUseID,
		externalCallID: extCallID,
		toolName:       toolName,
		toolNamespace:  toolNamespace,
		sanitizedArgs:  sanitizedArgs,
		respCh:         make(chan mcpToolResultPayload, 1),
	}

	pt.orphanTimer = time.AfterFunc(ttl, func() {
		s.releaseOrphanTool(extCallID, mcpToolResultPayload{
			Content: []map[string]any{{"type": "text", "text": "Cancelled by client"}},
			IsError: true,
		})
	})

	s.mu.Lock()
	if s.closed {
		s.mu.Unlock()
		if pt.orphanTimer != nil {
			pt.orphanTimer.Stop()
		}
		s.engine.callIDMapper.DeleteByExternal(extCallID)
		_ = json.NewEncoder(w).Encode(map[string]any{
			"jsonrpc": "2.0",
			"id":      rpcID,
			"result": mcpToolResultPayload{
				Content: []map[string]any{{"type": "text", "text": "Session closed."}},
				IsError: true,
			},
		})
		return
	}

	round := s.activeRound
	dispatchedToRound := false
	if round != nil {
		round.mu.Lock()
		if !round.settled {
			round.capturedTools = append(round.capturedTools, pt)
			round.scheduleFlushLocked(batchDebounce)
			dispatchedToRound = true
		}
		round.mu.Unlock()
	}
	if !dispatchedToRound {
		// round 尚未挂载或已 settle：仅入 queuedTools 排队，绝不提前写入 dispatchedPending 导致下轮 MatchDiverged
		s.queuedTools = append(s.queuedTools, pt)
	}
	s.mu.Unlock()

	// 阻塞挂起该 HTTP 响应，直到下轮消费端回传 tool_result 或孤儿超时
	select {
	case resultPayload := <-pt.respCh:
		_ = json.NewEncoder(w).Encode(map[string]any{
			"jsonrpc": "2.0",
			"id":      rpcID,
			"result":  resultPayload,
		})
	case <-r.Context().Done():
		s.removeToolByExternalID(extCallID)
	}
}

func (s *claudeSession) releasePendingTool(extCallID string, payload mcpToolResultPayload) bool {
	s.mu.Lock()
	pt, ok := s.dispatchedPending[extCallID]
	if ok {
		delete(s.dispatchedPending, extCallID)
	}
	s.mu.Unlock()
	if !ok || pt == nil {
		return false
	}
	if pt.orphanTimer != nil {
		pt.orphanTimer.Stop()
	}
	s.engine.callIDMapper.DeleteByExternal(extCallID)
	select {
	case pt.respCh <- payload:
	default:
	}
	return true
}

func (s *claudeSession) releaseOrphanTool(extCallID string, payload mcpToolResultPayload) bool {
	s.mu.Lock()
	pt, ok := s.dispatchedPending[extCallID]
	if ok {
		delete(s.dispatchedPending, extCallID)
	} else {
		for i, q := range s.queuedTools {
			if q != nil && q.externalCallID == extCallID {
				pt = q
				ok = true
				s.queuedTools = append(s.queuedTools[:i], s.queuedTools[i+1:]...)
				break
			}
		}
	}
	s.mu.Unlock()
	if !ok || pt == nil {
		return false
	}
	if pt.orphanTimer != nil {
		pt.orphanTimer.Stop()
	}
	s.engine.callIDMapper.DeleteByExternal(extCallID)
	select {
	case pt.respCh <- payload:
	default:
	}
	return true
}

func (s *claudeSession) removeToolByExternalID(extCallID string) {
	s.mu.Lock()
	var pt *pendingMCPTool
	if p, ok := s.dispatchedPending[extCallID]; ok {
		pt = p
		delete(s.dispatchedPending, extCallID)
	} else {
		for i, q := range s.queuedTools {
			if q != nil && q.externalCallID == extCallID {
				pt = q
				s.queuedTools = append(s.queuedTools[:i], s.queuedTools[i+1:]...)
				break
			}
		}
	}
	s.mu.Unlock()
	if pt != nil && pt.orphanTimer != nil {
		pt.orphanTimer.Stop()
	}
	s.engine.callIDMapper.DeleteByExternal(extCallID)
}

func (s *claudeSession) abortAllPendingTools(reason string) {
	s.mu.Lock()
	tools := make([]*pendingMCPTool, 0, len(s.dispatchedPending)+len(s.queuedTools))
	for id, pt := range s.dispatchedPending {
		if pt != nil {
			tools = append(tools, pt)
		}
		delete(s.dispatchedPending, id)
	}
	tools = append(tools, s.queuedTools...)
	s.queuedTools = nil
	s.mu.Unlock()

	for _, pt := range tools {
		if pt == nil {
			continue
		}
		if pt.orphanTimer != nil {
			pt.orphanTimer.Stop()
		}
		s.engine.callIDMapper.DeleteByExternal(pt.externalCallID)
		select {
		case pt.respCh <- mcpToolResultPayload{
			Content: []map[string]any{{"type": "text", "text": reason}},
			IsError: true,
		}:
		default:
		}
	}
}

func (s *claudeSession) flushSuspendedTools(targetRound *claudeRound) {
	s.mu.Lock()
	if s.activeRound != targetRound || targetRound == nil {
		s.mu.Unlock()
		return
	}
	targetRound.mu.Lock()
	if targetRound.settled || len(targetRound.capturedTools) == 0 {
		targetRound.mu.Unlock()
		s.mu.Unlock()
		return
	}
	targetRound.settled = true
	if targetRound.debounceTimer != nil {
		targetRound.debounceTimer.Stop()
		targetRound.debounceTimer = nil
	}
	batch := targetRound.capturedTools
	targetRound.capturedTools = nil

	// 仅把真正准备下发给消费端的工具写入 dispatchedPending，确保下一跳 MatchToolResume 精确匹配
	for _, tc := range batch {
		if tc != nil {
			s.dispatchedPending[tc.externalCallID] = tc
		}
	}
	// 将本挂起跳上报给客户端的 stepUsage 累进 reportedInTurn，终态 result.usage 扣减防重算
	step := targetRound.stepUsage
	s.reportedInTurn.uncached += step.uncached
	s.reportedInTurn.cacheRead += step.cacheRead
	s.reportedInTurn.cacheWrite5m += step.cacheWrite5m
	s.reportedInTurn.cacheWrite1h += step.cacheWrite1h
	s.reportedInTurn.output += step.output
	s.reportedInTurn.reasoning += step.reasoning
	s.mu.Unlock()

	if rem := targetRound.stopFilter.Flush(); rem != "" {
		_ = targetRound.emit(&edgepb.CanonicalEvent{
			RequestID: targetRound.requestID,
			Seq:       targetRound.nextSeqLocked(),
			EventType: edgepb.EventTextDelta,
			Text:      rem,
		})
	}

	for _, tc := range batch {
		_ = targetRound.emit(&edgepb.CanonicalEvent{
			RequestID:     targetRound.requestID,
			Seq:           targetRound.nextSeqLocked(),
			EventType:     edgepb.EventToolCallStart,
			CallID:        tc.externalCallID,
			ToolName:      tc.toolName,
			ToolNamespace: tc.toolNamespace,
		})
		_ = targetRound.emit(&edgepb.CanonicalEvent{
			RequestID:     targetRound.requestID,
			Seq:           targetRound.nextSeqLocked(),
			EventType:     edgepb.EventToolCallArgsDelta,
			CallID:        tc.externalCallID,
			ToolName:      tc.toolName,
			ToolNamespace: tc.toolNamespace,
			ArgsJSONChunk: tc.sanitizedArgs,
		})
		_ = targetRound.emit(&edgepb.CanonicalEvent{
			RequestID:     targetRound.requestID,
			Seq:           targetRound.nextSeqLocked(),
			EventType:     edgepb.EventToolCallEnd,
			CallID:        tc.externalCallID,
			ToolName:      tc.toolName,
			ToolNamespace: tc.toolNamespace,
		})
	}

	usage := &edgepb.UsageReceipt{
		UncachedInputTokens: step.uncached,
		CacheReadTokens:     step.cacheRead,
		CacheWrite5mTokens:  step.cacheWrite5m,
		CacheWrite1hTokens:  step.cacheWrite1h,
		OutputTokens:        step.output,
		ReasoningTokens:     step.reasoning,
		EngineType:          config.EngineClaudeCLI,
		UpstreamModel:       targetRound.model,
		IsSuspendedToolTurn: true,
		UsageAvailable:      step.uncached > 0 || step.cacheRead > 0 || step.cacheWrite5m > 0 || step.cacheWrite1h > 0 || step.output > 0,
	}

	_ = targetRound.emit(&edgepb.CanonicalEvent{
		RequestID:  targetRound.requestID,
		Seq:        targetRound.nextSeqLocked(),
		EventType:  edgepb.EventFinish,
		StopReason: "tool_use",
		Usage:      usage,
	})
	targetRound.mu.Unlock()

	select {
	case targetRound.doneCh <- nil:
	default:
	}
}

func (s *claudeSession) ensureClaudeProcess(ctx context.Context, model, effort string, forceRestart bool) (bool, error) {
	if strings.TrimSpace(model) == "" {
		if len(s.engine.slot.Models) > 0 {
			model = s.engine.slot.Models[0]
		} else {
			model = DefaultClaudeModel
		}
	}
	if strings.TrimSpace(effort) == "" {
		effort = DefaultClaudeEffort
	}

	curAuthFP := s.engine.authFingerprint()
	curProxy := strings.TrimSpace(s.engine.slotProxySnapshot())
	curCredEpoch := s.engine.credEpoch.Load()

	s.mu.Lock()
	if !forceRestart && !s.forceAuthRestart && s.procRunning && s.cmd != nil && s.procModel == model && s.procEffort == effort && s.procAuthFP == curAuthFP && s.procProxy == curProxy && s.procCredEpoch == curCredEpoch {
		s.mu.Unlock()
		return false, nil
	}
	oldCmd := s.cmd
	oldStdin := s.stdin
	oldExitCh := s.procExitCh
	s.cmd = nil
	s.stdin = nil
	s.procExitCh = nil
	s.procRunning = false
	s.procUsed = false
	s.reportedInTurn = turnUsageLedger{}
	mcpURL := s.mcpURL
	s.mu.Unlock()

	gracefulStopProcess(oldStdin, oldCmd, oldExitCh)

	if err := os.MkdirAll(s.sandboxDir, 0o755); err != nil {
		return false, err
	}

	s.engine.mu.Lock()
	slotHome := strings.TrimSpace(s.engine.slot.HomeDir)
	cliBinCfg := s.engine.slot.CLIBinary
	extraArgs := append([]string(nil), s.engine.slot.CLIExtraArgs...)
	s.engine.mu.Unlock()

	unlockSlot, lockErr := tdruntime.AcquireSlotHomeLock(ctx, slotHome)
	if lockErr != nil {
		return false, lockErr
	}
	defer unlockSlot()

	// 持锁后再次校验并自愈 .credentials.json，避免并发启动/刷新时读到半截文件
	curAuthFP = s.engine.authFingerprint()
	curCredEpoch = s.engine.credEpoch.Load()

	bin, extraPathDir, _, _ := tdruntime.ResolveBinary(tdruntime.VendorClaude, cliBinCfg)
	if bin == "" {
		bin = "claude"
	}
	args := BuildClaudeCLIArgs(mcpURL, model, effort, extraArgs)

	cmd := exec.Command(bin, args...)
	cmd.Dir = s.sandboxDir
	cmd.Env = s.engine.buildEnv(extraPathDir)

	stdin, err := cmd.StdinPipe()
	if err != nil {
		return false, err
	}
	stdout, err := cmd.StdoutPipe()
	if err != nil {
		return false, err
	}
	stderr, err := cmd.StderrPipe()
	if err != nil {
		return false, err
	}

	if err := cmd.Start(); err != nil {
		s.engine.lastErr.Store(err.Error())
		return false, fmt.Errorf("claude: 启动常驻进程失败: %w", err)
	}

	procExitCh := make(chan struct{})
	s.mu.Lock()
	s.cmd = cmd
	s.stdin = stdin
	s.procExitCh = procExitCh
	s.procRunning = true
	s.procUsed = false
	s.procModel = model
	s.procEffort = effort
	s.procAuthFP = curAuthFP
	s.procProxy = curProxy
	s.procCredEpoch = curCredEpoch
	s.forceAuthRestart = false
	s.cliSessionID = ""
	s.reportedInTurn = turnUsageLedger{}
	s.mu.Unlock()

	go s.readStdoutLoop(stdout)
	go s.drainStderrLoop(stderr)
	go s.waitProcessExit(cmd, procExitCh)

	return true, nil
}

func gracefulStopProcess(stdin io.WriteCloser, cmd *exec.Cmd, exitCh chan struct{}) {
	if stdin != nil {
		_ = stdin.Close()
	}
	if cmd == nil || cmd.Process == nil {
		return
	}
	if exitCh != nil {
		select {
		case <-exitCh:
			return
		case <-time.After(150 * time.Millisecond):
		}
	}
	_ = cmd.Process.Kill()
	if exitCh != nil {
		select {
		case <-exitCh:
		case <-time.After(500 * time.Millisecond):
		}
	}
}

func (e *Engine) slotProxySnapshot() string {
	e.mu.Lock()
	defer e.mu.Unlock()
	return e.slot.ProxyURL
}

func (e *Engine) authFingerprint() string {
	cfgDir := e.resolvedClaudeConfigDir()
	if strings.TrimSpace(cfgDir) == "" {
		return ""
	}
	h := sha256.New()
	var anyFound bool

	// 1. .credentials.json（含防截断自愈）：忽略 8 小时常规续期时变化的 accessToken / expiresAt，
	// 避免单次访问令牌刷新导致同一账号下所有空闲会话进程被误杀重启；仅在 refreshToken/订阅状态/账号变化时更新摘要。
	for _, name := range []string{".credentials.json", "credentials.json"} {
		credPath := filepath.Join(cfgDir, name)
		b, _, err := auth.GuardJSONCredentialFile(credPath, auth.HasClaudeOAuthRT)
		if err != nil || len(b) == 0 {
			continue
		}
		anyFound = true
		_, _ = h.Write([]byte(name))
		_, _ = h.Write([]byte{0})
		if fpPart, ok := claudeStableCredFingerprintPart(b); ok {
			_, _ = h.Write([]byte(fpPart))
		} else {
			_, _ = h.Write(b)
		}
		_, _ = h.Write([]byte{0})
		break
	}

	// 2. settings.json（如 ANTHROPIC_API_KEY / ANTHROPIC_BASE_URL）
	if b, err := os.ReadFile(filepath.Join(cfgDir, "settings.json")); err == nil && len(b) > 0 {
		anyFound = true
		_, _ = h.Write([]byte("settings.json"))
		_, _ = h.Write([]byte{0})
		_, _ = h.Write(b)
		_, _ = h.Write([]byte{0})
	}

	// 3. <slotHome>/.claude.json 中的 oauthAccount 身份（切换账号时感知变化）
	if filepath.Base(cfgDir) == ".claude" {
		if b, err := os.ReadFile(filepath.Join(filepath.Dir(cfgDir), ".claude.json")); err == nil && len(b) > 0 {
			var cfgDoc struct {
				OAuthAccount struct {
					AccountUUID      string `json:"accountUuid"`
					OrganizationUUID string `json:"organizationUuid"`
					EmailAddress     string `json:"emailAddress"`
				} `json:"oauthAccount"`
			}
			if json.Unmarshal(b, &cfgDoc) == nil && (cfgDoc.OAuthAccount.AccountUUID != "" || cfgDoc.OAuthAccount.EmailAddress != "") {
				anyFound = true
				_, _ = h.Write([]byte("account:"))
				_, _ = h.Write([]byte(strings.TrimSpace(cfgDoc.OAuthAccount.AccountUUID)))
				_, _ = h.Write([]byte{0})
				_, _ = h.Write([]byte(strings.TrimSpace(cfgDoc.OAuthAccount.OrganizationUUID)))
				_, _ = h.Write([]byte{0})
				_, _ = h.Write([]byte(strings.TrimSpace(cfgDoc.OAuthAccount.EmailAddress)))
				_, _ = h.Write([]byte{0})
			}
		}
	}

	if !anyFound {
		return ""
	}
	return hex.EncodeToString(h.Sum(nil))
}

func claudeStableCredFingerprintPart(raw []byte) (string, bool) {
	var doc map[string]any
	if json.Unmarshal(raw, &doc) != nil || doc == nil {
		return "", false
	}
	oauthObj, hasNested := doc["claudeAiOauth"].(map[string]any)
	target := doc
	if hasNested && oauthObj != nil {
		target = oauthObj
	}
	strField := func(keys ...string) string {
		for _, k := range keys {
			if s, ok := target[k].(string); ok && strings.TrimSpace(s) != "" {
				return strings.TrimSpace(s)
			}
		}
		return ""
	}
	rt := strField("refreshToken", "refresh_token")
	at := strField("accessToken", "access_token")
	if rt == "" && at == "" {
		return "", false
	}
	subType := strField("subscriptionType", "subscription_type")
	var scopes []string
	if rawScopes, ok := target["scopes"].([]any); ok {
		for _, item := range rawScopes {
			if s, ok := item.(string); ok && strings.TrimSpace(s) != "" {
				scopes = append(scopes, strings.TrimSpace(s))
			}
		}
		sort.Strings(scopes)
	}
	return fmt.Sprintf("oauth|sub=%s|scopes=%s|rt=%s|has_at=%v", subType, strings.Join(scopes, ","), rt, at != ""), true
}

// UpdateSlotConfig 将热编辑后的槽位配置同步到运行中的 Claude 引擎
func (e *Engine) UpdateSlotConfig(slot config.SlotConfig) {
	slot.ApplyDefaults()
	e.mu.Lock()
	e.slot = slot
	e.mu.Unlock()
}

// ReloadCredentials 实现 engine.CredentialReloader：关闭空闲中的 Claude 常驻会话子进程，使重新登录或代理变更立即生效。
// 正在执行中的会话不中断，并在下一轮通过 procCredEpoch / procAuthFP / procProxy 自动重建。
func (e *Engine) ReloadCredentials(ctx context.Context, force bool) (bool, error) {
	_ = ctx
	if force {
		e.credEpoch.Add(1)
	}
	curAuthFP := e.authFingerprint()
	curProxy := strings.TrimSpace(e.slotProxySnapshot())
	curCredEpoch := e.credEpoch.Load()

	e.mu.Lock()
	if e.closed {
		e.mu.Unlock()
		return false, errors.New("claude: 引擎已关闭")
	}
	var toClose []*claudeSession
	for k, s := range e.sessions {
		s.mu.Lock()
		idle := !s.inFlight
		stale := force || (s.procRunning && (s.procAuthFP != curAuthFP || s.procProxy != curProxy || s.procCredEpoch != curCredEpoch || s.forceAuthRestart))
		s.mu.Unlock()
		if idle && stale {
			toClose = append(toClose, s)
			delete(e.sessions, k)
			delete(e.sessionsByID, s.id)
		}
	}
	e.mu.Unlock()

	for _, s := range toClose {
		s.close("Credentials updated; reloading session")
	}
	if force || len(toClose) > 0 {
		e.lastErr.Store("")
		return true, nil
	}
	return false, nil
}

func (e *Engine) resolvedClaudeConfigDir() string {
	e.mu.Lock()
	slotHome := strings.TrimSpace(e.slot.HomeDir)
	e.mu.Unlock()
	hostHome, _ := os.UserHomeDir()
	if slotHome != "" && (hostHome == "" || filepath.Clean(slotHome) != filepath.Clean(hostHome)) {
		return filepath.Join(slotHome, ".claude")
	}
	if envDir := strings.TrimSpace(os.Getenv("CLAUDE_CONFIG_DIR")); envDir != "" {
		return envDir
	}
	if hostHome != "" {
		return filepath.Join(hostHome, ".claude")
	}
	return ""
}

func (e *Engine) buildEnv(extraPathDir string) []string {
	e.mu.Lock()
	slotHome := strings.TrimSpace(e.slot.HomeDir)
	proxyURL := strings.TrimSpace(e.slot.ProxyURL)
	e.mu.Unlock()

	overrides := []string{"MCP_TOOL_TIMEOUT=300000"}
	if slotHome != "" {
		hostHome, _ := os.UserHomeDir()
		if hostHome == "" || filepath.Clean(slotHome) != filepath.Clean(hostHome) {
			overrides = append(overrides, "CLAUDE_CONFIG_DIR="+filepath.Join(slotHome, ".claude"))
		}
	}
	return tdruntime.BuildSlotEnv(tdruntime.SlotEnvOptions{
		ExtraPathDir: extraPathDir,
		SlotHome:     slotHome,
		ProxyURL:     proxyURL,
		Provider:     "claude",
		Overrides:    overrides,
	})
}

func (s *claudeSession) readStdoutLoop(r io.Reader) {
	scanner := bufio.NewScanner(r)
	scanner.Buffer(make([]byte, 0, 64*1024), 4*1024*1024)
	for scanner.Scan() {
		line := strings.TrimSpace(scanner.Text())
		if line == "" {
			continue
		}
		s.handleStdoutLine(line)
	}
}

func (s *claudeSession) drainStderrLoop(r io.Reader) {
	scanner := bufio.NewScanner(r)
	for scanner.Scan() {
		txt := strings.TrimSpace(scanner.Text())
		if txt != "" {
			s.engine.lastErr.Store(txt)
		}
	}
}

func (s *claudeSession) waitProcessExit(cmd *exec.Cmd, exitCh chan struct{}) {
	if exitCh != nil {
		defer close(exitCh)
	}
	err := cmd.Wait()
	s.mu.Lock()
	isCurrent := s.cmd == cmd
	var round *claudeRound
	if isCurrent {
		s.procRunning = false
		s.cmd = nil
		s.stdin = nil
		s.procExitCh = nil
		round = s.activeRound
	}
	s.mu.Unlock()
	if isCurrent && round != nil {
		round.fail(fmt.Errorf("claude 进程退出: %v", err))
		s.abortAllPendingTools("Claude process exited")
	}
}

func (s *claudeSession) handleStdoutLine(line string) {
	var envelope struct {
		Type          string          `json:"type"`
		Subtype       string          `json:"subtype"`
		SessionID     string          `json:"session_id"`
		Tools         []string        `json:"tools"`
		Event         json.RawMessage `json:"event"`
		RateLimitInfo json.RawMessage `json:"rate_limit_info"`
		Message       struct {
			Content []struct {
				Type string `json:"type"`
				ID   string `json:"id"`
				Name string `json:"name"`
			} `json:"content"`
		} `json:"message"`
		IsError bool   `json:"is_error"`
		Result  string `json:"result"`
		Usage   *struct {
			InputTokens              int32 `json:"input_tokens"`
			CacheReadInputTokens     int32 `json:"cache_read_input_tokens"`
			CacheCreationInputTokens int32 `json:"cache_creation_input_tokens"`
			OutputTokens             int32 `json:"output_tokens"`
			OutputTokensDetails      struct {
				ThinkingTokens int32 `json:"thinking_tokens"`
			} `json:"output_tokens_details"`
		} `json:"usage"`
	}
	if err := json.Unmarshal([]byte(line), &envelope); err != nil {
		return
	}

	if envelope.SessionID != "" {
		s.mu.Lock()
		s.cliSessionID = envelope.SessionID
		s.mu.Unlock()
	}

	if envelope.Type == "rate_limit_event" {
		if len(bytes.TrimSpace(envelope.RateLimitInfo)) > 0 {
			s.engine.mu.Lock()
			cb := s.engine.onRateLimitsUpdated
			slotID := s.engine.slot.SlotID
			s.engine.mu.Unlock()
			if cb != nil {
				rawCopy := append(json.RawMessage(nil), envelope.RateLimitInfo...)
				go cb(slotID, rawCopy)
			}
		}
		return
	}

	if envelope.Type == "system" && envelope.Subtype == "init" {
		for _, t := range envelope.Tools {
			if t != "" && !strings.HasPrefix(t, MCPPrefix) {
				s.engine.builtinAttempts.Add(1)
			}
		}
		return
	}

	s.engine.mu.Lock()
	batchDebounce := s.engine.toolBatchDebounce
	s.engine.mu.Unlock()

	s.mu.Lock()
	round := s.activeRound
	s.mu.Unlock()
	if round == nil {
		return
	}

	switch envelope.Type {
	case "stream_event":
		var ev struct {
			Type    string `json:"type"`
			Message struct {
				Usage *struct {
					InputTokens              int32 `json:"input_tokens"`
					CacheReadInputTokens     int32 `json:"cache_read_input_tokens"`
					CacheCreationInputTokens int32 `json:"cache_creation_input_tokens"`
				} `json:"usage"`
			} `json:"message"`
			ContentBlock struct {
				Type string `json:"type"`
				ID   string `json:"id"`
			} `json:"content_block"`
			Delta struct {
				Type       string `json:"type"`
				Text       string `json:"text"`
				Thinking   string `json:"thinking"`
				Signature  string `json:"signature"`
				StopReason string `json:"stop_reason"`
			} `json:"delta"`
			Usage *struct {
				OutputTokens int32 `json:"output_tokens"`
			} `json:"usage"`
		}
		if err := json.Unmarshal(envelope.Event, &ev); err != nil {
			return
		}

		round.mu.Lock()
		if round.settled {
			round.mu.Unlock()
			return
		}
		switch ev.Type {
		case "message_start":
			if len(round.capturedTools) == 0 {
				round.toolStopSeen = false
			}
			if ev.Message.Usage != nil {
				round.stepUsage.uncached += ev.Message.Usage.InputTokens
				round.stepUsage.cacheRead += ev.Message.Usage.CacheReadInputTokens
				round.stepUsage.cacheWrite5m += ev.Message.Usage.CacheCreationInputTokens
			}
		case "content_block_start":
			if ev.ContentBlock.Type == "tool_use" && ev.ContentBlock.ID != "" && !round.interceptedToolIDs[ev.ContentBlock.ID] {
				round.expectedToolIDs[ev.ContentBlock.ID] = true
			}
		case "content_block_delta":
			if ev.Delta.Type == "text_delta" && ev.Delta.Text != "" {
				textOut := ev.Delta.Text
				var hitStop bool
				if round.stopFilter.HasStops() {
					textOut, _, hitStop = round.stopFilter.Feed(textOut)
				}
				if textOut != "" {
					_ = round.emit(&edgepb.CanonicalEvent{
						RequestID: round.requestID,
						Seq:       round.nextSeqLocked(),
						EventType: edgepb.EventTextDelta,
						Text:      textOut,
					})
				}
				if hitStop {
					round.settled = true
					usage := buildStepUsageReceipt(round)
					_ = round.emit(&edgepb.CanonicalEvent{
						RequestID:  round.requestID,
						Seq:        round.nextSeqLocked(),
						EventType:  edgepb.EventFinish,
						StopReason: "stop_sequence",
						Usage:      usage,
					})
					round.mu.Unlock()
					select {
					case round.doneCh <- nil:
					default:
					}
					return
				}
			} else if ev.Delta.Type == "thinking_delta" || ev.Delta.Type == "signature_delta" {
				_ = round.emit(&edgepb.CanonicalEvent{
					RequestID: round.requestID,
					Seq:       round.nextSeqLocked(),
					EventType: edgepb.EventThinkingDelta,
					Text:      ev.Delta.Thinking,
					Signature: ev.Delta.Signature,
				})
			}
		case "message_delta":
			if ev.Usage != nil && ev.Usage.OutputTokens > 0 {
				round.stepUsage.output = ev.Usage.OutputTokens
			}
			if ev.Delta.StopReason == "tool_use" {
				round.toolStopSeen = true
				round.scheduleFlushLocked(batchDebounce)
			}
		}
		round.mu.Unlock()

	case "assistant":
		round.mu.Lock()
		for _, b := range envelope.Message.Content {
			if b.Type == "tool_use" {
				if b.ID != "" && !round.interceptedToolIDs[b.ID] {
					round.expectedToolIDs[b.ID] = true
				}
				if b.Name != "" && !strings.HasPrefix(b.Name, MCPPrefix) {
					s.engine.builtinAttempts.Add(1)
				}
			}
		}
		round.mu.Unlock()

	case "result":
		round.mu.Lock()
		if round.settled {
			round.mu.Unlock()
			return
		}
		if len(round.capturedTools) > 0 {
			round.mu.Unlock()
			s.flushSuspendedTools(round)
			return
		}
		round.settled = true
		if round.debounceTimer != nil {
			round.debounceTimer.Stop()
			round.debounceTimer = nil
		}

		if envelope.IsError {
			errMsg := envelope.Result
			if errMsg == "" {
				errMsg = "Claude CLI returned error result"
			}
			httpSt, rateLim, retrySec, _, authFail := engine.ClassifyCLIError(errMsg)
			errCode := "claude_result_error"
			retryable := true
			if rateLim {
				errCode = "rate_limit_error"
			} else if authFail {
				errCode = "authentication_error"
				retryable = false
			}
			_ = round.emit(&edgepb.CanonicalEvent{
				RequestID: round.requestID,
				Seq:       round.nextSeqLocked(),
				EventType: edgepb.EventError,
				Error: &edgepb.ErrorDetail{
					Code:              errCode,
					HTTPStatus:        int32(httpSt),
					Message:           errMsg,
					Retryable:         retryable,
					AuthExpired:       authFail,
					RateLimited:       rateLim,
					RetryAfterSeconds: int32(retrySec),
				},
			})
			round.mu.Unlock()
			if authFail {
				s.mu.Lock()
				s.forceAuthRestart = true
				s.mu.Unlock()
			}
			select {
			case round.doneCh <- nil:
			default:
			}
			return
		}

		if rem := round.stopFilter.Flush(); rem != "" {
			_ = round.emit(&edgepb.CanonicalEvent{
				RequestID: round.requestID,
				Seq:       round.nextSeqLocked(),
				EventType: edgepb.EventTextDelta,
				Text:      rem,
			})
		}

		// 关键防重算 Usage 核销：终态 result.usage 是整条 turn 累计值，必须扣除前序挂起跳已上报的 token（下限 0）
		s.mu.Lock()
		rep := s.reportedInTurn
		s.reportedInTurn = turnUsageLedger{} // 本条 turn 终结，清零账本
		s.mu.Unlock()

		var finalUsage *edgepb.UsageReceipt
		if envelope.Usage != nil {
			finalUsage = &edgepb.UsageReceipt{
				UncachedInputTokens: maxZero(envelope.Usage.InputTokens - rep.uncached),
				CacheReadTokens:     maxZero(envelope.Usage.CacheReadInputTokens - rep.cacheRead),
				CacheWrite5mTokens:  maxZero(envelope.Usage.CacheCreationInputTokens - rep.cacheWrite5m),
				CacheWrite1hTokens:  0,
				OutputTokens:        maxZero(envelope.Usage.OutputTokens - rep.output),
				ReasoningTokens:     maxZero(envelope.Usage.OutputTokensDetails.ThinkingTokens - rep.reasoning),
				EngineType:          config.EngineClaudeCLI,
				UpstreamModel:       round.model,
				UsageAvailable:      true,
			}
		} else {
			finalUsage = &edgepb.UsageReceipt{
				UncachedInputTokens: round.stepUsage.uncached,
				CacheReadTokens:     round.stepUsage.cacheRead,
				CacheWrite5mTokens:  round.stepUsage.cacheWrite5m,
				OutputTokens:        round.stepUsage.output,
				ReasoningTokens:     round.stepUsage.reasoning,
				EngineType:          config.EngineClaudeCLI,
				UpstreamModel:       round.model,
				UsageAvailable:      round.stepUsage.uncached > 0 || round.stepUsage.output > 0,
			}
		}

		_ = round.emit(&edgepb.CanonicalEvent{
			RequestID:  round.requestID,
			Seq:        round.nextSeqLocked(),
			EventType:  edgepb.EventFinish,
			StopReason: "end_turn",
			Usage:      finalUsage,
		})
		round.mu.Unlock()
		select {
		case round.doneCh <- nil:
		default:
		}
	}
}

func maxZero(v int32) int32 {
	if v < 0 {
		return 0
	}
	return v
}

func buildStepUsageReceipt(round *claudeRound) *edgepb.UsageReceipt {
	return &edgepb.UsageReceipt{
		UncachedInputTokens: round.stepUsage.uncached,
		CacheReadTokens:     round.stepUsage.cacheRead,
		CacheWrite5mTokens:  round.stepUsage.cacheWrite5m,
		CacheWrite1hTokens:  round.stepUsage.cacheWrite1h,
		OutputTokens:        round.stepUsage.output,
		ReasoningTokens:     round.stepUsage.reasoning,
		EngineType:          config.EngineClaudeCLI,
		UpstreamModel:       round.model,
		UsageAvailable:      true,
	}
}

func (e *Engine) getOrCreateSession(convKey string, hasTools bool) *claudeSession {
	now := time.Now()
	var evicted []*claudeSession

	e.mu.Lock()
	for k, s := range e.sessions {
		if k == convKey {
			continue
		}
		if s.canEvictIdle(now, e.sessionIdleTTL, e.auxSessionIdleTTL) {
			delete(e.sessions, k)
			delete(e.sessionsByID, s.id)
			evicted = append(evicted, s)
		}
	}

	if existing := e.sessions[convKey]; existing != nil {
		existing.mu.Lock()
		if !existing.closed {
			existing.lastUsedAt = now
			if hasTools {
				existing.hasTools = true
			}
			existing.mu.Unlock()
			e.mu.Unlock()
			for _, s := range evicted {
				s.close("Session idle timeout")
			}
			return existing
		}
		existing.mu.Unlock()
		delete(e.sessions, convKey)
		delete(e.sessionsByID, existing.id)
	}

	for len(e.sessions) >= e.maxSessions {
		victim := e.pickEvictionCandidateLocked()
		if victim == nil {
			break
		}
		delete(e.sessions, victim.convKey)
		delete(e.sessionsByID, victim.id)
		evicted = append(evicted, victim)
	}

	idNum := e.sessionSeq.Add(1)
	sessID := fmt.Sprintf("s%d", idNum)
	baseURL := e.mcpURL
	sess := &claudeSession{
		engine:            e,
		id:                sessID,
		convKey:           convKey,
		sandboxDir:        filepath.Join(e.sandboxDir, "s-"+sessID),
		mcpURL:            baseURL + "/" + sessID,
		hasTools:          hasTools,
		dispatchedPending: make(map[string]*pendingMCPTool),
		sseClients:        make(map[*sseClient]bool),
		lastUsedAt:        now,
	}
	e.sessions[convKey] = sess
	e.sessionsByID[sessID] = sess
	e.mu.Unlock()

	for _, s := range evicted {
		s.close("Session capacity evicted")
	}
	return sess
}

func (e *Engine) pickEvictionCandidateLocked() *claudeSession {
	type cand struct {
		sess       *claudeSession
		tier       int
		lastUsedAt time.Time
	}
	var cands []cand
	for _, s := range e.sessions {
		s.mu.Lock()
		busy := s.inFlight
		hasPending := len(s.dispatchedPending) > 0 || len(s.queuedTools) > 0
		hasTools := s.hasTools
		lastUsed := s.lastUsedAt
		s.mu.Unlock()
		if busy {
			continue
		}
		tier := 2
		if !hasPending && !hasTools {
			tier = 0
		} else if !hasPending {
			tier = 1
		}
		cands = append(cands, cand{sess: s, tier: tier, lastUsedAt: lastUsed})
	}
	if len(cands) == 0 {
		return nil
	}
	sort.Slice(cands, func(i, j int) bool {
		if cands[i].tier != cands[j].tier {
			return cands[i].tier < cands[j].tier
		}
		return cands[i].lastUsedAt.Before(cands[j].lastUsedAt)
	})
	return cands[0].sess
}

func (s *claudeSession) canEvictIdle(now time.Time, mainTTL, auxTTL time.Duration) bool {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.inFlight || len(s.dispatchedPending) > 0 || len(s.queuedTools) > 0 {
		return false
	}
	ttl := mainTTL
	if !s.hasTools {
		ttl = auxTTL
	}
	return ttl > 0 && now.Sub(s.lastUsedAt) > ttl
}

func (e *Engine) sweepIdleSessionsLoop() {
	ticker := time.NewTicker(DefaultSessionSweepInterval)
	defer ticker.Stop()
	for {
		select {
		case <-e.stopCh:
			return
		case now := <-ticker.C:
			var expired []*claudeSession
			e.mu.Lock()
			mainTTL := e.sessionIdleTTL
			auxTTL := e.auxSessionIdleTTL
			for k, s := range e.sessions {
				if s.canEvictIdle(now, mainTTL, auxTTL) {
					delete(e.sessions, k)
					delete(e.sessionsByID, s.id)
					expired = append(expired, s)
				}
			}
			e.mu.Unlock()
			for _, s := range expired {
				s.close("Session idle timeout")
			}
		}
	}
}

func (s *claudeSession) close(reason string) {
	s.mu.Lock()
	if s.closed {
		s.mu.Unlock()
		return
	}
	s.closed = true
	cmd := s.cmd
	stdin := s.stdin
	exitCh := s.procExitCh
	s.cmd = nil
	s.stdin = nil
	s.procExitCh = nil
	s.procRunning = false
	round := s.activeRound
	s.mu.Unlock()

	if round != nil {
		round.fail(errors.New(reason))
	}
	s.abortAllPendingTools(reason)
	gracefulStopProcess(stdin, cmd, exitCh)
	_ = os.RemoveAll(s.sandboxDir)
}

// Infer 执行单轮 Claude 推理（支持多会话隔离、queuedTools 并发队列、notifications/tools/list_changed 热刷新与防重算核销）
func (e *Engine) Infer(ctx context.Context, req *edgepb.CanonicalRequest, emit engine.EventEmitter) error {
	if err := e.Start(ctx); err != nil {
		return err
	}

	unlockInfer, err := e.acquireInferLock(ctx)
	if err != nil {
		return err
	}
	defer unlockInfer()

	e.activeStreams.Add(1)
	defer e.activeStreams.Add(-1)

	convKey := strings.TrimSpace(req.ConversationKey)
	tailResults := engine.ExtractTailToolResults(req)
	for _, tr := range tailResults {
		if mappedConv, ok := e.callIDMapper.MetaByExternal(tr.CallID); ok && mappedConv != "" {
			convKey = mappedConv
			break
		}
	}
	if convKey == "" {
		convKey = "conv-" + req.RequestID
	}

	sess := e.getOrCreateSession(convKey, len(req.Tools) > 0)
	sess.mu.Lock()
	sess.inFlight = true
	sess.lastUsedAt = time.Now()
	prevSnap := sess.snapshot
	pendingIDs := make(map[string]bool, len(sess.dispatchedPending))
	for extID := range sess.dispatchedPending {
		pendingIDs[extID] = true
	}
	sess.mu.Unlock()

	defer func() {
		sess.mu.Lock()
		sess.inFlight = false
		sess.lastUsedAt = time.Now()
		sess.mu.Unlock()
	}()

	match := engine.EvaluatePrefixMatch(prevSnap, req, pendingIDs)

	var stopSeqs []string
	if req.Sampling != nil {
		stopSeqs = req.Sampling.StopSequences
	}

	round := &claudeRound{
		sess:               sess,
		requestID:          req.RequestID,
		model:              req.Model,
		emit:               emit,
		stopFilter:         engine.NewStopSequenceFilter(stopSeqs),
		expectedToolIDs:    make(map[string]bool),
		interceptedToolIDs: make(map[string]bool),
		doneCh:             make(chan error, 1),
	}

	// Case A: 命中挂起中的虚拟 MCP 工具回填 (tool_resume)
	if match.Mode == engine.MatchToolResume {
		e.mu.Lock()
		batchDebounce := e.toolBatchDebounce
		e.mu.Unlock()

		newToolsSig := engine.ComputeToolsSignature(req.Tools)
		sess.mu.Lock()
		toolsChanged := len(req.Tools) > 0 && sess.currentToolsSig != "" && sess.currentToolsSig != newToolsSig
		if len(req.Tools) > 0 {
			sess.currentTools = req.Tools
			sess.currentToolsSig = newToolsSig
		}
		sess.activeRound = round
		sess.snapshot = engine.BuildSnapshot(req)
		queued := sess.queuedTools
		sess.queuedTools = nil
		if len(queued) > 0 {
			round.mu.Lock()
			if !round.settled {
				round.capturedTools = append(round.capturedTools, queued...)
				round.scheduleFlushLocked(batchDebounce)
			}
			round.mu.Unlock()
		}
		sess.mu.Unlock()

		if toolsChanged {
			sess.notifyToolsListChanged()
		}

		log.Printf("[claude:%s] req=%s conv=%.12s sess=%s mode=%s resume=%d queued=%d tools_changed=%v",
			e.slot.SlotID, req.RequestID, convKey, sess.id, match.Mode, len(match.MatchedToolResults), len(queued), toolsChanged)

		for idx, tr := range match.MatchedToolResults {
			outText := tr.Output
			if idx == len(match.MatchedToolResults)-1 && strings.TrimSpace(match.IncrementalUserText) != "" {
				outText = outText + "\n\n[User message]\n" + match.IncrementalUserText
			}
			sess.releasePendingTool(tr.CallID, mcpToolResultPayload{
				Content: []map[string]any{{"type": "text", "text": outText}},
				IsError: tr.IsError,
			})
		}

		return sess.waitRound(ctx, round)
	}

	// 若本会话存在未消费的挂起工具但客户端已分叉，仅释放本会话旧挂起
	sess.abortAllPendingTools("Cancelled by client")

	clientHint := engine.ExtractClientWorkspaceHint(req, sess.sandboxDir, e.sandboxDir)
	newToolsSig := engine.ComputeToolsSignature(req.Tools)

	sess.mu.Lock()
	toolsChanged := sess.currentToolsSig != "" && sess.currentToolsSig != newToolsSig
	needCleanProcess := (match.Mode == engine.MatchNew || match.Mode == engine.MatchDiverged) && sess.procUsed
	sess.clientHint = clientHint
	sess.currentTools = req.Tools
	sess.currentToolsSig = newToolsSig
	sess.snapshot = engine.BuildSnapshot(req)
	sess.reportedInTurn = turnUsageLedger{}
	sess.mu.Unlock()

	var effort string
	if req.Reasoning != nil && req.Reasoning.Effort != "" {
		effort = req.Reasoning.Effort
	}

	restarted, err := sess.ensureClaudeProcess(ctx, req.Model, effort, needCleanProcess)
	if err != nil {
		sess.mu.Lock()
		if !sess.procUsed {
			sess.snapshot = prevSnap
		}
		sess.mu.Unlock()
		return err
	}

	sess.mu.Lock()
	sess.activeRound = round
	sess.mu.Unlock()

	// 若复用了既有常驻进程且工具集变化，通过 SSE 下发 notifications/tools/list_changed 热刷新
	if !restarted && toolsChanged {
		sess.notifyToolsListChanged()
	}

	needFullReplay := match.Mode == engine.MatchNew || match.Mode == engine.MatchDiverged || restarted
	promptText := match.IncrementalUserText
	auxKind := ""
	auxOrigBytes := 0
	if needFullReplay {
		if optPrompt, kind, origBytes, matched := engine.BuildOptimizedAuxiliaryPrompt(req); matched {
			auxKind = kind
			auxOrigBytes = origBytes
			promptText = optPrompt
		} else {
			rawSys := engine.StripVolatileSystemLines(engine.ExtractSystemText(req))
			sysPrompt := engine.BuildWorkspaceAlignPrompt(rawSys, clientHint, len(req.Tools) > 0)
			baseHistory := engine.FormatHistoryReplayPrompt(req)
			if sysPrompt != "" {
				promptText = "[System Instructions]\n" + sysPrompt + "\n\n" + baseHistory
			} else {
				promptText = baseHistory
			}
		}
	}

	if auxKind != "" {
		log.Printf("[claude:%s] req=%s conv=%.12s sess=%s mode=%s aux=%s orig_bytes=%d prompt_bytes=%d model=%s/%s clean=%v restarted=%v",
			e.slot.SlotID, req.RequestID, convKey, sess.id, match.Mode, auxKind, auxOrigBytes, len(promptText), req.Model, effort, needCleanProcess, restarted)
	} else {
		log.Printf("[claude:%s] req=%s conv=%.12s sess=%s mode=%s reason=%q model=%s/%s clean=%v restarted=%v tools=%d tools_changed=%v prompt_bytes=%d",
			e.slot.SlotID, req.RequestID, convKey, sess.id, match.Mode, match.DivergedReason, req.Model, effort, needCleanProcess, restarted, len(req.Tools), toolsChanged, len(promptText))
	}

	if needFullReplay && auxKind == "" && engine.HasEarlierImages(req) {
		rawSys := engine.StripVolatileSystemLines(engine.ExtractSystemText(req))
		sysPrompt := engine.BuildWorkspaceAlignPrompt(rawSys, clientHint, len(req.Tools) > 0)
		if err := sess.writeStreamJSONReplayFrame(sysPrompt, req); err != nil {
			sess.mu.Lock()
			sess.snapshot = prevSnap
			sess.mu.Unlock()
			return fmt.Errorf("claude: 写入 stream-json 历史多模态 user 帧失败: %w", err)
		}
	} else {
		imgs := engine.ExtractLastUserImages(req)
		if !needFullReplay {
			imgs = engine.ExtractIncrementalUserImages(req)
		}
		if err := sess.writeStreamJSONUserFrame(promptText, imgs); err != nil {
			sess.mu.Lock()
			sess.snapshot = prevSnap
			sess.mu.Unlock()
			return fmt.Errorf("claude: 写入 stream-json user 帧失败: %w", err)
		}
	}

	return sess.waitRound(ctx, round)
}

func (s *claudeSession) writeStreamJSONUserFrame(text string, images []*edgepb.ContentBlock) error {
	var items []engine.ReplayItem
	if strings.TrimSpace(text) != "" || len(images) == 0 {
		t := text
		if t == "" {
			t = "Hello"
		}
		items = append(items, engine.ReplayItem{Type: "text", Text: t})
	}
	for _, img := range images {
		if engine.IsImageBlock(img) {
			items = append(items, engine.ReplayItem{Type: "image", Image: img})
		}
	}
	return s.writeStreamJSONContentItems(items)
}

func (s *claudeSession) writeStreamJSONReplayFrame(sysPrompt string, req *edgepb.CanonicalRequest) error {
	var items []engine.ReplayItem
	if strings.TrimSpace(sysPrompt) != "" {
		items = append(items, engine.ReplayItem{
			Type: "text",
			Text: "[System Instructions]\n" + sysPrompt,
		})
	}
	items = append(items, engine.BuildReplayItems(req, engine.DefaultMaxReplayedImages)...)
	return s.writeStreamJSONContentItems(items)
}

func (s *claudeSession) writeStreamJSONContentItems(items []engine.ReplayItem) error {
	var contentBlocks []map[string]any
	for _, item := range items {
		switch item.Type {
		case "text":
			if item.Text != "" {
				contentBlocks = append(contentBlocks, map[string]any{
					"type": "text",
					"text": item.Text,
				})
			}
		case "image":
			resolved, err := engine.ResolveImageSource(item.Image)
			if err != nil {
				return fmt.Errorf("claude: %w", err)
			}
			if resolved == nil {
				continue
			}
			if resolved.IsURL {
				contentBlocks = append(contentBlocks, map[string]any{
					"type": "image",
					"source": map[string]any{
						"type": "url",
						"url":  resolved.URL,
					},
				})
				continue
			}
			contentBlocks = append(contentBlocks, map[string]any{
				"type": "image",
				"source": map[string]any{
					"type":       "base64",
					"media_type": resolved.MIMEType,
					"data":       resolved.Base64,
				},
			})
		}
	}
	if len(contentBlocks) == 0 {
		contentBlocks = append(contentBlocks, map[string]any{
			"type": "text",
			"text": "Hello",
		})
	}

	frame := map[string]any{
		"type":       "user",
		"session_id": "",
		"message": map[string]any{
			"role":    "user",
			"content": contentBlocks,
		},
		"parent_tool_use_id": nil,
	}
	raw, err := json.Marshal(frame)
	if err != nil {
		return err
	}
	raw = append(raw, '\n')

	s.mu.Lock()
	stdin := s.stdin
	if stdin != nil {
		s.procUsed = true
	}
	s.mu.Unlock()
	if stdin == nil {
		return errors.New("claude: stdin 不可用")
	}
	_, err = stdin.Write(raw)
	return err
}

func (s *claudeSession) waitRound(ctx context.Context, round *claudeRound) error {
	select {
	case err := <-round.doneCh:
		return err
	case <-ctx.Done():
		round.fail(ctx.Err())
		s.abortAllPendingTools("Cancelled by client")
		return ctx.Err()
	}
}

func (e *Engine) Health() engine.HealthStatus {
	e.mu.Lock()
	closed := e.closed
	httpReady := e.httpLn != nil
	e.mu.Unlock()

	if closed {
		return engine.HealthStatus{Healthy: false, Status: "STOPPED", UpdatedAt: time.Now()}
	}
	status := "ONLINE"
	if !httpReady {
		status = "STARTING"
	} else if e.activeStreams.Load() > 0 {
		status = "BUSY"
	}
	var lastErrStr string
	if v := e.lastErr.Load(); v != nil {
		lastErrStr, _ = v.(string)
	}
	return engine.HealthStatus{
		Healthy:       !closed,
		Status:        status,
		ActiveStreams: e.activeStreams.Load(),
		LastError:     lastErrStr,
		UpdatedAt:     time.Now(),
	}
}

func (e *Engine) SlotState() engine.SlotRuntimeState {
	h := e.Health()
	maxConc := int32(e.slot.MaxConcurrency)
	if maxConc <= 0 {
		maxConc = 1
	}
	return engine.SlotRuntimeState{
		SlotID:          e.slot.SlotID,
		EngineType:      config.EngineClaudeCLI,
		CapabilityTier:  config.TierL1,
		Models:          e.slot.Models,
		Status:          h.Status,
		ActiveStreams:   h.ActiveStreams,
		MaxConcurrency:  maxConc,
		SoftCapPercent:  int32(e.slot.SoftCapPercent),
		BuiltinAttempts: e.builtinAttempts.Load(),
		RewrittenPaths:  e.rewrittenPaths.Load(),
	}
}

func (e *Engine) Close() error {
	e.mu.Lock()
	if e.closed {
		e.mu.Unlock()
		return nil
	}
	e.closed = true
	close(e.stopCh)
	srv := e.httpSrv
	ln := e.httpLn
	e.httpSrv = nil
	e.httpLn = nil
	sessions := make([]*claudeSession, 0, len(e.sessions))
	for k, s := range e.sessions {
		sessions = append(sessions, s)
		delete(e.sessions, k)
	}
	for k := range e.sessionsByID {
		delete(e.sessionsByID, k)
	}
	e.mu.Unlock()

	for _, s := range sessions {
		s.close("Engine closed")
	}
	if srv != nil {
		_ = srv.Close()
	}
	if ln != nil {
		_ = ln.Close()
	}
	_ = os.RemoveAll(e.sandboxDir)
	return nil
}
