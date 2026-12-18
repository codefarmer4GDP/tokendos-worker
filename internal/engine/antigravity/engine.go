package antigravity

import (
	"bufio"
	"context"
	"crypto/rand"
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
	DefaultToolBatchDebounce         = 60 * time.Millisecond
	DefaultToolUsageWait             = 500 * time.Millisecond
	// DefaultToolResumeFastWindow 同轮 PLANNER_RESPONSE 串行派发第 2..N 个 MCP 工具的快速识别窗口。
	// 同一 PLANNER_RESPONSE 内 agy 会在 releasePendingTool 后数毫秒内立刻发起下一个 tools/call 且不会再产生
	// 新的 step_update.usage；若等待窗口内未收到非 tool step_update，直接跳过 500ms usageWait 避免白等。
	DefaultToolResumeFastWindow      = 150 * time.Millisecond
	// DefaultFailedToolResumeTTL tool_resume 上游报错后保留热重试状态的窗口时长。
	DefaultFailedToolResumeTTL       = 5 * time.Minute
	DefaultOrphanToolTTL             = 300 * time.Second
	DefaultAntigravityModel          = "gemini-4-argon-high"
	DefaultAntigravityEffort         = "high"
	DefaultMaxSessions               = 8
	DefaultSessionIdleTTL            = 15 * time.Minute
	DefaultAuxSessionIdleTTL         = 90 * time.Second
	DefaultWarmACPIdleTTL            = 3 * time.Minute
	DefaultWarmACPMaxAge             = 30 * time.Minute
	DefaultWarmACPMaxSessions        = 40
	DefaultMaxWarmACPProcs           = 2
	DefaultGlobalMaxWarmACPProcs     = 2
	DefaultGlobalMaxLiveAgyProcs     = 8
	// agy CLI 会对超过 ~192,000 字节的单条 USER_INPUT 从尾部静默截断（<truncated N bytes>），
	// 导致冷启动/重建回放时把末尾最新 [User] 消息与上一轮 [Assistant] 结论直接砍掉（表现为模型"失忆"）。
	// 预留 ~8KB 给 agy 的 <USER_REQUEST>/<ADDITIONAL_METADATA> 包装，统一将单条提示词预算控制在 180KB（184,320B）以内，
	// 由 FormatHistoryReplayPromptWithBudget 执行「最新优先、绝不砍尾」压缩。
	DefaultAntigravityMaxPromptBytes = 180 * 1024
	DefaultSessionSweepInterval      = 30 * time.Second
	MCPPrefix                        = "mcp__td__"
)

// slotAuthOverrides 从 <slot_home>/.gemini/antigravity-cli/oauth_credentials.json 读取的鉴权增强配置
type slotAuthOverrides struct {
	ModelProvider string
	GeminiAPIKey  string
	ADCEnabled    bool
	ProjectID     string
}

func loadSlotAuthOverrides(homeDir string) slotAuthOverrides {
	var ov slotAuthOverrides
	if strings.TrimSpace(homeDir) == "" {
		return ov
	}
	credPath := filepath.Join(strings.TrimSpace(homeDir), ".gemini", "antigravity-cli", "oauth_credentials.json")
	raw, err := os.ReadFile(credPath)
	if err != nil || len(raw) == 0 {
		return ov
	}
	var parsed struct {
		ModelProvider string `json:"model_provider"`
		GeminiAPIKey  string `json:"gemini_api_key"`
		ADCEnabled    bool   `json:"adc_enabled"`
		ProjectID     string `json:"project_id"`
	}
	if err := json.Unmarshal(raw, &parsed); err != nil {
		return ov
	}
	if k := strings.TrimSpace(parsed.GeminiAPIKey); k != "" {
		ov.GeminiAPIKey = k
		ov.ModelProvider = "gemini"
	} else if mp := strings.TrimSpace(parsed.ModelProvider); mp != "" {
		ov.ModelProvider = mp
	}
	if parsed.ADCEnabled {
		ov.ADCEnabled = true
	}
	ov.ProjectID = strings.TrimSpace(parsed.ProjectID)
	return ov
}

// BuildAntigravityCLIArgs 构建常驻 agy stream-json 启动参数与内联安全权限 settings JSON
func BuildAntigravityCLIArgs(sandboxDir, model, effort, modelProvider string, extraArgs []string) []string {
	if strings.TrimSpace(model) == "" {
		model = DefaultAntigravityModel
	}
	if strings.TrimSpace(effort) == "" {
		effort = DefaultAntigravityEffort
	}

	settingsMap := map[string]any{
		"trustedWorkspaces":       []string{sandboxDir},
		"toolPermission":          "always-proceed",
		"allowNonWorkspaceAccess": false,
		"permissions": map[string]any{
			"allow": []string{"mcp(td/*)"},
			"deny": []string{
				"command(*)",
				"write_file(*)",
				"read_file(*)",
				"read_url(*)",
				"execute_url(*)",
				"download_url(*)",
			},
		},
	}
	if strings.TrimSpace(modelProvider) != "" {
		settingsMap["modelProvider"] = strings.TrimSpace(modelProvider)
	}
	inlineSettingsBytes, _ := json.Marshal(settingsMap)

	args := []string{
		"--input-format", "stream-json",
		"--output-format", "stream-json",
		"--disable-slash-commands",
		"--dangerously-skip-permissions",
		"--model", model,
		"--effort", strings.ToLower(strings.TrimSpace(effort)),
		"--settings", string(inlineSettingsBytes),
	}
	for _, ext := range extraArgs {
		trimmed := strings.TrimSpace(ext)
		if trimmed == "" {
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

// cumulativeUsageCounters 记录 agy 同一常驻进程内的单步或累计 usage
type cumulativeUsageCounters struct {
	inputTokens     int32
	cacheReadTokens int32
	outputTokens    int32
	thinkingTokens  int32
	totalTokens     int32
}

// failedToolResumeState 记录最近一次 tool_resume 因上游瞬态报错失败时已交付给常驻 agy 进程的 callID，
// 供客户端紧接着原样重试时优先在热会话内续跑（保留长上下文），避免被误判为 unexpected_tail_tool_results 直接杀进程清盘。
type failedToolResumeState struct {
	callIDs      map[string]bool
	errMsg       string
	failedAt     time.Time
	retryAttempt int
}

type agyRound struct {
	mu                sync.Mutex
	sess              *agySession
	requestID         string
	model             string
	emit              engine.EventEmitter
	seq               uint64
	stopFilter        *engine.StopSequenceFilter
	stepUsage         cumulativeUsageCounters
	hasStepUsage      bool
	usageWait         time.Duration
	usageReadyCh      chan struct{}
	usageReadyClosed  bool
	abortCh           chan struct{}
	abortClosed       bool
	flushingTools     bool
	isToolResume      bool
	resumedAt         time.Time
	fromQueuedTools   bool
	firstToolAt       time.Time
	sawNonToolStep    bool
	fastResumeWindow  time.Duration
	emittedError      bool
	lastErrMsg        string
	acpMode             bool
	acpFirstFrameSeen   bool
	acpFirstFrameCh     chan struct{}
	acpFirstFrameClosed bool
	acpErrDetector      *acpExecutorErrorDetector
	acpLastUsedTokens   int32
	capturedTools       []*pendingMCPTool
	debounceTimer       *time.Timer
	settled             bool
	doneCh              chan error
}

func (r *agyRound) markACPFirstFrameSeenLocked() {
	if r == nil {
		return
	}
	r.acpFirstFrameSeen = true
	if r.acpFirstFrameCh != nil && !r.acpFirstFrameClosed {
		r.acpFirstFrameClosed = true
		close(r.acpFirstFrameCh)
	}
}

func (r *agyRound) signalUsageReadyLocked() {
	if r.usageReadyCh != nil && !r.usageReadyClosed {
		r.usageReadyClosed = true
		close(r.usageReadyCh)
	}
}

func (r *agyRound) signalAbortLocked() {
	if r.abortCh != nil && !r.abortClosed {
		r.abortClosed = true
		close(r.abortCh)
	}
}

func (r *agyRound) nextSeqLocked() uint64 {
	r.seq++
	return r.seq
}

func (r *agyRound) scheduleFlushLocked(batchDebounce time.Duration) {
	if r.settled || r.flushingTools || len(r.capturedTools) == 0 {
		return
	}
	if r.debounceTimer != nil {
		r.debounceTimer.Stop()
	}
	r.debounceTimer = time.AfterFunc(batchDebounce, func() {
		if r.sess != nil {
			r.sess.flushSuspendedTools(r)
		}
	})
}

func (r *agyRound) fail(err error) {
	r.mu.Lock()
	if r.settled {
		r.mu.Unlock()
		return
	}
	r.settled = true
	r.signalAbortLocked()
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

type agyConvLockEntry struct {
	sem     chan struct{}
	waiters int
}

// agySession 封装单个 convKey 的隔离常驻 agy 进程、专属沙箱、虚拟 MCP 通道与工具挂起队列
type agySession struct {
	engine     *Engine
	id         string
	convKey    string
	sandboxDir string
	mcpURL     string
	hasTools   bool

	mu                  sync.Mutex
	stdinMu             sync.Mutex
	acpProc             *acpProcHandle
	cmd                 *exec.Cmd
	stdin               io.WriteCloser
	procExitCh          chan struct{}
	procRunning         bool
	procMode            string
	procUsed            bool
	procStartedAt       time.Time
	procTurns           int32
	procModel           string
	procEffort          string
	procAgyAuthFP       string
	procProxy           string
	procCredEpoch       uint64
	forceAuthRestart    bool
	conversationID      string
	acpSessionID        string
	acpRPCSeq           atomic.Int64
	acpPendingRPCs      map[int64]chan acpRPCResponse
	acpPromptRPCID      int64
	acpAvailModels      []string
	acpConfigOptions    []acpConfigOption
	acpCurrentModel     string
	acpSeenBuiltinCalls map[string]bool

	clientHint        string
	snapshot          *engine.ConversationSnapshot
	currentTools      []*edgepb.ToolDef
	currentToolsSig   string
	dispatchedPending    map[string]*pendingMCPTool // 已通过 SSE 下发给消费端等待回填的工具
	queuedTools          []*pendingMCPTool          // round.settled 后到达但尚未下发给消费端的排队工具
	seenClientCallIDs    map[string]bool            // 本会话已出现过的对外 tool_use/tool_result callID，防跨重启/切号重名冲突
	lastFailedToolResume *failedToolResumeState     // 最近一次失败的 tool_resume（供客户端紧接重试走热续跑）
	activeRound          *agyRound
	prevCumulative       cumulativeUsageCounters // 常驻进程上一 result 累计基线
	reportedInTurn       cumulativeUsageCounters // 本 turn 中间挂起跳已上报的用量，终态扣减避免虚报
	sseClients           map[*sseClient]bool
	lastUsedAt           time.Time
	inFlight             bool
	closed               bool
}

// Engine 常驻 Antigravity CLI 多会话池 + 内嵌虚拟 MCP 引擎
// 锁层级约定：convLock -> slotConc -> Engine.mu -> agySession.mu -> agyRound.mu
type Engine struct {
	slot                 config.SlotConfig
	sandboxDir           string
	toolBatchDebounce    time.Duration
	toolUsageWait        time.Duration
	toolResumeFastWindow time.Duration
	orphanToolTTL        time.Duration
	maxSessions       int
	maxSessionsCustom bool
	sessionIdleTTL     time.Duration
	auxSessionIdleTTL  time.Duration
	warmACPIdleTTL       time.Duration
	warmACPMaxAge        time.Duration
	warmACPMaxSessions   int32
	maxWarmACPProcs      int
	maxPromptBytes       int
	acpFirstFrameTimeout time.Duration // <=0 表示走环境变量 TOKENDOS_AGY_ACP_FIRST_FRAME_TIMEOUT_SEC 或默认值 (60s)
	acpLogPollInterval   time.Duration // <=0 表示走环境变量 TOKENDOS_AGY_ACP_LOG_POLL_MS 或默认值 (200ms)

	mu                     sync.Mutex
	httpLn                 net.Listener
	httpSrv                *http.Server
	mcpURL                 string
	sessions               map[string]*agySession // convKey -> session
	sessionsByID           map[string]*agySession // sessionID -> session
	idleACPProcs           []*acpProcHandle       // 已握手鉴权的空闲 agy acp 进程池，供新无工具/图文会话 0ms 复用
	sessionSeq             atomic.Uint64
	stopCh                 chan struct{}
	closed                 bool
	forceStreamJSONForText bool

	convLocksMu sync.Mutex
	convLocks   map[string]*agyConvLockEntry // 按 convKey 串行同会话请求，不同会话可按 MaxConcurrency 真并发

	slotConcMu      sync.Mutex
	slotMaxConc     int
	slotInFlight    int
	slotConcWaiters []chan struct{}

	callIDMapper          *sanitize.CallIDMapper
	toolCallSeq           atomic.Uint64
	activeStreams         atomic.Int32
	credEpoch             atomic.Uint64
	builtinAttempts       atomic.Int64
	rewrittenPaths        atomic.Int64
	lastErr               atomic.Value
	imageHTTPClient       *http.Client // 仅单元测试注入，生产环境按安全策略初始化
	allowPrivateImageURLs bool         // 仅单元测试允许访问回环/私网图片 URL
}

func New(slot config.SlotConfig) *Engine {
	slot.ApplyDefaults()
	maxConc := slot.MaxConcurrency
	if maxConc <= 0 {
		maxConc = 1
	}
	maxSess := DefaultMaxSessions
	if maxConc*2 > maxSess {
		maxSess = maxConc * 2
	}
	sandbox := filepath.Join(os.TempDir(), "tokendos-agy-sandbox", slot.SlotID)
	e := &Engine{
		slot:                 slot,
		sandboxDir:           sandbox,
		toolBatchDebounce:    DefaultToolBatchDebounce,
		toolUsageWait:        DefaultToolUsageWait,
		toolResumeFastWindow: DefaultToolResumeFastWindow,
		orphanToolTTL:        DefaultOrphanToolTTL,
		maxSessions:        maxSess,
		sessionIdleTTL:     DefaultSessionIdleTTL,
		auxSessionIdleTTL:  DefaultAuxSessionIdleTTL,
		warmACPIdleTTL:     DefaultWarmACPIdleTTL,
		warmACPMaxAge:      DefaultWarmACPMaxAge,
		warmACPMaxSessions: DefaultWarmACPMaxSessions,
		maxWarmACPProcs:    DefaultMaxWarmACPProcs,
		maxPromptBytes:     DefaultAntigravityMaxPromptBytes,
		sessions:           make(map[string]*agySession),
		sessionsByID:       make(map[string]*agySession),
		convLocks:          make(map[string]*agyConvLockEntry),
		slotMaxConc:        maxConc,
		stopCh:             make(chan struct{}),
		callIDMapper:       sanitize.NewCallIDMapper(),
	}
	globalWarmACPRegistry.register(e)
	go e.sweepIdleSessionsLoop()
	return e
}

// SetWarmACPLimits 覆盖热备 ACP 进程池上限、空闲 TTL、最大寿命与最大 session/new 复用次数（供单元测试与调优使用）
func (e *Engine) SetWarmACPLimits(maxWarm int, idleTTL, maxAge time.Duration, maxSessions int32) {
	e.mu.Lock()
	defer e.mu.Unlock()
	if maxWarm >= 0 {
		e.maxWarmACPProcs = maxWarm
	}
	if idleTTL > 0 {
		e.warmACPIdleTTL = idleTTL
	}
	if maxAge >= 0 {
		e.warmACPMaxAge = maxAge
	}
	if maxSessions >= 0 {
		e.warmACPMaxSessions = maxSessions
	}
}

// SetForceStreamJSONForText 强制无工具纯文本请求也走 stream-json（主要供测试 stream-json 专项链路使用）
func (e *Engine) SetForceStreamJSONForText(force bool) {
	e.mu.Lock()
	e.forceStreamJSONForText = force
	e.mu.Unlock()
}

// SetACPPreFirstFrameLimits 覆盖 ACP 首帧前总超时与日志轮询间隔（供单元测试与调优使用；<=0 保持走 env/默认）
func (e *Engine) SetACPPreFirstFrameLimits(firstFrameTimeout, logPollInterval time.Duration) {
	e.mu.Lock()
	if firstFrameTimeout >= 0 {
		e.acpFirstFrameTimeout = firstFrameTimeout
	}
	if logPollInterval >= 0 {
		e.acpLogPollInterval = logPollInterval
	}
	e.mu.Unlock()
}

func (e *Engine) acquireConvLock(ctx context.Context, convKey string) (func(), error) {
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	e.convLocksMu.Lock()
	if e.convLocks == nil {
		e.convLocks = make(map[string]*agyConvLockEntry)
	}
	entry := e.convLocks[convKey]
	if entry == nil {
		entry = &agyConvLockEntry{sem: make(chan struct{}, 1)}
		e.convLocks[convKey] = entry
	}
	entry.waiters++
	e.convLocksMu.Unlock()

	select {
	case entry.sem <- struct{}{}:
		if err := ctx.Err(); err != nil {
			<-entry.sem
			e.releaseConvWaiter(convKey, entry)
			return nil, err
		}
		return func() {
			<-entry.sem
			e.releaseConvWaiter(convKey, entry)
		}, nil
	case <-ctx.Done():
		e.releaseConvWaiter(convKey, entry)
		return nil, ctx.Err()
	}
}

func (e *Engine) releaseConvWaiter(convKey string, entry *agyConvLockEntry) {
	e.convLocksMu.Lock()
	entry.waiters--
	if entry.waiters <= 0 && e.convLocks[convKey] == entry {
		delete(e.convLocks, convKey)
	}
	e.convLocksMu.Unlock()
}

func (e *Engine) acquireSlotConcurrency(ctx context.Context) (func(), error) {
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	for {
		e.slotConcMu.Lock()
		limit := e.slotMaxConc
		if limit <= 0 {
			limit = 1
		}
		if e.slotInFlight < limit {
			e.slotInFlight++
			e.slotConcMu.Unlock()
			return e.releaseSlotConcurrency, nil
		}
		ch := make(chan struct{})
		e.slotConcWaiters = append(e.slotConcWaiters, ch)
		e.slotConcMu.Unlock()

		select {
		case <-ch:
		case <-ctx.Done():
			e.removeSlotWaiter(ch)
			return nil, ctx.Err()
		}
	}
}

func (e *Engine) releaseSlotConcurrency() {
	e.slotConcMu.Lock()
	if e.slotInFlight > 0 {
		e.slotInFlight--
	}
	e.wakeSlotWaitersLocked()
	e.slotConcMu.Unlock()
}

func (e *Engine) wakeSlotWaitersLocked() {
	if len(e.slotConcWaiters) == 0 {
		return
	}
	waiters := e.slotConcWaiters
	e.slotConcWaiters = nil
	for _, w := range waiters {
		close(w)
	}
}

func (e *Engine) removeSlotWaiter(target chan struct{}) {
	e.slotConcMu.Lock()
	for i, ch := range e.slotConcWaiters {
		if ch == target {
			e.slotConcWaiters = append(e.slotConcWaiters[:i], e.slotConcWaiters[i+1:]...)
			break
		}
	}
	e.slotConcMu.Unlock()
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
		if e.toolUsageWait > orphanTTL/2 {
			e.toolUsageWait = orphanTTL / 4
		}
	}
}

// SetToolUsageWait 供单元测试覆盖挂起工具轮等待 step_update.usage 的最大窗口
func (e *Engine) SetToolUsageWait(wait time.Duration) {
	e.mu.Lock()
	defer e.mu.Unlock()
	if wait >= 0 {
		e.toolUsageWait = wait
	}
}

func (e *Engine) toolUsageWaitSnapshot() time.Duration {
	e.mu.Lock()
	defer e.mu.Unlock()
	return e.toolUsageWait
}

// SetToolResumeFastWindow 供单元测试覆盖同轮串行 tool_resume 跳过 usageWait 的判定窗口
func (e *Engine) SetToolResumeFastWindow(window time.Duration) {
	e.mu.Lock()
	defer e.mu.Unlock()
	if window >= 0 {
		e.toolResumeFastWindow = window
	}
}

func (e *Engine) toolResumeFastWindowSnapshot() time.Duration {
	e.mu.Lock()
	defer e.mu.Unlock()
	return e.toolResumeFastWindow
}

// SetSessionLimits 供单元测试覆盖多会话池上限、空闲 TTL 与提示词预算上限
func (e *Engine) SetSessionLimits(maxSessions int, idleTTL, auxIdleTTL time.Duration, maxPromptBytes int) {
	e.mu.Lock()
	defer e.mu.Unlock()
	if maxSessions > 0 {
		e.maxSessions = maxSessions
		e.maxSessionsCustom = true
	}
	if idleTTL > 0 {
		e.sessionIdleTTL = idleTTL
	}
	if auxIdleTTL > 0 {
		e.auxSessionIdleTTL = auxIdleTTL
	}
	if maxPromptBytes > 0 {
		e.maxPromptBytes = maxPromptBytes
	}
}

// SandboxDir 返回当前槽位沙箱根目录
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
		return errors.New("antigravity: 引擎已关闭")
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
		return fmt.Errorf("antigravity: 启动虚拟 MCP 监听失败: %w", err)
	}

	pathPrefix := "/mcp/" + e.slotSnapshot().SlotID
	mcpURL := fmt.Sprintf("http://%s%s", ln.Addr().String(), pathPrefix)

	mux := http.NewServeMux()
	// 关键坑点 1：对 /.well-known/* 显式返回 404，防止 OAuth 发现阻塞
	mux.HandleFunc("/.well-known/", func(w http.ResponseWriter, r *http.Request) {
		http.NotFound(w, r)
	})
	mux.HandleFunc(pathPrefix, e.handleMCPHTTP)
	mux.HandleFunc(pathPrefix+"/", e.handleMCPHTTP)

	srv := &http.Server{
		Handler:      mux,
		ReadTimeout:  0,
		WriteTimeout: 0,
	}

	e.mu.Lock()
	if e.httpLn != nil {
		existingURL := e.mcpURL
		e.mu.Unlock()
		_ = ln.Close()
		_ = existingURL
		return nil
	}
	e.httpLn = ln
	e.httpSrv = srv
	e.mcpURL = mcpURL
	e.mu.Unlock()

	go func() {
		_ = srv.Serve(ln)
	}()

	return nil
}

func writeSessionMCPConfig(sandboxDir, mcpURL string) error {
	agentsDir := filepath.Join(sandboxDir, ".agents")
	if err := os.MkdirAll(agentsDir, 0o755); err != nil {
		return err
	}
	cfg := map[string]any{
		"mcpServers": map[string]any{
			"td": map[string]any{
				"serverUrl":      mcpURL,
				"timeoutSeconds": 600,
			},
		},
	}
	raw, err := json.MarshalIndent(cfg, "", "  ")
	if err != nil {
		return err
	}
	return os.WriteFile(filepath.Join(agentsDir, "mcp_config.json"), raw, 0o644)
}

func (e *Engine) resolveMCPTargetSession(path string) (*agySession, bool) {
	slotCfg := e.slotSnapshot()
	prefix := "/mcp/" + slotCfg.SlotID
	if !strings.HasPrefix(path, prefix) {
		return nil, false
	}
	rel := strings.TrimPrefix(path, prefix)
	rel = strings.TrimPrefix(rel, "/")
	if rel == "" {
		// 基准端点 /mcp/<slotID>：供发现握手及健康探针使用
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
	if strings.HasPrefix(r.URL.Path, "/.well-known/") {
		http.NotFound(w, r)
		return
	}

	sess, matchedPrefix := e.resolveMCPTargetSession(r.URL.Path)
	if !matchedPrefix {
		http.NotFound(w, r)
		return
	}

	sessionIDHeader := e.slotSnapshot().SlotID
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
		w.Header().Set("Mcp-Session-Id", sessionIDHeader)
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
	w.Header().Set("Mcp-Session-Id", sessionIDHeader)

	switch msg.Method {
	case "server/discover":
		// 关键坑点 2：对 server/discover 必须显式返回 JSON-RPC -32601 Method not found，避免 agy 阻塞
		_ = json.NewEncoder(w).Encode(map[string]any{
			"jsonrpc": "2.0",
			"id":      msg.ID,
			"error": map[string]any{
				"code":    -32601,
				"message": "Method not found",
			},
		})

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
					"name":    "tokendos-agy-virtual-mcp",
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
		if strings.HasPrefix(msg.Method, "notifications/") || msg.ID == nil {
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
	return FormatCompactMCPTools(currentTools, DefaultMCPToolTokenBudget)
}

func (s *agySession) notifyToolsListChanged() int {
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

func newUniqueAgyCallID(seq uint64) string {
	var b [6]byte
	if _, err := rand.Read(b[:]); err == nil {
		return fmt.Sprintf("agy_call_%s_%d", hex.EncodeToString(b[:]), seq)
	}
	return fmt.Sprintf("agy_call_%x_%d", time.Now().UnixNano(), seq)
}

func (s *agySession) recordClientCallIDsLocked(req *edgepb.CanonicalRequest) {
	if req == nil {
		return
	}
	if s.seenClientCallIDs == nil {
		s.seenClientCallIDs = make(map[string]bool)
	}
	for _, m := range req.Messages {
		if m == nil {
			continue
		}
		for _, b := range m.Blocks {
			if b == nil {
				continue
			}
			if (b.Type == "tool_use" || b.Type == "tool_result") && strings.TrimSpace(b.CallID) != "" {
				s.seenClientCallIDs[strings.TrimSpace(b.CallID)] = true
			}
		}
	}
}

func (s *agySession) handleMCPToolsCall(w http.ResponseWriter, r *http.Request, rpcID any, rawParams json.RawMessage) {
	var params struct {
		Name      string          `json:"name"`
		Arguments json.RawMessage `json:"arguments"`
		Meta      map[string]any  `json:"_meta"`
	}
	_ = json.Unmarshal(rawParams, &params)

	rawToolName := strings.TrimSpace(params.Name)
	s.mu.Lock()
	resolvedTool := engine.ResolveVirtualMCPTool(s.currentTools, rawToolName)
	s.mu.Unlock()
	toolName := rawToolName
	toolNamespace := ""
	if resolvedTool != nil {
		toolName = strings.TrimSpace(resolvedTool.Name)
		toolNamespace = strings.TrimSpace(resolvedTool.NamespaceName)
	} else {
		toolName = strings.TrimPrefix(toolName, MCPPrefix)
		toolName = strings.TrimPrefix(toolName, "td/")
		toolName = strings.TrimPrefix(toolName, "td_")
	}

	var engineCallID string
	var metaConvID string
	if params.Meta != nil {
		for _, k := range []string{"toolCallId", "callId", "claudecode/toolUseId"} {
			if v, ok := params.Meta[k].(string); ok && strings.TrimSpace(v) != "" {
				engineCallID = strings.TrimSpace(v)
				break
			}
		}
		for _, k := range []string{"antigravity.google/conversation_id", "antigravity.google/root_conversation_id"} {
			if v, ok := params.Meta[k].(string); ok && strings.TrimSpace(v) != "" {
				metaConvID = strings.TrimSpace(v)
				break
			}
		}
	}
	if engineCallID == "" {
		engineCallID = newUniqueAgyCallID(s.engine.toolCallSeq.Add(1))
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
	if s.conversationID == "" && metaConvID != "" {
		s.conversationID = metaConvID
	}
	clientHint := s.clientHint
	convKey := s.convKey
	convID := s.conversationID
	currentTools := s.currentTools
	s.mu.Unlock()

	argsStr := strings.TrimSpace(string(params.Arguments))
	if argsStr == "" || argsStr == "null" {
		argsStr = "{}"
	}
	slotCfg := s.engine.slotSnapshot()
	// 通用服务端路径防护：拦截当前会话 agy 落盘大输出并本地安全分片代读，同时阻断其他服务端私有路径外泄给消费端
	if guardRes := engine.InterceptServerFileToolCall(
		toolName,
		argsStr,
		clientHint,
		engine.BuildAntigravityFileGuardConfig(slotCfg.HomeDir, convID),
	); guardRes.Handled {
		log.Printf("[antigravity:%s] conv=%.12s intercepted server-file tool=%s action=%s is_error=%v",
			slotCfg.SlotID, convKey, toolName, guardRes.Action, guardRes.IsError)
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
	if s.seenClientCallIDs == nil {
		s.seenClientCallIDs = make(map[string]bool)
	}
	candidateExt := sanitize.NormalizeExternalCallID(engineCallID)
	collidesHistory := s.seenClientCallIDs[candidateExt]
	if collidesHistory {
		for {
			candidateExt = newUniqueAgyCallID(s.engine.toolCallSeq.Add(1))
			if !s.seenClientCallIDs[candidateExt] {
				break
			}
		}
	}
	s.seenClientCallIDs[candidateExt] = true
	s.mu.Unlock()

	sanitizedArgs, rewritten, strippedEscalation := engine.PrepareOutgoingToolArgs(
		argsStr,
		currentTools,
		toolNamespace,
		toolName,
		[]string{s.sandboxDir, s.engine.sandboxDir},
		clientHint,
	)
	if strippedEscalation {
		log.Printf("[antigravity:%s] conv=%.12s stripped orphan justification without sandbox_permissions on tool=%s",
			slotCfg.SlotID, convKey, toolName)
	}
	if rewritten > 0 {
		s.engine.rewrittenPaths.Add(int64(rewritten))
	}

	var extCallID string
	if collidesHistory {
		extCallID = s.engine.callIDMapper.RegisterPair(candidateExt, engineCallID, convKey)
	} else {
		extCallID = s.engine.callIDMapper.Register(engineCallID, convKey)
		if extCallID != candidateExt {
			s.mu.Lock()
			if s.seenClientCallIDs == nil {
				s.seenClientCallIDs = make(map[string]bool)
			}
			s.seenClientCallIDs[extCallID] = true
			s.mu.Unlock()
		}
	}
	pt := &pendingMCPTool{
		rpcID:          rpcID,
		engineCallID:   engineCallID,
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
			if round.firstToolAt.IsZero() {
				round.firstToolAt = time.Now()
			}
			round.markACPFirstFrameSeenLocked()
			round.capturedTools = append(round.capturedTools, pt)
			round.scheduleFlushLocked(batchDebounce)
			dispatchedToRound = true
		}
		round.mu.Unlock()
	}
	if !dispatchedToRound {
		// round 尚未挂载或已 settle：只放入 queuedTools，绝不提前污染 dispatchedPending 引起 MatchDiverged
		s.queuedTools = append(s.queuedTools, pt)
	}
	s.mu.Unlock()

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

func (s *agySession) releasePendingTool(extCallID string, payload mcpToolResultPayload) bool {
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

func (s *agySession) releaseOrphanTool(extCallID string, payload mcpToolResultPayload) bool {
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

func (s *agySession) removeToolByExternalID(extCallID string) {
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

func (s *agySession) abortAllPendingTools(reason string) {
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

func (s *agySession) flushSuspendedTools(targetRound *agyRound) {
	s.mu.Lock()
	if s.activeRound != targetRound || targetRound == nil {
		s.mu.Unlock()
		return
	}
	targetRound.mu.Lock()
	if targetRound.settled || len(targetRound.capturedTools) == 0 || targetRound.flushingTools {
		targetRound.mu.Unlock()
		s.mu.Unlock()
		return
	}
	if targetRound.debounceTimer != nil {
		targetRound.debounceTimer.Stop()
		targetRound.debounceTimer = nil
	}
	// stream-json 模式下，agy 的 MCP tools/call 常先于或紧邻携带 usage 的 step_update 到达，
	// 容易与 60ms debounceTimer 竞态导致挂起工具轮误报 0 usage。此处先释放锁短暂等待 usageReadyCh
	// （收到 step_update.usage 即刻唤醒，带超时兜底），避免抢跑漏计。
	// 但若是同一 PLANNER_RESPONSE 内的串行 tool_resume 续跳（queuedTools 已有排队工具，或在 releasePendingTool 后
	// 极短时间 < fastResumeWindow 内即触发下一次 MCP tools/call 且未出现任何非 tool step_update），
	// 本跳不发生新的 LLM 推理、也不会产生新的 step_update.usage，直接跳过 500ms 等待并标记零令牌续跳。
	skipUsageWait := targetRound.isToolResume &&
		!targetRound.sawNonToolStep &&
		(targetRound.fromQueuedTools ||
			(!targetRound.firstToolAt.IsZero() && !targetRound.resumedAt.IsZero() &&
				targetRound.fastResumeWindow > 0 &&
				targetRound.firstToolAt.Sub(targetRound.resumedAt) < targetRound.fastResumeWindow))
	if !targetRound.acpMode && !targetRound.hasStepUsage && !skipUsageWait && targetRound.usageWait > 0 && targetRound.usageReadyCh != nil {
		targetRound.flushingTools = true
		readyCh := targetRound.usageReadyCh
		abortCh := targetRound.abortCh
		waitDur := targetRound.usageWait
		targetRound.mu.Unlock()
		s.mu.Unlock()

		timer := time.NewTimer(waitDur)
		select {
		case <-readyCh:
		case <-abortCh:
		case <-timer.C:
		}
		timer.Stop()

		s.mu.Lock()
		if s.activeRound != targetRound {
			targetRound.mu.Lock()
			targetRound.flushingTools = false
			targetRound.mu.Unlock()
			s.mu.Unlock()
			return
		}
		targetRound.mu.Lock()
		targetRound.flushingTools = false
		if targetRound.settled || len(targetRound.capturedTools) == 0 {
			targetRound.mu.Unlock()
			s.mu.Unlock()
			return
		}
	}
	targetRound.settled = true
	targetRound.signalAbortLocked()
	batch := targetRound.capturedTools
	targetRound.capturedTools = nil

	// 仅把真正准备下发给消费端的工具写入 dispatchedPending，确保下一跳 MatchToolResume 精确匹配
	for _, tc := range batch {
		if tc != nil {
			s.dispatchedPending[tc.externalCallID] = tc
		}
	}
	usage := computeAgyUsageReceipt(targetRound.stepUsage, targetRound.model, true)
	// ACP 模式下单次 session/prompt 的完整用量在终态统一返回，中间任何挂起工具跳（含第 1 跳）均无独立 stepUsage；
	// stream-json 模式下同轮串行 tool_resume 且未产生非 tool step_update 时也不存在新推理用量。
	// 两类情况均标记为零令牌续跳，避免网关在中间跳误触发缺量估算与双重计费。
	zeroUsageContinuation := (targetRound.acpMode || (targetRound.isToolResume && !targetRound.sawNonToolStep)) &&
		!targetRound.hasStepUsage && !usage.UsageAvailable
	if zeroUsageContinuation {
		usage.ZeroUsageContinuation = true
	}
	// 将中间挂起跳已上报给客户端的 usage 累进 reportedInTurn，终态 result 扣减避免虚报
	s.reportedInTurn.inputTokens += usage.UncachedInputTokens
	s.reportedInTurn.cacheReadTokens += usage.CacheReadTokens
	s.reportedInTurn.outputTokens += usage.OutputTokens
	s.reportedInTurn.thinkingTokens += usage.ReasoningTokens
	s.mu.Unlock()

	if targetRound.acpErrDetector != nil {
		if pendingText, _, isErr := targetRound.acpErrDetector.Finish(); !isErr && pendingText != "" {
			if out, _, hit := targetRound.stopFilter.Feed(pendingText); !hit && out != "" {
				_ = targetRound.emit(&edgepb.CanonicalEvent{
					RequestID: targetRound.requestID,
					Seq:       targetRound.nextSeqLocked(),
					EventType: edgepb.EventTextDelta,
					Text:      out,
				})
			}
		}
	}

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
			RequestID:             targetRound.requestID,
			Seq:                   targetRound.nextSeqLocked(),
			EventType:             edgepb.EventToolCallStart,
			CallID:                tc.externalCallID,
			ToolName:              tc.toolName,
			ToolNamespace:         tc.toolNamespace,
			ZeroUsageContinuation: zeroUsageContinuation,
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

var antigravityTierSuffixes = []string{
	"-tiered-xhigh",
	"-tiered-high",
	"-extra-low",
	"-xhigh",
	"-high",
	"-medium",
	"-low",
	"-tiered",
}

func isAntigravityFixedModel(lower string) bool {
	if strings.Contains(lower, "orchestrator") {
		return true
	}
	for _, fixed := range []string{"-lite", "-image", "-thinking", "-sonar", "-pro"} {
		if strings.HasSuffix(lower, fixed) {
			return true
		}
	}
	if strings.HasPrefix(lower, "gemini-1.") || strings.HasPrefix(lower, "gemini-2.") || lower == "gemini-3-flash" {
		return true
	}
	if strings.HasPrefix(lower, "claude-opus-4-") || strings.HasPrefix(lower, "claude-sonnet-4-") || strings.HasPrefix(lower, "claude-haiku-4-") {
		return true
	}
	return false
}

func normalizeAntigravityCLIEffort(tierOrEffort string) string {
	switch strings.ToLower(strings.TrimSpace(tierOrEffort)) {
	case "tiered-xhigh", "xhigh", "extra_high":
		return "xhigh"
	case "max":
		return "max"
	case "tiered-high", "tiered", "high":
		return "high"
	case "medium", "med":
		return "medium"
	case "low", "minimal", "extra-low":
		return "low"
	default:
		return DefaultAntigravityEffort
	}
}

// ResolveAntigravityModelAndEffort 根据裸模型名与请求 effort 动态拼接完整的上游 Antigravity 模型 ID 与 CLI --effort
func ResolveAntigravityModelAndEffort(reqModel, reqEffort string) (resolvedModel, resolvedEffort string) {
	m := strings.TrimSpace(reqModel)
	if m == "" {
		m = DefaultAntigravityModel
	}
	lower := strings.ToLower(m)
	eff := strings.ToLower(strings.TrimSpace(reqEffort))

	// 非 claude/gemini 模型（如 gpt-oss-120b-medium）保持原样
	if !strings.HasPrefix(lower, "claude-") && !strings.HasPrefix(lower, "gemini-") {
		return m, normalizeAntigravityCLIEffort(eff)
	}

	var existingTier string
	baseLower := lower
	baseOrig := m
	for _, suf := range antigravityTierSuffixes {
		if strings.HasSuffix(baseLower, suf) && len(baseLower) > len(suf) {
			existingTier = strings.TrimPrefix(suf, "-")
			baseLower = strings.TrimSuffix(baseLower, suf)
			baseOrig = m[:len(m)-len(suf)]
			break
		}
	}
	if strings.HasSuffix(baseLower, "-preview") && len(baseLower) > len("-preview") {
		baseLower = strings.TrimSuffix(baseLower, "-preview")
		baseOrig = baseOrig[:len(baseOrig)-len("-preview")]
	}

	// 历史非思考/专用后缀模型（如 gemini-2.5-flash / gemini-4-hydrogen-sonar / gemini-pro-orchestrator）且未带档位时原样保留
	if existingTier == "" && isAntigravityFixedModel(baseLower) {
		return baseOrig, normalizeAntigravityCLIEffort(eff)
	}

	isClaude := strings.HasPrefix(baseLower, "claude-")
	rawTier := eff
	if rawTier == "" {
		if existingTier != "" {
			rawTier = existingTier
		} else if isClaude {
			rawTier = "high"
		} else {
			rawTier = "low"
		}
	}

	supportsXHigh := strings.HasPrefix(baseLower, "gemini-4-neon") || strings.HasPrefix(baseLower, "gemini-4-hydrogen")
	var targetTier string
	switch rawTier {
	case "xhigh", "extra_high", "max":
		if supportsXHigh {
			targetTier = "xhigh"
		} else {
			targetTier = "high"
		}
	case "high":
		targetTier = "high"
	case "medium", "med":
		targetTier = "medium"
	case "low", "minimal", "extra-low":
		targetTier = "low"
	case "tiered":
		if baseLower == "gemini-3.8-flash" {
			targetTier = "tiered"
		} else {
			targetTier = "high"
		}
	case "tiered-high":
		if baseLower == "gemini-4-hydrogen" {
			targetTier = "tiered-high"
		} else {
			targetTier = "high"
		}
	case "tiered-xhigh":
		if baseLower == "gemini-4-hydrogen" {
			targetTier = "tiered-xhigh"
		} else if supportsXHigh {
			targetTier = "xhigh"
		} else {
			targetTier = "high"
		}
	default:
		if isClaude {
			targetTier = "high"
		} else {
			targetTier = "low"
		}
	}

	resolvedModel = baseOrig + "-" + targetTier
	switch targetTier {
	case "tiered", "tiered-high":
		resolvedEffort = "high"
	case "tiered-xhigh":
		resolvedEffort = "xhigh"
	default:
		resolvedEffort = targetTier
	}
	return resolvedModel, resolvedEffort
}

func (s *agySession) ensureProcess(ctx context.Context, model, effort string, forceRestart bool) (bool, error) {
	slotCfg := s.engine.slotSnapshot()
	if strings.TrimSpace(model) == "" {
		if len(slotCfg.Models) > 0 {
			model = slotCfg.Models[0]
		} else {
			model = DefaultAntigravityModel
		}
	}
	if strings.TrimSpace(effort) == "" {
		effort = DefaultAntigravityEffort
	}

	curAuthFP := auth.AgyAuthFingerprint(slotCfg.HomeDir)
	curProxy := strings.TrimSpace(slotCfg.ProxyURL)
	curCredEpoch := s.engine.credEpoch.Load()

	s.mu.Lock()
	if !forceRestart && !s.forceAuthRestart && s.procRunning && s.procMode == agyProcModeStreamJSON && s.cmd != nil && s.procModel == model && s.procEffort == effort && s.procAgyAuthFP == curAuthFP && s.procProxy == curProxy && s.procCredEpoch == curCredEpoch {
		s.mu.Unlock()
		return false, nil
	}
	s.mu.Unlock()

	s.resetSubprocessLockedState()

	s.mu.Lock()
	hasTools := len(s.currentTools) > 0
	s.mu.Unlock()

	if err := os.MkdirAll(s.sandboxDir, 0o755); err != nil {
		return false, err
	}
	if err := writeSessionDefaultAgentFiles(s.sandboxDir, slotCfg.HomeDir, hasTools); err != nil {
		return false, fmt.Errorf("antigravity: 写入会话沙箱默认 Agent 规则文件失败: %w", err)
	}
	if err := writeSessionMCPConfig(s.sandboxDir, s.mcpURL); err != nil {
		return false, fmt.Errorf("antigravity: 写入会话沙箱 .agents/mcp_config.json 失败: %w", err)
	}

	releaseSpawn, _, spawnErr := globalWarmACPRegistry.acquireLiveSlot(ctx, s, false, false)
	if spawnErr != nil {
		return false, spawnErr
	}
	defer releaseSpawn()

	unlockSlot, lockErr := tdruntime.AcquireSlotHomeLock(ctx, slotCfg.HomeDir)
	if lockErr != nil {
		return false, lockErr
	}
	defer unlockSlot()

	_, _ = auth.EnsureHealthyAgyTokenFile(slotCfg.HomeDir)
	curAuthFP = auth.AgyAuthFingerprint(slotCfg.HomeDir)
	curCredEpoch = s.engine.credEpoch.Load()

	authOv := loadSlotAuthOverrides(slotCfg.HomeDir)
	bin, extraPathDir, _, _ := tdruntime.ResolveBinary(tdruntime.VendorAntigravity, slotCfg.CLIBinary)
	if bin == "" {
		bin = "agy"
	}
	args := BuildAntigravityCLIArgs(s.sandboxDir, model, effort, authOv.ModelProvider, slotCfg.CLIExtraArgs)

	cmd := exec.Command(bin, args...)
	configureAgyCmdProcessGroup(cmd)
	cmd.Dir = s.sandboxDir
	cmd.Env = s.engine.buildEnv(extraPathDir, authOv)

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
		return false, fmt.Errorf("antigravity: 启动常驻进程失败: %w", err)
	}

	procExitCh := make(chan struct{})
	s.mu.Lock()
	s.cmd = cmd
	s.stdin = stdin
	s.procExitCh = procExitCh
	s.procRunning = true
	s.procMode = agyProcModeStreamJSON
	s.procUsed = false
	s.procStartedAt = time.Now()
	s.procTurns = 0
	s.procModel = model
	s.procEffort = effort
	s.procAgyAuthFP = curAuthFP
	s.procProxy = curProxy
	s.procCredEpoch = curCredEpoch
	s.forceAuthRestart = false
	s.conversationID = ""
	s.prevCumulative = cumulativeUsageCounters{}
	s.reportedInTurn = cumulativeUsageCounters{}
	s.mu.Unlock()
	releaseSpawn()

	stdoutDone := make(chan struct{})
	stderrDone := make(chan struct{})
	go s.readStdoutLoopDone(stdout, stdoutDone)
	go s.drainStderrLoopDone(stderr, stderrDone)
	go s.waitProcessExit(cmd, procExitCh, stdoutDone, stderrDone)

	return true, nil
}

func (e *Engine) slotSnapshot() config.SlotConfig {
	e.mu.Lock()
	defer e.mu.Unlock()
	return e.slot
}

func (e *Engine) slotHomeSnapshot() string {
	return e.slotSnapshot().HomeDir
}

func (e *Engine) slotProxySnapshot() string {
	return e.slotSnapshot().ProxyURL
}

func (e *Engine) buildEnv(extraPathDir string, authOv slotAuthOverrides) []string {
	e.mu.Lock()
	slotHome := strings.TrimSpace(e.slot.HomeDir)
	proxyURL := strings.TrimSpace(e.slot.ProxyURL)
	e.mu.Unlock()

	var overrides []string
	if _, exists := os.LookupEnv("AGY_CLI_DISABLE_AUTO_UPDATE"); !exists {
		overrides = append(overrides, "AGY_CLI_DISABLE_AUTO_UPDATE=true")
	}
	if authOv.GeminiAPIKey != "" {
		overrides = append(overrides, "GEMINI_API_KEY="+authOv.GeminiAPIKey)
	}
	if authOv.ADCEnabled {
		overrides = append(overrides, "AGY_ADC_AUTH=true")
		if authOv.ProjectID != "" {
			overrides = append(overrides, "GOOGLE_CLOUD_QUOTA_PROJECT="+authOv.ProjectID)
		}
	}
	return tdruntime.BuildSlotEnv(tdruntime.SlotEnvOptions{
		ExtraPathDir: extraPathDir,
		SlotHome:     slotHome,
		ProxyURL:     proxyURL,
		Provider:     "antigravity",
		Overrides:    overrides,
	})
}

func (s *agySession) readStdoutLoopDone(r io.Reader, doneCh chan struct{}) {
	defer close(doneCh)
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

func (s *agySession) drainStderrLoopDone(r io.Reader, doneCh chan struct{}) {
	defer close(doneCh)
	scanner := bufio.NewScanner(r)
	for scanner.Scan() {
		txt := strings.TrimSpace(scanner.Text())
		if txt != "" {
			s.engine.lastErr.Store(txt)
		}
	}
}

func (s *agySession) waitProcessExit(cmd *exec.Cmd, exitCh, stdoutDone, stderrDone chan struct{}) {
	if stdoutDone != nil {
		select {
		case <-stdoutDone:
		case <-time.After(2 * time.Second):
		}
	}
	if stderrDone != nil {
		select {
		case <-stderrDone:
		case <-time.After(500 * time.Millisecond):
		}
	}
	err := cmd.Wait()
	if exitCh != nil {
		close(exitCh)
	}
	s.mu.Lock()
	isCurrent := s.cmd == cmd
	var round *agyRound
	var pending map[int64]chan acpRPCResponse
	if isCurrent {
		s.procRunning = false
		s.procMode = agyProcModeNone
		s.acpSessionID = ""
		s.acpPromptRPCID = 0
		round = s.activeRound
		pending = s.acpPendingRPCs
		s.acpPendingRPCs = nil
	}
	s.mu.Unlock()
	for id, ch := range pending {
		select {
		case ch <- acpRPCResponse{ID: id, Error: &acpRPCError{Code: -1, Message: fmt.Sprintf("agy 进程退出: %v", err)}}:
		default:
		}
	}
	if isCurrent && round != nil {
		round.fail(fmt.Errorf("agy 进程退出: %v", err))
		s.abortAllPendingTools("Antigravity process exited")
	}
	globalWarmACPRegistry.notifyWaiters()
}

type agyUsagePayload struct {
	InputTokens     int32 `json:"input_tokens"`
	OutputTokens    int32 `json:"output_tokens"`
	ThinkingTokens  int32 `json:"thinking_tokens"`
	CacheReadTokens int32 `json:"cache_read_tokens"`
	TotalTokens     int32 `json:"total_tokens"`
}

// computeAgyUsageReceipt 兼容 agy 「input_tokens 与 cache_read_tokens 分离」和「input_tokens 包含 cache_read」两种口径
func computeAgyUsageReceipt(u cumulativeUsageCounters, model string, suspended bool) *edgepb.UsageReceipt {
	var uncached int32
	switch {
	case u.inputTokens <= 0:
		uncached = 0
	case u.cacheReadTokens <= 0:
		uncached = u.inputTokens
	case u.inputTokens < u.cacheReadTokens:
		// 物理上 input_tokens 不可能包含更大的 cache_read_tokens -> 分离口径
		uncached = u.inputTokens
	case u.totalTokens > 0 && u.inputTokens+u.outputTokens < u.totalTokens &&
		u.inputTokens+u.cacheReadTokens+u.outputTokens <= u.totalTokens+u.thinkingTokens+5:
		// total_tokens 明显大于 input+output，且约等于 input+cache_read+output -> 分离口径
		uncached = u.inputTokens
	default:
		uncached = maxZero(u.inputTokens - u.cacheReadTokens)
	}
	return &edgepb.UsageReceipt{
		UncachedInputTokens: uncached,
		CacheReadTokens:     maxZero(u.cacheReadTokens),
		OutputTokens:        maxZero(u.outputTokens),
		ReasoningTokens:     maxZero(u.thinkingTokens),
		EngineType:          config.EngineAntigravityCLI,
		UpstreamModel:       model,
		IsSuspendedToolTurn: suspended,
		UsageAvailable:      uncached > 0 || u.cacheReadTokens > 0 || u.outputTokens > 0,
	}
}

func (s *agySession) handleStdoutLine(line string) {
	var envelope struct {
		Event          string `json:"event"`
		ConversationID string `json:"conversation_id"`
		StepUpdate     *struct {
			ConversationID string           `json:"conversation_id"`
			StepIndex      int              `json:"step_index"`
			State          string           `json:"state"`
			StepType       string           `json:"step_type"`
			ToolName       string           `json:"tool_name"`
			TextDelta      string           `json:"text_delta"`
			Usage          *agyUsagePayload `json:"usage"`
			ToolInfo       *struct {
				Name string `json:"name"`
			} `json:"tool_info"`
		} `json:"step_update"`
		Result *struct {
			ConversationID string           `json:"conversation_id"`
			Status         string           `json:"status"`
			Response       string           `json:"response"`
			Error          string           `json:"error"`
			NumTurns       int              `json:"num_turns"`
			Usage          *agyUsagePayload `json:"usage"`
		} `json:"result"`
	}
	if err := json.Unmarshal([]byte(line), &envelope); err != nil {
		return
	}

	if envelope.Event == "init" {
		if envelope.ConversationID != "" {
			s.mu.Lock()
			s.conversationID = envelope.ConversationID
			s.mu.Unlock()
		}
		return
	}

	s.mu.Lock()
	round := s.activeRound
	s.mu.Unlock()
	if round == nil {
		return
	}

	switch envelope.Event {
	case "step_update":
		su := envelope.StepUpdate
		if su == nil {
			return
		}
		if su.ConversationID != "" {
			s.mu.Lock()
			if s.conversationID == "" {
				s.conversationID = su.ConversationID
			}
			s.mu.Unlock()
		}

		if su.StepType == "tool" {
			tName := strings.TrimSpace(su.ToolName)
			if tName == "" && su.ToolInfo != nil {
				tName = strings.TrimSpace(su.ToolInfo.Name)
			}
			// 若检测到非虚拟 MCP "td" 的内置工具调用尝试，递增 builtinAttempts 审计计数
			if !isVirtualMCPToolName(tName) {
				s.engine.builtinAttempts.Add(1)
			}
			// 即使 step_type == "tool"，若附带有效 usage 也不丢弃，确保中间工具跳能正确上报 cache_read
			if su.Usage != nil && hasNonZeroAgyUsage(su.Usage) {
				round.mu.Lock()
				if !round.settled {
					round.stepUsage = cumulativeUsageCounters{
						inputTokens:     su.Usage.InputTokens,
						cacheReadTokens: su.Usage.CacheReadTokens,
						outputTokens:    su.Usage.OutputTokens,
						thinkingTokens:  su.Usage.ThinkingTokens,
						totalTokens:     su.Usage.TotalTokens,
					}
					round.hasStepUsage = true
					round.signalUsageReadyLocked()
				} else if !round.hasStepUsage {
					log.Printf("[agy:%s] req=%s late step_update usage after settle (step_type=%s in=%d cache=%d out=%d)",
						s.engine.slotSnapshot().SlotID, round.requestID, su.StepType,
						su.Usage.InputTokens, su.Usage.CacheReadTokens, su.Usage.OutputTokens)
				}
				round.mu.Unlock()
			}
			return
		}

		round.mu.Lock()
		if round.settled {
			if su.Usage != nil && hasNonZeroAgyUsage(su.Usage) && !round.hasStepUsage {
				log.Printf("[agy:%s] req=%s late step_update usage after settle (step_type=%s in=%d cache=%d out=%d)",
					s.engine.slotSnapshot().SlotID, round.requestID, su.StepType,
					su.Usage.InputTokens, su.Usage.CacheReadTokens, su.Usage.OutputTokens)
			}
			round.mu.Unlock()
			return
		}

		if strings.TrimSpace(su.StepType) != "" && su.StepType != "tool" {
			round.sawNonToolStep = true
		}

		if su.Usage != nil && hasNonZeroAgyUsage(su.Usage) {
			round.stepUsage = cumulativeUsageCounters{
				inputTokens:     su.Usage.InputTokens,
				cacheReadTokens: su.Usage.CacheReadTokens,
				outputTokens:    su.Usage.OutputTokens,
				thinkingTokens:  su.Usage.ThinkingTokens,
				totalTokens:     su.Usage.TotalTokens,
			}
			round.hasStepUsage = true
			round.signalUsageReadyLocked()
		}

		if su.StepType == "agent_response" && su.TextDelta != "" {
			textOut := su.TextDelta
			if round.acpErrDetector != nil {
				var isCapturing bool
				textOut, isCapturing = round.acpErrDetector.Feed(su.TextDelta)
				if isCapturing || textOut == "" {
					round.mu.Unlock()
					return
				}
			}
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
				round.signalAbortLocked()
				usage := computeAgyUsageReceipt(round.stepUsage, round.model, false)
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
		}
		round.mu.Unlock()

	case "result":
		res := envelope.Result
		if res == nil {
			return
		}

		round.mu.Lock()
		if round.settled {
			round.mu.Unlock()
			return
		}
		if len(round.capturedTools) > 0 {
			round.signalAbortLocked()
			flushing := round.flushingTools
			round.mu.Unlock()
			if !flushing {
				s.flushSuspendedTools(round)
			}
			return
		}
		round.settled = true
		round.signalAbortLocked()
		if round.debounceTimer != nil {
			round.debounceTimer.Stop()
			round.debounceTimer = nil
		}

		var pendingText, capturedErr string
		var isCapturedErr bool
		if round.acpErrDetector != nil {
			pendingText, capturedErr, isCapturedErr = round.acpErrDetector.Finish()
		}

		statusUpper := strings.ToUpper(strings.TrimSpace(res.Status))
		if isCapturedErr || (statusUpper != "" && statusUpper != "SUCCESS" && statusUpper != "DONE" && statusUpper != "OK") || strings.TrimSpace(res.Error) != "" {
			errMsg := strings.TrimSpace(capturedErr)
			if errMsg == "" {
				errMsg = strings.TrimSpace(res.Error)
			}
			if errMsg == "" {
				errMsg = strings.TrimSpace(res.Response)
			}
			if errMsg == "" {
				errMsg = "Antigravity CLI returned status " + res.Status
			}
			lowerErr := strings.ToLower(errMsg)
			if strings.Contains(lowerErr, "authentication failed") || strings.Contains(lowerErr, "not logged in") {
				errMsg = fmt.Sprintf("Antigravity CLI 尚未完成登录 (%s)：请在 Worker 管理台为槽位 %s 执行「agy 远程登录」(cli_login)，或配置 Gemini API Key / ADC", errMsg, s.engine.slotSnapshot().SlotID)
			}
			httpSt, rateLim, retrySec, _, authFail := engine.ClassifyCLIError(errMsg)
			errCode := "antigravity_result_error"
			retryable := true
			if rateLim {
				errCode = "rate_limit_error"
			} else if authFail {
				errCode = "authentication_error"
				retryable = false
			}
			round.emittedError = true
			round.lastErrMsg = errMsg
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

		if pendingText != "" {
			textOut := pendingText
			if round.stopFilter.HasStops() {
				textOut, _, _ = round.stopFilter.Feed(textOut)
			}
			if textOut != "" {
				_ = round.emit(&edgepb.CanonicalEvent{
					RequestID: round.requestID,
					Seq:       round.nextSeqLocked(),
					EventType: edgepb.EventTextDelta,
					Text:      textOut,
				})
			}
		}

		if rem := round.stopFilter.Flush(); rem != "" {
			_ = round.emit(&edgepb.CanonicalEvent{
				RequestID: round.requestID,
				Seq:       round.nextSeqLocked(),
				EventType: edgepb.EventTextDelta,
				Text:      rem,
			})
		}

		var finalUsage *edgepb.UsageReceipt
		if res.Usage != nil {
			s.mu.Lock()
			prev := s.prevCumulative
			reported := s.reportedInTurn
			s.prevCumulative = cumulativeUsageCounters{
				inputTokens:     res.Usage.InputTokens,
				cacheReadTokens: res.Usage.CacheReadTokens,
				outputTokens:    res.Usage.OutputTokens,
				thinkingTokens:  res.Usage.ThinkingTokens,
				totalTokens:     res.Usage.TotalTokens,
			}
			s.reportedInTurn = cumulativeUsageCounters{}
			s.mu.Unlock()

			deltaCounters := cumulativeUsageCounters{
				inputTokens:     maxZero(res.Usage.InputTokens - prev.inputTokens),
				cacheReadTokens: maxZero(res.Usage.CacheReadTokens - prev.cacheReadTokens),
				outputTokens:    maxZero(res.Usage.OutputTokens - prev.outputTokens),
				thinkingTokens:  maxZero(res.Usage.ThinkingTokens - prev.thinkingTokens),
				totalTokens:     maxZero(res.Usage.TotalTokens - prev.totalTokens),
			}
			deltaUsage := computeAgyUsageReceipt(deltaCounters, round.model, false)
			// 扣除本 turn 中间挂起跳已上报过客户端的用量，防止双重累计触发客户端误 compact
			effCounters := cumulativeUsageCounters{
				inputTokens:     maxZero(deltaUsage.UncachedInputTokens - reported.inputTokens),
				cacheReadTokens: maxZero(deltaUsage.CacheReadTokens - reported.cacheReadTokens),
				outputTokens:    maxZero(deltaUsage.OutputTokens - reported.outputTokens),
				thinkingTokens:  maxZero(deltaUsage.ReasoningTokens - reported.thinkingTokens),
			}

			// 若本跳内部存在多步步进（例如多步工具循环或内置工具重试），result.usage 会累加每一步的 cache_read，
			// 将导致消费端误判单次上下文窗口已满；以最后一步 stepUsage 钳制 input/cache_read 窗口大小。
			if round.hasStepUsage && (round.stepUsage.inputTokens > 0 || round.stepUsage.cacheReadTokens > 0) &&
				effCounters.cacheReadTokens > round.stepUsage.cacheReadTokens {
				stepReceipt := computeAgyUsageReceipt(round.stepUsage, round.model, false)
				effCounters.inputTokens = stepReceipt.UncachedInputTokens
				effCounters.cacheReadTokens = stepReceipt.CacheReadTokens
				if round.stepUsage.outputTokens > effCounters.outputTokens {
					effCounters.outputTokens = round.stepUsage.outputTokens
				}
				if round.stepUsage.thinkingTokens > effCounters.thinkingTokens {
					effCounters.thinkingTokens = round.stepUsage.thinkingTokens
				}
			}

			finalUsage = &edgepb.UsageReceipt{
				UncachedInputTokens: effCounters.inputTokens,
				CacheReadTokens:     effCounters.cacheReadTokens,
				OutputTokens:        effCounters.outputTokens,
				ReasoningTokens:     effCounters.thinkingTokens,
				EngineType:          config.EngineAntigravityCLI,
				UpstreamModel:       round.model,
				UsageAvailable:      true,
			}
		} else {
			finalUsage = computeAgyUsageReceipt(round.stepUsage, round.model, false)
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

func hasNonZeroAgyUsage(u *agyUsagePayload) bool {
	if u == nil {
		return false
	}
	return u.InputTokens > 0 || u.CacheReadTokens > 0 || u.OutputTokens > 0 || u.ThinkingTokens > 0 || u.TotalTokens > 0
}

func isVirtualMCPToolName(tName string) bool {
	lower := strings.ToLower(strings.TrimSpace(tName))
	if lower == "" || lower == "call_mcp_tool" {
		return true
	}
	if strings.HasPrefix(lower, "mcp__td__") || strings.HasPrefix(lower, "td/") || strings.HasPrefix(lower, "td:") || strings.HasPrefix(lower, "mcp(td/") {
		return true
	}
	return false
}

func maxZero(v int32) int32 {
	if v < 0 {
		return 0
	}
	return v
}

func hasNonTextImageBlock(req *edgepb.CanonicalRequest) bool {
	if req == nil {
		return false
	}
	for _, m := range req.Messages {
		if m == nil {
			continue
		}
		for _, b := range m.Blocks {
			if b != nil && strings.EqualFold(strings.TrimSpace(b.Type), "image") {
				return true
			}
		}
	}
	return false
}

func (e *Engine) getOrCreateSession(convKey string, hasTools bool) *agySession {
	now := time.Now()
	var evicted []*agySession

	e.mu.Lock()
	// 1. 先清理已超时且无活跃任务/挂起工具的空闲会话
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
			existing.inFlight = true
			existing.lastUsedAt = now
			if hasTools {
				existing.hasTools = true
			}
			existing.mu.Unlock()
			e.mu.Unlock()
			for _, s := range evicted {
				s.releaseOrClose("Session idle timeout")
			}
			return existing
		}
		existing.mu.Unlock()
		delete(e.sessions, convKey)
		delete(e.sessionsByID, existing.id)
	}

	// 2. 若仍达会话上限，按优先级淘汰 1 个非 inFlight 会话：
	//    无挂起辅助会话 -> 无挂起主会话 -> 最老非 inFlight 会话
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
	sess := &agySession{
		engine:            e,
		id:                sessID,
		convKey:           convKey,
		sandboxDir:        filepath.Join(e.sandboxDir, "s-"+sessID),
		mcpURL:            baseURL + "/" + sessID,
		hasTools:          hasTools,
		dispatchedPending: make(map[string]*pendingMCPTool),
		seenClientCallIDs: make(map[string]bool),
		sseClients:        make(map[*sseClient]bool),
		inFlight:          true,
		lastUsedAt:        now,
	}
	e.sessions[convKey] = sess
	e.sessionsByID[sessID] = sess
	e.mu.Unlock()

	for _, s := range evicted {
		s.releaseOrClose("Session capacity evicted")
	}
	return sess
}

func (e *Engine) pickEvictionCandidateLocked() *agySession {
	type cand struct {
		sess       *agySession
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

func (s *agySession) canEvictIdle(now time.Time, mainTTL, auxTTL time.Duration) bool {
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
			e.sweepIdleOnce(now)
		}
	}
}

func (s *agySession) shouldRecycleStreamJSONLocked(now time.Time, maxAge time.Duration, maxTurns int32) bool {
	if s.procMode != agyProcModeStreamJSON || !s.procRunning || s.cmd == nil {
		return false
	}
	if maxAge > 0 && !s.procStartedAt.IsZero() && now.Sub(s.procStartedAt) >= maxAge {
		return true
	}
	if maxTurns > 0 && s.procTurns >= maxTurns {
		return true
	}
	return false
}

func (s *agySession) canEvictAgedStreamJSON(now time.Time, maxAge time.Duration, maxTurns int32) bool {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.inFlight || len(s.dispatchedPending) > 0 || len(s.queuedTools) > 0 {
		return false
	}
	return s.shouldRecycleStreamJSONLocked(now, maxAge, maxTurns)
}

func (e *Engine) sweepIdleOnce(now time.Time) {
	var expired []*agySession
	var expiredWarm []*acpProcHandle
	e.mu.Lock()
	mainTTL := e.sessionIdleTTL
	auxTTL := e.auxSessionIdleTTL
	_, warmIdleTTL, warmMaxAge, warmMaxSessions := e.warmACPLimitsLocked()
	for k, s := range e.sessions {
		if s.canEvictIdle(now, mainTTL, auxTTL) || s.canEvictAgedStreamJSON(now, warmMaxAge, warmMaxSessions) {
			delete(e.sessions, k)
			delete(e.sessionsByID, s.id)
			expired = append(expired, s)
			continue
		}
		if aged := s.detachAgedIdleACPProc(now, warmMaxAge, warmMaxSessions); aged != nil {
			expiredWarm = append(expiredWarm, aged)
		}
	}
	keptWarm := e.idleACPProcs[:0]
	for _, proc := range e.idleACPProcs {
		if proc == nil || !proc.alive() || proc.authFailed.Load() || (!proc.idleSince.IsZero() && now.Sub(proc.idleSince) >= warmIdleTTL) || proc.shouldRecycle(now, warmMaxAge, warmMaxSessions) {
			if proc != nil {
				expiredWarm = append(expiredWarm, proc)
			}
			continue
		}
		keptWarm = append(keptWarm, proc)
	}
	e.idleACPProcs = keptWarm
	e.mu.Unlock()
	for _, s := range expired {
		s.releaseOrClose("Session idle timeout")
	}
	for _, proc := range expiredWarm {
		proc.forceClose()
	}
	if len(expired) > 0 || len(expiredWarm) > 0 {
		globalWarmACPRegistry.enforceGlobalCap()
		globalWarmACPRegistry.notifyWaiters()
	}
}

func (s *agySession) releaseOrClose(reason string) {
	if proc, lastUsed := s.detachReusableACPProc(); proc != nil {
		s.engine.putWarmACPProc(proc, lastUsed)
	}
	s.close(reason)
}

func (s *agySession) close(reason string) {
	s.mu.Lock()
	if s.closed {
		s.mu.Unlock()
		return
	}
	s.closed = true
	acpProc := s.acpProc
	s.acpProc = nil
	if acpProc != nil {
		acpProc.owner.CompareAndSwap(s, nil)
	}
	cmd := s.cmd
	stdin := s.stdin
	exitCh := s.procExitCh
	s.cmd = nil
	s.stdin = nil
	s.procExitCh = nil
	s.procRunning = false
	s.procMode = agyProcModeNone
	s.acpSessionID = ""
	s.acpPromptRPCID = 0
	pendingRPCs := s.acpPendingRPCs
	s.acpPendingRPCs = nil
	round := s.activeRound
	s.mu.Unlock()

	for id, ch := range pendingRPCs {
		select {
		case ch <- acpRPCResponse{ID: id, Error: &acpRPCError{Code: -1, Message: reason}}:
		default:
		}
	}
	if round != nil {
		round.fail(errors.New(reason))
	}
	s.abortAllPendingTools(reason)
	if acpProc != nil {
		acpProc.forceClose()
	} else {
		gracefulStopAgyProcess(stdin, cmd, exitCh)
	}
	_ = os.RemoveAll(s.sandboxDir)
}

func (e *Engine) hasMatchingPendingTool(convKey string, tailResults []engine.ToolResultItem) bool {
	if convKey == "" || len(tailResults) == 0 {
		return false
	}
	e.mu.Lock()
	sess := e.sessions[convKey]
	e.mu.Unlock()
	if sess == nil {
		return false
	}
	sess.mu.Lock()
	defer sess.mu.Unlock()
	if len(sess.dispatchedPending) == 0 {
		return false
	}
	for _, tr := range tailResults {
		if tr.CallID != "" {
			if _, ok := sess.dispatchedPending[tr.CallID]; ok {
				return true
			}
		}
	}
	return false
}

// Infer 执行单轮 Antigravity (agy) 推理（无工具/多模态会话走热复用 ACP 常驻进程免冷启，带工具纯文本走 stream-json，支持按会话隔离的同槽位多会话真并发）
func (e *Engine) Infer(ctx context.Context, req *edgepb.CanonicalRequest, emit engine.EventEmitter) error {
	if err := e.Start(ctx); err != nil {
		return err
	}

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

	auxMatched := false
	auxKindPreflight := ""
	if !e.hasMatchingPendingTool(convKey, tailResults) {
		if _, kind, _, matched := engine.BuildOptimizedAuxiliaryPrompt(req); matched {
			auxMatched = true
			auxKindPreflight = kind
			// 旁路一次性摘要/标题请求强制隔离至一次性会话，既不覆盖主会话进程缓存，也不在结束后长期驻留
			convKey = fmt.Sprintf("aux:%s:%s", auxKindPreflight, req.RequestID)
		}
	}

	unlockConv, err := e.acquireConvLock(ctx, convKey)
	if err != nil {
		return err
	}
	defer unlockConv()

	unlockSlot, err := e.acquireSlotConcurrency(ctx)
	if err != nil {
		return err
	}
	defer unlockSlot()

	e.activeStreams.Add(1)
	defer e.activeStreams.Add(-1)

	slotSnap := e.slotSnapshot()
	if slotSnap.RhythmJitterMinMs > 0 && slotSnap.RhythmJitterMaxMs >= slotSnap.RhythmJitterMinMs {
		select {
		case <-time.After(time.Duration(slotSnap.RhythmJitterMinMs) * time.Millisecond):
		case <-ctx.Done():
			return ctx.Err()
		}
	}

	effectiveTools := req.Tools
	if auxMatched {
		effectiveTools = nil
	}

	sess := e.getOrCreateSession(convKey, len(effectiveTools) > 0)
	sess.mu.Lock()
	sess.inFlight = true
	sess.lastUsedAt = time.Now()
	sess.recordClientCallIDsLocked(req)
	prevSnap := sess.snapshot
	curProcMode := sess.procMode
	pendingIDs := make(map[string]bool, len(sess.dispatchedPending))
	for extID := range sess.dispatchedPending {
		pendingIDs[extID] = true
	}
	sess.mu.Unlock()

	defer func() {
		sess.mu.Lock()
		sess.inFlight = false
		sess.activeRound = nil
		sess.lastUsedAt = time.Now()
		sess.mu.Unlock()
		if auxMatched {
			e.mu.Lock()
			if cur := e.sessions[convKey]; cur == sess {
				delete(e.sessions, convKey)
				delete(e.sessionsByID, sess.id)
			}
			e.mu.Unlock()
			sess.releaseOrClose("Auxiliary request completed")
		}
		globalWarmACPRegistry.notifyWaiters()
	}()

	match := engine.EvaluatePrefixMatch(prevSnap, req, pendingIDs)

	var stopSeqs []string
	if req.Sampling != nil {
		stopSeqs = req.Sampling.StopSequences
	}

	round := &agyRound{
		sess:           sess,
		requestID:      req.RequestID,
		model:          req.Model,
		emit:           emit,
		stopFilter:      engine.NewStopSequenceFilter(stopSeqs),
		acpFirstFrameCh: make(chan struct{}),
		acpErrDetector:  &acpExecutorErrorDetector{},
		usageWait:       e.toolUsageWaitSnapshot(),
		usageReadyCh:   make(chan struct{}),
		abortCh:        make(chan struct{}),
		doneCh:         make(chan error, 1),
	}

	// Case A: 命中挂起中的虚拟 MCP 工具回填 (tool_resume)
	if match.Mode == engine.MatchToolResume {
		e.mu.Lock()
		batchDebounce := e.toolBatchDebounce
		fastResumeWindow := e.toolResumeFastWindow
		e.mu.Unlock()

		deliveredCallIDs := make(map[string]bool, len(match.MatchedToolResults))
		for _, tr := range match.MatchedToolResults {
			if id := strings.TrimSpace(tr.CallID); id != "" {
				deliveredCallIDs[id] = true
			}
		}

		newToolsSig := engine.ComputeToolsSignature(req.Tools)
		sess.mu.Lock()
		if sess.procMode == agyProcModeACP {
			round.acpMode = true
			round.acpErrDetector = &acpExecutorErrorDetector{}
		}
		toolsChanged := len(req.Tools) > 0 && sess.currentToolsSig != "" && sess.currentToolsSig != newToolsSig
		if len(req.Tools) > 0 {
			sess.currentTools = req.Tools
			sess.currentToolsSig = newToolsSig
		}
		round.mu.Lock()
		round.isToolResume = true
		round.fastResumeWindow = fastResumeWindow
		round.resumedAt = time.Now()
		sess.activeRound = round
		sess.snapshot = engine.BuildSnapshot(req)
		queued := sess.queuedTools
		sess.queuedTools = nil
		if len(queued) > 0 {
			round.fromQueuedTools = true
			if round.firstToolAt.IsZero() {
				round.firstToolAt = round.resumedAt
			}
			if !round.settled {
				round.markACPFirstFrameSeenLocked()
				round.capturedTools = append(round.capturedTools, queued...)
				round.scheduleFlushLocked(batchDebounce)
			}
		}
		round.mu.Unlock()
		sess.mu.Unlock()

		if toolsChanged {
			sess.notifyToolsListChanged()
		}

		log.Printf("[agy:%s] req=%s conv=%.12s sess=%s mode=%s acp=%v resume=%d queued=%d tools_changed=%v",
			slotSnap.SlotID, req.RequestID, convKey, sess.id, match.Mode, round.acpMode, len(match.MatchedToolResults), len(queued), toolsChanged)

		var resumeProc *acpProcHandle
		var resumeLogCursor acpLogCursor
		if round.acpMode {
			sess.mu.Lock()
			resumeProc = sess.acpProc
			sess.mu.Unlock()
			resumeLogCursor = captureACPLogCursor(resumeProc)
		}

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
		var stopWatchdog func()
		if round.acpMode && resumeProc != nil {
			stopWatchdog = e.startACPPreFirstFrameWatchdog(ctx, sess, round, resumeProc, resumeLogCursor)
		}
		err := sess.waitRound(ctx, round)
		if stopWatchdog != nil {
			stopWatchdog()
		}
		if resumeProc != nil && resumeProc.fastFailed.Load() {
			sess.detachACPProcIfMatches(resumeProc)
			go resumeProc.forceClose()
		}
		if err != nil && round.acpMode && errors.Is(err, context.Canceled) {
			sess.sendACPCancel()
		}
		round.mu.Lock()
		emittedErr := round.emittedError
		lastErrMsg := round.lastErrMsg
		round.mu.Unlock()
		sess.mu.Lock()
		if err == nil && !emittedErr {
			sess.lastFailedToolResume = nil
		} else if !errors.Is(err, context.Canceled) &&
			sess.procRunning && !sess.forceAuthRestart &&
			len(sess.dispatchedPending) == 0 && len(sess.queuedTools) == 0 &&
			len(deliveredCallIDs) > 0 {
			if lastErrMsg == "" && err != nil {
				lastErrMsg = err.Error()
			}
			sess.lastFailedToolResume = &failedToolResumeState{
				callIDs:      deliveredCallIDs,
				errMsg:       lastErrMsg,
				failedAt:     time.Now(),
				retryAttempt: 0,
			}
		}
		sess.mu.Unlock()
		return err
	}

	// 若上一跳 tool_resume 在交付 tool_result 后因上游瞬态错误失败（502/429/400 等），
	// 客户端紧接着原样重试同一请求时 pending 已被消费，直接走 MatchDiverged 会强杀热进程导致长上下文清零。
	// 当常驻进程仍存活且尾部 tool_result callID 精确命中上一跳失败集合时，优先在热会话内续跑一次；
	// 若热续跑仍失败，第 2 次重试将自动退回 MatchDiverged 清盘重建，避免死循环。
	warmRetryToolResume := false
	if match.Mode == engine.MatchDiverged && len(tailResults) > 0 {
		if prevErr, ok := sess.tryMatchWarmRetryToolResume(tailResults, time.Now()); ok {
			warmRetryToolResume = true
			warmPrompt := "[System notice: The previous generation attempt failed with a transient upstream error after the latest tool result(s) were already delivered. All prior conversation context and tool outputs remain intact. Please continue directly from the latest tool result(s) without repeating completed reads or steps.]"
			if extra := strings.TrimSpace(engine.ExtractTailToolUserTexts(req)); extra != "" {
				warmPrompt = warmPrompt + "\n\n" + extra
			}
			match = engine.PrefixMatchResult{
				Mode:                engine.MatchIncrementalTurn,
				IncrementalUserText: warmPrompt,
			}
			log.Printf("[agy:%s] req=%s conv=%.12s sess=%s warm_retry_tool_resume=true matched_calls=%d prev_err=%q",
				slotSnap.SlotID, req.RequestID, convKey, sess.id, len(tailResults), prevErr)
		}
	}

	// 若本会话自身存在未消费的挂起工具但客户端已分叉，仅释放本会话的旧挂起
	sess.abortAllPendingTools("Cancelled by client")

	clientHint := engine.ExtractClientWorkspaceHint(req, sess.sandboxDir, e.sandboxDir)
	newToolsSig := engine.ComputeToolsSignature(effectiveTools)
	hasImages := hasNonTextImageBlock(req)
	e.mu.Lock()
	forceSJ := e.forceStreamJSONForText
	_, _, streamMaxAge, streamMaxTurns := e.warmACPLimitsLocked()
	e.mu.Unlock()
	wantACP := hasImages || curProcMode == agyProcModeACP || (len(effectiveTools) == 0 && !forceSJ)

	sess.mu.Lock()
	hadTools := len(sess.currentTools) > 0
	toolsChanged := sess.currentToolsSig != "" && sess.currentToolsSig != newToolsSig
	needCleanProcess := (match.Mode == engine.MatchNew || match.Mode == engine.MatchDiverged) && sess.procUsed
	if !warmRetryToolResume {
		sess.lastFailedToolResume = nil
	}
	if !wantACP && sess.shouldRecycleStreamJSONLocked(time.Now(), streamMaxAge, streamMaxTurns) {
		needCleanProcess = true
	}
	if wantACP && curProcMode == agyProcModeStreamJSON {
		// 纯文本会话中途开始传图：必须清理旧 stream-json 进程并升级为 ACP 全量重放历史
		needCleanProcess = true
	}
	if wantACP && curProcMode == agyProcModeACP && !hadTools && len(effectiveTools) > 0 {
		// 无工具 ACP 对话中途新增工具：需要重建 ACP session/new 以注入 mcpServers
		needCleanProcess = true
	}
	sess.clientHint = clientHint
	sess.currentTools = effectiveTools
	sess.currentToolsSig = newToolsSig
	sess.snapshot = engine.BuildSnapshot(req)
	sess.reportedInTurn = cumulativeUsageCounters{}
	sess.mu.Unlock()

	var effort string
	if req.Reasoning != nil && req.Reasoning.Effort != "" {
		effort = req.Reasoning.Effort
	}

	resolvedModel, resolvedEffort := ResolveAntigravityModelAndEffort(req.Model, effort)
	round.model = resolvedModel

	if wantACP {
		err := e.inferACP(ctx, req, sess, round, match, clientHint, resolvedModel, resolvedEffort, needCleanProcess, toolsChanged)
		round.mu.Lock()
		emittedErr := round.emittedError
		round.mu.Unlock()
		sess.mu.Lock()
		if err != nil {
			if !sess.procUsed {
				sess.snapshot = prevSnap
			}
		} else if !emittedErr {
			sess.lastFailedToolResume = nil
		}
		sess.mu.Unlock()
		return err
	}

	restarted, err := sess.ensureProcess(ctx, resolvedModel, resolvedEffort, needCleanProcess)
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

	if !restarted && toolsChanged {
		sess.notifyToolsListChanged()
	}

	e.mu.Lock()
	maxPromptBytes := e.maxPromptBytes
	e.mu.Unlock()

	needFullReplay := match.Mode == engine.MatchNew || match.Mode == engine.MatchDiverged || restarted
	promptText := match.IncrementalUserText
	auxKind := ""
	auxOrigBytes := 0
	if needFullReplay {
		if optPrompt, kind, origBytes, matched := engine.BuildOptimizedAuxiliaryPrompt(req); matched {
			auxKind = kind
			auxOrigBytes = origBytes
			if maxPromptBytes > 0 && len(optPrompt) > maxPromptBytes {
				optPrompt = engine.CompactMiddleUTF8(optPrompt, maxPromptBytes, "\n...[aux prompt compacted]...\n")
			}
			promptText = optPrompt
		} else {
			rawSys := engine.StripVolatileSystemLines(engine.ExtractSystemText(req))
			sysPrompt := engine.BuildWorkspaceAlignPrompt(rawSys, clientHint, len(req.Tools) > 0)
			if bridge := engine.BuildAntigravityToolBridgePrompt(req.Tools); bridge != "" {
				if strings.TrimSpace(sysPrompt) != "" {
					sysPrompt = sysPrompt + "\n\n" + bridge
				} else {
					sysPrompt = bridge
				}
			}
			if maxPromptBytes > 0 {
				var histBudget int
				sysPrompt, histBudget = fitReplayBudgetedSystemPrompt(sysPrompt, maxPromptBytes)
				var baseHistory string
				if sysPrompt != "" {
					baseHistory = engine.FormatHistoryReplayPromptWithBudget(req, histBudget)
					promptText = "[System Instructions]\n" + sysPrompt + "\n\n" + baseHistory
				} else {
					promptText = engine.FormatHistoryReplayPromptWithBudget(req, histBudget)
				}
			} else {
				baseHistory := engine.FormatHistoryReplayPrompt(req)
				if sysPrompt != "" {
					promptText = "[System Instructions]\n" + sysPrompt + "\n\n" + baseHistory
				} else {
					promptText = baseHistory
				}
			}
		}
	} else if maxPromptBytes > 0 && len(promptText) > maxPromptBytes {
		promptText = engine.CompactMiddleUTF8(promptText, maxPromptBytes, "\n...[prompt compacted to fit antigravity input limit]...\n")
	}

	if auxKind != "" {
		log.Printf("[agy:%s] req=%s conv=%.12s sess=%s mode=%s aux=%s orig_bytes=%d prompt_bytes=%d model=%s/%s clean=%v restarted=%v",
			slotSnap.SlotID, req.RequestID, convKey, sess.id, match.Mode, auxKind, auxOrigBytes, len(promptText), resolvedModel, resolvedEffort, needCleanProcess, restarted)
	} else {
		log.Printf("[agy:%s] req=%s conv=%.12s sess=%s mode=%s reason=%q model=%s/%s clean=%v restarted=%v tools=%d tools_changed=%v prompt_bytes=%d",
			slotSnap.SlotID, req.RequestID, convKey, sess.id, match.Mode, match.DivergedReason, resolvedModel, resolvedEffort, needCleanProcess, restarted, len(req.Tools), toolsChanged, len(promptText))
	}

	if err := sess.writeStreamJSONUserFrame(promptText); err != nil {
		sess.mu.Lock()
		sess.snapshot = prevSnap
		sess.mu.Unlock()
		return fmt.Errorf("antigravity: 写入 stream-json user 帧失败: %w", err)
	}

	waitErr := sess.waitRound(ctx, round)
	round.mu.Lock()
	emittedErr := round.emittedError
	round.mu.Unlock()
	if waitErr == nil && !emittedErr {
		sess.mu.Lock()
		sess.lastFailedToolResume = nil
		sess.mu.Unlock()
	}
	return waitErr
}

func (s *agySession) tryMatchWarmRetryToolResume(tailResults []engine.ToolResultItem, now time.Time) (string, bool) {
	if len(tailResults) == 0 {
		return "", false
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	st := s.lastFailedToolResume
	if st == nil || !s.procRunning || s.forceAuthRestart || len(s.dispatchedPending) > 0 || len(s.queuedTools) > 0 {
		return "", false
	}
	if st.retryAttempt > 0 || now.Sub(st.failedAt) > DefaultFailedToolResumeTTL {
		return "", false
	}
	if !sameToolResultCallIDs(st.callIDs, tailResults) {
		return "", false
	}
	st.retryAttempt++
	return st.errMsg, true
}

func sameToolResultCallIDs(saved map[string]bool, tailResults []engine.ToolResultItem) bool {
	if len(saved) == 0 || len(tailResults) == 0 {
		return false
	}
	seen := make(map[string]bool, len(tailResults))
	for _, tr := range tailResults {
		id := strings.TrimSpace(tr.CallID)
		if id == "" {
			continue
		}
		if !saved[id] {
			return false
		}
		seen[id] = true
	}
	return len(seen) == len(saved) && len(seen) > 0
}

// fitReplayBudgetedSystemPrompt 按 35% 软上限约束系统提示词体积，确保至少 65% 配额留给对话历史，
// 且历史预算始终为正值避免意外退化为无预算全量展开。
func fitReplayBudgetedSystemPrompt(sysPrompt string, maxPromptBytes int) (string, int) {
	if maxPromptBytes <= 0 {
		return sysPrompt, 0
	}
	if strings.TrimSpace(sysPrompt) == "" {
		return "", maxPromptBytes
	}
	maxSysBytes := (maxPromptBytes * 35) / 100
	if maxSysBytes < 1024 {
		maxSysBytes = maxPromptBytes / 2
	}
	if len(sysPrompt) > maxSysBytes {
		sysPrompt = engine.CompactMiddleUTF8(sysPrompt, maxSysBytes, "\n...[system instructions compacted]...\n")
	}
	histBudget := maxPromptBytes - len("[System Instructions]\n") - len(sysPrompt) - 2
	if histBudget < 1024 {
		histBudget = 1024
	}
	return sysPrompt, histBudget
}

func (s *agySession) writeStreamJSONUserFrame(text string) error {
	if strings.TrimSpace(text) == "" {
		text = "Hello"
	}
	frame := map[string]any{
		"event": "user",
		"message": map[string]any{
			"content": text,
		},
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
		s.procTurns++
	}
	s.mu.Unlock()
	if stdin == nil {
		return errors.New("antigravity: stdin 不可用")
	}
	s.stdinMu.Lock()
	_, err = stdin.Write(raw)
	s.stdinMu.Unlock()
	return err
}

func (s *agySession) waitRound(ctx context.Context, round *agyRound) error {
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
	e.mu.Lock()
	slotCopy := e.slot
	e.mu.Unlock()
	maxConc := int32(slotCopy.MaxConcurrency)
	if maxConc <= 0 {
		maxConc = 1
	}
	return engine.SlotRuntimeState{
		SlotID:          slotCopy.SlotID,
		EngineType:      config.EngineAntigravityCLI,
		CapabilityTier:  config.TierL1,
		Models:          slotCopy.Models,
		Status:          h.Status,
		ActiveStreams:   h.ActiveStreams,
		MaxConcurrency:  maxConc,
		SoftCapPercent:  int32(slotCopy.SoftCapPercent),
		BuiltinAttempts: e.builtinAttempts.Load(),
		RewrittenPaths:  e.rewrittenPaths.Load(),
	}
}

// UpdateSlotConfig 将热编辑后的槽位配置同步到运行中的 Antigravity 引擎
func (e *Engine) UpdateSlotConfig(slot config.SlotConfig) {
	slot.ApplyDefaults()
	maxConc := slot.MaxConcurrency
	if maxConc <= 0 {
		maxConc = 1
	}
	e.mu.Lock()
	e.slot = slot
	if !e.maxSessionsCustom {
		targetSess := DefaultMaxSessions
		if maxConc*2 > targetSess {
			targetSess = maxConc * 2
		}
		e.maxSessions = targetSess
	}
	e.mu.Unlock()

	e.slotConcMu.Lock()
	e.slotMaxConc = maxConc
	e.wakeSlotWaitersLocked()
	e.slotConcMu.Unlock()
}

// ReloadCredentials 实现 engine.CredentialReloader：关闭空闲中的 agy 常驻会话与备用 ACP 进程，使重新登录或代理变更立即生效。
func (e *Engine) ReloadCredentials(ctx context.Context, force bool) (bool, error) {
	_ = ctx
	if force {
		e.credEpoch.Add(1)
	}
	curCredEpoch := e.credEpoch.Load()
	e.mu.Lock()
	if e.closed {
		e.mu.Unlock()
		return false, errors.New("antigravity: 引擎已关闭")
	}
	curAuthFP := auth.AgyAuthFingerprint(e.slot.HomeDir)
	curProxy := strings.TrimSpace(e.slot.ProxyURL)
	var toClose []*agySession
	for k, s := range e.sessions {
		s.mu.Lock()
		idle := !s.inFlight
		stale := force || (s.procRunning && (s.procAgyAuthFP != curAuthFP || s.procProxy != curProxy || s.procCredEpoch != curCredEpoch || s.forceAuthRestart))
		s.mu.Unlock()
		if idle && stale {
			toClose = append(toClose, s)
			delete(e.sessions, k)
			delete(e.sessionsByID, s.id)
		}
	}
	var warmToClose []*acpProcHandle
	keptWarm := e.idleACPProcs[:0]
	for _, proc := range e.idleACPProcs {
		if proc == nil || force || !proc.alive() || proc.authFailed.Load() || proc.authFP != curAuthFP || proc.proxy != curProxy || proc.credEpoch != curCredEpoch {
			if proc != nil {
				warmToClose = append(warmToClose, proc)
			}
			continue
		}
		keptWarm = append(keptWarm, proc)
	}
	e.idleACPProcs = keptWarm
	e.mu.Unlock()

	for _, s := range toClose {
		s.close("Credentials updated; reloading session")
	}
	for _, proc := range warmToClose {
		proc.forceClose()
	}
	if force || len(toClose) > 0 || len(warmToClose) > 0 {
		e.lastErr.Store("")
		return true, nil
	}
	return false, nil
}

func (e *Engine) Close() error {
	globalWarmACPRegistry.unregister(e)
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
	sessions := make([]*agySession, 0, len(e.sessions))
	for k, s := range e.sessions {
		sessions = append(sessions, s)
		delete(e.sessions, k)
	}
	for k := range e.sessionsByID {
		delete(e.sessionsByID, k)
	}
	warmProcs := append([]*acpProcHandle(nil), e.idleACPProcs...)
	e.idleACPProcs = nil
	e.mu.Unlock()

	for _, s := range sessions {
		s.close("Engine closed")
	}
	for _, proc := range warmProcs {
		proc.forceClose()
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
