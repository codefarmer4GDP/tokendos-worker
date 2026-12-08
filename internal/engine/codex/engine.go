package codex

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
	"os"
	"os/exec"
	"path/filepath"
	"regexp"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"time"
	"unicode/utf8"

	"github.com/codefarmer4GDP/tokendos-worker/internal/auth"
	"github.com/codefarmer4GDP/tokendos-worker/internal/config"
	"github.com/codefarmer4GDP/tokendos-worker/internal/engine"
	edgepb "github.com/codefarmer4GDP/tokendos-worker/internal/proto"
	tdruntime "github.com/codefarmer4GDP/tokendos-worker/internal/runtime"
	"github.com/codefarmer4GDP/tokendos-worker/internal/sanitize"
)

const (
	DefaultToolBatchDebounce = 40 * time.Millisecond
	DefaultToolUsageWait     = 1500 * time.Millisecond
	DefaultOrphanToolTTL     = 120 * time.Second
	DefaultRPCTimeout        = 30 * time.Second
	// codex_core::responses_retry 内部退避超过该阈值时立即中止当前 turn，避免单请求静默挂起数百秒
	longRetryBackoffAbortSec = 15.0
)

var (
	reANSI                = regexp.MustCompile(`\x1b\[[0-9;]*[a-zA-Z]`)
	reStderrRetryTurnID   = regexp.MustCompile(`\bturn_id=([^\s]+)`)
	reStderrRetryDelaySec = regexp.MustCompile(`\bin\s+(\d+(?:\.\d+)?)s\)`)
)

// extraDisableFeatures 针对新版 codex-cli（如 0.172+）额外需要禁用的内置工具/宿主特性；
// 启动前会通过 `codex features list` 探测当前二进制实际支持的特性集合再附加，避免旧版报 Unknown feature flag。
var extraDisableFeatures = []string{
	"code_mode_host",
	"code_mode",
	"code_mode_only",
	"multi_agent",
	"multi_agent_v2",
	"plugins",
	"skill_search",
	"goals",
	"image_generation",
	"view_image",
	"default_mode_request_user_input",
}

// codexReservedBuiltinTopTools Codex app-server 无法通过 feature flag 完全移除的残余内置顶层工具；
// 当客户端声明同名顶层工具时，在 wire 层自动做别名映射，回调 item/tool/call 时无损还原，避免被 registry 跳过。
var codexReservedBuiltinTopTools = map[string]bool{
	"request_user_input": true,
}

// DefaultRequiredArgs Codex App Server 防越权必选启动参数
func DefaultRequiredArgs() []string {
	return []string{
		"app-server",
		"--stdio",
		"--disable", "shell_tool",
		"--disable", "unified_exec",
		"--disable", "browser_use",
		"--disable", "computer_use",
		"--disable", "apps",
		"--disable", "sleep_tool",
		"--disable", "tool_suggest",
		"--disable", "js_repl",
		"-c", `web_search="disabled"`,
	}
}

// LateUsageCallback 当 120s 孤儿超时中断后延迟收到 rawResponse/completed 时触发补报
type LateUsageCallback func(requestID string, usage *edgepb.UsageReceipt)

type pendingRPC struct {
	resCh chan json.RawMessage
	errCh chan error
}

type pendingToolCall struct {
	rpcID          any
	engineCallID   string
	externalCallID string
	toolName       string
	namespace      string
	sanitizedArgs  string
	turnID         string
	requestID      string
	orphanTimer    *time.Timer
}

type codexToolKey struct {
	namespace string
	name      string
}

type codexToolAliasMap struct {
	wireToOrigNS   map[string]string
	wireToOrigTool map[codexToolKey]codexToolKey
}

func (m *codexToolAliasMap) hasAliases() bool {
	return m != nil && (len(m.wireToOrigNS) > 0 || len(m.wireToOrigTool) > 0)
}

type codexSession struct {
	convKey           string
	threadID          string
	threadModel       string
	threadServiceTier string
	clientHint        string
	snapshot          *engine.ConversationSnapshot
	currentTools      []*edgepb.ToolDef
	toolAliases       *codexToolAliasMap
	pendingTool       map[string]*pendingToolCall // externalCallID -> pendingToolCall
	activeTurn        *turnRound
}

func (s *codexSession) resolveOriginalTool(wireNS, wireTool string) (string, string) {
	if s == nil || s.toolAliases == nil {
		return wireNS, wireTool
	}
	if orig, ok := s.toolAliases.wireToOrigTool[codexToolKey{namespace: wireNS, name: wireTool}]; ok {
		return orig.namespace, orig.name
	}
	if wireNS != "" {
		if origNS, ok := s.toolAliases.wireToOrigNS[wireNS]; ok {
			return origNS, wireTool
		}
	}
	return wireNS, wireTool
}

type turnRound struct {
	mu                   sync.Mutex
	slotID               string
	turnID               string
	requestID            string
	model                string
	requestedServiceTier string
	responseServiceTier  string
	startedAt            time.Time
	firstDeltaAt         time.Time
	session              *codexSession
	emit                 engine.EventEmitter
	seq                  uint64
	stopFilter           *engine.StopSequenceFilter
	capturedTools        []*pendingToolCall
	debounceTimer        *time.Timer
	usageWait            time.Duration
	usageReadyCh         chan struct{}
	usageReadyClosed     bool
	abortCh              chan struct{}
	abortClosed          bool
	flushingTools        bool
	lastUsage            *edgepb.UsageReceipt
	tempFiles            []string
	settled              bool
	doneCh               chan error
}

func (r *turnRound) signalUsageReadyLocked() {
	if r.usageReadyCh != nil && !r.usageReadyClosed {
		r.usageReadyClosed = true
		close(r.usageReadyCh)
	}
}

func (r *turnRound) signalAbortLocked() {
	if r.abortCh != nil && !r.abortClosed {
		r.abortClosed = true
		close(r.abortCh)
	}
}

func (r *turnRound) markFirstDeltaLocked() {
	if r.firstDeltaAt.IsZero() {
		r.firstDeltaAt = time.Now()
	}
}

func (r *turnRound) logSummaryLocked(outcome string) {
	if r.startedAt.IsZero() {
		return
	}
	now := time.Now()
	totalMs := now.Sub(r.startedAt).Milliseconds()
	ttftMs := int64(-1)
	if !r.firstDeltaAt.IsZero() {
		ttftMs = r.firstDeltaAt.Sub(r.startedAt).Milliseconds()
	}
	model := r.model
	threadTier := ""
	if r.session != nil {
		if model == "" {
			model = r.session.threadModel
		}
		threadTier = r.session.threadServiceTier
	}
	if r.lastUsage != nil && r.lastUsage.UpstreamModel != "" {
		model = r.lastUsage.UpstreamModel
	}
	var inTokens, cachedTokens, outTokens, reasonTokens int32
	if r.lastUsage != nil {
		inTokens = r.lastUsage.UncachedInputTokens + r.lastUsage.CacheReadTokens + r.lastUsage.CacheWrite5mTokens + r.lastUsage.CacheWrite1hTokens
		cachedTokens = r.lastUsage.CacheReadTokens
		outTokens = r.lastUsage.OutputTokens
		reasonTokens = r.lastUsage.ReasoningTokens
	}
	reqTier := r.requestedServiceTier
	if reqTier == "" {
		reqTier = "inherit"
	}
	if threadTier == "" {
		threadTier = "-"
	}
	respTier := r.responseServiceTier
	if respTier == "" {
		respTier = "-"
	}
	log.Printf("[codex:%s] req=%s outcome=%s model=%s req_tier=%s thread_tier=%s resp_tier=%s ttft_ms=%d total_ms=%d in_tokens=%d cached_tokens=%d out_tokens=%d reason_tokens=%d",
		r.slotID, r.requestID, outcome, model, reqTier, threadTier, respTier, ttftMs, totalMs, inTokens, cachedTokens, outTokens, reasonTokens)
}

func (r *turnRound) nextSeqLocked() uint64 {
	r.seq++
	return r.seq
}

type convLockEntry struct {
	sem     chan struct{}
	waiters int
}

// Engine 常驻 codex app-server --stdio 边缘推理引擎
type Engine struct {
	slot              config.SlotConfig
	sandboxDir        string
	codexHomeDir      string
	toolBatchDebounce time.Duration
	toolUsageWait       time.Duration
	orphanToolTTL       time.Duration
	rpcTimeout          time.Duration
	onLateUsage         LateUsageCallback
	onRateLimitsUpdated RateLimitsCallback

	startMu    sync.Mutex // 串行化冷启动 codex app-server，避免多并发首次请求重复拉起子进程
	writeMu    sync.Mutex // 串行化写入 stdin，避免多并发 JSON-RPC 帧交叉
	authSyncMu sync.Mutex // 串行化 auth.json 在槽位目录与沙箱 CODEX_HOME 间的双向持久化同步
	slotAuthSrcPath    string
	lastSyncedAuthHash string

	mu                 sync.Mutex
	cmd                *exec.Cmd
	stdin              io.WriteCloser
	procExitCh         chan struct{}
	started            bool
	closed             bool
	serviceTierTouched bool
	rpcSeq             int64
	pendingRPCs     map[string]*pendingRPC
	activeTurns     map[string]*turnRound   // turnID -> turnRound
	earlyNotifs     map[string][]rpcMessage // turnID -> notifications arrived before turn/start return
	orphanTurnReqID map[string]string       // turnID -> requestID (用于孤儿超时后延迟到达的 rawResponse/completed 补报)
	sessions        map[string]*codexSession
	convLocks       map[string]*convLockEntry // 按 convKey 串行同会话请求（支持 ctx.Done 取消），不同会话可按 MaxConcurrency 真并发
	callIDMapper    *sanitize.CallIDMapper

	activeStreams     atomic.Int32
	authReloadPending atomic.Bool
	builtinAttempts   atomic.Int64
	rewrittenPaths    atomic.Int64
	lastErr           atomic.Value
}

type rpcMessage struct {
	JSONRPC string          `json:"jsonrpc"`
	ID      any             `json:"id,omitempty"`
	Method  string          `json:"method,omitempty"`
	Params  json.RawMessage `json:"params,omitempty"`
	Result  json.RawMessage `json:"result,omitempty"`
	Error   *struct {
		Code    int    `json:"code"`
		Message string `json:"message"`
	} `json:"error,omitempty"`
}

func New(slot config.SlotConfig) *Engine {
	slot.ApplyDefaults()
	baseTmp := filepath.Join(os.TempDir(), "tokendos-sandbox", slot.SlotID)
	return &Engine{
		slot:              slot,
		sandboxDir:        filepath.Join(baseTmp, "cwd"),
		codexHomeDir:      filepath.Join(baseTmp, "codex_home"),
		toolBatchDebounce: DefaultToolBatchDebounce,
		toolUsageWait:     DefaultToolUsageWait,
		orphanToolTTL:     DefaultOrphanToolTTL,
		rpcTimeout:        DefaultRPCTimeout,
		pendingRPCs:       make(map[string]*pendingRPC),
		activeTurns:       make(map[string]*turnRound),
		earlyNotifs:       make(map[string][]rpcMessage),
		orphanTurnReqID:   make(map[string]string),
		sessions:          make(map[string]*codexSession),
		convLocks:         make(map[string]*convLockEntry),
		callIDMapper:      sanitize.NewCallIDMapper(),
	}
}

func (e *Engine) acquireConvLock(ctx context.Context, convKey string) (func(), error) {
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	e.mu.Lock()
	if e.convLocks == nil {
		e.convLocks = make(map[string]*convLockEntry)
	}
	entry := e.convLocks[convKey]
	if entry == nil {
		entry = &convLockEntry{sem: make(chan struct{}, 1)}
		e.convLocks[convKey] = entry
	}
	entry.waiters++
	e.mu.Unlock()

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

func (e *Engine) releaseConvWaiter(convKey string, entry *convLockEntry) {
	e.mu.Lock()
	entry.waiters--
	if entry.waiters <= 0 && e.convLocks[convKey] == entry {
		delete(e.convLocks, convKey)
	}
	e.mu.Unlock()
}

// SetTimers 供单元测试覆盖微批窗口与孤儿超时时间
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

// SetToolUsageWait 供单元测试覆盖挂起工具轮等待 rawResponse/completed 的最大窗口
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

// RateLimitsCallback 收到 codex app-server 推送 account/rateLimits/updated 通知时的回调
type RateLimitsCallback func(slotID string, rawParams json.RawMessage)

// SetLateUsageCallback 设置孤儿超时后延迟到达的 UsageReceipt 补报回调
func (e *Engine) SetLateUsageCallback(cb LateUsageCallback) {
	e.mu.Lock()
	defer e.mu.Unlock()
	e.onLateUsage = cb
}

// SetOnRateLimitsUpdated 设置被动接收 account/rateLimits/updated 通知的回调
func (e *Engine) SetOnRateLimitsUpdated(cb RateLimitsCallback) {
	e.mu.Lock()
	defer e.mu.Unlock()
	e.onRateLimitsUpdated = cb
}

// CallRPC 通过常驻 codex app-server --stdio 执行原生 JSON-RPC 请求（如 account/read、account/rateLimits/read、model/list）
func (e *Engine) CallRPC(ctx context.Context, method string, params any) (json.RawMessage, error) {
	if err := e.ensureReadyWithFreshAuth(ctx); err != nil {
		return nil, err
	}
	res, err := e.sendRPC(ctx, method, params)
	e.syncAuthBackToSlotHome()
	return res, err
}

// SandboxDir 返回当前槽位空只读沙箱工作目录
func (e *Engine) SandboxDir() string {
	return e.sandboxDir
}

// UpdateSlotConfig 将热编辑后的槽位配置同步到运行中的 Codex 引擎，使 FAST 模式等选项立即对后续请求生效；
// 若代理配置发生变更，则标记常驻进程需要重载以使新环境变量生效。
func (e *Engine) UpdateSlotConfig(slot config.SlotConfig) {
	slot.ApplyDefaults()
	e.mu.Lock()
	prevFast := e.slot.FastMode
	prevProxy := strings.TrimSpace(e.slot.ProxyURL)
	e.slot = slot
	if prevFast || slot.FastMode {
		e.serviceTierTouched = true
	}
	if prevProxy != strings.TrimSpace(slot.ProxyURL) {
		e.authReloadPending.Store(true)
	}
	e.mu.Unlock()
}

// readSlotAuthSnapshot 读取槽位持久目录下的 auth.json 路径、原始内容与 SHA-256 摘要（含防截断自愈保护）。
func readSlotAuthSnapshot(slot config.SlotConfig) (srcPath string, data []byte, hash string) {
	home := strings.TrimSpace(slot.HomeDir)
	if home == "" {
		return "", nil, ""
	}
	candidates := []string{
		filepath.Join(home, ".codex", "auth.json"),
		filepath.Join(home, "auth.json"),
	}
	for _, src := range candidates {
		if b, _, err := auth.GuardJSONCredentialFile(src, auth.HasCodexOAuthRT); err == nil && len(b) > 0 {
			sum := sha256.Sum256(b)
			return src, b, hex.EncodeToString(sum[:])
		}
	}
	return filepath.Join(home, ".codex", "auth.json"), nil, ""
}

// hasExternalAuthChanged 检测槽位持久目录中的 auth.json 是否已被外部登录/导入更新。
func (e *Engine) hasExternalAuthChanged() bool {
	slot := e.slotSnapshot()
	if strings.TrimSpace(slot.HomeDir) == "" {
		return false
	}
	_, data, diskHash := readSlotAuthSnapshot(slot)
	if len(data) == 0 || diskHash == "" {
		return false
	}
	e.authSyncMu.Lock()
	lastHash := e.lastSyncedAuthHash
	e.authSyncMu.Unlock()
	return diskHash != lastHash
}

// ReloadCredentials 实现 engine.CredentialReloader：当外部重新登录（如 codex login --device-auth）或
// 代理变更后，自动重启常驻 codex app-server 子进程以加载最新 auth.json，无需手动停用再启用槽位。
// 若当前仍有在途推理流，则记录挂起重载标记，待在途流结束后自动重启，不中断进行中的请求。
func (e *Engine) ReloadCredentials(ctx context.Context, force bool) (bool, error) {
	if ctx == nil {
		ctx = context.Background()
	}
	e.startMu.Lock()
	defer e.startMu.Unlock()

	e.mu.Lock()
	closed := e.closed
	started := e.started && e.cmd != nil
	e.mu.Unlock()
	if closed {
		return false, errors.New("codex: 引擎已关闭")
	}

	changed := force || e.authReloadPending.Load() || e.hasExternalAuthChanged()
	if !changed {
		return false, nil
	}

	if !started {
		// 尚未启动过子进程（或已停止），无需提前冷启动；清掉挂起标记与旧错误，待下次推理或 RPC 时直接按最新 auth.json 启动
		e.authReloadPending.Store(false)
		e.lastErr.Store("")
		return true, nil
	}

	if e.activeStreams.Load() > 0 {
		// 仍有在途推理流，先打标延迟到流结束或下一次空闲请求时切换，避免中断活跃请求
		e.authReloadPending.Store(true)
		return false, nil
	}

	// 若非外部重新登录触发的重载（如仅切换代理或强制热重启），先把沙箱内已轮换的新 Refresh Token 同步回持久目录，再重启子进程
	if !e.hasExternalAuthChanged() {
		e.syncAuthBackToSlotHome()
	}

	e.stopSubprocessForReloadLocked()
	e.authReloadPending.Store(false)
	if err := e.startLocked(ctx); err != nil {
		return true, err
	}
	return true, nil
}

// stopSubprocessForReloadLocked 终止旧的常驻 codex app-server 进程并清理旧会话状态（严禁把旧沙箱 auth.json 回写覆盖新凭据）。
// 调用方必须持有 e.startMu。
func (e *Engine) stopSubprocessForReloadLocked() {
	e.mu.Lock()
	oldCmd := e.cmd
	oldStdin := e.stdin
	oldExitCh := e.procExitCh
	e.cmd = nil
	e.stdin = nil
	e.procExitCh = nil
	e.started = false
	for id, p := range e.pendingRPCs {
		delete(e.pendingRPCs, id)
		select {
		case p.errCh <- errors.New("codex: 凭据已更新，正在热重载引擎"):
		default:
		}
	}
	e.sessions = make(map[string]*codexSession)
	e.activeTurns = make(map[string]*turnRound)
	e.earlyNotifs = make(map[string][]rpcMessage)
	e.orphanTurnReqID = make(map[string]string)
	e.mu.Unlock()
	e.lastErr.Store("")

	if oldStdin != nil {
		_ = oldStdin.Close()
	}
	if oldCmd != nil && oldCmd.Process != nil {
		gracefullyExited := false
		if oldExitCh != nil {
			select {
			case <-oldExitCh:
				gracefullyExited = true
			case <-time.After(150 * time.Millisecond):
			}
		}
		if !gracefullyExited {
			_ = oldCmd.Process.Kill()
			if oldExitCh != nil {
				select {
				case <-oldExitCh:
				case <-time.After(500 * time.Millisecond):
				}
			}
		}
	}
}

// ensureReadyWithFreshAuth 确保常驻 codex app-server 已启动；若空闲时检测到外部已更新 auth.json 或有挂起重载，
// 自动完成原地热重启后再继续执行。
func (e *Engine) ensureReadyWithFreshAuth(ctx context.Context) error {
	e.mu.Lock()
	closed := e.closed
	started := e.started && e.cmd != nil
	e.mu.Unlock()
	if closed {
		return errors.New("codex: 引擎已关闭")
	}

	if started && e.activeStreams.Load() == 0 {
		if e.authReloadPending.Load() || e.hasExternalAuthChanged() {
			if _, err := e.ReloadCredentials(ctx, false); err != nil {
				return err
			}
		} else {
			e.syncAuthBackToSlotHome()
		}
	}
	return e.Start(ctx)
}

func (e *Engine) slotSnapshot() config.SlotConfig {
	e.mu.Lock()
	defer e.mu.Unlock()
	cp := e.slot
	cp.Models = append([]string(nil), e.slot.Models...)
	cp.CLIExtraArgs = append([]string(nil), e.slot.CLIExtraArgs...)
	return cp
}

func (e *Engine) fastModeState() (fastMode bool, touched bool) {
	e.mu.Lock()
	defer e.mu.Unlock()
	if e.slot.FastMode {
		e.serviceTierTouched = true
	}
	return e.slot.FastMode, e.serviceTierTouched
}

func (e *Engine) Start(ctx context.Context) error {
	e.mu.Lock()
	if e.closed {
		e.mu.Unlock()
		return errors.New("codex: 引擎已关闭")
	}
	if e.started && e.cmd != nil {
		e.mu.Unlock()
		return nil
	}
	e.mu.Unlock()

	e.startMu.Lock()
	defer e.startMu.Unlock()

	return e.startLocked(ctx)
}

func (e *Engine) startLocked(ctx context.Context) error {
	e.mu.Lock()
	if e.closed {
		e.mu.Unlock()
		return errors.New("codex: 引擎已关闭")
	}
	if e.started && e.cmd != nil {
		e.mu.Unlock()
		return nil
	}
	e.mu.Unlock()

	slot := e.slotSnapshot()
	if err := e.prepareIsolatedDirs(slot); err != nil {
		return err
	}

	bin, extraPathDir, _, _ := tdruntime.ResolveBinary(tdruntime.VendorCodex, slot.CLIBinary)
	if bin == "" {
		bin = "codex"
	}
	env := e.buildEnv(slot, extraPathDir)
	args := DefaultRequiredArgs()
	// 探测当前 codex 二进制支持的特性集合：
	// 1. 禁用 code_mode_host / multi_agent / plugins 等内置特性，防止内置工具劫持客户端工具调用；
	// 2. 若支持 fast_mode 特性则显式启用该能力开关（不改变未配置 service_tier 时的默认标准路由），保证 FAST 模式支持热切换。
	supportedFeats := e.probeSupportedFeatures(ctx, bin, env)
	for _, feat := range extraDisableFeatures {
		if supportedFeats[feat] {
			args = append(args, "--disable", feat)
		}
	}
	if supportedFeats["fast_mode"] {
		args = append(args, "--enable", "fast_mode")
	}
	if slot.FastMode {
		args = append(args, "-c", `service_tier="fast"`)
		e.mu.Lock()
		e.serviceTierTouched = true
		e.mu.Unlock()
	}
	// 生成净化版模型目录，清除 gpt-6.x 等模型的 tool_mode=code_mode_only 与内置工具声明，
	// 确保模型通过标准 dynamicTools -> item/tool/call 回调客户端，而非被本地 V8 code-mode host 拦截。
	if catalogPath, err := e.prepareSanitizedModelCatalog(ctx, bin, env); err == nil && catalogPath != "" {
		quotedPath, _ := json.Marshal(catalogPath)
		args = append(args,
			"-c", "model_catalog_json="+string(quotedPath),
			"-c", "multi_agent_v2.disable_native_tools=true",
		)
	}
	if len(slot.CLIExtraArgs) > 0 {
		args = append(args, slot.CLIExtraArgs...)
	}

	cmd := exec.Command(bin, args...)
	cmd.Dir = e.sandboxDir
	cmd.Env = env

	stdin, err := cmd.StdinPipe()
	if err != nil {
		return err
	}
	stdout, err := cmd.StdoutPipe()
	if err != nil {
		return err
	}
	stderr, err := cmd.StderrPipe()
	if err != nil {
		return err
	}

	if err := cmd.Start(); err != nil {
		e.lastErr.Store(err.Error())
		return fmt.Errorf("codex: 启动进程失败: %w", err)
	}

	procExitCh := make(chan struct{})
	e.mu.Lock()
	e.cmd = cmd
	e.stdin = stdin
	e.procExitCh = procExitCh
	e.started = true
	e.mu.Unlock()

	go e.readStdoutLoop(stdout)
	go e.drainStderrLoop(stderr)
	go e.waitProcessExit(cmd, procExitCh)

	// 执行 initialize 握手预热
	initParams := map[string]any{
		"clientInfo": map[string]any{
			"name":    "tokendos-worker",
			"title":   "TokenDos Edge Worker",
			"version": "2.0.0",
		},
		"capabilities": map[string]any{
			"experimentalApi": true,
		},
	}
	if _, err := e.sendRPC(ctx, "initialize", initParams); err != nil {
		e.stopSubprocessForReloadLocked()
		return fmt.Errorf("codex: initialize 握手失败: %w", err)
	}
	_ = e.sendNotification("initialized", nil)
	return nil
}

type codexAuthSyncMeta struct {
	AuthMode    string `json:"auth_mode"`
	LastRefresh string `json:"last_refresh"`
	Tokens      *struct {
		RefreshToken string `json:"refresh_token"`
		AccountID    string `json:"account_id"`
	} `json:"tokens"`
}

func shouldAdoptFresherSandboxAuth(dstData []byte, dstModTime time.Time, srcData []byte, srcModTime time.Time) bool {
	if len(bytes.TrimSpace(dstData)) == 0 || !json.Valid(dstData) || len(bytes.TrimSpace(srcData)) == 0 || !json.Valid(srcData) {
		return false
	}
	var dstMeta, srcMeta codexAuthSyncMeta
	if json.Unmarshal(dstData, &dstMeta) != nil || json.Unmarshal(srcData, &srcMeta) != nil {
		return false
	}
	if !strings.EqualFold(strings.TrimSpace(dstMeta.AuthMode), "chatgpt") ||
		!strings.EqualFold(strings.TrimSpace(srcMeta.AuthMode), "chatgpt") {
		return false
	}
	if dstMeta.Tokens == nil || srcMeta.Tokens == nil || strings.TrimSpace(dstMeta.Tokens.RefreshToken) == "" {
		return false
	}
	dstAcc := strings.TrimSpace(dstMeta.Tokens.AccountID)
	srcAcc := strings.TrimSpace(srcMeta.Tokens.AccountID)
	if dstAcc == "" || dstAcc != srcAcc {
		return false
	}
	dstRefresh, err1 := time.Parse(time.RFC3339Nano, strings.TrimSpace(dstMeta.LastRefresh))
	srcRefresh, err2 := time.Parse(time.RFC3339Nano, strings.TrimSpace(srcMeta.LastRefresh))
	if err1 != nil || err2 != nil {
		return false
	}
	return dstRefresh.After(srcRefresh) && !dstModTime.Before(srcModTime)
}

func (e *Engine) prepareIsolatedDirs(slot config.SlotConfig) error {
	if err := os.MkdirAll(e.sandboxDir, 0o755); err != nil {
		return err
	}
	if err := os.MkdirAll(e.codexHomeDir, 0o700); err != nil {
		return err
	}
	// 若配置了 HomeDir，仅同步最小必需的 auth.json，不加载外部插件与 skills，
	// 并记录源路径与摘要以便 Codex 运行时自动刷新令牌后安全回写持久化，
	// 同时用于检测外部重新登录后的凭据变化。
	e.authSyncMu.Lock()
	defer e.authSyncMu.Unlock()
	coldBoot := e.lastSyncedAuthHash == ""
	e.slotAuthSrcPath = ""
	e.lastSyncedAuthHash = ""
	if strings.TrimSpace(slot.HomeDir) != "" {
		src, data, hash := readSlotAuthSnapshot(slot)
		e.slotAuthSrcPath = src
		dstPath := filepath.Join(e.codexHomeDir, "auth.json")
		if coldBoot && len(data) > 0 {
			if dstData, derr := os.ReadFile(dstPath); derr == nil && len(dstData) > 0 {
				dstInfo, dStatErr := os.Stat(dstPath)
				srcInfo, sStatErr := os.Stat(src)
				if dStatErr == nil && sStatErr == nil && shouldAdoptFresherSandboxAuth(dstData, dstInfo.ModTime(), data, srcInfo.ModTime()) {
					if werr := auth.WriteFileAtomic0600(src, dstData); werr == nil {
						auth.UpdateCredentialBackup(src, dstData)
						data = dstData
						sum := sha256.Sum256(dstData)
						hash = hex.EncodeToString(sum[:])
					}
				}
			}
		}
		if len(data) > 0 {
			if werr := auth.WriteFileAtomic0600(dstPath, data); werr == nil {
				e.lastSyncedAuthHash = hash
			}
		} else {
			_ = os.Remove(dstPath)
		}
	}
	return nil
}

// syncAuthBackToSlotHome 将官方 codex app-server 在沙箱 CODEX_HOME 内自动续期后的 auth.json 原子回写到槽位持久目录。
// 若检测到槽位源目录已被外部登录流程更新（与启动快照摘要不同），则不覆盖外部新凭据。
func (e *Engine) syncAuthBackToSlotHome() {
	e.authSyncMu.Lock()
	defer e.authSyncMu.Unlock()
	if strings.TrimSpace(e.slotAuthSrcPath) == "" {
		return
	}
	sandboxAuth := filepath.Join(e.codexHomeDir, "auth.json")
	data, err := os.ReadFile(sandboxAuth)
	if err != nil || len(data) == 0 || !json.Valid(data) {
		return
	}
	sum := sha256.Sum256(data)
	nextHash := hex.EncodeToString(sum[:])
	if nextHash == "" || nextHash == e.lastSyncedAuthHash {
		return
	}
	if existing, rerr := os.ReadFile(e.slotAuthSrcPath); rerr == nil && len(existing) > 0 {
		exSum := sha256.Sum256(existing)
		exHash := hex.EncodeToString(exSum[:])
		if exHash != e.lastSyncedAuthHash {
			// 源目录已由外部重新登录更新，避免拿旧沙箱副本覆盖
			return
		}
	}
	if err := auth.WriteFileAtomic0600(e.slotAuthSrcPath, data); err != nil {
		return
	}
	if auth.HasCodexOAuthRT(data) {
		auth.UpdateCredentialBackup(e.slotAuthSrcPath, data)
	}
	e.lastSyncedAuthHash = nextHash
}

func (e *Engine) buildEnv(slot config.SlotConfig, extraPathDir string) []string {
	// 开启 codex_core::responses_retry=warn 到 stderr，使 codex-cli 0.172+ 在静默长退避（如 capacity 368s）
	// 且未下发 JSON-RPC error 通知时能被引擎实时捕获并立即中止 turn
	rustLog := "codex_core::responses_retry=warn"
	if cur := strings.TrimSpace(os.Getenv("RUST_LOG")); cur != "" {
		if strings.Contains(cur, "codex_core::responses_retry") {
			rustLog = cur
		} else {
			rustLog = cur + ",codex_core::responses_retry=warn"
		}
	}
	noColor := strings.TrimSpace(os.Getenv("NO_COLOR"))
	if noColor == "" {
		noColor = "1"
	}
	return tdruntime.BuildSlotEnv(tdruntime.SlotEnvOptions{
		ExtraPathDir: extraPathDir,
		SlotHome:     slot.HomeDir,
		ProxyURL:     slot.ProxyURL,
		Provider:     "codex",
		Overrides: []string{
			"CODEX_HOME=" + e.codexHomeDir,
			"RUST_LOG=" + rustLog,
			"NO_COLOR=" + noColor,
		},
	})
}

// probeSupportedFeatures 探测当前 codex 二进制支持的特性开关集合。
// 若是 mock 二进制或旧版本不支持 features list，则返回空集合而不影响启动。
func (e *Engine) probeSupportedFeatures(ctx context.Context, bin string, env []string) map[string]bool {
	pctx, cancel := context.WithTimeout(ctx, 4*time.Second)
	defer cancel()
	cmd := exec.CommandContext(pctx, bin, "features", "list")
	cmd.Dir = e.sandboxDir
	cmd.Env = env
	out, err := cmd.Output()
	if err != nil || len(out) == 0 {
		return nil
	}
	supported := make(map[string]bool)
	scanner := bufio.NewScanner(strings.NewReader(string(out)))
	for scanner.Scan() {
		fields := strings.Fields(scanner.Text())
		if len(fields) >= 2 {
			supported[fields[0]] = true
		}
	}
	return supported
}

// prepareSanitizedModelCatalog 生成净化版 model_catalog_json：
// 清除新版 Codex 模型内置的 code_mode_only / experimental_supported_tools / multi_agent_version / apply_patch_tool_type，
// 防止 codex app-server 在本地隐式注入并执行 V8 exec / collaboration 等内置工具。
func (e *Engine) prepareSanitizedModelCatalog(ctx context.Context, bin string, env []string) (string, error) {
	var rawCatalog []byte
	cachePath := filepath.Join(e.codexHomeDir, "models_cache.json")
	if data, err := os.ReadFile(cachePath); err == nil && len(data) > 0 {
		rawCatalog = data
	}
	if len(rawCatalog) == 0 {
		pctx, cancel := context.WithTimeout(ctx, 5*time.Second)
		defer cancel()
		cmd := exec.CommandContext(pctx, bin, "debug", "models")
		cmd.Dir = e.sandboxDir
		cmd.Env = env
		if out, err := cmd.Output(); err == nil && len(out) > 0 {
			rawCatalog = out
		}
	}
	if len(rawCatalog) == 0 {
		return "", nil
	}
	sanitized, changed := sanitizeCodexModelCatalogJSON(rawCatalog)
	if !changed || len(sanitized) == 0 {
		return "", nil
	}
	outPath := filepath.Join(e.codexHomeDir, "tokendos_model_catalog.json")
	if err := os.WriteFile(outPath, sanitized, 0o600); err != nil {
		return "", err
	}
	return outPath, nil
}

func sanitizeCodexModelCatalogJSON(raw []byte) ([]byte, bool) {
	trimmed := strings.TrimSpace(string(raw))
	idx := strings.IndexByte(trimmed, '{')
	if idx < 0 {
		return nil, false
	}
	var root map[string]any
	if err := json.Unmarshal([]byte(trimmed[idx:]), &root); err != nil || root == nil {
		return nil, false
	}
	modelsRaw, ok := root["models"].([]any)
	if !ok || len(modelsRaw) == 0 {
		return nil, false
	}
	for _, item := range modelsRaw {
		m, ok := item.(map[string]any)
		if !ok || m == nil {
			continue
		}
		m["tool_mode"] = nil
		m["experimental_supported_tools"] = []any{}
		m["apply_patch_tool_type"] = nil
		m["supports_search_tool"] = false
		m["multi_agent_version"] = nil
		m["multi_agent_tools_in_code_mode"] = false
		m["shell_type"] = "disabled"
	}
	out, err := json.Marshal(root)
	if err != nil {
		return nil, false
	}
	return out, true
}

func (e *Engine) readStdoutLoop(r io.Reader) {
	scanner := bufio.NewScanner(r)
	scanner.Buffer(make([]byte, 0, 64*1024), 4*1024*1024)
	for scanner.Scan() {
		line := strings.TrimSpace(scanner.Text())
		if line == "" {
			continue
		}
		var msg rpcMessage
		if err := json.Unmarshal([]byte(line), &msg); err != nil {
			continue
		}
		e.handleIncomingMessage(msg)
	}
}

func (e *Engine) drainStderrLoop(r io.Reader) {
	scanner := bufio.NewScanner(r)
	scanner.Buffer(make([]byte, 0, 64*1024), 1024*1024)
	for scanner.Scan() {
		raw := strings.TrimSpace(scanner.Text())
		if raw == "" {
			continue
		}
		text := strings.TrimSpace(reANSI.ReplaceAllString(raw, ""))
		if text != "" && !strings.Contains(text, "disable_response_storage") {
			e.lastErr.Store(text)
		}
		if turnID, samplingErr, delaySec, ok := parseCodexStderrRetry(text); ok {
			e.handleStderrRetry(turnID, samplingErr, delaySec)
		}
	}
}

func parseCodexStderrRetry(line string) (turnID string, samplingErr string, delaySec float64, ok bool) {
	if !strings.Contains(line, "retrying sampling request") {
		return "", "", 0, false
	}
	tm := reStderrRetryTurnID.FindStringSubmatch(line)
	if len(tm) < 2 || strings.TrimSpace(tm[1]) == "" {
		return "", "", 0, false
	}
	turnID = strings.TrimSpace(tm[1])
	if dm := reStderrRetryDelaySec.FindStringSubmatch(line); len(dm) >= 2 {
		delaySec, _ = strconv.ParseFloat(dm[1], 64)
	}
	if idx := strings.Index(line, "sampling_error="); idx >= 0 {
		samplingErr = strings.TrimSpace(line[idx+len("sampling_error="):])
	}
	return turnID, samplingErr, delaySec, true
}

func (e *Engine) handleStderrRetry(turnID, samplingErr string, delaySec float64) {
	httpSt, rateLim, retrySec, _, authFail := engine.ClassifyCLIError(samplingErr)
	shouldAbort := rateLim || httpSt == 503 || authFail || delaySec >= longRetryBackoffAbortSec
	if !shouldAbort {
		return
	}
	if delaySec >= longRetryBackoffAbortSec && httpSt == 502 {
		httpSt = 503
	}
	msg := samplingErr
	if msg == "" {
		msg = fmt.Sprintf("Codex upstream retrying in %.0fs", delaySec)
	}

	e.mu.Lock()
	round := e.activeTurns[turnID]
	e.mu.Unlock()
	if round == nil {
		return
	}
	round.abortWithUpstreamError(e, msg, httpSt, rateLim, retrySec, authFail, true, fmt.Sprintf("stderr responses_retry delay=%.1fs", delaySec))
}

func (e *Engine) waitProcessExit(cmd *exec.Cmd, exitCh chan struct{}) {
	if exitCh != nil {
		defer close(exitCh)
	}
	err := cmd.Wait()
	e.mu.Lock()
	isCurrent := e.cmd == cmd
	if !isCurrent {
		// 已被热重载或 Close() 替换的旧进程退出，绝不能干扰新进程状态或拿旧沙箱 auth.json 回写
		e.mu.Unlock()
		return
	}
	e.started = false
	e.cmd = nil
	e.stdin = nil
	e.procExitCh = nil
	pendingRPCs := e.pendingRPCs
	e.pendingRPCs = make(map[string]*pendingRPC)
	activeTurns := e.activeTurns
	e.activeTurns = make(map[string]*turnRound)
	e.mu.Unlock()

	e.syncAuthBackToSlotHome()
	for _, p := range pendingRPCs {
		select {
		case p.errCh <- fmt.Errorf("codex app-server exited: %v", err):
		default:
		}
	}
	for _, round := range activeTurns {
		round.fail(fmt.Errorf("codex app-server exited: %v", err))
	}
}

func normalizeRPCID(id any) string {
	switch v := id.(type) {
	case float64:
		return fmt.Sprintf("%.0f", v)
	case int64:
		return fmt.Sprintf("%d", v)
	case int:
		return fmt.Sprintf("%d", v)
	case string:
		return v
	default:
		b, _ := json.Marshal(v)
		return string(b)
	}
}

func (e *Engine) handleIncomingMessage(msg rpcMessage) {
	// 1. JSON-RPC Response
	if msg.ID != nil && msg.Method == "" {
		idKey := normalizeRPCID(msg.ID)
		e.mu.Lock()
		pending, ok := e.pendingRPCs[idKey]
		if ok {
			delete(e.pendingRPCs, idKey)
		}
		e.mu.Unlock()
		if !ok {
			return
		}
		if msg.Error != nil {
			pending.errCh <- errors.New(msg.Error.Message)
		} else {
			pending.resCh <- msg.Result
		}
		return
	}

	// 2. ServerRequest (带 id 且带 method)
	if msg.ID != nil && msg.Method != "" {
		e.handleServerRequest(msg)
		return
	}

	// 3. Server Notification
	if msg.Method != "" {
		e.handleNotification(msg)
	}
}

func (e *Engine) handleServerRequest(msg rpcMessage) {
	switch msg.Method {
	case "item/tool/call":
		var params struct {
			ThreadID  string          `json:"threadId"`
			TurnID    string          `json:"turnId"`
			CallID    string          `json:"callId"`
			Tool      string          `json:"tool"`
			Namespace string          `json:"namespace"`
			Arguments json.RawMessage `json:"arguments"`
		}
		_ = json.Unmarshal(msg.Params, &params)

		e.mu.Lock()
		round := e.activeTurns[params.TurnID]
		e.mu.Unlock()

		if round == nil {
			_ = e.sendServerResponse(msg.ID, map[string]any{
				"success": false,
				"contentItems": []map[string]any{
					{"type": "inputText", "text": "No active client session waiting for this tool call."},
				},
			})
			return
		}
		e.onDynamicToolCall(round, msg.ID, params.TurnID, params.CallID, params.Tool, params.Namespace, params.Arguments)

	case "item/commandExecution/requestApproval", "item/fileChange/requestApproval":
		e.builtinAttempts.Add(1)
		_ = e.sendServerResponse(msg.ID, map[string]any{
			"decision": "decline",
		})

	case "execCommandApproval", "applyPatchApproval":
		e.builtinAttempts.Add(1)
		_ = e.sendServerResponse(msg.ID, map[string]any{
			"denied": map[string]any{
				"rejection": "Built-in tools are disabled; use declared client tools only.",
			},
		})

	case "item/permissions/requestApproval":
		e.builtinAttempts.Add(1)
		_ = e.sendServerResponse(msg.ID, map[string]any{
			"decision":    "decline",
			"permissions": map[string]any{},
		})

	case "item/tool/requestUserInput":
		_ = e.sendServerResponse(msg.ID, map[string]any{
			"answers": map[string]any{},
		})

	default:
		_ = e.sendRaw(map[string]any{
			"jsonrpc": "2.0",
			"id":      msg.ID,
			"error": map[string]any{
				"code":    -32601,
				"message": "Unsupported server request: " + msg.Method,
			},
		})
	}
}

func (e *Engine) handleNotification(msg rpcMessage) {
	switch msg.Method {
	case "account/updated":
		go e.syncAuthBackToSlotHome()
		return
	case "account/rateLimits/updated":
		e.mu.Lock()
		cb := e.onRateLimitsUpdated
		slotID := e.slot.SlotID
		e.mu.Unlock()
		if cb != nil && len(msg.Params) > 0 {
			rawCopy := append(json.RawMessage(nil), msg.Params...)
			go cb(slotID, rawCopy)
		}
		return
	}

	var turnEnvelope struct {
		TurnID string `json:"turnId"`
		Turn   struct {
			ID string `json:"id"`
		} `json:"turn"`
	}
	_ = json.Unmarshal(msg.Params, &turnEnvelope)
	turnID := turnEnvelope.TurnID
	if turnID == "" {
		turnID = turnEnvelope.Turn.ID
	}

	e.mu.Lock()
	round := e.activeTurns[turnID]
	orphanReqID := e.orphanTurnReqID[turnID]
	lateCB := e.onLateUsage
	if round == nil && orphanReqID == "" && turnID != "" {
		e.earlyNotifs[turnID] = append(e.earlyNotifs[turnID], msg)
		e.mu.Unlock()
		return
	}
	e.mu.Unlock()

	// 若该 turn 因 120s 孤儿超时被中断，收集延迟到达的 rawResponse/completed 补报 Usage
	if round == nil && orphanReqID != "" && msg.Method == "rawResponse/completed" {
		if u := parseCodexRawUsage(msg.Params, e.slotSnapshot().Models); u != nil {
			e.mu.Lock()
			delete(e.orphanTurnReqID, turnID)
			e.mu.Unlock()
			if lateCB != nil {
				lateCB(orphanReqID, u)
			}
		}
		return
	}

	if round != nil {
		round.handleNotification(e, msg)
	}
}

func parseCodexRawServiceTier(rawParams json.RawMessage) string {
	var p struct {
		ServiceTier      string `json:"serviceTier"`
		ServiceTierSnake string `json:"service_tier"`
		Response         *struct {
			ServiceTier      string `json:"serviceTier"`
			ServiceTierSnake string `json:"service_tier"`
		} `json:"response"`
	}
	if err := json.Unmarshal(rawParams, &p); err != nil {
		return ""
	}
	for _, cand := range []string{p.ServiceTier, p.ServiceTierSnake} {
		if v := strings.TrimSpace(cand); v != "" {
			return v
		}
	}
	if p.Response != nil {
		for _, cand := range []string{p.Response.ServiceTier, p.Response.ServiceTierSnake} {
			if v := strings.TrimSpace(cand); v != "" {
				return v
			}
		}
	}
	return ""
}

func parseCodexRawUsage(rawParams json.RawMessage, defaultModels []string) *edgepb.UsageReceipt {
	var p struct {
		Model string `json:"model"`
		Usage *struct {
			TotalTokens           int32 `json:"totalTokens"`
			InputTokens           int32 `json:"inputTokens"`
			CachedInputTokens     int32 `json:"cachedInputTokens"`
			CacheWriteInputTokens int32 `json:"cacheWriteInputTokens"`
			OutputTokens          int32 `json:"outputTokens"`
			ReasoningOutputTokens int32 `json:"reasoningOutputTokens"`
		} `json:"usage"`
	}
	if err := json.Unmarshal(rawParams, &p); err != nil || p.Usage == nil {
		return nil
	}
	// PoC 实测口径：inputTokens 已包含 cachedInputTokens，必须扣除避免双计
	uncached := p.Usage.InputTokens - p.Usage.CachedInputTokens
	if uncached < 0 {
		uncached = 0
	}
	model := p.Model
	if model == "" && len(defaultModels) > 0 {
		model = defaultModels[0]
	}
	return &edgepb.UsageReceipt{
		UncachedInputTokens: uncached,
		CacheReadTokens:     p.Usage.CachedInputTokens,
		CacheWrite5mTokens:  p.Usage.CacheWriteInputTokens,
		OutputTokens:        p.Usage.OutputTokens,
		ReasoningTokens:     p.Usage.ReasoningOutputTokens,
		EngineType:          config.EngineCodexAppServer,
		UpstreamModel:       model,
		UsageAvailable:      true,
	}
}

func (e *Engine) onDynamicToolCall(round *turnRound, rpcID any, turnID, engineCallID, toolName, namespace string, rawArgs json.RawMessage) {
	if round != nil && round.session != nil {
		namespace, toolName = round.session.resolveOriginalTool(namespace, toolName)
	}
	argsStr := strings.TrimSpace(string(rawArgs))
	if argsStr == "" || argsStr == "null" {
		argsStr = "{}"
	}
	clientHint := ""
	convKey := ""
	var currentTools []*edgepb.ToolDef
	if round != nil && round.session != nil {
		e.mu.Lock()
		clientHint = round.session.clientHint
		convKey = round.session.convKey
		currentTools = round.session.currentTools
		e.mu.Unlock()
	}
	if guardRes := engine.InterceptServerFileToolCall(
		toolName,
		argsStr,
		clientHint,
		engine.BuildCodexFileGuardConfig(e.slot.HomeDir, e.codexHomeDir),
	); guardRes.Handled {
		log.Printf("[codex:%s] conv=%.12s intercepted server-file tool=%s action=%s is_error=%v",
			e.slot.SlotID, convKey, toolName, guardRes.Action, guardRes.IsError)
		_ = e.sendServerResponse(rpcID, map[string]any{
			"success": !guardRes.IsError,
			"contentItems": []map[string]any{
				{"type": "inputText", "text": guardRes.Output},
			},
		})
		return
	}
	sanitizedArgs, rewritten, strippedEscalation := engine.PrepareOutgoingToolArgs(
		argsStr,
		currentTools,
		namespace,
		toolName,
		[]string{e.sandboxDir},
		clientHint,
	)
	if strippedEscalation {
		log.Printf("[codex:%s] conv=%.12s stripped orphan justification without sandbox_permissions on tool=%s",
			e.slot.SlotID, convKey, toolName)
	}
	if rewritten > 0 {
		e.rewrittenPaths.Add(int64(rewritten))
	}

	extCallID := e.callIDMapper.Register(engineCallID, convKey)

	pt := &pendingToolCall{
		rpcID:          rpcID,
		engineCallID:   engineCallID,
		externalCallID: extCallID,
		toolName:       toolName,
		namespace:      namespace,
		sanitizedArgs:  sanitizedArgs,
		turnID:         turnID,
		requestID:      round.requestID,
	}

	e.mu.Lock()
	ttl := e.orphanToolTTL
	batchWindow := e.toolBatchDebounce
	round.session.pendingTool[extCallID] = pt
	e.mu.Unlock()

	pt.orphanTimer = time.AfterFunc(ttl, func() {
		e.handleOrphanToolTimeout(round.session, extCallID)
	})

	round.mu.Lock()
	defer round.mu.Unlock()
	if round.settled {
		return
	}
	round.capturedTools = append(round.capturedTools, pt)
	if round.flushingTools {
		return
	}
	if round.debounceTimer != nil {
		round.debounceTimer.Stop()
	}
	round.debounceTimer = time.AfterFunc(batchWindow, func() {
		round.flushSuspendedTools()
	})
}

func (e *Engine) handleOrphanToolTimeout(session *codexSession, extCallID string) {
	e.mu.Lock()
	pt, exists := session.pendingTool[extCallID]
	if !exists {
		e.mu.Unlock()
		return
	}
	delete(session.pendingTool, extCallID)
	e.orphanTurnReqID[pt.turnID] = pt.requestID
	delete(e.activeTurns, pt.turnID)
	e.mu.Unlock()

	e.callIDMapper.DeleteByExternal(extCallID)

	// 1. 自动向 codex app-server 回复 Cancelled by client
	_ = e.sendServerResponse(pt.rpcID, map[string]any{
		"success": false,
		"contentItems": []map[string]any{
			{"type": "inputText", "text": "Cancelled by client"},
		},
	})

	// 2. 发送 turn/interrupt 中止孤儿 turn，触发 rawResponse/completed 补报
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	_, _ = e.sendRPC(ctx, "turn/interrupt", map[string]any{
		"threadId": session.threadID,
		"turnId":   pt.turnID,
	})
}

func (r *turnRound) flushSuspendedTools() {
	r.mu.Lock()
	if r.settled || len(r.capturedTools) == 0 || r.flushingTools {
		r.mu.Unlock()
		return
	}
	if r.debounceTimer != nil {
		r.debounceTimer.Stop()
		r.debounceTimer = nil
	}
	// Codex 收到上游 response.output_item.done 即派发 item/tool/call，而携带真实计量的
	// rawResponse/completed 随上游 SSE 尾帧 response.completed 到达，常晚于 40ms debounceTimer。
	// 此处先释放锁等待 usageReadyCh（收到即唤醒，带超时兜底），避免挂起工具轮抢跑上报全 0 usage。
	if r.lastUsage == nil && r.usageWait > 0 && r.usageReadyCh != nil {
		r.flushingTools = true
		readyCh := r.usageReadyCh
		abortCh := r.abortCh
		waitDur := r.usageWait
		r.mu.Unlock()

		timer := time.NewTimer(waitDur)
		select {
		case <-readyCh:
		case <-abortCh:
		case <-timer.C:
		}
		timer.Stop()

		r.mu.Lock()
		r.flushingTools = false
		if r.settled || len(r.capturedTools) == 0 {
			r.mu.Unlock()
			return
		}
	}
	r.settled = true
	r.signalAbortLocked()
	batch := r.capturedTools
	r.capturedTools = nil

	if rem := r.stopFilter.Flush(); rem != "" {
		_ = r.emit(&edgepb.CanonicalEvent{
			RequestID: r.requestID,
			Seq:       r.nextSeqLocked(),
			EventType: edgepb.EventTextDelta,
			Text:      rem,
		})
	}

	for _, tc := range batch {
		_ = r.emit(&edgepb.CanonicalEvent{
			RequestID:     r.requestID,
			Seq:           r.nextSeqLocked(),
			EventType:     edgepb.EventToolCallStart,
			CallID:        tc.externalCallID,
			ToolName:      tc.toolName,
			ToolNamespace: tc.namespace,
		})
		_ = r.emit(&edgepb.CanonicalEvent{
			RequestID:     r.requestID,
			Seq:           r.nextSeqLocked(),
			EventType:     edgepb.EventToolCallArgsDelta,
			CallID:        tc.externalCallID,
			ToolName:      tc.toolName,
			ArgsJSONChunk: tc.sanitizedArgs,
		})
		_ = r.emit(&edgepb.CanonicalEvent{
			RequestID: r.requestID,
			Seq:       r.nextSeqLocked(),
			EventType: edgepb.EventToolCallEnd,
			CallID:    tc.externalCallID,
			ToolName:  tc.toolName,
		})
	}

	usage := r.lastUsage
	if usage == nil {
		usage = &edgepb.UsageReceipt{
			EngineType:          config.EngineCodexAppServer,
			UpstreamModel:       r.model,
			IsSuspendedToolTurn: true,
			UsageAvailable:      false,
		}
	} else {
		cp := *usage
		cp.IsSuspendedToolTurn = true
		usage = &cp
	}

	r.logSummaryLocked("finish:tool_use")
	_ = r.emit(&edgepb.CanonicalEvent{
		RequestID:  r.requestID,
		Seq:        r.nextSeqLocked(),
		EventType:  edgepb.EventFinish,
		StopReason: "tool_use",
		Usage:      usage,
	})
	r.cleanupTempFilesLocked()
	r.mu.Unlock()

	select {
	case r.doneCh <- nil:
	default:
	}
}

func (r *turnRound) handleNotification(e *Engine, msg rpcMessage) {
	r.mu.Lock()
	if r.settled {
		// 若本轮因超时提前 settled 后才收到 rawResponse/completed，记录至 lastUsage 供日志观察；
		// 下一跳 tool_resume 会显式清空 lastUsage，不跨跳累加避免污染单跳上下文计量。
		if msg.Method == "rawResponse/completed" {
			if u := parseCodexRawUsage(msg.Params, []string{r.model}); u != nil {
				r.accumulateUsageLocked(u)
			}
		}
		r.mu.Unlock()
		return
	}

	switch msg.Method {
	case "item/agentMessage/delta":
		var p struct {
			Delta string `json:"delta"`
		}
		_ = json.Unmarshal(msg.Params, &p)
		if p.Delta != "" {
			textOut := p.Delta
			var hitStop bool
			if r.stopFilter.HasStops() {
				textOut, _, hitStop = r.stopFilter.Feed(textOut)
			}
			if textOut != "" {
				r.markFirstDeltaLocked()
				_ = r.emit(&edgepb.CanonicalEvent{
					RequestID: r.requestID,
					Seq:       r.nextSeqLocked(),
					EventType: edgepb.EventTextDelta,
					Text:      textOut,
				})
			}
			if hitStop {
				r.finishWithStopLocked(e, "stop_sequence")
				r.mu.Unlock()
				return
			}
		}

	case "item/reasoning/textDelta", "item/reasoning/summaryTextDelta":
		var p struct {
			Delta string `json:"delta"`
		}
		_ = json.Unmarshal(msg.Params, &p)
		if p.Delta != "" {
			r.markFirstDeltaLocked()
			_ = r.emit(&edgepb.CanonicalEvent{
				RequestID: r.requestID,
				Seq:       r.nextSeqLocked(),
				EventType: edgepb.EventThinkingDelta,
				Text:      p.Delta,
			})
		}

	case "rawResponse/completed":
		if tier := parseCodexRawServiceTier(msg.Params); tier != "" {
			r.responseServiceTier = tier
		}
		if u := parseCodexRawUsage(msg.Params, []string{r.model}); u != nil {
			r.accumulateUsageLocked(u)
		}

	case "turn/completed":
		if len(r.capturedTools) > 0 {
			r.mu.Unlock()
			go r.flushSuspendedTools()
			return
		}
		var p struct {
			Turn struct {
				Status string `json:"status"`
				Error  *struct {
					Message string `json:"message"`
				} `json:"error"`
			} `json:"turn"`
		}
		_ = json.Unmarshal(msg.Params, &p)
		if p.Turn.Status == "failed" {
			errMsg := "Codex turn failed"
			if p.Turn.Error != nil && p.Turn.Error.Message != "" {
				errMsg = p.Turn.Error.Message
			}
			httpSt, rateLim, retrySec, _, authFail := engine.ClassifyCLIError(errMsg)
			errCode := "codex_turn_failed"
			retryable := true
			if rateLim {
				errCode = "rate_limit_error"
			} else if authFail {
				errCode = "authentication_error"
				retryable = false
			}
			r.settled = true
			r.signalAbortLocked()
			r.logSummaryLocked("failed:" + errCode)
			_ = r.emit(&edgepb.CanonicalEvent{
				RequestID: r.requestID,
				Seq:       r.nextSeqLocked(),
				EventType: edgepb.EventError,
				Error: &edgepb.ErrorDetail{
					Code:              errCode,
					HTTPStatus:        int32(httpSt),
					Message:           errMsg,
					Retryable:         retryable,
					RateLimited:       rateLim,
					RetryAfterSeconds: int32(retrySec),
				},
			})
			r.cleanupTempFilesLocked()
			r.mu.Unlock()
			e.unregisterTurn(r.turnID)
			select {
			case r.doneCh <- nil:
			default:
			}
			return
		}
		r.finishWithStopLocked(e, "end_turn")
		r.mu.Unlock()
		return

	case "error":
		var p struct {
			WillRetry bool `json:"willRetry"`
			Error     struct {
				Message string `json:"message"`
			} `json:"error"`
		}
		_ = json.Unmarshal(msg.Params, &p)
		httpSt, rateLim, retrySec, _, authFail := engine.ClassifyCLIError(p.Error.Message)
		if p.WillRetry {
			// 容量不足 / 限流 / 过载 / 鉴权失败等错误在 codex-cli 内部可能触发 300s+ 长退避；
			// 若静默吞掉会导致消费端空闲 60s 后被代理/客户端强行断流。应立即中止当前 turn，
			// 未输出前交给调度池无感切号或返回 429/503，已输出则写出标准流内 error 帧并收尾。
			shouldAbortRetry := rateLim || httpSt == 503 || authFail
			if !shouldAbortRetry {
				r.mu.Unlock()
				return
			}
			r.mu.Unlock()
			r.abortWithUpstreamError(e, p.Error.Message, httpSt, rateLim, retrySec, authFail, true, "willRetry=true")
			return
		}
		r.mu.Unlock()
		r.abortWithUpstreamError(e, p.Error.Message, httpSt, rateLim, retrySec, authFail, false, "")
		return
	}
	r.mu.Unlock()
}

func (r *turnRound) abortWithUpstreamError(e *Engine, errMsg string, httpSt int, rateLim bool, retrySec int, authFail bool, sendInterrupt bool, source string) {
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
	if sendInterrupt {
		log.Printf("[codex:%s] req=%s aborting %s upstream error (status=%d): %s",
			e.slotSnapshot().SlotID, r.requestID, source, httpSt, errMsg)
		if r.session != nil && r.session.threadID != "" && r.turnID != "" {
			threadID := r.session.threadID
			turnID := r.turnID
			go func() {
				cctx, cancel := context.WithTimeout(context.Background(), 3*time.Second)
				defer cancel()
				_, _ = e.sendRPC(cctx, "turn/interrupt", map[string]any{
					"threadId": threadID,
					"turnId":   turnID,
				})
			}()
		}
	}
	errCode := "codex_stream_error"
	retryable := true
	if httpSt == 503 {
		errCode = "overloaded_error"
	} else if rateLim {
		errCode = "rate_limit_error"
	} else if authFail {
		errCode = "authentication_error"
		retryable = false
	}
	r.logSummaryLocked("error:" + errCode)
	_ = r.emit(&edgepb.CanonicalEvent{
		RequestID: r.requestID,
		Seq:       r.nextSeqLocked(),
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
	turnID := r.turnID
	r.cleanupTempFilesLocked()
	r.mu.Unlock()
	e.unregisterTurn(turnID)
	select {
	case r.doneCh <- nil:
	default:
	}
}

func (r *turnRound) accumulateUsageLocked(u *edgepb.UsageReceipt) {
	if r.lastUsage == nil {
		cp := *u
		r.lastUsage = &cp
		r.signalUsageReadyLocked()
		return
	}
	r.lastUsage.UncachedInputTokens += u.UncachedInputTokens
	r.lastUsage.CacheReadTokens += u.CacheReadTokens
	r.lastUsage.CacheWrite5mTokens += u.CacheWrite5mTokens
	r.lastUsage.CacheWrite1hTokens += u.CacheWrite1hTokens
	r.lastUsage.OutputTokens += u.OutputTokens
	r.lastUsage.ReasoningTokens += u.ReasoningTokens
	r.lastUsage.UsageAvailable = true
	r.signalUsageReadyLocked()
}

func (r *turnRound) finishWithStopLocked(e *Engine, reason string) {
	r.settled = true
	r.signalAbortLocked()
	if r.debounceTimer != nil {
		r.debounceTimer.Stop()
		r.debounceTimer = nil
	}
	if rem := r.stopFilter.Flush(); rem != "" {
		_ = r.emit(&edgepb.CanonicalEvent{
			RequestID: r.requestID,
			Seq:       r.nextSeqLocked(),
			EventType: edgepb.EventTextDelta,
			Text:      rem,
		})
	}
	usage := r.lastUsage
	if usage == nil {
		usage = &edgepb.UsageReceipt{
			EngineType:     config.EngineCodexAppServer,
			UpstreamModel:  r.model,
			UsageAvailable: false,
		}
	}
	r.logSummaryLocked("finish:" + reason)
	_ = r.emit(&edgepb.CanonicalEvent{
		RequestID:  r.requestID,
		Seq:        r.nextSeqLocked(),
		EventType:  edgepb.EventFinish,
		StopReason: reason,
		Usage:      usage,
	})
	r.cleanupTempFilesLocked()
	go e.unregisterTurn(r.turnID)
	select {
	case r.doneCh <- nil:
	default:
	}
}

func (r *turnRound) fail(err error) {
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
	r.cleanupTempFilesLocked()
	r.mu.Unlock()
	select {
	case r.doneCh <- err:
	default:
	}
}

func (r *turnRound) cleanupTempFilesLocked() {
	for _, f := range r.tempFiles {
		_ = os.Remove(f)
	}
	r.tempFiles = nil
}

func (e *Engine) unregisterTurn(turnID string) {
	if turnID == "" {
		return
	}
	e.mu.Lock()
	delete(e.activeTurns, turnID)
	delete(e.earlyNotifs, turnID)
	e.mu.Unlock()
}

// Infer 执行单轮推理（支持 new、incremental_turn、tool_resume 与 diverged 重建）
func (e *Engine) Infer(ctx context.Context, req *edgepb.CanonicalRequest, emit engine.EventEmitter) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	if err := e.ensureReadyWithFreshAuth(ctx); err != nil {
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

	unlockConv, err := e.acquireConvLock(ctx, convKey)
	if err != nil {
		return err
	}
	defer unlockConv()

	e.activeStreams.Add(1)
	defer func() {
		if !e.hasExternalAuthChanged() {
			e.syncAuthBackToSlotHome()
		}
		if e.activeStreams.Add(-1) == 0 && e.authReloadPending.Load() {
			go func() {
				rctx, cancel := context.WithTimeout(context.Background(), 15*time.Second)
				defer cancel()
				_, _ = e.ReloadCredentials(rctx, false)
			}()
		}
	}()

	slot := e.slotSnapshot()

	// 节奏抖动缓冲
	if slot.RhythmJitterMinMs > 0 && slot.RhythmJitterMaxMs >= slot.RhythmJitterMinMs {
		select {
		case <-time.After(time.Duration(slot.RhythmJitterMinMs) * time.Millisecond):
		case <-ctx.Done():
			return ctx.Err()
		}
	}

	e.mu.Lock()
	session := e.sessions[convKey]
	pendingIDs := make(map[string]bool)
	var prevSnap *engine.ConversationSnapshot
	if session != nil {
		prevSnap = session.snapshot
		for extID := range session.pendingTool {
			pendingIDs[extID] = true
		}
	}
	e.mu.Unlock()

	match := engine.EvaluatePrefixMatch(prevSnap, req, pendingIDs)

	var stopSeqs []string
	if req.Sampling != nil {
		stopSeqs = req.Sampling.StopSequences
	}

	// Case A: 命中挂起中的动态工具回填 (tool_resume)
	if match.Mode == engine.MatchToolResume && session != nil && session.activeTurn != nil {
		round := session.activeTurn
		round.mu.Lock()
		round.slotID = slot.SlotID
		round.requestID = req.RequestID
		round.emit = emit
		round.seq = 0
		round.settled = false
		round.flushingTools = false
		round.startedAt = time.Now()
		round.firstDeltaAt = time.Time{}
		round.responseServiceTier = ""
		round.stopFilter = engine.NewStopSequenceFilter(stopSeqs)
		round.doneCh = make(chan error, 1)
		round.usageWait = e.toolUsageWaitSnapshot()
		round.usageReadyCh = make(chan struct{})
		round.usageReadyClosed = false
		round.abortCh = make(chan struct{})
		round.abortClosed = false
		round.lastUsage = nil
		round.mu.Unlock()

		for idx, tr := range match.MatchedToolResults {
			e.mu.Lock()
			pt := session.pendingTool[tr.CallID]
			delete(session.pendingTool, tr.CallID)
			e.mu.Unlock()
			if pt == nil {
				continue
			}
			if pt.orphanTimer != nil {
				pt.orphanTimer.Stop()
			}
			e.callIDMapper.DeleteByExternal(tr.CallID)
			outText := tr.Output
			if idx == len(match.MatchedToolResults)-1 && strings.TrimSpace(match.IncrementalUserText) != "" {
				outText = outText + "\n\n[User message]\n" + match.IncrementalUserText
			}
			_ = e.sendServerResponse(pt.rpcID, map[string]any{
				"success": !tr.IsError,
				"contentItems": []map[string]any{
					{"type": "inputText", "text": outText},
				},
			})
		}
		e.mu.Lock()
		if len(req.Tools) > 0 {
			session.currentTools = req.Tools
		}
		session.snapshot = engine.BuildSnapshot(req)
		e.mu.Unlock()
		return e.waitRound(ctx, session, round)
	}

	// 若旧会话还有未处理的挂起工具但客户端已分叉，立即拒绝并中断旧 turn
	if session != nil && len(session.pendingTool) > 0 {
		e.abortPendingTools(session)
	}

	clientHint := engine.ExtractClientWorkspaceHint(req, e.sandboxDir)
	fastMode, serviceTierTouched := e.fastModeState()
	requestedTier := "inherit"
	if fastMode {
		requestedTier = "fast"
	} else if serviceTierTouched {
		requestedTier = "default"
	}

	// Case B: 新建或分叉重建 thread（Codex dynamicTools 仅支持在 thread/start 时声明，工具名变化时需重建）
	codexToolsChanged := prevSnap != nil && prevSnap.ToolNamesSig != "" && prevSnap.ToolNamesSig != engine.ComputeToolNamesSignature(req.Tools)
	needNewThread := match.Mode == engine.MatchNew || match.Mode == engine.MatchDiverged || session == nil || codexToolsChanged
	if needNewThread {
		devInstr := ""
		if optPrompt, kind, origBytes, matched := engine.BuildOptimizedAuxiliaryPrompt(req); matched {
			match.IncrementalUserText = optPrompt
			log.Printf("[codex:%s] req=%s conv=%.12s mode=%s aux=%s orig_bytes=%d prompt_bytes=%d",
				slot.SlotID, req.RequestID, convKey, match.Mode, kind, origBytes, len(optPrompt))
		} else {
			// 新建或重建 thread 时（含冷启动 MatchNew / 会话丢失 / 重启 / 跨槽切流）必须全量回放历史消息，
			// 否则 EvaluatePrefixMatch 在 prev==nil 时仅返回最后一条 user 文本，导致 Codex 丢失全部前序上下文。
			match.IncrementalUserText = engine.FormatHistoryReplayPrompt(req)
			rawSys := engine.StripVolatileSystemLines(engine.ExtractSystemText(req))
			devInstr = engine.BuildWorkspaceAlignPrompt(rawSys, clientHint, len(req.Tools) > 0)
		}
		dynTools, toolAliases := buildCodexDynamicToolsWithAliases(req.Tools)
		if toolAliases.hasAliases() {
			log.Printf("[codex:%s] req=%s mapped reserved/invalid dynamic tools: ns=%d tools=%d",
				slot.SlotID, req.RequestID, len(toolAliases.wireToOrigNS), len(toolAliases.wireToOrigTool))
		}
		startParams := map[string]any{
			"cwd":                   e.sandboxDir,
			"sandbox":               "read-only",
			"approvalPolicy":        "on-request",
			"ephemeral":             true,
			"experimentalRawEvents": true,
		}
		if fastMode {
			startParams["serviceTier"] = "fast"
		} else if serviceTierTouched {
			startParams["serviceTier"] = nil
		}
		if devInstr != "" {
			startParams["developerInstructions"] = devInstr
		}
		if len(dynTools) > 0 {
			startParams["dynamicTools"] = dynTools
		}
		rawThreadRes, err := e.sendRPC(ctx, "thread/start", startParams)
		if err != nil {
			return fmt.Errorf("codex: thread/start 失败: %w", err)
		}
		var threadResp struct {
			Thread struct {
				ID string `json:"id"`
			} `json:"thread"`
			Model       string `json:"model"`
			ServiceTier string `json:"serviceTier"`
		}
		if err := json.Unmarshal(rawThreadRes, &threadResp); err != nil || threadResp.Thread.ID == "" {
			return fmt.Errorf("codex: 解析 thread/start 响应失败")
		}
		effectiveTier := strings.TrimSpace(threadResp.ServiceTier)
		if effectiveTier == "" {
			effectiveTier = "-"
		}
		log.Printf("[codex:%s] req=%s thread/start id=%s model=%s req_tier=%s effective_tier=%s",
			slot.SlotID, req.RequestID, threadResp.Thread.ID, threadResp.Model, requestedTier, effectiveTier)
		session = &codexSession{
			convKey:           convKey,
			threadID:          threadResp.Thread.ID,
			threadModel:       threadResp.Model,
			threadServiceTier: strings.TrimSpace(threadResp.ServiceTier),
			clientHint:        clientHint,
			currentTools:      req.Tools,
			toolAliases:       toolAliases,
			pendingTool:       make(map[string]*pendingToolCall),
		}
		e.mu.Lock()
		e.sessions[convKey] = session
		e.mu.Unlock()
	}

	fullReplay := needNewThread
	inputItems, tempFiles, err := e.buildTurnInputsWithReplay(req, match.IncrementalUserText, fullReplay)
	if err != nil {
		return fmt.Errorf("codex: 构建多模态输入失败: %w", err)
	}

	e.mu.Lock()
	session.clientHint = clientHint
	session.currentTools = req.Tools
	session.snapshot = engine.BuildSnapshot(req)
	e.mu.Unlock()

	round := &turnRound{
		slotID:               slot.SlotID,
		requestID:            req.RequestID,
		model:                req.Model,
		requestedServiceTier: requestedTier,
		startedAt:            time.Now(),
		session:              session,
		emit:                 emit,
		stopFilter:           engine.NewStopSequenceFilter(stopSeqs),
		usageWait:            e.toolUsageWaitSnapshot(),
		usageReadyCh:         make(chan struct{}),
		abortCh:              make(chan struct{}),
		doneCh:               make(chan error, 1),
		tempFiles:            tempFiles,
	}
	session.activeTurn = round

	turnParams := map[string]any{
		"threadId": session.threadID,
		"input":    inputItems,
	}
	if fastMode {
		turnParams["serviceTier"] = "fast"
	} else if serviceTierTouched {
		turnParams["serviceTier"] = nil
	}
	if req.Reasoning != nil && req.Reasoning.Effort != "" {
		turnParams["effort"] = strings.ToLower(req.Reasoning.Effort)
	}
	if req.OutputSchema != nil && req.OutputSchema.Enabled && req.OutputSchema.JSONSchema != "" {
		var schemaObj any
		if json.Unmarshal([]byte(req.OutputSchema.JSONSchema), &schemaObj) == nil {
			turnParams["outputSchema"] = schemaObj
		}
	}

	rawTurnRes, err := e.sendRPC(ctx, "turn/start", turnParams)
	if err != nil {
		round.cleanupTempFilesLocked()
		e.mu.Lock()
		if !needNewThread {
			session.snapshot = prevSnap
		} else {
			session.snapshot = nil
		}
		e.mu.Unlock()
		return fmt.Errorf("codex: turn/start 失败: %w", err)
	}
	var turnResp struct {
		Turn struct {
			ID string `json:"id"`
		} `json:"turn"`
	}
	_ = json.Unmarshal(rawTurnRes, &turnResp)
	round.turnID = turnResp.Turn.ID

	e.mu.Lock()
	e.activeTurns[round.turnID] = round
	early := e.earlyNotifs[round.turnID]
	delete(e.earlyNotifs, round.turnID)
	e.mu.Unlock()

	for _, m := range early {
		round.handleNotification(e, m)
	}

	return e.waitRound(ctx, session, round)
}

func (e *Engine) waitRound(ctx context.Context, session *codexSession, round *turnRound) error {
	select {
	case err := <-round.doneCh:
		return err
	case <-ctx.Done():
		// 消费端中途断开或收到 INFER_CANCEL，立即中止当前 turn
		round.fail(ctx.Err())
		if round.turnID != "" {
			e.unregisterTurn(round.turnID)
		}
		e.abortPendingTools(session)
		if round.turnID != "" {
			cctx, cancel := context.WithTimeout(context.Background(), 3*time.Second)
			defer cancel()
			_, _ = e.sendRPC(cctx, "turn/interrupt", map[string]any{
				"threadId": session.threadID,
				"turnId":   round.turnID,
			})
		}
		return ctx.Err()
	}
}

func (e *Engine) abortPendingTools(session *codexSession) {
	e.mu.Lock()
	var list []*pendingToolCall
	for extID, pt := range session.pendingTool {
		delete(session.pendingTool, extID)
		list = append(list, pt)
	}
	e.mu.Unlock()

	var turnToInterrupt string
	for _, pt := range list {
		if pt.orphanTimer != nil {
			pt.orphanTimer.Stop()
		}
		e.callIDMapper.DeleteByExternal(pt.externalCallID)
		_ = e.sendServerResponse(pt.rpcID, map[string]any{
			"success": false,
			"contentItems": []map[string]any{
				{"type": "inputText", "text": "Cancelled by client"},
			},
		})
		if pt.turnID != "" {
			turnToInterrupt = pt.turnID
		}
	}
	if turnToInterrupt != "" {
		cctx, cancel := context.WithTimeout(context.Background(), 3*time.Second)
		defer cancel()
		_, _ = e.sendRPC(cctx, "turn/interrupt", map[string]any{
			"threadId": session.threadID,
			"turnId":   turnToInterrupt,
		})
	}
}

func (e *Engine) buildTurnInputs(req *edgepb.CanonicalRequest, promptText string) ([]map[string]any, []string) {
	inputs, tempFiles, err := e.buildTurnInputsWithReplay(req, promptText, false)
	if err != nil {
		return []map[string]any{{"type": "text", "text": firstNonEmptyCodexText(promptText, "Hello")}}, nil
	}
	return inputs, tempFiles
}

func firstNonEmptyCodexText(vals ...string) string {
	for _, v := range vals {
		if v != "" {
			return v
		}
	}
	return ""
}

func (e *Engine) buildTurnInputsWithReplay(req *edgepb.CanonicalRequest, promptText string, fullReplay bool) ([]map[string]any, []string, error) {
	var inputs []map[string]any
	var tempFiles []string
	cleanupOnErr := func() {
		for _, f := range tempFiles {
			_ = os.Remove(f)
		}
	}

	safeReqID := "req"
	if req != nil {
		safeReqID = engine.SanitizeTempFileToken(req.RequestID)
	}

	appendImageBlock := func(idx int, img *edgepb.ContentBlock) error {
		resolved, err := engine.ResolveImageSource(img)
		if err != nil {
			return err
		}
		if resolved == nil {
			return nil
		}
		if resolved.IsURL {
			inputs = append(inputs, map[string]any{
				"type": "image",
				"url":  resolved.URL,
			})
			return nil
		}
		ext := engine.ImageExtensionForMIME(resolved.MIMEType)
		f, err := os.CreateTemp("", fmt.Sprintf("td-codex-img-%s-*_%d%s", safeReqID, idx, ext))
		if err != nil {
			return fmt.Errorf("创建临时图片文件失败: %w", err)
		}
		tmpFile := f.Name()
		if _, wErr := f.Write(resolved.Data); wErr != nil {
			_ = f.Close()
			_ = os.Remove(tmpFile)
			return fmt.Errorf("写入临时图片文件失败: %w", wErr)
		}
		if cErr := f.Close(); cErr != nil {
			_ = os.Remove(tmpFile)
			return fmt.Errorf("关闭临时图片文件失败: %w", cErr)
		}
		_ = os.Chmod(tmpFile, 0o600)
		tempFiles = append(tempFiles, tmpFile)
		inputs = append(inputs, map[string]any{
			"type": "localImage",
			"path": tmpFile,
		})
		return nil
	}

	if fullReplay && engine.HasEarlierImages(req) {
		imgIdx := 0
		for _, item := range engine.BuildReplayItems(req, engine.DefaultMaxReplayedImages) {
			switch item.Type {
			case "text":
				if item.Text != "" {
					inputs = append(inputs, map[string]any{"type": "text", "text": item.Text})
				}
			case "image":
				if err := appendImageBlock(imgIdx, item.Image); err != nil {
					cleanupOnErr()
					return nil, nil, err
				}
				imgIdx++
			}
		}
		if len(inputs) == 0 {
			inputs = append(inputs, map[string]any{"type": "text", "text": "Hello"})
		}
		return inputs, tempFiles, nil
	}

	if promptText == "" {
		promptText = "Hello"
	}
	inputs = append(inputs, map[string]any{
		"type": "text",
		"text": promptText,
	})
	for idx, img := range engine.ExtractIncrementalUserImages(req) {
		if err := appendImageBlock(idx, img); err != nil {
			cleanupOnErr()
			return nil, nil, err
		}
	}
	return inputs, tempFiles, nil
}

const (
	codexMaxToolNameLen      = 128
	codexMaxNamespaceLen     = 64
	codexMaxNamespaceDescLen = 1024
)

// 对齐 codex-rs/app-server validate_dynamic_tools 中的保留 Responses API namespace 列表
var codexReservedResponsesNamespaces = map[string]bool{
	"api_tool":            true,
	"browser":             true,
	"computer":            true,
	"container":           true,
	"file_search":         true,
	"functions":           true,
	"image_gen":           true,
	"multi_tool_use":      true,
	"python":              true,
	"python_user_visible": true,
	"submodel_delegator":  true,
	"terminal":            true,
	"tool_search":         true,
	"web":                 true,
}

func isCodexReservedMCPName(name string) bool {
	return name == "mcp" || strings.HasPrefix(name, "mcp__")
}

func isCodexValidIdentifier(value string, maxLen int) bool {
	if value == "" || len(value) > maxLen {
		return false
	}
	for i := 0; i < len(value); i++ {
		b := value[i]
		if !((b >= 'a' && b <= 'z') || (b >= 'A' && b <= 'Z') || (b >= '0' && b <= '9') || b == '_' || b == '-') {
			return false
		}
	}
	return true
}

func isCodexValidNamespace(name string) bool {
	return isCodexValidIdentifier(name, codexMaxNamespaceLen) &&
		!isCodexReservedMCPName(name) &&
		!codexReservedResponsesNamespaces[name]
}

func isCodexValidToolName(name string) bool {
	return isCodexValidIdentifier(name, codexMaxToolNameLen) && !isCodexReservedMCPName(name)
}

func isCodexValidTopToolName(name string) bool {
	return isCodexValidToolName(name) && !codexReservedBuiltinTopTools[name]
}

func sanitizeCodexIdentifier(orig string, maxLen int, fallback string, isNamespace, isTopTool bool) string {
	var b strings.Builder
	b.Grow(len(orig))
	for i := 0; i < len(orig); i++ {
		c := orig[i]
		if (c >= 'a' && c <= 'z') || (c >= 'A' && c <= 'Z') || (c >= '0' && c <= '9') || c == '_' || c == '-' {
			b.WriteByte(c)
		} else {
			b.WriteByte('_')
		}
	}
	s := b.String()
	if s == "" {
		s = fallback
	}
	if isCodexReservedMCPName(s) || (isNamespace && codexReservedResponsesNamespaces[s]) || (isTopTool && codexReservedBuiltinTopTools[s]) {
		s = "ext_" + s
	}
	if len(s) > maxLen {
		sum := sha256.Sum256([]byte(orig))
		suffix := "_" + hex.EncodeToString(sum[:4])
		keep := maxLen - len(suffix)
		if keep < 1 {
			keep = 1
		}
		s = s[:keep] + suffix
	}
	return s
}

func allocateCodexName(orig string, maxLen int, fallback string, isNamespace, isTopTool bool, used map[string]bool) string {
	var valid bool
	if isNamespace {
		valid = isCodexValidNamespace(orig)
	} else if isTopTool {
		valid = isCodexValidTopToolName(orig)
	} else {
		valid = isCodexValidToolName(orig)
	}
	if valid && !used[orig] {
		used[orig] = true
		return orig
	}
	base := sanitizeCodexIdentifier(orig, maxLen, fallback, isNamespace, isTopTool)
	if !used[base] {
		used[base] = true
		return base
	}
	for i := 2; ; i++ {
		suffix := fmt.Sprintf("_%d", i)
		prefix := base
		if len(prefix)+len(suffix) > maxLen {
			keep := maxLen - len(suffix)
			if keep < 1 {
				keep = 1
			}
			prefix = prefix[:keep]
		}
		cand := prefix + suffix
		if !used[cand] {
			used[cand] = true
			return cand
		}
	}
}

func truncateRunes(s string, maxRunes int) string {
	if utf8.RuneCountInString(s) <= maxRunes {
		return s
	}
	count := 0
	for idx := range s {
		if count == maxRunes {
			return s[:idx]
		}
		count++
	}
	return s
}

func buildCodexDynamicTools(tools []*edgepb.ToolDef) []map[string]any {
	specs, _ := buildCodexDynamicToolsWithAliases(tools)
	return specs
}

func buildCodexDynamicToolsWithAliases(tools []*edgepb.ToolDef) ([]map[string]any, *codexToolAliasMap) {
	if len(tools) == 0 {
		return nil, nil
	}

	aliases := &codexToolAliasMap{
		wireToOrigNS:   make(map[string]string),
		wireToOrigTool: make(map[codexToolKey]codexToolKey),
	}

	type nsGroup struct {
		origName    string
		wireName    string
		description string
		subTools    []map[string]any
		seenOrig    map[string]bool
		usedWire    map[string]bool
		emitted     bool
	}
	nsMap := make(map[string]*nsGroup)
	var nsOrder []string

	classifyTool := func(t *edgepb.ToolDef) (isDecl bool, nsKey string) {
		name := strings.TrimSpace(t.Name)
		toolType := strings.ToLower(strings.TrimSpace(t.ToolType))
		nsName := strings.TrimSpace(t.NamespaceName)
		if toolType == "namespace" && (nsName == "" || nsName == name) {
			key := nsName
			if key == "" {
				key = name
			}
			return true, key
		}
		if nsName != "" {
			return false, nsName
		}
		return false, ""
	}

	// 预扫描：先为本来就合法的原始 namespace 与 tool 名预留名字，避免被其他需要改名的项抢占
	usedNS := make(map[string]bool)
	usedTopTools := make(map[string]bool)
	preReservedSubTools := make(map[string]map[string]bool)
	for _, t := range tools {
		if t == nil {
			continue
		}
		name := strings.TrimSpace(t.Name)
		if name == "" {
			continue
		}
		isDecl, nsKey := classifyTool(t)
		if nsKey != "" && isCodexValidNamespace(nsKey) {
			usedNS[nsKey] = true
		}
		if isDecl {
			continue
		}
		if nsKey == "" {
			if isCodexValidTopToolName(name) {
				usedTopTools[name] = true
			}
		} else if isCodexValidToolName(name) {
			if preReservedSubTools[nsKey] == nil {
				preReservedSubTools[nsKey] = make(map[string]bool)
			}
			preReservedSubTools[nsKey][name] = true
		}
	}

	ensureNS := func(origNS, desc string) *nsGroup {
		g, ok := nsMap[origNS]
		if !ok {
			wireNS := origNS
			if !isCodexValidNamespace(origNS) {
				wireNS = allocateCodexName(origNS, codexMaxNamespaceLen, "ns", true, false, usedNS)
			} else {
				usedNS[origNS] = true
			}
			if wireNS != origNS {
				aliases.wireToOrigNS[wireNS] = origNS
			}
			usedSub := make(map[string]bool)
			for k := range preReservedSubTools[origNS] {
				usedSub[k] = true
			}
			g = &nsGroup{
				origName:    origNS,
				wireName:    wireNS,
				description: desc,
				subTools:    make([]map[string]any, 0),
				seenOrig:    make(map[string]bool),
				usedWire:    usedSub,
			}
			nsMap[origNS] = g
			nsOrder = append(nsOrder, origNS)
		} else if g.description == "" && desc != "" {
			g.description = desc
		}
		return g
	}

	toFunctionSpec := func(t *edgepb.ToolDef, wireName string) map[string]any {
		toolType := strings.ToLower(strings.TrimSpace(t.ToolType))
		if toolType == "custom" {
			return map[string]any{
				"type":        "function",
				"name":        wireName,
				"description": t.Description,
				"inputSchema": map[string]any{
					"type": "object",
					"properties": map[string]any{
						"input": map[string]any{"type": "string"},
					},
					"required": []string{"input"},
				},
			}
		}
		return map[string]any{
			"type":        "function",
			"name":        wireName,
			"description": t.Description,
			"inputSchema": cleanJSONSchema(t.InputSchemaJSON),
		}
	}

	// 第一遍：收集显式 namespace 定义以及带 NamespaceName 的子工具
	for _, t := range tools {
		if t == nil || strings.TrimSpace(t.Name) == "" {
			continue
		}
		origName := strings.TrimSpace(t.Name)
		isDecl, nsKey := classifyTool(t)
		if isDecl {
			ensureNS(nsKey, t.Description)
			continue
		}
		if nsKey != "" {
			g := ensureNS(nsKey, "")
			if g.seenOrig[origName] {
				continue
			}
			g.seenOrig[origName] = true
			wireName := origName
			if !isCodexValidToolName(origName) {
				wireName = allocateCodexName(origName, codexMaxToolNameLen, "tool", false, false, g.usedWire)
			} else {
				g.usedWire[origName] = true
			}
			if g.wireName != g.origName || wireName != origName {
				aliases.wireToOrigTool[codexToolKey{namespace: g.wireName, name: wireName}] = codexToolKey{
					namespace: g.origName,
					name:      origName,
				}
			}
			g.subTools = append(g.subTools, toFunctionSpec(t, wireName))
		}
	}

	// 第二遍：按顺序构建顶层 dynamicTools（含归并后的 NamespaceDynamicToolSpec）
	var out []map[string]any
	emitNS := func(g *nsGroup) {
		if g == nil || g.emitted {
			return
		}
		g.emitted = true
		if len(g.subTools) == 0 {
			return
		}
		desc := g.description
		if desc == "" {
			desc = "Namespace " + g.origName
		}
		desc = truncateRunes(desc, codexMaxNamespaceDescLen)
		out = append(out, map[string]any{
			"type":        "namespace",
			"name":        g.wireName,
			"description": desc,
			"tools":       g.subTools,
		})
	}

	seenTopOrig := make(map[string]bool)
	for _, t := range tools {
		if t == nil || strings.TrimSpace(t.Name) == "" {
			continue
		}
		origName := strings.TrimSpace(t.Name)
		isDecl, nsKey := classifyTool(t)
		if isDecl || nsKey != "" {
			emitNS(nsMap[nsKey])
			continue
		}
		if seenTopOrig[origName] {
			continue
		}
		seenTopOrig[origName] = true
		wireName := origName
		if !isCodexValidTopToolName(origName) {
			wireName = allocateCodexName(origName, codexMaxToolNameLen, "tool", false, true, usedTopTools)
		} else {
			usedTopTools[origName] = true
		}
		if wireName != origName {
			aliases.wireToOrigTool[codexToolKey{namespace: "", name: wireName}] = codexToolKey{
				namespace: "",
				name:      origName,
			}
		}
		out = append(out, toFunctionSpec(t, wireName))
	}

	for _, key := range nsOrder {
		emitNS(nsMap[key])
	}
	if !aliases.hasAliases() {
		return out, nil
	}
	return out, aliases
}

func cleanJSONSchema(raw string) map[string]any {
	fallback := map[string]any{"type": "object", "properties": map[string]any{}}
	if strings.TrimSpace(raw) == "" {
		return fallback
	}
	var parsed map[string]any
	if err := json.Unmarshal([]byte(raw), &parsed); err != nil || parsed == nil {
		return fallback
	}
	delete(parsed, "$schema")
	if t, hasType := parsed["type"]; !hasType || t == "null" {
		parsed["type"] = "object"
	}
	return parsed
}

func (e *Engine) sendRaw(payload any) error {
	data, err := json.Marshal(payload)
	if err != nil {
		return err
	}
	data = append(data, '\n')
	e.writeMu.Lock()
	defer e.writeMu.Unlock()
	e.mu.Lock()
	stdin := e.stdin
	e.mu.Unlock()
	if stdin == nil {
		return errors.New("codex: stdin 不可用")
	}
	_, err = stdin.Write(data)
	return err
}

func (e *Engine) sendNotification(method string, params any) error {
	msg := map[string]any{
		"jsonrpc": "2.0",
		"method":  method,
	}
	if params != nil {
		msg["params"] = params
	}
	return e.sendRaw(msg)
}

func (e *Engine) sendServerResponse(id any, result any) error {
	return e.sendRaw(map[string]any{
		"jsonrpc": "2.0",
		"id":      id,
		"result":  result,
	})
}

func (e *Engine) sendRPC(ctx context.Context, method string, params any) (json.RawMessage, error) {
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	id := atomic.AddInt64(&e.rpcSeq, 1)
	idKey := fmt.Sprintf("%d", id)
	pending := &pendingRPC{
		resCh: make(chan json.RawMessage, 1),
		errCh: make(chan error, 1),
	}

	e.mu.Lock()
	e.pendingRPCs[idKey] = pending
	timeout := e.rpcTimeout
	e.mu.Unlock()

	reqPayload := map[string]any{
		"jsonrpc": "2.0",
		"id":      id,
		"method":  method,
	}
	if params != nil {
		reqPayload["params"] = params
	}
	if err := e.sendRaw(reqPayload); err != nil {
		e.mu.Lock()
		delete(e.pendingRPCs, idKey)
		e.mu.Unlock()
		return nil, err
	}

	timer := time.NewTimer(timeout)
	defer timer.Stop()

	select {
	case res := <-pending.resCh:
		return res, nil
	case err := <-pending.errCh:
		return nil, err
	case <-timer.C:
		e.mu.Lock()
		delete(e.pendingRPCs, idKey)
		e.mu.Unlock()
		return nil, fmt.Errorf("codex: RPC %s 超时", method)
	case <-ctx.Done():
		e.mu.Lock()
		delete(e.pendingRPCs, idKey)
		e.mu.Unlock()
		return nil, ctx.Err()
	}
}

func (e *Engine) Health() engine.HealthStatus {
	e.mu.Lock()
	closed := e.closed
	started := e.started
	e.mu.Unlock()
	if closed {
		return engine.HealthStatus{Healthy: false, Status: "STOPPED", UpdatedAt: time.Now()}
	}
	status := "ONLINE"
	if !started {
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
	slot := e.slotSnapshot()
	maxConc := int32(slot.MaxConcurrency)
	if maxConc <= 0 {
		maxConc = 1
	}
	return engine.SlotRuntimeState{
		SlotID:          slot.SlotID,
		EngineType:      config.EngineCodexAppServer,
		CapabilityTier:  config.TierL1,
		Models:          slot.Models,
		Status:          h.Status,
		ActiveStreams:   h.ActiveStreams,
		MaxConcurrency:  maxConc,
		SoftCapPercent:  int32(slot.SoftCapPercent),
		BuiltinAttempts: e.builtinAttempts.Load(),
		RewrittenPaths:  e.rewrittenPaths.Load(),
	}
}

func (e *Engine) Close() error {
	if !e.hasExternalAuthChanged() {
		e.syncAuthBackToSlotHome()
	}
	e.mu.Lock()
	e.closed = true
	cmd := e.cmd
	stdin := e.stdin
	exitCh := e.procExitCh
	e.cmd = nil
	e.stdin = nil
	e.procExitCh = nil
	e.started = false
	e.mu.Unlock()

	if stdin != nil {
		_ = stdin.Close()
	}
	if cmd != nil && cmd.Process != nil {
		gracefullyExited := false
		if exitCh != nil {
			select {
			case <-exitCh:
				gracefullyExited = true
			case <-time.After(150 * time.Millisecond):
			}
		}
		if !gracefullyExited {
			_ = cmd.Process.Kill()
			if exitCh != nil {
				select {
				case <-exitCh:
				case <-time.After(500 * time.Millisecond):
				}
			}
		}
	}
	if !e.hasExternalAuthChanged() {
		e.syncAuthBackToSlotHome()
	}
	return nil
}
