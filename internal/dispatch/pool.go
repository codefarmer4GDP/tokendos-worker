package dispatch

import (
	"context"
	"crypto/rand"
	"crypto/subtle"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"sort"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"github.com/codefarmer4GDP/tokendos-worker/internal/config"
	"github.com/codefarmer4GDP/tokendos-worker/internal/egress"
	"github.com/codefarmer4GDP/tokendos-worker/internal/engine"
	"github.com/codefarmer4GDP/tokendos-worker/internal/engine/antigravity"
	"github.com/codefarmer4GDP/tokendos-worker/internal/engine/claude"
	"github.com/codefarmer4GDP/tokendos-worker/internal/engine/codex"
	"github.com/codefarmer4GDP/tokendos-worker/internal/engine/passthrough"
	edgepb "github.com/codefarmer4GDP/tokendos-worker/internal/proto"
	"github.com/codefarmer4GDP/tokendos-worker/internal/usage"
)

var (
	WorkerVersion   = "3.0.11"
	WorkerCommit    = "dev"
	WorkerBuildDate = "unknown"
)

const (
	affinityTTL = 30 * time.Minute
)

var (
	ErrDraining               = errors.New("dispatch: worker is draining")
	ErrNoMatchingSlot         = errors.New("dispatch: no enabled slot matches requested model or key permissions")
	ErrUnsupportedByCLIEngine = errors.New("dispatch: request requires L0 capabilities not supported by CLI engines")
	ErrWorkerBusy             = errors.New("dispatch: all matching slots are busy or cooling")
	// ErrWorkerUnavailable 表示匹配到的槽位全部处于摘流 / 停用 / 冷却窗内，等排队也解不开。
	// 与 ErrWorkerBusy（并发打满，等一会儿就有槽位）必须分开：前者重试不会自愈，
	// 对客户端要回 503；后者是瞬时容量，回 429 + Retry-After。
	// 混用 429 的后果：Codex 把 429 当限流硬重试，重试耗尽只显示
	// "exceeded retry limit, last status: 429 Too Many Requests" 并吞掉真实原因。
	ErrWorkerUnavailable = errors.New("dispatch: all matching slots are drained, disabled or cooling")
)

// EngineFactory 根据槽位配置创建推理引擎实例（可由测试注入 mock Engine）
type EngineFactory func(slot config.SlotConfig) engine.Engine

// DefaultEngineFactory 默认生产引擎工厂
func DefaultEngineFactory(slot config.SlotConfig) engine.Engine {
	switch strings.ToUpper(strings.TrimSpace(slot.EngineType)) {
	case config.EngineCodexAppServer:
		return codex.New(slot)
	case config.EngineClaudeCLI:
		return claude.New(slot)
	case config.EngineAntigravityCLI:
		return antigravity.New(slot)
	default:
		return passthrough.New(slot)
	}
}

// ManagedSlot 受管槽位对象
type ManagedSlot struct {
	mu                  sync.RWMutex
	Config              config.SlotConfig
	Engine              engine.Engine
	EgressIPHash        string
	EgressASNType       string
	Cooling             bool
	ManualDrain         bool
	Usage5hPct          float64
	Inflight            int32
	InvokeSeq           uint64
	LastUsedAt          time.Time
	QuotaSnap           *SlotQuotaSnapshot
	AutoDrains          map[string]autoDrainEntry
	ConsecutiveFailures int
}

// InferenceStatusSnapshot HTTP 推理服务运行时状态快照
type InferenceStatusSnapshot struct {
	Enabled        bool   `json:"enabled"`
	Listening      bool   `json:"listening"`
	ListenAddr     string `json:"listen_addr"`
	BoundAddr      string `json:"bound_addr,omitempty"`
	PublicBaseURL  string `json:"public_base_url,omitempty"`
	EnabledKeys    int    `json:"enabled_keys"`
	TotalKeys      int    `json:"total_keys"`
	DisabledReason string `json:"disabled_reason,omitempty"`
	LastError      string `json:"last_error,omitempty"`
}

// InferenceStatusProvider 提供实时 HTTP 推理监听状态
type InferenceStatusProvider interface {
	RuntimeStatus() InferenceStatusSnapshot
}

// WorkerStatusSnapshot Worker 总体状态快照
type WorkerStatusSnapshot struct {
	WorkerID      string                  `json:"worker_id"`
	WorkerVersion string                  `json:"worker_version"`
	Draining      bool                    `json:"draining"`
	ActiveStreams int32                   `json:"active_streams"`
	SlotsCount    int                     `json:"slots_count"`
	UptimeSec     int64                   `json:"uptime_sec"`
	Inference     InferenceStatusSnapshot `json:"inference"`
}

// ConfigView 本地管理面展示的基础节点配置视图
type ConfigView struct {
	WorkerID     string                    `json:"worker_id"`
	AdminListen  string                    `json:"admin_listen"`
	ConfigPath   string                    `json:"config_path"`
	Usage        config.UsageConfig        `json:"usage"`
	UsageDBPath  string                    `json:"usage_db_path,omitempty"`
	RuntimeCheck config.RuntimeCheckConfig `json:"runtime_check"`
}

// RuntimeCheckPatch 更新 CLI 运行时新版本定时检查配置补丁
type RuntimeCheckPatch struct {
	Enabled          *bool   `json:"enabled,omitempty"`
	CheckIntervalSec *int    `json:"check_interval_sec,omitempty"`
	Mirror           *string `json:"mirror,omitempty"`
	ProxyURL         *string `json:"proxy_url,omitempty"`
}

// ConfigPatch 更新节点基础配置
type ConfigPatch struct {
	WorkerID     string             `json:"worker_id"`
	RuntimeCheck *RuntimeCheckPatch `json:"runtime_check,omitempty"`
}

// InferenceConfigPatch 更新推理端点配置的补丁
type InferenceConfigPatch struct {
	Enabled       *bool                 `json:"enabled"`
	Listen        *string               `json:"listen"`
	PublicBaseURL *string               `json:"public_base_url"`
	QueueWaitMs   *int                  `json:"queue_wait_ms"`
	MaxBodyBytes  *int64                `json:"max_body_bytes"`
	Routing       *config.RoutingConfig `json:"routing,omitempty"`
}

// APIKeyView 管理面返回的 API Key 视图（包含完整密钥供列表复制）
type APIKeyView struct {
	ID             string   `json:"id"`
	Name           string   `json:"name"`
	Key            string   `json:"key,omitempty"`
	KeyPrefix      string   `json:"key_prefix"`
	Enabled        bool     `json:"enabled"`
	Expired        bool     `json:"expired"`
	AllowedSlots   []string `json:"allowed_slots,omitempty"`
	AllowedEngines []string `json:"allowed_engines,omitempty"`
	AllowedModels  []string `json:"allowed_models,omitempty"`
	MaxConcurrency int      `json:"max_concurrency,omitempty"`
	RPM            int      `json:"rpm,omitempty"`
	IPAllowlist    []string `json:"ip_allowlist,omitempty"`
	ExpiresAt      string   `json:"expires_at,omitempty"`
	CreatedAt      string   `json:"created_at,omitempty"`
}

// CreateAPIKeyRequest 新建 API Key 请求
type CreateAPIKeyRequest struct {
	Name           string   `json:"name"`
	AllowedSlots   []string `json:"allowed_slots"`
	AllowedEngines []string `json:"allowed_engines"`
	AllowedModels  []string `json:"allowed_models"`
	MaxConcurrency int      `json:"max_concurrency"`
	RPM            int      `json:"rpm"`
	IPAllowlist    []string `json:"ip_allowlist"`
	ExpiresAt      string   `json:"expires_at"`
}

// CreatedAPIKeyResult 新建成功结果（明文 api_key 仅展示这一次）
type CreatedAPIKeyResult struct {
	APIKey string     `json:"api_key"`
	Key    APIKeyView `json:"key"`
}

// UpdateAPIKeyPatch 修改 API Key 权限或启停状态
type UpdateAPIKeyPatch struct {
	Name           *string   `json:"name"`
	Enabled        *bool     `json:"enabled"`
	AllowedSlots   *[]string `json:"allowed_slots"`
	AllowedEngines *[]string `json:"allowed_engines"`
	AllowedModels  *[]string `json:"allowed_models"`
	MaxConcurrency *int      `json:"max_concurrency"`
	RPM            *int      `json:"rpm"`
	IPAllowlist    *[]string `json:"ip_allowlist"`
	ExpiresAt      *string   `json:"expires_at"`
}

// SelectionFilter 单次推理选槽的权限与能力约束
type SelectionFilter struct {
	AllowedSlots   []string
	AllowedEngines []string
	AllowedModels  []string
	RequiresL0Only bool
}

// SlotView 管理面展示的单账号综合视图
type SlotView struct {
	DisplayName   string                  `json:"display_name"`
	Email         string                  `json:"email,omitempty"`
	PlanTier      string                  `json:"plan_tier,omitempty"`
	Config        config.SlotConfig       `json:"config"`
	RedactedProxy string                  `json:"redacted_proxy"`
	Runtime       engine.SlotRuntimeState `json:"runtime"`
	InvokeSeq     uint64                  `json:"-"`
}

type affinityEntry struct {
	slotID    string
	expiresAt time.Time
}

// Pool 本地多槽位引擎管理与推理调度器
type Pool struct {
	mu            sync.RWMutex
	cfg           *config.WorkerConfig
	cfgPath       string
	engineFactory EngineFactory
	windowTracker *egress.WindowTracker
	probeEndpoint string
	startedAt     time.Time

	draining atomic.Bool

	slots     map[string]*ManagedSlot
	slotOrder []string

	streamsMu       sync.Mutex
	activeStreams   map[string]string
	streamsDoneCond *sync.Cond

	affinityMu sync.Mutex
	affinity   map[string]affinityEntry

	notifyMu sync.Mutex
	notifyCh chan struct{}

	rrCursor     atomic.Uint64
	invokeSeqGen atomic.Uint64

	onInfMu            sync.RWMutex
	onInferenceChanged func(config.InferenceConfig)

	onRateLimitMu     sync.RWMutex
	onSlotRateLimited func(slotID string)

	onCodexRateLimitsMu sync.RWMutex
	onCodexRateLimits   func(slotID string, rawParams json.RawMessage)

	onClaudeRateLimitsMu sync.RWMutex
	onClaudeRateLimits   func(slotID string, rawInfo json.RawMessage)

	usageMu    sync.RWMutex
	usageStore *usage.Store
}

// InferTrace 用于在 Pool.Infer 执行期间向调用方回传最终命中槽位及切号重试次数
type InferTrace struct {
	SlotID        string
	SlotName      string
	EngineType    string
	FailoverCount int
}

type inferTraceCtxKey struct{}

// WithInferTrace 将 InferTrace 注入上下文供 Pool.Infer 写入命中槽位元信息
func WithInferTrace(ctx context.Context, trace *InferTrace) context.Context {
	if trace == nil {
		return ctx
	}
	return context.WithValue(ctx, inferTraceCtxKey{}, trace)
}

func inferTraceFromContext(ctx context.Context) *InferTrace {
	if ctx == nil {
		return nil
	}
	trace, _ := ctx.Value(inferTraceCtxKey{}).(*InferTrace)
	return trace
}

// SetUsageStore 绑定本地 SQLite 调用统计存储实例
func (p *Pool) SetUsageStore(store *usage.Store) {
	p.usageMu.Lock()
	p.usageStore = store
	p.usageMu.Unlock()
}

// UsageStore 返回已绑定的调用统计存储实例（未开启或未绑定时返回 nil）
func (p *Pool) UsageStore() *usage.Store {
	p.usageMu.RLock()
	defer p.usageMu.RUnlock()
	return p.usageStore
}

// New 创建本地槽位调度池
func New(cfg *config.WorkerConfig, cfgPath string, factory EngineFactory) *Pool {
	if cfg == nil {
		cfg = &config.WorkerConfig{}
	}
	cfg.ApplyDefaults()
	if factory == nil {
		factory = DefaultEngineFactory
	}

	p := &Pool{
		cfg:           cfg,
		cfgPath:       cfgPath,
		engineFactory: factory,
		startedAt:     time.Now(),
		slots:         make(map[string]*ManagedSlot),
		activeStreams: make(map[string]string),
		affinity:      make(map[string]affinityEntry),
		notifyCh:      make(chan struct{}),
	}
	p.streamsDoneCond = sync.NewCond(&p.streamsMu)
	p.windowTracker = egress.NewWindowTracker(p.onSoftCapStatusChanged)

	for _, sc := range cfg.Slots {
		p.addOrReplaceSlotLocked(sc)
	}
	return p
}

// SetOnInferenceChanged 注册推理配置 / Key 变更后的热生效回调
func (p *Pool) SetOnInferenceChanged(fn func(config.InferenceConfig)) {
	p.onInfMu.Lock()
	defer p.onInfMu.Unlock()
	p.onInferenceChanged = fn
}

func (p *Pool) emitInferenceChanged(cfg config.InferenceConfig) {
	p.onInfMu.RLock()
	fn := p.onInferenceChanged
	p.onInfMu.RUnlock()
	if fn != nil {
		fn(cfg)
	}
}

func (p *Pool) broadcastSlotEvent() {
	p.notifyMu.Lock()
	close(p.notifyCh)
	p.notifyCh = make(chan struct{})
	p.notifyMu.Unlock()
}

func (p *Pool) waitSignalChan() <-chan struct{} {
	p.notifyMu.Lock()
	ch := p.notifyCh
	p.notifyMu.Unlock()
	return ch
}

// SetProbeEndpoint 供单元测试覆盖出口 IP 探测端点
func (p *Pool) SetProbeEndpoint(url string) {
	p.mu.Lock()
	defer p.mu.Unlock()
	p.probeEndpoint = url
}

// WindowTracker 返回 5h 滑动窗口统计器
func (p *Pool) WindowTracker() *egress.WindowTracker {
	return p.windowTracker
}

// SetOnCodexRateLimits 注册监听 codex app-server 被动推送 account/rateLimits/updated 的回调
func (p *Pool) SetOnCodexRateLimits(fn func(slotID string, rawParams json.RawMessage)) {
	p.onCodexRateLimitsMu.Lock()
	p.onCodexRateLimits = fn
	p.onCodexRateLimitsMu.Unlock()

	p.reattachAllEngineCallbacks()
}

// SetOnClaudeRateLimits 注册监听 Claude stream-json 被动推送 rate_limit_event 的回调
func (p *Pool) SetOnClaudeRateLimits(fn func(slotID string, rawInfo json.RawMessage)) {
	p.onClaudeRateLimitsMu.Lock()
	p.onClaudeRateLimits = fn
	p.onClaudeRateLimitsMu.Unlock()

	p.reattachAllEngineCallbacks()
}

func (p *Pool) reattachAllEngineCallbacks() {
	p.mu.RLock()
	slots := make([]*ManagedSlot, 0, len(p.slots))
	for _, ms := range p.slots {
		slots = append(slots, ms)
	}
	p.mu.RUnlock()

	for _, ms := range slots {
		ms.mu.RLock()
		eng := ms.Engine
		ms.mu.RUnlock()
		p.attachEngineCallbacks(eng)
	}
}

func (p *Pool) attachEngineCallbacks(eng engine.Engine) {
	if ce, ok := eng.(*codex.Engine); ok && ce != nil {
		ce.SetOnRateLimitsUpdated(func(slotID string, rawParams json.RawMessage) {
			p.onCodexRateLimitsMu.RLock()
			cb := p.onCodexRateLimits
			p.onCodexRateLimitsMu.RUnlock()
			if cb != nil {
				cb(slotID, rawParams)
			}
		})
	}
	if cl, ok := eng.(*claude.Engine); ok && cl != nil {
		cl.SetOnRateLimitsUpdated(func(slotID string, rawInfo json.RawMessage) {
			p.onClaudeRateLimitsMu.RLock()
			cb := p.onClaudeRateLimits
			p.onClaudeRateLimitsMu.RUnlock()
			if cb != nil {
				cb(slotID, rawInfo)
			}
		})
	}
}

func (p *Pool) createEngine(sc config.SlotConfig) engine.Engine {
	eng := p.engineFactory(sc)
	p.attachEngineCallbacks(eng)
	return eng
}

// RestoreWindowUsageFromStore 在 Worker 启动挂载 usageStore 后回填近 5 小时槽位真实 Token 与请求数
func (p *Pool) RestoreWindowUsageFromStore(ctx context.Context) {
	store := p.UsageStore()
	if store == nil || p.windowTracker == nil {
		return
	}
	since := time.Now().UTC().Add(-egress.DefaultWindowDuration)
	samples, err := store.LoadRecentSlotTokenSamples(ctx, since)
	if err != nil || len(samples) == 0 {
		return
	}
	for _, s := range samples {
		sc, ok := p.GetSlotConfig(s.SlotID)
		if !ok {
			continue
		}
		pct := p.windowTracker.ReplayTokenSample(s.SlotID, int(s.BillableTokens), int(s.TotalTokens), sc.SoftCapPercent, s.CreatedAt)
		p.mu.RLock()
		ms := p.slots[s.SlotID]
		p.mu.RUnlock()
		if ms != nil {
			ms.mu.Lock()
			ms.Usage5hPct = pct
			ms.mu.Unlock()
		}
	}
}

// GetSlotEngine 返回指定槽位当前绑定的运行引擎实例（供管理面复用常驻 codex app-server 原生 JSON-RPC）
func (p *Pool) GetSlotEngine(slotID string) (engine.Engine, bool) {
	slotID = strings.TrimSpace(slotID)
	p.mu.RLock()
	ms, ok := p.slots[slotID]
	p.mu.RUnlock()
	if !ok || ms == nil {
		return nil, false
	}
	ms.mu.RLock()
	eng := ms.Engine
	enabled := ms.Config.Enabled
	ms.mu.RUnlock()
	if !enabled || eng == nil {
		return nil, false
	}
	return eng, true
}

func (p *Pool) addOrReplaceSlotLocked(sc config.SlotConfig) {
	sc.ApplyDefaults()
	if old, exists := p.slots[sc.SlotID]; exists {
		if old.Engine != nil {
			_ = old.Engine.Close()
		}
	} else {
		p.slotOrder = append(p.slotOrder, sc.SlotID)
	}

	var eng engine.Engine
	if sc.Enabled {
		eng = p.createEngine(sc)
	}
	p.windowTracker.ConfigureSlot(sc.SlotID, sc.SoftCapPercent, egress.DefaultWindow5hTokenBudget)
	p.slots[sc.SlotID] = &ManagedSlot{
		Config:        sc,
		Engine:        eng,
		EgressASNType: egress.ASNResidential,
	}
}

func (p *Pool) onSoftCapStatusChanged(slotID string, cooling bool, usagePercent float64, reason string) {
	_ = cooling
	_ = reason
	p.mu.RLock()
	ms := p.slots[slotID]
	p.mu.RUnlock()
	if ms != nil {
		ms.mu.Lock()
		ms.Usage5hPct = usagePercent
		ms.mu.Unlock()
	}
}

// StartEngines 预热启动所有已启用槽位引擎并异步探测出口 IP Hash
func (p *Pool) StartEngines(ctx context.Context) {
	p.mu.RLock()
	list := make([]*ManagedSlot, 0, len(p.slots))
	for _, s := range p.slots {
		list = append(list, s)
	}
	probeURL := p.probeEndpoint
	p.mu.RUnlock()

	for _, ms := range list {
		ms.mu.RLock()
		cfg := ms.Config
		eng := ms.Engine
		ms.mu.RUnlock()

		if cfg.Enabled && eng != nil {
			_ = eng.Start(ctx)
		}
		go func(slot *ManagedSlot, sc config.SlotConfig) {
			pctx, cancel := context.WithTimeout(ctx, 4*time.Second)
			defer cancel()
			if res, err := egress.ProbeEgress(pctx, sc.SlotID, sc.ProxyURL, probeURL); err == nil && res != nil {
				slot.mu.Lock()
				slot.EgressIPHash = res.EgressIPHash
				slot.EgressASNType = res.EgressASNType
				slot.mu.Unlock()
			}
		}(ms, cfg)
	}
}

// ActiveStreamsCount 返回当前在途推理流总数
func (p *Pool) ActiveStreamsCount() int32 {
	p.streamsMu.Lock()
	defer p.streamsMu.Unlock()
	return int32(len(p.activeStreams))
}

// WaitActiveStreamsDrain 等待在途流排空或超时
func (p *Pool) WaitActiveStreamsDrain(timeout time.Duration) {
	deadline := time.Now().Add(timeout)
	p.streamsMu.Lock()
	defer p.streamsMu.Unlock()
	for len(p.activeStreams) > 0 {
		rem := time.Until(deadline)
		if rem <= 0 {
			return
		}
		timer := time.AfterFunc(rem, func() {
			p.streamsMu.Lock()
			p.streamsDoneCond.Broadcast()
			p.streamsMu.Unlock()
		})
		p.streamsDoneCond.Wait()
		timer.Stop()
	}
}

// TriggerDrain 进入摘流模式并等待在途流排空
func (p *Pool) TriggerDrain(reason string, graceSec int) {
	_ = reason
	p.draining.Store(true)
	p.broadcastSlotEvent()
	if graceSec <= 0 {
		graceSec = 30
	}
	go func(wait time.Duration) {
		p.WaitActiveStreamsDrain(wait)
	}(time.Duration(graceSec) * time.Second)
}

// IsDraining 返回 Worker 是否处于摘流状态
func (p *Pool) IsDraining() bool {
	return p.draining.Load()
}

// Infer 执行本地选槽、会话亲和、自动分流与首包前无感切号重试
func (p *Pool) Infer(ctx context.Context, req *edgepb.CanonicalRequest, filter SelectionFilter, emit engine.EventEmitter) error {
	if req == nil {
		return errors.New("dispatch: nil request")
	}
	if p.draining.Load() {
		return ErrDraining
	}
	if !ModelAllowed(req.Model, filter.AllowedModels) {
		return ErrNoMatchingSlot
	}

	p.mu.RLock()
	queueWaitMs := p.cfg.Inference.QueueWaitMs
	routing := p.cfg.Inference.Routing
	p.mu.RUnlock()
	routing.ApplyDefaults()
	if queueWaitMs <= 0 {
		queueWaitMs = config.DefaultQueueWaitMs
	}
	deadline := time.Now().Add(time.Duration(queueWaitMs) * time.Millisecond)

	maxFailovers := routing.MaxFailoverAttempts
	if maxFailovers <= 0 {
		maxFailovers = config.DefaultMaxFailoverAttempts
	}
	maxAttempts := maxFailovers + 1

	excluded := make(map[string]bool)
	var lastSwitchEv *edgepb.CanonicalEvent
	var lastErr error

	for attempt := 0; attempt < maxAttempts; attempt++ {
		chosen, chosenCfg, chosenEng, usedBusyFallback, acqErr := p.acquireSlotForRequest(ctx, req, filter, routing, excluded, deadline, attempt == 0)
		if acqErr != nil {
			if len(excluded) > 0 && (lastSwitchEv != nil || lastErr != nil) {
				if lastSwitchEv != nil && emit != nil {
					_ = emit(lastSwitchEv)
				}
				return lastErr
			}
			return acqErr
		}

		req.SlotID = chosenCfg.SlotID
		if trace := inferTraceFromContext(ctx); trace != nil {
			trace.SlotID = chosenCfg.SlotID
			slotName := strings.TrimSpace(chosenCfg.Name)
			if slotName == "" || slotName == chosenCfg.SlotID {
				chosen.mu.RLock()
				if chosen.QuotaSnap != nil && strings.TrimSpace(chosen.QuotaSnap.Email) != "" {
					slotName = strings.TrimSpace(chosen.QuotaSnap.Email)
				}
				chosen.mu.RUnlock()
			}
			trace.SlotName = slotName
			trace.EngineType = chosenCfg.EngineType
			trace.FailoverCount = attempt
		}
		outcome := p.inferOnce(ctx, req, chosen, chosenCfg, chosenEng, emit)

		if !outcome.emittedOutput && outcome.shouldSwitch {
			scope := modelQuotaScope(chosenCfg.EngineType, req.Model)
			switch outcome.reason {
			case "auth_error":
				scope = scopeAll
			case "model_unavailable":
				scope = modelUnavailableScope(req.Model)
			}
			excluded[chosenCfg.SlotID] = true
			lastSwitchEv = outcome.heldErrorEv
			lastErr = outcome.err

			_, matchedLeft, capOK, _ := p.scanCandidateSlots(req.Model, filter, excluded)
			hasFallbackSlot := len(matchedLeft) > 0 && len(capOK) > 0
			// 账号封禁/ToS 停用（403）直接自动停用槽位并持久化停用原因，防止后续继续被调度
			if outcome.reason == "auth_error" && outcome.permanentBan {
				p.DisableSlotWithReason(chosenCfg.SlotID, outcome.detail)
			} else if outcome.reason != "overloaded" || hasFallbackSlot {
				// 瞬时过载（503/capacity）仅在存在其他可切换槽位时摘流，避免单账号因一次瞬时抖动被锁死 30s 导致其他会话连续 429
				p.MarkSlotAutoDrain(chosenCfg.SlotID, scope, outcome.reason, outcome.detail, outcome.until)
				p.clearAffinityForSlot(req.ConversationKey, chosenCfg.SlotID)
			}

			if attempt+1 < maxAttempts && ctx.Err() == nil && !p.draining.Load() && hasFallbackSlot {
				continue
			}
			if outcome.heldErrorEv != nil && emit != nil {
				_ = emit(outcome.heldErrorEv)
			}
			return outcome.err
		}

		if outcome.err == nil && outcome.heldErrorEv == nil && !outcome.hadAnyError {
			chosen.mu.Lock()
			chosen.ConsecutiveFailures = 0
			chosen.mu.Unlock()
			// 参考 sub2api BindStickySessionUnlessRebound：仅因原粘滞账号瞬时忙而临时分流时，不覆写原有健康绑定，避免把主会话漂移走
			if routing.EffectiveStickySession() && strings.TrimSpace(req.ConversationKey) != "" && !usedBusyFallback {
				p.saveAffinity(req.ConversationKey, chosenCfg.SlotID)
			}
		}
		return outcome.err
	}

	if lastSwitchEv != nil && emit != nil {
		_ = emit(lastSwitchEv)
	}
	return lastErr
}

const stickyToolResumeWaitMax = 1 * time.Second

func (p *Pool) acquireSlotForRequest(ctx context.Context, req *edgepb.CanonicalRequest, filter SelectionFilter, routing config.RoutingConfig, excluded map[string]bool, deadline time.Time, allowStickyHold bool) (*ManagedSlot, config.SlotConfig, engine.Engine, bool, error) {
	isToolResume := allowStickyHold && len(engine.ExtractTailToolResults(req)) > 0
	var stickyWaitUntil time.Time
	if isToolResume && routing.EffectiveStickyBusyFallback() {
		// 仅保留不超过总排队上限一半且至多 1s 的粘滞等待预算，确保默认 3s 排队窗口下仍能自动分流到空闲账号
		if totalWait := time.Until(deadline); totalWait > 0 {
			stickyBudget := totalWait / 2
			if stickyBudget > stickyToolResumeWaitMax {
				stickyBudget = stickyToolResumeWaitMax
			}
			if stickyBudget > 0 {
				stickyWaitUntil = time.Now().Add(stickyBudget)
			}
		}
	}

	for {
		if p.draining.Load() {
			return nil, config.SlotConfig{}, nil, false, ErrDraining
		}
		if err := ctx.Err(); err != nil {
			return nil, config.SlotConfig{}, nil, false, err
		}

		matchedAll, matchedLeft, capabilityFiltered, availSlots := p.scanCandidateSlots(req.Model, filter, excluded)
		if len(matchedAll) == 0 || len(matchedLeft) == 0 {
			return nil, config.SlotConfig{}, nil, false, ErrNoMatchingSlot
		}
		if len(capabilityFiltered) == 0 {
			return nil, config.SlotConfig{}, nil, false, ErrUnsupportedByCLIEngine
		}
		if len(availSlots) == 0 {
			// 所有匹配槽位均处于冷却/摘流/停用窗，非排队可解，立即返回带原因的错误。
			// 走 ErrWorkerUnavailable（HTTP 503）而不是 ErrWorkerBusy（429）：
			// 摘流与停用必须人工恢复，重试不会自愈，回 429 只会让 Codex 空转到重试上限。
			if detail := summarizeUnavailableReasons(capabilityFiltered, req.Model); detail != "" {
				return nil, config.SlotConfig{}, nil, false, fmt.Errorf("%w: %s", ErrWorkerUnavailable, detail)
			}
			return nil, config.SlotConfig{}, nil, false, ErrWorkerUnavailable
		}

		waitCh := p.waitSignalChan()
		preferredSlotID := ""
		if routing.EffectiveStickySession() {
			preferredSlotID = p.lookupAffinity(req.ConversationKey)
		}
		// 参考 sub2api gateway_scheduling.go：携带 tool_result 的工具续接请求强绑定原槽位上的挂起进程与缓存，
		// 即使 sticky_busy_fallback=true，在 stickyWaitUntil 内也优先原地等待原槽位释放，而非秒切冷槽；
		// 一旦超过 stickyWaitUntil 或到达排队 deadline，必须放开回退以分流至其他空闲账号。
		now := time.Now()
		allowFallbackNow := routing.EffectiveStickyBusyFallback()
		if isToolResume && preferredSlotID != "" && !stickyWaitUntil.IsZero() && now.Before(stickyWaitUntil) && now.Before(deadline) {
			allowFallbackNow = false
		}

		slot, sc, eng, usedFallback, stickyBusyBlocked := p.tryAcquireSlot(availSlots, req.Model, preferredSlotID, routing, allowFallbackNow)
		if slot != nil {
			return slot, sc, eng, usedFallback, nil
		}

		rem := time.Until(deadline)
		if rem <= 0 {
			if !allowFallbackNow && routing.EffectiveStickyBusyFallback() {
				if slot, sc, eng, usedFallback, _ := p.tryAcquireSlot(availSlots, req.Model, preferredSlotID, routing, true); slot != nil {
					return slot, sc, eng, usedFallback, nil
				}
			}
			if stickyBusyBlocked && !routing.EffectiveStickyBusyFallback() {
				return nil, config.SlotConfig{}, nil, false, fmt.Errorf("%w: sticky account is at max concurrency (sticky_busy_fallback disabled)", ErrWorkerBusy)
			}
			return nil, config.SlotConfig{}, nil, false, fmt.Errorf("%w: all matching accounts are at max concurrency", ErrWorkerBusy)
		}
		waitDur := rem
		if !allowFallbackNow && routing.EffectiveStickyBusyFallback() {
			if stickyRem := time.Until(stickyWaitUntil); stickyRem > 0 && stickyRem < waitDur {
				waitDur = stickyRem
			}
		}
		timer := time.NewTimer(waitDur)
		select {
		case <-ctx.Done():
			timer.Stop()
			return nil, config.SlotConfig{}, nil, false, ctx.Err()
		case <-waitCh:
			timer.Stop()
		case <-timer.C:
		}
	}
}

type inferAttemptOutcome struct {
	emittedOutput bool
	hadAnyError   bool
	shouldSwitch  bool
	permanentBan  bool
	reason        string
	detail        string
	until         time.Time
	heldErrorEv   *edgepb.CanonicalEvent
	err           error
}

func (p *Pool) inferOnce(ctx context.Context, req *edgepb.CanonicalRequest, chosen *ManagedSlot, chosenCfg config.SlotConfig, chosenEng engine.Engine, emit engine.EventEmitter) inferAttemptOutcome {
	streamKey := fmt.Sprintf("%s-%d", req.RequestID, time.Now().UnixNano())
	p.registerActiveStream(streamKey, chosenCfg.SlotID)
	defer func() {
		p.unregisterActiveStream(streamKey)
		chosen.mu.Lock()
		if chosen.Inflight > 0 {
			chosen.Inflight--
		}
		chosen.InvokeSeq = p.invokeSeqGen.Add(1)
		chosen.LastUsedAt = time.Now().UTC()
		chosen.mu.Unlock()
		p.broadcastSlotEvent()
	}()

	var outcome inferAttemptOutcome
	wrappedEmit := func(ev *edgepb.CanonicalEvent) error {
		if ev != nil {
			if isOutputCanonicalEvent(ev) {
				outcome.emittedOutput = true
			}
			if ev.EventType == edgepb.EventError {
				outcome.hadAnyError = true
				if !outcome.emittedOutput {
					if sw, reason, detail, until := classifyFailoverOutcome(ev.Error, nil); sw {
						outcome.shouldSwitch = true
						outcome.permanentBan = isPermanentAccountBan(ev.Error, nil)
						outcome.reason = reason
						outcome.detail = detail
						outcome.until = until
						outcome.heldErrorEv = ev
						return nil
					}
				}
			}
			if ev.EventType == edgepb.EventFinish && ev.Usage != nil {
				// 仅按未命中缓存的输入、缓存写入和输出统计估算占用，同时累计含缓存读的总 Token 供真实用量展示
				billableTok := int(ev.Usage.UncachedInputTokens +
					ev.Usage.CacheWrite5mTokens + ev.Usage.CacheWrite1hTokens + ev.Usage.OutputTokens)
				totalTok := billableTok + int(ev.Usage.CacheReadTokens)
				if billableTok > 0 || totalTok > 0 {
					pct, _ := p.windowTracker.RecordTokenUsage(chosenCfg.SlotID, billableTok, totalTok, chosenCfg.SoftCapPercent)
					chosen.mu.Lock()
					chosen.Usage5hPct = pct
					chosen.mu.Unlock()
				}
			}
		}
		if emit != nil {
			return emit(ev)
		}
		return nil
	}

	outcome.err = chosenEng.Infer(ctx, req, wrappedEmit)
	if !outcome.emittedOutput && !outcome.shouldSwitch && outcome.err != nil {
		if sw, reason, detail, until := classifyFailoverOutcome(nil, outcome.err); sw {
			outcome.shouldSwitch = true
			outcome.permanentBan = isPermanentAccountBan(nil, outcome.err)
			outcome.reason = reason
			outcome.detail = detail
			outcome.until = until
		}
	}
	return outcome
}

func (p *Pool) scanCandidateSlots(model string, filter SelectionFilter, excluded map[string]bool) (matchedAll, matchedLeft, capOK, avail []*ManagedSlot) {
	p.mu.RLock()
	ordered := make([]*ManagedSlot, 0, len(p.slotOrder))
	for _, id := range p.slotOrder {
		if ms := p.slots[id]; ms != nil {
			ordered = append(ordered, ms)
		}
	}
	p.mu.RUnlock()

	now := time.Now().UTC()
	for _, ms := range ordered {
		ms.mu.Lock()
		sc := ms.Config
		eng := ms.Engine
		cooling := ms.Cooling
		manualDrain := ms.ManualDrain
		autoDrained := isSlotAutoDrainedForModelLocked(ms, model, now)
		ms.mu.Unlock()

		if !sc.Enabled || eng == nil {
			continue
		}
		if len(filter.AllowedSlots) > 0 && !containsIgnoreCase(filter.AllowedSlots, sc.SlotID) {
			continue
		}
		if len(filter.AllowedEngines) > 0 && !containsIgnoreCase(filter.AllowedEngines, sc.EngineType) {
			continue
		}
		if !ModelMatchesSlot(sc.Models, model) {
			continue
		}
		matchedAll = append(matchedAll, ms)
		if excluded != nil && excluded[sc.SlotID] {
			continue
		}
		matchedLeft = append(matchedLeft, ms)

		if filter.RequiresL0Only && sc.CapabilityTier() != config.TierL0 {
			continue
		}
		capOK = append(capOK, ms)

		if !cooling && !manualDrain && !autoDrained && sc.IsWithinActiveWindow(now) {
			avail = append(avail, ms)
		}
	}
	return matchedAll, matchedLeft, capOK, avail
}

func (p *Pool) tryAcquireSlot(candidates []*ManagedSlot, model, preferredSlotID string, routing config.RoutingConfig, allowBusyFallback bool) (*ManagedSlot, config.SlotConfig, engine.Engine, bool, bool) {
	now := time.Now().UTC()
	stickyBusy := false
	free := make([]slotCandidateScore, 0, len(candidates))

	for _, ms := range candidates {
		ms.mu.Lock()
		sc := ms.Config
		eng := ms.Engine
		maxC := int32(sc.MaxConcurrency)
		if maxC <= 0 {
			maxC = 1
		}
		scope := modelQuotaScope(sc.EngineType, model)
		autoDrained := isSlotAutoDrainedForModelLocked(ms, model, now)
		isAvail := sc.Enabled && eng != nil && !ms.Cooling && !ms.ManualDrain && !autoDrained
		if isAvail && ms.Inflight < maxC {
			if preferredSlotID != "" && sc.SlotID == preferredSlotID {
				ms.Inflight++
				ms.LastUsedAt = now
				ms.InvokeSeq = p.invokeSeqGen.Add(1)
				ms.mu.Unlock()
				return ms, sc, eng, false, false
			}
			free = append(free, slotCandidateScore{
				ms:         ms,
				sc:         sc,
				eng:        eng,
				priority:   sc.Priority,
				orderIdx:   len(free),
				inflight:   ms.Inflight,
				loadRate:   float64(ms.Inflight) / float64(maxC),
				remPct:     slotScopeRemainingPercentLocked(ms, scope, now),
				lastUsedAt: ms.LastUsedAt,
			})
		} else if isAvail && preferredSlotID != "" && sc.SlotID == preferredSlotID && ms.Inflight >= maxC {
			stickyBusy = true
		}
		ms.mu.Unlock()
	}

	if stickyBusy && !allowBusyFallback {
		return nil, config.SlotConfig{}, nil, false, len(free) > 0
	}
	if len(free) == 0 {
		return nil, config.SlotConfig{}, nil, false, false
	}

	p.sortCandidatesByStrategy(free, routing.Strategy)

	for _, c := range free {
		c.ms.mu.Lock()
		maxC := int32(c.ms.Config.MaxConcurrency)
		if maxC <= 0 {
			maxC = 1
		}
		if c.ms.Config.Enabled && c.ms.Engine != nil && !c.ms.Cooling && !c.ms.ManualDrain &&
			!isSlotAutoDrainedForModelLocked(c.ms, model, now) && c.ms.Inflight < maxC {
			c.ms.Inflight++
			c.ms.LastUsedAt = now
			c.ms.InvokeSeq = p.invokeSeqGen.Add(1)
			sc := c.ms.Config
			eng := c.ms.Engine
			c.ms.mu.Unlock()
			return c.ms, sc, eng, stickyBusy, false
		}
		c.ms.mu.Unlock()
	}
	return nil, config.SlotConfig{}, nil, false, false
}

func (p *Pool) lookupAffinity(convKey string) string {
	k := strings.TrimSpace(convKey)
	if k == "" {
		return ""
	}
	p.affinityMu.Lock()
	defer p.affinityMu.Unlock()
	entry, ok := p.affinity[k]
	if !ok {
		return ""
	}
	if time.Now().After(entry.expiresAt) {
		delete(p.affinity, k)
		return ""
	}
	return entry.slotID
}

func (p *Pool) saveAffinity(convKey, slotID string) {
	k := strings.TrimSpace(convKey)
	if k == "" || slotID == "" {
		return
	}
	p.affinityMu.Lock()
	defer p.affinityMu.Unlock()
	now := time.Now()
	if len(p.affinity) > 2048 {
		for ak, av := range p.affinity {
			if now.After(av.expiresAt) {
				delete(p.affinity, ak)
			}
		}
	}
	p.affinity[k] = affinityEntry{
		slotID:    slotID,
		expiresAt: now.Add(affinityTTL),
	}
}

func (p *Pool) registerActiveStream(streamKey, slotID string) {
	p.streamsMu.Lock()
	p.activeStreams[streamKey] = slotID
	p.streamsMu.Unlock()
}

func (p *Pool) unregisterActiveStream(streamKey string) {
	p.streamsMu.Lock()
	delete(p.activeStreams, streamKey)
	p.streamsDoneCond.Broadcast()
	p.streamsMu.Unlock()
}

// ListAvailableModels 返回指定 Key 权限内全部已启用槽位对外提供的模型并集
func (p *Pool) ListAvailableModels(filter SelectionFilter) []string {
	p.mu.RLock()
	ordered := make([]*ManagedSlot, 0, len(p.slotOrder))
	for _, id := range p.slotOrder {
		if ms := p.slots[id]; ms != nil {
			ordered = append(ordered, ms)
		}
	}
	p.mu.RUnlock()

	modelSet := make(map[string]bool)
	var models []string
	for _, ms := range ordered {
		ms.mu.RLock()
		sc := ms.Config
		ms.mu.RUnlock()
		if !sc.Enabled {
			continue
		}
		if len(filter.AllowedSlots) > 0 && !containsIgnoreCase(filter.AllowedSlots, sc.SlotID) {
			continue
		}
		if len(filter.AllowedEngines) > 0 && !containsIgnoreCase(filter.AllowedEngines, sc.EngineType) {
			continue
		}
		for _, m := range sc.Models {
			mTrim := strings.TrimSpace(m)
			if mTrim == "" || mTrim == "*" {
				continue
			}
			if !ModelAllowed(mTrim, filter.AllowedModels) {
				continue
			}
			if !modelSet[mTrim] {
				modelSet[mTrim] = true
				models = append(models, mTrim)
			}
		}
	}
	sort.Strings(models)
	return models
}

// StatusSnapshot 返回当前 Worker 总体状态
func (p *Pool) StatusSnapshot(infProvider InferenceStatusProvider) WorkerStatusSnapshot {
	p.mu.RLock()
	workerID := p.cfg.WorkerID
	slotsCount := len(p.slots)
	infCfg := p.cfg.Inference
	p.mu.RUnlock()

	var infStatus InferenceStatusSnapshot
	if infProvider != nil {
		infStatus = infProvider.RuntimeStatus()
	} else {
		enabledKeys := 0
		now := time.Now()
		for _, k := range infCfg.APIKeys {
			if k.Enabled && !k.IsExpired(now) {
				enabledKeys++
			}
		}
		infStatus = InferenceStatusSnapshot{
			Enabled:       infCfg.Enabled,
			ListenAddr:    infCfg.Listen,
			PublicBaseURL: infCfg.PublicBaseURL,
			EnabledKeys:   enabledKeys,
			TotalKeys:     len(infCfg.APIKeys),
		}
	}

	return WorkerStatusSnapshot{
		WorkerID:      workerID,
		WorkerVersion: WorkerVersion,
		Draining:      p.draining.Load(),
		ActiveStreams: p.ActiveStreamsCount(),
		SlotsCount:    slotsCount,
		UptimeSec:     int64(time.Since(p.startedAt).Seconds()),
		Inference:     infStatus,
	}
}

// ListSlotViews 返回全部槽位的配置与实时状态
func (p *Pool) ListSlotViews() []SlotView {
	p.mu.RLock()
	list := make([]*ManagedSlot, 0, len(p.slotOrder))
	for _, id := range p.slotOrder {
		if ms := p.slots[id]; ms != nil {
			list = append(list, ms)
		}
	}
	p.mu.RUnlock()

	out := make([]SlotView, 0, len(list))
	now := time.Now().UTC()
	for _, ms := range list {
		ms.mu.Lock()
		sc := ms.Config
		eng := ms.Engine
		ipHash := ms.EgressIPHash
		asnType := ms.EgressASNType
		manualDrain := ms.ManualDrain
		inflight := ms.Inflight
		invokeSeq := ms.InvokeSeq
		lastUsedAt := ms.LastUsedAt
		quotaEmail := ""
		quotaTier := ""
		if ms.QuotaSnap != nil {
			quotaEmail = strings.TrimSpace(ms.QuotaSnap.Email)
			quotaTier = strings.TrimSpace(ms.QuotaSnap.PlanTier)
		}
		autoDrained, partialDrained, drainReason, drainUntil, autoDrains := collectActiveAutoDrainsLocked(ms, sc.EngineType, now)
		ms.mu.Unlock()

		pct, _, billableTok, totalTok, reqCount := p.windowTracker.DetailedSnapshot(sc.SlotID)
		cooling := !sc.IsWithinActiveWindow(now) || manualDrain || autoDrained

		var rt engine.SlotRuntimeState
		if sc.Enabled && eng != nil {
			rt = eng.SlotState()
			if rt.ActiveStreams < inflight {
				rt.ActiveStreams = inflight
			}
			if manualDrain {
				rt.Status = "DRAINING"
			} else if cooling && (rt.Status == "ONLINE" || rt.Status == "STARTING") {
				rt.Status = "COOLING"
			}
		} else {
			rt = engine.SlotRuntimeState{
				SlotID:         sc.SlotID,
				EngineType:     sc.EngineType,
				CapabilityTier: sc.CapabilityTier(),
				Models:         sc.Models,
				Status:         "DISABLED",
				MaxConcurrency: int32(sc.MaxConcurrency),
				SoftCapPercent: int32(sc.SoftCapPercent),
			}
		}
		rt.Cooling = cooling
		rt.DisabledReason = strings.TrimSpace(sc.DisabledReason)
		rt.ManualDrain = manualDrain
		rt.AutoDrained = autoDrained
		rt.PartialDrained = partialDrained
		rt.DrainReason = drainReason
		rt.DrainUntil = drainUntil
		rt.AutoDrains = autoDrains
		if !lastUsedAt.IsZero() {
			rt.LastUsedAt = lastUsedAt.UTC().Format(time.RFC3339)
		}
		rt.Window5hUsagePercent = pct
		rt.Window5hTokens = totalTok
		rt.Window5hBillableTokens = billableTok
		rt.Window5hRequests = reqCount
		rt.EgressIPHash = ipHash
		rt.EgressASNType = asnType

		safeCfg := sc
		if safeCfg.UpstreamAPIKey != "" {
			safeCfg.UpstreamAPIKey = "***"
		}
		safeCfg.ProxyURL = egress.RedactProxyURL(sc.ProxyURL)

		displayName := strings.TrimSpace(sc.Name)
		if (displayName == "" || displayName == sc.SlotID) && quotaEmail != "" {
			displayName = quotaEmail
		}
		if displayName == "" {
			displayName = sc.SlotID
		}

		out = append(out, SlotView{
			DisplayName:   displayName,
			Email:         quotaEmail,
			PlanTier:      quotaTier,
			Config:        safeCfg,
			RedactedProxy: egress.RedactProxyURL(sc.ProxyURL),
			Runtime:       rt,
			InvokeSeq:     invokeSeq,
		})
	}
	return out
}

// GetSlotConfig 返回指定槽位未脱敏的真实配置副本（仅供服务端内部调用，如自动发现模型）
func (p *Pool) GetSlotConfig(slotID string) (config.SlotConfig, bool) {
	slotID = strings.TrimSpace(slotID)
	p.mu.RLock()
	ms, ok := p.slots[slotID]
	p.mu.RUnlock()
	if !ok || ms == nil {
		return config.SlotConfig{}, false
	}
	ms.mu.RLock()
	cp := ms.Config
	cp.Models = append([]string(nil), ms.Config.Models...)
	cp.Tags = append([]string(nil), ms.Config.Tags...)
	cp.CLIExtraArgs = append([]string(nil), ms.Config.CLIExtraArgs...)
	cp.ActiveWindow.Days = append([]string(nil), ms.Config.ActiveWindow.Days...)
	ms.mu.RUnlock()
	return cp, true
}

// WorkerID avoids taking a full slot/config snapshot on each HTTP request.
func (p *Pool) WorkerID() string {
	p.mu.RLock()
	defer p.mu.RUnlock()
	return p.cfg.WorkerID
}

// GetConfigView 返回当前基础节点配置视图
func (p *Pool) GetConfigView() ConfigView {
	p.mu.RLock()
	usageCfg := p.cfg.Usage
	runtimeCheckCfg := p.cfg.RuntimeCheck
	workerID := p.cfg.WorkerID
	adminListen := p.cfg.AdminListen
	cfgPath := p.cfgPath
	resolved := config.ResolveUsageDBPath(p.cfg, p.cfgPath)
	p.mu.RUnlock()

	if st := p.UsageStore(); st != nil {
		resolved = st.DBPath()
	}
	return ConfigView{
		WorkerID:     workerID,
		AdminListen:  adminListen,
		ConfigPath:   cfgPath,
		Usage:        usageCfg,
		UsageDBPath:  resolved,
		RuntimeCheck: runtimeCheckCfg,
	}
}

// UpdateConfig 更新节点基础配置（如 worker_id、runtime_check）并持久化
func (p *Pool) UpdateConfig(patch ConfigPatch) (ConfigView, error) {
	p.mu.Lock()
	prev := *p.cfg
	if v := strings.TrimSpace(patch.WorkerID); v != "" {
		p.cfg.WorkerID = v
	}
	if patch.RuntimeCheck != nil {
		if patch.RuntimeCheck.Enabled != nil {
			v := *patch.RuntimeCheck.Enabled
			p.cfg.RuntimeCheck.Enabled = &v
		}
		if patch.RuntimeCheck.CheckIntervalSec != nil && *patch.RuntimeCheck.CheckIntervalSec > 0 {
			p.cfg.RuntimeCheck.CheckIntervalSec = *patch.RuntimeCheck.CheckIntervalSec
		}
		if patch.RuntimeCheck.Mirror != nil {
			p.cfg.RuntimeCheck.Mirror = strings.TrimSpace(*patch.RuntimeCheck.Mirror)
		}
		if patch.RuntimeCheck.ProxyURL != nil {
			p.cfg.RuntimeCheck.ProxyURL = strings.TrimSpace(*patch.RuntimeCheck.ProxyURL)
		}
	}
	p.cfg.ApplyDefaults()
	if err := p.cfg.Validate(); err != nil {
		*p.cfg = prev
		p.mu.Unlock()
		return ConfigView{}, err
	}
	if p.cfgPath != "" {
		if err := config.Save(p.cfgPath, p.cfg); err != nil {
			*p.cfg = prev
			p.mu.Unlock()
			return ConfigView{}, err
		}
	}
	p.mu.Unlock()
	return p.GetConfigView(), nil
}

// GetInferenceConfig 返回推理端点配置副本（不含 API Key 哈希）
func (p *Pool) GetInferenceConfig() config.InferenceConfig {
	p.mu.RLock()
	defer p.mu.RUnlock()
	cp := p.cfg.Inference
	cp.APIKeys = append([]config.APIKeyConfig(nil), p.cfg.Inference.APIKeys...)
	return cp
}

// UpdateInferenceConfig 更新推理监听配置并持久化，随后通知 httpapi 热生效
func (p *Pool) UpdateInferenceConfig(patch InferenceConfigPatch) (config.InferenceConfig, error) {
	p.mu.Lock()
	prev := p.cfg.Inference
	next := p.cfg.Inference
	if patch.Enabled != nil {
		next.Enabled = *patch.Enabled
	}
	if patch.Listen != nil {
		next.Listen = strings.TrimSpace(*patch.Listen)
	}
	if patch.PublicBaseURL != nil {
		next.PublicBaseURL = strings.TrimSpace(*patch.PublicBaseURL)
	}
	if patch.QueueWaitMs != nil && *patch.QueueWaitMs > 0 {
		next.QueueWaitMs = *patch.QueueWaitMs
	}
	if patch.MaxBodyBytes != nil && *patch.MaxBodyBytes > 0 {
		next.MaxBodyBytes = *patch.MaxBodyBytes
	}
	if patch.Routing != nil {
		if strings.TrimSpace(patch.Routing.Strategy) != "" {
			next.Routing.Strategy = strings.TrimSpace(patch.Routing.Strategy)
		}
		if patch.Routing.StickySession != nil {
			v := *patch.Routing.StickySession
			next.Routing.StickySession = &v
		}
		if patch.Routing.StickyBusyFallback != nil {
			v := *patch.Routing.StickyBusyFallback
			next.Routing.StickyBusyFallback = &v
		}
		if patch.Routing.AutoDrainOnQuotaExhausted != nil {
			v := *patch.Routing.AutoDrainOnQuotaExhausted
			next.Routing.AutoDrainOnQuotaExhausted = &v
		}
		if patch.Routing.QuotaDrainThresholdPct > 0 {
			next.Routing.QuotaDrainThresholdPct = patch.Routing.QuotaDrainThresholdPct
		}
		if patch.Routing.RateLimitCooldownSec > 0 {
			next.Routing.RateLimitCooldownSec = patch.Routing.RateLimitCooldownSec
		}
		if patch.Routing.QuotaSyncIntervalSec > 0 {
			next.Routing.QuotaSyncIntervalSec = patch.Routing.QuotaSyncIntervalSec
		}
		if patch.Routing.MaxFailoverAttempts > 0 {
			next.Routing.MaxFailoverAttempts = patch.Routing.MaxFailoverAttempts
		}
	}
	next.ApplyDefaults()
	p.cfg.Inference = next
	if err := p.cfg.Validate(); err != nil {
		p.cfg.Inference = prev
		p.mu.Unlock()
		return config.InferenceConfig{}, err
	}
	if p.cfgPath != "" {
		if err := config.Save(p.cfgPath, p.cfg); err != nil {
			p.cfg.Inference = prev
			p.mu.Unlock()
			return config.InferenceConfig{}, err
		}
	}
	cp := p.cfg.Inference
	cp.APIKeys = append([]config.APIKeyConfig(nil), p.cfg.Inference.APIKeys...)
	p.mu.Unlock()

	p.emitInferenceChanged(cp)
	return cp, nil
}

// ListAPIKeys 返回脱敏的 API Key 列表
func (p *Pool) ListAPIKeys() []APIKeyView {
	p.mu.RLock()
	keys := append([]config.APIKeyConfig(nil), p.cfg.Inference.APIKeys...)
	p.mu.RUnlock()

	now := time.Now()
	out := make([]APIKeyView, 0, len(keys))
	for _, k := range keys {
		out = append(out, toAPIKeyView(k, now))
	}
	return out
}

// CreateAPIKey 生成新的本地 API Key 并写入配置
func (p *Pool) CreateAPIKey(req CreateAPIKeyRequest) (CreatedAPIKeyResult, error) {
	name := strings.TrimSpace(req.Name)
	if name == "" {
		return CreatedAPIKeyResult{}, errors.New("API Key 名称不能为空")
	}
	raw, prefix, hash, err := config.GenerateAPIKey()
	if err != nil {
		return CreatedAPIKeyResult{}, err
	}
	idBuf := make([]byte, 6)
	_, _ = rand.Read(idBuf)
	id := "key_" + hex.EncodeToString(idBuf)

	kCfg := config.APIKeyConfig{
		ID:             id,
		Name:           name,
		Key:            raw,
		KeyPrefix:      prefix,
		KeyHash:        hash,
		Enabled:        true,
		AllowedSlots:   cleanStringSlice(req.AllowedSlots),
		AllowedEngines: cleanUpperSlice(req.AllowedEngines),
		AllowedModels:  cleanStringSlice(req.AllowedModels),
		MaxConcurrency: req.MaxConcurrency,
		RPM:            req.RPM,
		IPAllowlist:    cleanStringSlice(req.IPAllowlist),
		ExpiresAt:      strings.TrimSpace(req.ExpiresAt),
		CreatedAt:      time.Now().UTC().Format(time.RFC3339),
	}

	p.mu.Lock()
	prevKeys := append([]config.APIKeyConfig(nil), p.cfg.Inference.APIKeys...)
	p.cfg.Inference.APIKeys = append(p.cfg.Inference.APIKeys, kCfg)
	p.cfg.Inference.ApplyDefaults()
	if err := p.cfg.Validate(); err != nil {
		p.cfg.Inference.APIKeys = prevKeys
		p.mu.Unlock()
		return CreatedAPIKeyResult{}, err
	}
	if p.cfgPath != "" {
		if err := config.Save(p.cfgPath, p.cfg); err != nil {
			p.cfg.Inference.APIKeys = prevKeys
			p.mu.Unlock()
			return CreatedAPIKeyResult{}, err
		}
	}
	infSnap := p.cfg.Inference
	infSnap.APIKeys = append([]config.APIKeyConfig(nil), p.cfg.Inference.APIKeys...)
	p.mu.Unlock()

	p.emitInferenceChanged(infSnap)
	return CreatedAPIKeyResult{
		APIKey: raw,
		Key:    toAPIKeyView(kCfg, time.Now()),
	}, nil
}

// UpdateAPIKey 更新已有 API Key 的权限、限流或启停状态
func (p *Pool) UpdateAPIKey(id string, patch UpdateAPIKeyPatch) (APIKeyView, error) {
	id = strings.TrimSpace(id)
	p.mu.Lock()
	idx := -1
	for i, k := range p.cfg.Inference.APIKeys {
		if k.ID == id {
			idx = i
			break
		}
	}
	if idx < 0 {
		p.mu.Unlock()
		return APIKeyView{}, fmt.Errorf("未找到 API Key %s", id)
	}

	prev := p.cfg.Inference.APIKeys[idx]
	next := prev
	if patch.Name != nil && strings.TrimSpace(*patch.Name) != "" {
		next.Name = strings.TrimSpace(*patch.Name)
	}
	if patch.Enabled != nil {
		next.Enabled = *patch.Enabled
	}
	if patch.AllowedSlots != nil {
		next.AllowedSlots = cleanStringSlice(*patch.AllowedSlots)
	}
	if patch.AllowedEngines != nil {
		next.AllowedEngines = cleanUpperSlice(*patch.AllowedEngines)
	}
	if patch.AllowedModels != nil {
		next.AllowedModels = cleanStringSlice(*patch.AllowedModels)
	}
	if patch.MaxConcurrency != nil && *patch.MaxConcurrency >= 0 {
		next.MaxConcurrency = *patch.MaxConcurrency
	}
	if patch.RPM != nil && *patch.RPM >= 0 {
		next.RPM = *patch.RPM
	}
	if patch.IPAllowlist != nil {
		next.IPAllowlist = cleanStringSlice(*patch.IPAllowlist)
	}
	if patch.ExpiresAt != nil {
		next.ExpiresAt = strings.TrimSpace(*patch.ExpiresAt)
	}

	p.cfg.Inference.APIKeys[idx] = next
	p.cfg.Inference.ApplyDefaults()
	if err := p.cfg.Validate(); err != nil {
		p.cfg.Inference.APIKeys[idx] = prev
		p.mu.Unlock()
		return APIKeyView{}, err
	}
	if p.cfgPath != "" {
		if err := config.Save(p.cfgPath, p.cfg); err != nil {
			p.cfg.Inference.APIKeys[idx] = prev
			p.mu.Unlock()
			return APIKeyView{}, err
		}
	}
	saved := p.cfg.Inference.APIKeys[idx]
	infSnap := p.cfg.Inference
	infSnap.APIKeys = append([]config.APIKeyConfig(nil), p.cfg.Inference.APIKeys...)
	p.mu.Unlock()

	p.emitInferenceChanged(infSnap)
	return toAPIKeyView(saved, time.Now()), nil
}

// DeleteAPIKey 删除指定 API Key 并同步触发热生效
func (p *Pool) DeleteAPIKey(id string) error {
	id = strings.TrimSpace(id)
	p.mu.Lock()
	idx := -1
	for i, k := range p.cfg.Inference.APIKeys {
		if k.ID == id {
			idx = i
			break
		}
	}
	if idx < 0 {
		p.mu.Unlock()
		return fmt.Errorf("未找到 API Key %s", id)
	}
	prev := append([]config.APIKeyConfig(nil), p.cfg.Inference.APIKeys...)
	p.cfg.Inference.APIKeys = append(p.cfg.Inference.APIKeys[:idx], p.cfg.Inference.APIKeys[idx+1:]...)
	if p.cfgPath != "" {
		if err := config.Save(p.cfgPath, p.cfg); err != nil {
			p.cfg.Inference.APIKeys = prev
			p.mu.Unlock()
			return err
		}
	}
	infSnap := p.cfg.Inference
	infSnap.APIKeys = append([]config.APIKeyConfig(nil), p.cfg.Inference.APIKeys...)
	p.mu.Unlock()

	p.emitInferenceChanged(infSnap)
	return nil
}

// MatchAPIKey 使用常量时间比较校验证书哈希，仅返回已启用的 Key
func (p *Pool) MatchAPIKey(rawKey string) (config.APIKeyConfig, bool) {
	trimmed := strings.TrimSpace(rawKey)
	if trimmed == "" {
		return config.APIKeyConfig{}, false
	}
	candHash := []byte(config.HashAPIKey(trimmed))

	p.mu.RLock()
	keys := append([]config.APIKeyConfig(nil), p.cfg.Inference.APIKeys...)
	p.mu.RUnlock()

	var matched config.APIKeyConfig
	found := false
	for _, k := range keys {
		if len(k.KeyHash) != len(candHash) {
			continue
		}
		if subtle.ConstantTimeCompare([]byte(k.KeyHash), candHash) == 1 {
			if k.Enabled {
				matched = k
				found = true
			}
		}
	}
	return matched, found
}

func generateAutoSlotID(engineType string) string {
	prefix := "acc"
	switch strings.ToUpper(strings.TrimSpace(engineType)) {
	case config.EngineCodexAppServer:
		prefix = "codex"
	case config.EngineClaudeCLI:
		prefix = "claude"
	case config.EngineAntigravityCLI:
		prefix = "agy"
	case config.EngineHTTPPassthrough:
		prefix = "http"
	}
	b := make([]byte, 3)
	_, _ = rand.Read(b)
	return fmt.Sprintf("%s-%s", prefix, hex.EncodeToString(b))
}

// AddSlot 动态新增一个推理账号并启动引擎；未传 slot_id 但提供 name 时自动生成唯一内部 ID
func (p *Pool) AddSlot(ctx context.Context, slot config.SlotConfig) (SlotView, error) {
	slot.Name = strings.TrimSpace(slot.Name)
	slot.SlotID = strings.TrimSpace(slot.SlotID)
	if slot.SlotID == "" {
		if slot.Name == "" {
			return SlotView{}, errors.New("账号名称和 slot_id 不能同时为空")
		}
		slot.SlotID = generateAutoSlotID(slot.EngineType)
	}
	normalizedTags, tagErr := config.NormalizeSlotTags(slot.Tags)
	if tagErr != nil {
		return SlotView{}, tagErr
	}
	slot.Tags = normalizedTags
	slot.ApplyDefaults()
	switch slot.EngineType {
	case config.EngineCodexAppServer, config.EngineClaudeCLI, config.EngineAntigravityCLI, config.EngineHTTPPassthrough:
	default:
		return SlotView{}, fmt.Errorf("不支持的 engine_type %q", slot.EngineType)
	}

	p.mu.Lock()
	for _, exists := p.slots[slot.SlotID]; exists; _, exists = p.slots[slot.SlotID] {
		// 若用户手动指定相同 slot_id 则直接报错；若自动生成碰撞则重新生成
		if strings.HasPrefix(slot.SlotID, "codex-") || strings.HasPrefix(slot.SlotID, "claude-") || strings.HasPrefix(slot.SlotID, "agy-") || strings.HasPrefix(slot.SlotID, "http-") || strings.HasPrefix(slot.SlotID, "acc-") {
			slot.SlotID = generateAutoSlotID(slot.EngineType)
			continue
		}
		p.mu.Unlock()
		return SlotView{}, fmt.Errorf("账号 %q 已存在", slot.SlotID)
	}
	p.addOrReplaceSlotLocked(slot)
	ms := p.slots[slot.SlotID]
	p.cfg.Slots = append(p.cfg.Slots, ms.Config)
	if p.cfgPath != "" {
		if err := config.Save(p.cfgPath, p.cfg); err != nil {
			delete(p.slots, slot.SlotID)
			p.slotOrder = p.slotOrder[:len(p.slotOrder)-1]
			p.cfg.Slots = p.cfg.Slots[:len(p.cfg.Slots)-1]
			p.mu.Unlock()
			return SlotView{}, err
		}
	}
	probeURL := p.probeEndpoint
	p.mu.Unlock()

	ms.mu.RLock()
	sc := ms.Config
	eng := ms.Engine
	ms.mu.RUnlock()

	if sc.Enabled && eng != nil {
		_ = eng.Start(ctx)
	}
	go func(target *ManagedSlot, slotCfg config.SlotConfig) {
		pctx, cancel := context.WithTimeout(context.Background(), 4*time.Second)
		defer cancel()
		if res, err := egress.ProbeEgress(pctx, slotCfg.SlotID, slotCfg.ProxyURL, probeURL); err == nil && res != nil {
			target.mu.Lock()
			target.EgressIPHash = res.EgressIPHash
			target.EgressASNType = res.EgressASNType
			target.mu.Unlock()
		}
	}(ms, sc)

	p.broadcastSlotEvent()
	for _, v := range p.ListSlotViews() {
		if v.Config.SlotID == slot.SlotID {
			return v, nil
		}
	}
	return SlotView{}, nil
}

// DeleteSlot 关闭并移除指定槽位，同时持久化 YAML
func (p *Pool) DeleteSlot(ctx context.Context, slotID string) error {
	_ = ctx
	slotID = strings.TrimSpace(slotID)

	p.mu.Lock()
	ms, ok := p.slots[slotID]
	if !ok || ms == nil {
		p.mu.Unlock()
		return fmt.Errorf("未找到槽位 %s", slotID)
	}

	prevOrder := append([]string(nil), p.slotOrder...)
	prevCfgSlots := append([]config.SlotConfig(nil), p.cfg.Slots...)

	delete(p.slots, slotID)
	nextOrder := make([]string, 0, len(p.slotOrder))
	for _, id := range p.slotOrder {
		if id != slotID {
			nextOrder = append(nextOrder, id)
		}
	}
	p.slotOrder = nextOrder

	nextSlots := make([]config.SlotConfig, 0, len(p.cfg.Slots))
	for _, s := range p.cfg.Slots {
		if s.SlotID != slotID {
			nextSlots = append(nextSlots, s)
		}
	}
	p.cfg.Slots = nextSlots
	if p.cfgPath != "" {
		if err := config.Save(p.cfgPath, p.cfg); err != nil {
			p.slots[slotID] = ms
			p.slotOrder = prevOrder
			p.cfg.Slots = prevCfgSlots
			p.mu.Unlock()
			return err
		}
	}
	p.mu.Unlock()

	p.affinityMu.Lock()
	for k, entry := range p.affinity {
		if entry.slotID == slotID {
			delete(p.affinity, k)
		}
	}
	p.affinityMu.Unlock()

	p.broadcastSlotEvent()

	ms.mu.Lock()
	ms.Config.Enabled = false
	eng := ms.Engine
	ms.Engine = nil
	ms.mu.Unlock()

	if eng != nil {
		_ = eng.Close()
	}
	return nil
}

// SetSlotDrain 设置或解除单槽位手动摘流
func (p *Pool) SetSlotDrain(ctx context.Context, slotID string, draining bool) (SlotView, error) {
	_ = ctx
	slotID = strings.TrimSpace(slotID)
	p.mu.RLock()
	ms, ok := p.slots[slotID]
	p.mu.RUnlock()
	if !ok || ms == nil {
		return SlotView{}, fmt.Errorf("未找到槽位 %s", slotID)
	}

	ms.mu.Lock()
	ms.ManualDrain = draining
	if !draining {
		ms.Cooling = false
		ms.AutoDrains = nil
		ms.ConsecutiveFailures = 0
		ms.Config.DisabledReason = ""
	}
	ms.mu.Unlock()
	if !draining {
		p.windowTracker.ResetSlot(slotID)
	}
	p.broadcastSlotEvent()

	for _, v := range p.ListSlotViews() {
		if v.Config.SlotID == slotID {
			return v, nil
		}
	}
	return SlotView{}, nil
}

// DisableSlotWithReason 因封禁或服务条款停用等不可自愈原因自动停用指定账号并持久化停用原因
func (p *Pool) DisableSlotWithReason(slotID, reason string) {
	sid := strings.TrimSpace(slotID)
	if sid == "" {
		return
	}
	reason = strings.TrimSpace(reason)
	if reason == "" {
		reason = "账号已被封禁或停用"
	}

	p.mu.Lock()
	ms, ok := p.slots[sid]
	if !ok || ms == nil {
		p.mu.Unlock()
		return
	}

	now := time.Now().UTC()
	ms.mu.Lock()
	ms.Config.Enabled = false
	ms.Config.DisabledReason = reason
	if ms.AutoDrains == nil {
		ms.AutoDrains = make(map[string]autoDrainEntry)
	}
	ms.AutoDrains[scopeAll] = autoDrainEntry{
		Scope:     scopeAll,
		Reason:    "auth_error",
		Detail:    reason,
		Until:     time.Time{},
		UpdatedAt: now,
	}
	eng := ms.Engine
	ms.Engine = nil
	sc := ms.Config
	ms.mu.Unlock()

	for i := range p.cfg.Slots {
		if p.cfg.Slots[i].SlotID == sid {
			p.cfg.Slots[i] = sc
			break
		}
	}
	if p.cfgPath != "" {
		_ = config.Save(p.cfgPath, p.cfg)
	}
	p.mu.Unlock()

	p.clearAllAffinityForSlot(sid)
	p.broadcastSlotEvent()
	if eng != nil {
		_ = eng.Close()
	}
}

// ToggleSlot 切换槽位启停状态
func (p *Pool) ToggleSlot(ctx context.Context, slotID string, enabled *bool) (SlotView, error) {
	p.mu.Lock()
	ms, ok := p.slots[slotID]
	if !ok {
		p.mu.Unlock()
		return SlotView{}, fmt.Errorf("未找到槽位 %s", slotID)
	}
	ms.mu.Lock()
	newEnabled := !ms.Config.Enabled
	if enabled != nil {
		newEnabled = *enabled
	}
	ms.Config.Enabled = newEnabled
	if newEnabled {
		ms.Config.DisabledReason = ""
		ms.ManualDrain = false
		ms.Cooling = false
		ms.AutoDrains = nil
		ms.ConsecutiveFailures = 0
	} else if ms.Config.DisabledReason != "" {
		// 手动停用时清理旧的自动停用原因，避免混用原因文案
		ms.Config.DisabledReason = ""
	}
	var closeEng engine.Engine
	if !newEnabled && ms.Engine != nil {
		closeEng = ms.Engine
		ms.Engine = nil
	} else if newEnabled && ms.Engine == nil {
		ms.Engine = p.createEngine(ms.Config)
		_ = ms.Engine.Start(ctx)
	}
	sc := ms.Config
	ms.mu.Unlock()

	for i := range p.cfg.Slots {
		if p.cfg.Slots[i].SlotID == slotID {
			p.cfg.Slots[i] = sc
			break
		}
	}
	if p.cfgPath != "" {
		_ = config.Save(p.cfgPath, p.cfg)
	}
	p.mu.Unlock()
	if closeEng != nil {
		_ = closeEng.Close()
	}
	p.broadcastSlotEvent()

	for _, v := range p.ListSlotViews() {
		if v.Config.SlotID == slotID {
			return v, nil
		}
	}
	return SlotView{}, nil
}

// ReloadSlotCredentials 在槽位外部重新登录或凭据更新后立即热重载引擎、清除自动摘流与失败冷却，无需停用再启用槽位
func (p *Pool) ReloadSlotCredentials(ctx context.Context, slotID string) (bool, error) {
	slotID = strings.TrimSpace(slotID)
	if slotID == "" {
		return false, nil
	}
	p.mu.RLock()
	ms, ok := p.slots[slotID]
	p.mu.RUnlock()
	if !ok || ms == nil {
		return false, nil
	}

	ms.mu.Lock()
	ms.Cooling = false
	ms.AutoDrains = nil
	ms.ConsecutiveFailures = 0
	ms.Config.DisabledReason = ""
	enabled := ms.Config.Enabled
	eng := ms.Engine
	ms.mu.Unlock()

	var reloaded bool
	var reloadErr error
	if enabled && eng != nil {
		if reloader, ok := eng.(engine.CredentialReloader); ok {
			reloaded, reloadErr = reloader.ReloadCredentials(ctx, true)
		}
	}
	p.broadcastSlotEvent()
	return reloaded, reloadErr
}

// SlotConfigPatch 单个槽位配置局部更新补丁（指针字段用于区分“未传保持原值”与“显式设为 false/0”）
type SlotConfigPatch struct {
	config.SlotConfig
	Priority *int  `json:"priority,omitempty"`
	FastMode *bool `json:"fast_mode,omitempty"`
}

// UpdateSlotConfig 更新单个槽位的配置并持久化
func (p *Pool) UpdateSlotConfig(ctx context.Context, slotID string, patch SlotConfigPatch) (SlotView, error) {
	p.mu.Lock()
	ms, ok := p.slots[slotID]
	if !ok {
		p.mu.Unlock()
		return SlotView{}, fmt.Errorf("未找到槽位 %s", slotID)
	}
	ms.mu.Lock()
	cur := ms.Config
	prevProxy := strings.TrimSpace(cur.ProxyURL)
	if name := strings.TrimSpace(patch.Name); name != "" {
		cur.Name = name
	}
	if patch.ProxyURL != "" && !strings.Contains(patch.ProxyURL, "***") {
		cur.ProxyURL = patch.ProxyURL
	}
	if patch.SoftCapPercent > 0 {
		cur.SoftCapPercent = patch.SoftCapPercent
	}
	if patch.MaxConcurrency > 0 {
		cur.MaxConcurrency = patch.MaxConcurrency
	}
	if patch.Priority != nil {
		cur.Priority = *patch.Priority
	}
	if len(patch.Models) > 0 {
		cur.Models = patch.Models
	}
	if patch.Tags != nil {
		normalizedTags, err := config.NormalizeSlotTags(patch.Tags)
		if err != nil {
			ms.mu.Unlock()
			p.mu.Unlock()
			return SlotView{}, err
		}
		cur.Tags = normalizedTags
	}
	cur.ActiveWindow = patch.ActiveWindow
	if patch.RhythmJitterMinMs >= 0 {
		cur.RhythmJitterMinMs = patch.RhythmJitterMinMs
	}
	if patch.RhythmJitterMaxMs >= 0 {
		cur.RhythmJitterMaxMs = patch.RhythmJitterMaxMs
	}
	if patch.FastMode != nil && cur.EngineType == config.EngineCodexAppServer {
		cur.FastMode = *patch.FastMode
	}
	cur.ApplyDefaults()
	ms.Config = cur
	eng := ms.Engine
	proxyChanged := prevProxy != strings.TrimSpace(cur.ProxyURL)
	p.windowTracker.ConfigureSlot(slotID, cur.SoftCapPercent, egress.DefaultWindow5hTokenBudget)
	ms.mu.Unlock()

	for i := range p.cfg.Slots {
		if p.cfg.Slots[i].SlotID == slotID {
			p.cfg.Slots[i] = cur
			break
		}
	}
	if p.cfgPath != "" {
		_ = config.Save(p.cfgPath, p.cfg)
	}
	p.mu.Unlock()

	if updater, ok := eng.(engine.ConfigUpdater); ok {
		updater.UpdateSlotConfig(cur)
	}
	if cur.Enabled && eng != nil {
		if reloader, ok := eng.(engine.CredentialReloader); ok {
			if reloaded, err := reloader.ReloadCredentials(ctx, proxyChanged); err == nil && reloaded {
				ms.mu.Lock()
				ms.Cooling = false
				ms.AutoDrains = nil
				ms.ConsecutiveFailures = 0
				ms.mu.Unlock()
			}
		}
	}
	p.broadcastSlotEvent()

	for _, v := range p.ListSlotViews() {
		if v.Config.SlotID == slotID {
			return v, nil
		}
	}
	return SlotView{}, nil
}

// UpdateSlotTags 更新单个槽位的自定义标签并持久化
func (p *Pool) UpdateSlotTags(ctx context.Context, slotID string, tags []string) (SlotView, error) {
	_ = ctx
	normalizedTags, err := config.NormalizeSlotTags(tags)
	if err != nil {
		return SlotView{}, err
	}
	p.mu.Lock()
	ms, ok := p.slots[slotID]
	if !ok {
		p.mu.Unlock()
		return SlotView{}, fmt.Errorf("未找到槽位 %s", slotID)
	}
	ms.mu.Lock()
	cur := ms.Config
	cur.Tags = normalizedTags
	cur.ApplyDefaults()
	ms.Config = cur
	ms.mu.Unlock()

	for i := range p.cfg.Slots {
		if p.cfg.Slots[i].SlotID == slotID {
			p.cfg.Slots[i] = cur
			break
		}
	}
	if p.cfgPath != "" {
		if err := config.Save(p.cfgPath, p.cfg); err != nil {
			p.mu.Unlock()
			return SlotView{}, err
		}
	}
	p.mu.Unlock()
	p.broadcastSlotEvent()

	for _, v := range p.ListSlotViews() {
		if v.Config.SlotID == slotID {
			return v, nil
		}
	}
	return SlotView{}, nil
}

// ReloadConfig 执行配置热重载（只重建变更槽位，不中断未变更槽位的在途推理）
func (p *Pool) ReloadConfig(ctx context.Context, nextCfg *config.WorkerConfig) (config.SlotDiff, error) {
	if nextCfg == nil {
		if p.cfgPath == "" {
			return config.SlotDiff{}, errors.New("未指定配置文件路径")
		}
		loaded, err := config.Load(p.cfgPath)
		if err != nil {
			return config.SlotDiff{}, err
		}
		nextCfg = loaded
	}
	nextCfg.ApplyDefaults()

	p.mu.Lock()
	diff := config.DiffSlots(p.cfg.Slots, nextCfg.Slots)

	for _, remID := range diff.Removed {
		if ms, ok := p.slots[remID]; ok {
			if ms.Engine != nil {
				_ = ms.Engine.Close()
			}
			delete(p.slots, remID)
		}
		var nextOrder []string
		for _, id := range p.slotOrder {
			if id != remID {
				nextOrder = append(nextOrder, id)
			}
		}
		p.slotOrder = nextOrder
	}

	for _, addCfg := range diff.Added {
		p.addOrReplaceSlotLocked(addCfg)
		if ms := p.slots[addCfg.SlotID]; ms != nil && ms.Config.Enabled && ms.Engine != nil {
			_ = ms.Engine.Start(ctx)
		}
	}

	for _, updCfg := range diff.Updated {
		p.addOrReplaceSlotLocked(updCfg)
		if ms := p.slots[updCfg.SlotID]; ms != nil && ms.Config.Enabled && ms.Engine != nil {
			_ = ms.Engine.Start(ctx)
		}
	}

	p.cfg.Slots = nextCfg.Slots
	if nextCfg.WorkerID != "" {
		p.cfg.WorkerID = nextCfg.WorkerID
	}
	p.cfg.Inference = nextCfg.Inference
	p.cfg.Usage = nextCfg.Usage
	p.cfg.RuntimeCheck = nextCfg.RuntimeCheck
	infSnap := p.cfg.Inference
	infSnap.APIKeys = append([]config.APIKeyConfig(nil), p.cfg.Inference.APIKeys...)
	p.mu.Unlock()

	p.broadcastSlotEvent()
	p.emitInferenceChanged(infSnap)
	if st := p.UsageStore(); st != nil {
		st.SetRetentionDays(nextCfg.Usage.EffectiveRetentionDays())
	}
	return diff, nil
}

// ConfigSnapshot 返回当前配置的副本
func (p *Pool) ConfigSnapshot() *config.WorkerConfig {
	p.mu.RLock()
	defer p.mu.RUnlock()
	cp := *p.cfg
	cp.Slots = append([]config.SlotConfig(nil), p.cfg.Slots...)
	cp.Inference.APIKeys = append([]config.APIKeyConfig(nil), p.cfg.Inference.APIKeys...)
	return &cp
}

// CloseAll 关闭全部引擎
func (p *Pool) CloseAll() {
	p.mu.Lock()
	defer p.mu.Unlock()
	for _, ms := range p.slots {
		if ms.Engine != nil {
			_ = ms.Engine.Close()
		}
	}
}

// ModelMatchesSlot 检查请求模型是否匹配槽位声明列表
var thinkingTierSuffixes = []string{
	"-tiered-xhigh",
	"-tiered-high",
	"-extra-low",
	"-xhigh",
	"-high",
	"-medium",
	"-low",
	"-tiered",
}

func stripThinkingTierSuffix(model string) string {
	m := strings.ToLower(strings.TrimSpace(model))
	if m == "" {
		return ""
	}
	if (!strings.HasPrefix(m, "claude-") && !strings.HasPrefix(m, "gemini-")) || strings.Contains(m, "orchestrator") {
		return m
	}
	for _, suf := range thinkingTierSuffixes {
		if strings.HasSuffix(m, suf) && len(m) > len(suf) {
			m = strings.TrimSuffix(m, suf)
			break
		}
	}
	if strings.HasSuffix(m, "-preview") && len(m) > len("-preview") {
		m = strings.TrimSuffix(m, "-preview")
	}
	return m
}

// ModelMatchesSlot 检查请求模型是否命中槽位声明的 models 通配模式或思考档位兼容基础名
func ModelMatchesSlot(slotModels []string, reqModel string) bool {
	req := strings.ToLower(strings.TrimSpace(reqModel))
	if req == "" {
		return false
	}
	if len(slotModels) == 0 {
		return true
	}
	reqBase := stripThinkingTierSuffix(req)
	for _, pattern := range slotModels {
		p := strings.ToLower(strings.TrimSpace(pattern))
		if p == "" {
			continue
		}
		if p == "*" || p == req {
			return true
		}
		if strings.HasSuffix(p, "*") && strings.HasPrefix(req, strings.TrimSuffix(p, "*")) {
			return true
		}
		if pBase := stripThinkingTierSuffix(p); pBase != "" && pBase == reqBase {
			return true
		}
	}
	return false
}

// ModelAllowed 检查请求模型是否在 API Key 的白名单中
func ModelAllowed(reqModel string, allowlist []string) bool {
	if len(allowlist) == 0 {
		return true
	}
	return ModelMatchesSlot(allowlist, reqModel)
}

func containsIgnoreCase(items []string, target string) bool {
	for _, item := range items {
		if strings.EqualFold(strings.TrimSpace(item), strings.TrimSpace(target)) {
			return true
		}
	}
	return false
}

func cleanStringSlice(in []string) []string {
	var out []string
	seen := make(map[string]bool)
	for _, s := range in {
		v := strings.TrimSpace(s)
		if v != "" && !seen[v] {
			seen[v] = true
			out = append(out, v)
		}
	}
	return out
}

func cleanUpperSlice(in []string) []string {
	var out []string
	seen := make(map[string]bool)
	for _, s := range in {
		v := strings.ToUpper(strings.TrimSpace(s))
		if v != "" && !seen[v] {
			seen[v] = true
			out = append(out, v)
		}
	}
	return out
}

func toAPIKeyView(k config.APIKeyConfig, now time.Time) APIKeyView {
	return APIKeyView{
		ID:             k.ID,
		Name:           k.Name,
		Key:            k.Key,
		KeyPrefix:      k.KeyPrefix,
		Enabled:        k.Enabled,
		Expired:        k.IsExpired(now),
		AllowedSlots:   append([]string(nil), k.AllowedSlots...),
		AllowedEngines: append([]string(nil), k.AllowedEngines...),
		AllowedModels:  append([]string(nil), k.AllowedModels...),
		MaxConcurrency: k.MaxConcurrency,
		RPM:            k.RPM,
		IPAllowlist:    append([]string(nil), k.IPAllowlist...),
		ExpiresAt:      k.ExpiresAt,
		CreatedAt:      k.CreatedAt,
	}
}
