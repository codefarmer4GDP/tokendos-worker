package discovery

import (
	"bytes"
	"context"
	"crypto/rand"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"os"
	"os/exec"
	"sort"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"github.com/codefarmer4GDP/tokendos-worker/internal/auth"
	"github.com/codefarmer4GDP/tokendos-worker/internal/config"
	"github.com/codefarmer4GDP/tokendos-worker/internal/engine"
	tdruntime "github.com/codefarmer4GDP/tokendos-worker/internal/runtime"
)

const (
	defaultQuotaCacheTTL         = 3 * time.Minute
	defaultQuotaErrorCacheTTL    = 45 * time.Second
	defaultQuotaSlotTimeout      = 30 * time.Second
	defaultQuotaBatchConcurrency = 6
	defaultAgyQuotaConcurrency   = 1
	defaultAgyUsageCmdTimeout    = 25 * time.Second
	defaultAgyFallbackCmdTimeout = 25 * time.Second
	defaultQuotaBatchMinTimeout  = 45 * time.Second
	defaultQuotaBatchMaxTimeout  = 4 * time.Minute
)

// QuotaWindow 表示单个配额时间窗口的剩余余量与重置时间
type QuotaWindow struct {
	Key              string  `json:"key"`
	Label            string  `json:"label"`
	Group            string  `json:"group,omitempty"`
	Window           string  `json:"window"` // "5h" | "weekly" | "7d"
	RemainingPercent float64 `json:"remaining_percent"`
	UsedPercent      float64 `json:"used_percent"`
	ResetAt          string  `json:"reset_at,omitempty"` // RFC3339
	Status           string  `json:"status,omitempty"`   // "allowed" | "allowed_warning" | "rejected"
}

// CodexResetCreditItem 单张可用重置卡的到期时间元数据
type CodexResetCreditItem struct {
	ExpiresAt string `json:"expires_at,omitempty"`
}

// CodexResetCreditsInfo Codex 限流重置次数与重置卡到期时间
type CodexResetCreditsInfo struct {
	AvailableCount *int                   `json:"available_count"`
	Credits        []CodexResetCreditItem `json:"credits,omitempty"`
}

// CodexResetResult 消费 1 次 Codex 重置卡后的结果与最新配额快照
type CodexResetResult struct {
	Code         string                `json:"code,omitempty"`
	Credit       map[string]any        `json:"credit,omitempty"`
	WindowsReset int                   `json:"windows_reset"`
	Quota        *AccountQuotaSnapshot `json:"quota,omitempty"`
}

// AccountQuotaSnapshot 表示单个账号的余量、订阅等级、订阅有效期与邮箱快照
type AccountQuotaSnapshot struct {
	SlotID                string                 `json:"slot_id"`
	Source                string                 `json:"source"` // "live" | "fallback" | "local" | "error"
	Email                 string                 `json:"email,omitempty"`
	PlanTier              string                 `json:"plan_tier,omitempty"`
	SubscriptionExpiresAt string                 `json:"subscription_expires_at,omitempty"`
	ResetCredits          *CodexResetCreditsInfo `json:"reset_credits,omitempty"`
	Windows               []QuotaWindow          `json:"windows,omitempty"`
	FetchedAt             string                 `json:"fetched_at,omitempty"`
	Error                 string                 `json:"error,omitempty"`
	AuthInvalid           bool                   `json:"auth_invalid,omitempty"`
}

type quotaCacheEntry struct {
	snap      AccountQuotaSnapshot
	expiresAt time.Time
}

// QuotaService 提供合规账号余量查询与短时缓存：
// - Codex 订阅槽位通过未修改官方 codex app-server 原生 JSON-RPC（account/rateLimits/read、account/read、account/rateLimitResetCredit/consume）查询与重置；
// - Antigravity 订阅槽位优先通过未修改官方 agy usage --json 子命令查询真实多窗口余量，旧版 agy 不支持 usage 子命令时自动回退官方 agy -p /usage --output-format json，绝不直连 v1internal；
// - Claude 订阅槽位通过常驻 stream-json 被动推送的 rate_limit_event 捕获真实 5h/7d 利用率，绝不伪造 UA 轮询 /api/oauth/usage。
type QuotaService struct {
	mu              sync.RWMutex
	endpoints       Endpoints
	defaultBasePath string
	codexResolver   CodexRPCResolver
	agySlotHook     func(ctx context.Context) (func(), error)
	cache           map[string]quotaCacheEntry
	inflight        map[string]*quotaFlight
	agySem          chan struct{}
}

type agySlotReservedCtxKey struct{}

// WithAgySlotAlreadyReserved 标记外层已为本批次预留全局 agy 进程槽位，避免串行查询重复计数。
func WithAgySlotAlreadyReserved(ctx context.Context) context.Context {
	if ctx == nil {
		ctx = context.Background()
	}
	return context.WithValue(ctx, agySlotReservedCtxKey{}, true)
}

func isAgySlotAlreadyReserved(ctx context.Context) bool {
	if ctx == nil {
		return false
	}
	v, _ := ctx.Value(agySlotReservedCtxKey{}).(bool)
	return v
}

type quotaFlight struct {
	done chan struct{}
	snap AccountQuotaSnapshot
}

func NewQuotaService() *QuotaService {
	return &QuotaService{
		endpoints: DefaultEndpoints(),
		cache:     make(map[string]quotaCacheEntry),
		inflight:  make(map[string]*quotaFlight),
		agySem:    make(chan struct{}, defaultAgyQuotaConcurrency),
	}
}

func (q *QuotaService) ensureAgySem() chan struct{} {
	q.mu.Lock()
	if q.agySem == nil {
		q.agySem = make(chan struct{}, defaultAgyQuotaConcurrency)
	}
	sem := q.agySem
	q.mu.Unlock()
	return sem
}

// RecommendedBatchQuotaTimeout 根据槽位数量与 Antigravity CLI 限流并发度计算整批余量查询的合理超时预算，
// 避免批量刷新时因外层总超时过短而强杀排队或正在启动中的 agy 进程。
func RecommendedBatchQuotaTimeout(slots []config.SlotConfig) time.Duration {
	if len(slots) == 0 {
		return defaultQuotaBatchMinTimeout
	}
	agyCount := 0
	otherCount := 0
	for _, sc := range slots {
		eng := strings.ToUpper(strings.TrimSpace(sc.EngineType))
		if eng == config.EngineHTTPPassthrough || eng == config.EngineClaudeCLI {
			continue
		}
		if eng == config.EngineAntigravityCLI {
			agyCount++
		} else {
			otherCount++
		}
	}
	agyWaves := (agyCount + defaultAgyQuotaConcurrency - 1) / defaultAgyQuotaConcurrency
	otherWaves := (otherCount + defaultQuotaBatchConcurrency - 1) / defaultQuotaBatchConcurrency
	waves := agyWaves
	if otherWaves > waves {
		waves = otherWaves
	}
	if waves < 1 {
		waves = 1
	}
	budget := time.Duration(waves)*defaultQuotaSlotTimeout + 15*time.Second
	if budget < defaultQuotaBatchMinTimeout {
		budget = defaultQuotaBatchMinTimeout
	}
	if budget > defaultQuotaBatchMaxTimeout {
		budget = defaultQuotaBatchMaxTimeout
	}
	return budget
}

// SetEndpoints 保留兼容签名（配额服务不发起任何私域 HTTP 请求）
func (q *QuotaService) SetEndpoints(ep Endpoints) {
	q.mu.Lock()
	defer q.mu.Unlock()
	q.endpoints = normalizeEndpoints(ep)
}

// SetCodexRPCResolver 注入常驻 codex app-server JSON-RPC 复用器
func (q *QuotaService) SetCodexRPCResolver(fn CodexRPCResolver) {
	q.mu.Lock()
	defer q.mu.Unlock()
	q.codexResolver = fn
}

// SetAgyProcessSlotHook 注入跨引擎全局 agy 进程预算预留回调，确保 agy usage 计入全局进程总数上限。
func (q *QuotaService) SetAgyProcessSlotHook(fn func(ctx context.Context) (func(), error)) {
	q.mu.Lock()
	defer q.mu.Unlock()
	q.agySlotHook = fn
}

func (q *QuotaService) acquireAgyProcessSlot(ctx context.Context) (func(), error) {
	if isAgySlotAlreadyReserved(ctx) {
		return func() {}, nil
	}
	q.mu.RLock()
	hook := q.agySlotHook
	q.mu.RUnlock()
	if hook == nil {
		return func() {}, nil
	}
	return hook(ctx)
}

// SetDefaultBasePath 设置默认隔离账号目录根路径
func (q *QuotaService) SetDefaultBasePath(base string) {
	q.mu.Lock()
	defer q.mu.Unlock()
	q.defaultBasePath = strings.TrimSpace(base)
}

// GetCached 非阻塞读取内存中的最新配额快照（即便过期也尽量返回 stale 快照供列表瞬时展示）
func (q *QuotaService) GetCached(slotID string) (AccountQuotaSnapshot, bool) {
	sid := strings.TrimSpace(slotID)
	if sid == "" {
		return AccountQuotaSnapshot{}, false
	}
	q.mu.RLock()
	entry, ok := q.cache[sid]
	q.mu.RUnlock()
	if !ok {
		return AccountQuotaSnapshot{}, false
	}
	return entry.snap, true
}

// DeleteCached 移除指定槽位在内存中的配额缓存（用于账号删除时清理残留）
func (q *QuotaService) DeleteCached(slotID string) {
	sid := strings.TrimSpace(slotID)
	if sid == "" {
		return
	}
	q.mu.Lock()
	delete(q.cache, sid)
	q.mu.Unlock()
}

// IngestCodexRateLimitsNotification 接收常驻 codex app-server 推送的 account/rateLimits/updated 通知并刷新缓存
func (q *QuotaService) IngestCodexRateLimitsNotification(slotID string, slot config.SlotConfig, rawParams json.RawMessage) (AccountQuotaSnapshot, bool) {
	sid := strings.TrimSpace(slotID)
	if sid == "" || len(bytes.TrimSpace(rawParams)) == 0 {
		return AccountQuotaSnapshot{}, false
	}
	windows, planTier, resetCredits, err := parseCodexRPCRateLimits(rawParams)
	if err != nil || len(windows) == 0 {
		return AccountQuotaSnapshot{}, false
	}

	localEmail, localTier := q.ResolveLocalIdentity(slot)
	q.mu.Lock()
	var prev AccountQuotaSnapshot
	if entry, ok := q.cache[sid]; ok {
		prev = entry.snap
	}
	email := prev.Email
	if email == "" {
		email = localEmail
	}
	tier := planTier
	if tier == "" {
		tier = prev.PlanTier
	}
	if tier == "" {
		tier = localTier
	}
	rc := resetCredits
	if rc == nil {
		rc = prev.ResetCredits
	}
	snap := AccountQuotaSnapshot{
		SlotID:                sid,
		Source:                "live",
		Email:                 email,
		PlanTier:              tier,
		SubscriptionExpiresAt: prev.SubscriptionExpiresAt,
		ResetCredits:          rc,
		Windows:               windows,
		FetchedAt:             time.Now().UTC().Format(time.RFC3339),
	}
	q.cache[sid] = quotaCacheEntry{
		snap:      snap,
		expiresAt: time.Now().UTC().Add(defaultQuotaCacheTTL),
	}
	q.mu.Unlock()
	return snap, true
}

// RestoreSnapshots 在 Worker 启动时从持久化存储恢复最近捕获到的配额快照（仅恢复包含真实窗口的 live/fallback 快照）
func (q *QuotaService) RestoreSnapshots(snaps []AccountQuotaSnapshot) {
	if len(snaps) == 0 {
		return
	}
	now := time.Now().UTC()
	q.mu.Lock()
	defer q.mu.Unlock()
	for _, snap := range snaps {
		sid := strings.TrimSpace(snap.SlotID)
		if sid == "" || (snap.Source != "live" && snap.Source != "fallback") || len(snap.Windows) == 0 {
			continue
		}
		cp := snap
		cp.Windows = append([]QuotaWindow(nil), snap.Windows...)
		// 启动恢复后设为立即过期，以便主动查询引擎（Codex/Antigravity）可按需刷新，同时立即可供页面展示与 Claude 保留窗口
		q.cache[sid] = quotaCacheEntry{
			snap:      cp,
			expiresAt: now,
		}
	}
}

// IngestClaudeRateLimitsEvent 接收常驻 claude stream-json 推送的 rate_limit_event.rate_limit_info 并更新 5h/7d 真实余量缓存
func (q *QuotaService) IngestClaudeRateLimitsEvent(slotID string, slot config.SlotConfig, rawInfo json.RawMessage) (AccountQuotaSnapshot, bool) {
	sid := strings.TrimSpace(slotID)
	if sid == "" || len(bytes.TrimSpace(rawInfo)) == 0 {
		return AccountQuotaSnapshot{}, false
	}
	parsedWindows, err := parseClaudeRateLimitInfo(rawInfo)
	if err != nil || len(parsedWindows) == 0 {
		return AccountQuotaSnapshot{}, false
	}

	localEmail, localTier := q.ResolveLocalIdentity(slot)
	now := time.Now().UTC()

	q.mu.Lock()
	var prev AccountQuotaSnapshot
	if entry, ok := q.cache[sid]; ok {
		prev = entry.snap
	}
	email := prev.Email
	if email == "" {
		email = localEmail
	}
	tier := localTier
	if tier == "" {
		tier = prev.PlanTier
	}
	mergedWindows := mergeActiveQuotaWindows(prev.Windows, parsedWindows, now)
	sortClaudeQuotaWindows(mergedWindows)

	snap := AccountQuotaSnapshot{
		SlotID:                sid,
		Source:                "live",
		Email:                 email,
		PlanTier:              tier,
		SubscriptionExpiresAt: prev.SubscriptionExpiresAt,
		Windows:               mergedWindows,
		FetchedAt:             now.Format(time.RFC3339),
	}
	q.cache[sid] = quotaCacheEntry{
		snap:      snap,
		expiresAt: now.Add(defaultQuotaCacheTTL),
	}
	q.mu.Unlock()
	return snap, true
}

// ResolveLocalIdentity 仅从本地凭据文件零网络开销提取账号邮箱与订阅等级
func (q *QuotaService) ResolveLocalIdentity(slot config.SlotConfig) (email, planTier string) {
	q.mu.RLock()
	basePath := q.defaultBasePath
	q.mu.RUnlock()

	dirs := candidateHomeDirs(slot.HomeDir, slot.SlotID, basePath)
	switch strings.ToUpper(strings.TrimSpace(slot.EngineType)) {
	case config.EngineAntigravityCLI:
		if cred, ok := loadAntigravityCred(dirs); ok {
			email = cred.Email
			switch {
			case cred.GeminiAPIKey != "":
				planTier = "GEMINI_API_KEY"
			case cred.ADCEnabled:
				planTier = "ADC"
			}
		}
	case config.EngineCodexAppServer:
		if cred, _, ok := loadCodexCred(dirs); ok {
			email = cred.Email
			if cred.OpenAIAPIKey != "" && cred.AccessToken == "" && cred.RefreshToken == "" {
				planTier = "OPENAI_API_KEY"
			} else if cred.PlanType != "" {
				planTier = strings.ToUpper(strings.TrimSpace(cred.PlanType))
			}
		}
	case config.EngineClaudeCLI:
		if cred, ok := loadClaudeCred(dirs); ok {
			email = cred.Email
			if !cred.IsOAuth && cred.APIKey != "" {
				planTier = "ANTHROPIC_API_KEY"
			} else if cred.SubscriptionType != "" {
				planTier = strings.ToUpper(strings.TrimSpace(cred.SubscriptionType))
			}
		}
	}
	return strings.TrimSpace(email), strings.TrimSpace(planTier)
}

// QueryAll 并发查询一组账号的配额快照
func (q *QuotaService) QueryAll(ctx context.Context, slots []config.SlotConfig, force bool) map[string]AccountQuotaSnapshot {
	out := make(map[string]AccountQuotaSnapshot, len(slots))
	if len(slots) == 0 {
		return out
	}

	var mu sync.Mutex
	var wg sync.WaitGroup
	sem := make(chan struct{}, defaultQuotaBatchConcurrency)
	agySem := q.ensureAgySem()

	for _, sc := range slots {
		slotCfg := sc
		wg.Add(1)
		go func() {
			defer wg.Done()
			if !force && q.hasFreshCache(slotCfg.SlotID) {
				snap := q.querySlot(ctx, slotCfg, false, false)
				mu.Lock()
				out[slotCfg.SlotID] = snap
				mu.Unlock()
				return
			}

			isAgy := strings.EqualFold(strings.TrimSpace(slotCfg.EngineType), config.EngineAntigravityCLI)
			if isAgy {
				select {
				case agySem <- struct{}{}:
					defer func() { <-agySem }()
				case <-ctx.Done():
					snap := q.buildContextCancelSnapshot(slotCfg, ctx.Err())
					mu.Lock()
					out[slotCfg.SlotID] = snap
					mu.Unlock()
					return
				}
			}

			select {
			case sem <- struct{}{}:
				defer func() { <-sem }()
			case <-ctx.Done():
				snap := q.buildContextCancelSnapshot(slotCfg, ctx.Err())
				mu.Lock()
				out[slotCfg.SlotID] = snap
				mu.Unlock()
				return
			}

			slotCtx, cancel := context.WithTimeout(ctx, defaultQuotaSlotTimeout)
			defer cancel()
			snap := q.querySlot(slotCtx, slotCfg, force, isAgy)
			mu.Lock()
			out[slotCfg.SlotID] = snap
			mu.Unlock()
		}()
	}
	wg.Wait()
	return out
}

func (q *QuotaService) getFreshCached(slotID string, now time.Time) (AccountQuotaSnapshot, bool) {
	sid := strings.TrimSpace(slotID)
	if sid == "" {
		return AccountQuotaSnapshot{}, false
	}
	q.mu.RLock()
	entry, ok := q.cache[sid]
	q.mu.RUnlock()
	if !ok || !now.Before(entry.expiresAt) {
		return AccountQuotaSnapshot{}, false
	}
	return entry.snap, true
}

func (q *QuotaService) hasFreshCache(slotID string) bool {
	_, ok := q.getFreshCached(slotID, time.Now().UTC())
	return ok
}

// QuerySlot 查询单个账号的多窗口余量，带并发去重与短时缓存
func (q *QuotaService) QuerySlot(ctx context.Context, slot config.SlotConfig, force bool) AccountQuotaSnapshot {
	return q.querySlot(ctx, slot, force, false)
}

func (q *QuotaService) querySlot(ctx context.Context, slot config.SlotConfig, force bool, agySlotAcquired bool) AccountQuotaSnapshot {
	sid := strings.TrimSpace(slot.SlotID)
	now := time.Now().UTC()

	if !force && sid != "" {
		if cached, ok := q.getFreshCached(sid, now); ok {
			return cached
		}
	}

	// 单槽位去重，避免前端同时刷新触发重复请求
	q.mu.Lock()
	if f, active := q.inflight[sid]; active && !force {
		q.mu.Unlock()
		select {
		case <-f.done:
			return f.snap
		case <-ctx.Done():
			return q.buildContextCancelSnapshot(slot, ctx.Err())
		}
	}
	flight := &quotaFlight{done: make(chan struct{})}
	if sid != "" {
		q.inflight[sid] = flight
	}
	basePath := q.defaultBasePath
	resolver := q.codexResolver
	q.mu.Unlock()

	finished := false
	defer func() {
		if !finished {
			errSnap := q.commitQuotaSnapshot(sid, flight, AccountQuotaSnapshot{
				SlotID:    sid,
				Source:    "error",
				FetchedAt: time.Now().UTC().Format(time.RFC3339),
				Error:     "配额查询异常中断",
			})
			_ = errSnap
		}
	}()

	isAgy := strings.EqualFold(strings.TrimSpace(slot.EngineType), config.EngineAntigravityCLI)
	if isAgy && !agySlotAcquired {
		agySem := q.ensureAgySem()
		select {
		case agySem <- struct{}{}:
			defer func() { <-agySem }()
		case <-ctx.Done():
			snap := q.commitQuotaSnapshot(sid, flight, q.buildContextCancelSnapshot(slot, ctx.Err()))
			finished = true
			return snap
		}
	}

	snap := q.fetchSlotQuota(ctx, basePath, resolver, slot)
	snap.SlotID = sid
	if snap.FetchedAt == "" {
		snap.FetchedAt = time.Now().UTC().Format(time.RFC3339)
	}
	snap = q.commitQuotaSnapshot(sid, flight, snap)
	finished = true
	return snap
}

func (q *QuotaService) commitQuotaSnapshot(sid string, flight *quotaFlight, snap AccountQuotaSnapshot) AccountQuotaSnapshot {
	ttl := defaultQuotaCacheTTL
	if snap.Source == "error" {
		ttl = defaultQuotaErrorCacheTTL
		if IsQuotaAuthFailure(snap.Error) {
			snap.AuthInvalid = true
		}
	}

	q.mu.Lock()
	if sid != "" {
		if snap.Source == "error" {
			if prev, exists := q.cache[sid]; exists {
				snap = mergePrevQuotaOnError(snap, prev.snap)
			}
		}
		q.cache[sid] = quotaCacheEntry{
			snap:      snap,
			expiresAt: time.Now().UTC().Add(ttl),
		}
		if cur, ok := q.inflight[sid]; ok && cur == flight {
			delete(q.inflight, sid)
		}
	}
	if flight != nil {
		flight.snap = snap
		close(flight.done)
	}
	q.mu.Unlock()
	return snap
}

func (q *QuotaService) buildContextCancelSnapshot(slot config.SlotConfig, ctxErr error) AccountQuotaSnapshot {
	sid := strings.TrimSpace(slot.SlotID)
	msg := "上游余量查询已取消"
	if errors.Is(ctxErr, context.DeadlineExceeded) {
		if strings.EqualFold(strings.TrimSpace(slot.EngineType), config.EngineAntigravityCLI) {
			msg = "agy usage 查询超时（排队或启动耗时过长，请稍后重试）"
		} else {
			msg = "上游余量查询超时，请稍后重试"
		}
	} else if ctxErr != nil {
		msg = fmt.Sprintf("上游余量查询已取消: %v", ctxErr)
	}
	snap := AccountQuotaSnapshot{
		SlotID:      sid,
		Source:      "error",
		FetchedAt:   time.Now().UTC().Format(time.RFC3339),
		Error:       msg,
		AuthInvalid: IsQuotaAuthFailure(msg),
	}
	if sid != "" {
		q.mu.RLock()
		prev, exists := q.cache[sid]
		q.mu.RUnlock()
		if exists {
			snap = mergePrevQuotaOnError(snap, prev.snap)
		}
	}
	return snap
}

func mergePrevQuotaOnError(snap, prev AccountQuotaSnapshot) AccountQuotaSnapshot {
	// 错误时保留旧的 Email / PlanTier / SubscriptionExpiresAt / ResetCredits 避免界面闪烁
	if snap.Email == "" {
		snap.Email = prev.Email
	}
	if snap.PlanTier == "" {
		snap.PlanTier = prev.PlanTier
	}
	if snap.SubscriptionExpiresAt == "" {
		snap.SubscriptionExpiresAt = prev.SubscriptionExpiresAt
	}
	if snap.ResetCredits == nil {
		snap.ResetCredits = prev.ResetCredits
	}
	// 非鉴权失效类瞬时错误（如超时/临时强杀）保留最近一次有效配额窗口，避免进度条被抹空与路由失真
	if len(snap.Windows) == 0 && len(prev.Windows) > 0 && !snap.AuthInvalid && !IsQuotaAuthFailure(snap.Error) {
		snap.Windows = append([]QuotaWindow(nil), prev.Windows...)
		if prev.FetchedAt != "" {
			snap.FetchedAt = prev.FetchedAt
		}
	}
	return snap
}

// IsQuotaAuthFailure 判断配额查询失败原因是否属于账号登录态失效/被吊销/封禁停用。
func IsQuotaAuthFailure(errMsg string) bool {
	return engine.IsAuthFailureError(errMsg)
}

func (q *QuotaService) fetchSlotQuota(ctx context.Context, basePath string, resolver CodexRPCResolver, slot config.SlotConfig) AccountQuotaSnapshot {
	engineType := strings.ToUpper(strings.TrimSpace(slot.EngineType))
	if engineType == config.EngineHTTPPassthrough {
		return AccountQuotaSnapshot{
			SlotID: slot.SlotID,
			Source: "local",
		}
	}

	dirs := candidateHomeDirs(slot.HomeDir, slot.SlotID, basePath)
	switch engineType {
	case config.EngineAntigravityCLI:
		return q.fetchAntigravityQuotaSnapshot(ctx, dirs, slot)
	case config.EngineClaudeCLI:
		return q.fetchClaudeQuotaSnapshot(dirs, slot.SlotID)
	case config.EngineCodexAppServer:
		return fetchCodexQuotaSnapshotViaAppServer(ctx, basePath, resolver, dirs, slot)
	default:
		return AccountQuotaSnapshot{SlotID: slot.SlotID, Source: "local"}
	}
}

// ── Antigravity 配额查询（优先官方 agy usage --json，旧版自动回退官方 agy -p /usage --output-format json，绝不直连 v1internal） ──

func (q *QuotaService) fetchAntigravityQuotaSnapshot(ctx context.Context, dirs []string, slot config.SlotConfig) AccountQuotaSnapshot {
	cred, ok := loadAntigravityCred(dirs)
	if !ok {
		return AccountQuotaSnapshot{SlotID: slot.SlotID, Source: "local"}
	}
	planTier := ""
	switch {
	case cred.GeminiAPIKey != "":
		planTier = "GEMINI_API_KEY"
		return AccountQuotaSnapshot{
			SlotID:   slot.SlotID,
			Source:   "local",
			Email:    strings.TrimSpace(cred.Email),
			PlanTier: planTier,
		}
	case cred.ADCEnabled:
		planTier = "ADC"
	}

	if !cred.HasCLIAuth && !cred.ADCEnabled {
		return AccountQuotaSnapshot{
			SlotID:   slot.SlotID,
			Source:   "local",
			Email:    strings.TrimSpace(cred.Email),
			PlanTier: planTier,
		}
	}

	releaseAgySlot, slotErr := q.acquireAgyProcessSlot(ctx)
	if slotErr != nil {
		return AccountQuotaSnapshot{
			SlotID:   slot.SlotID,
			Source:   "error",
			Email:    strings.TrimSpace(cred.Email),
			PlanTier: planTier,
			Error:    fmt.Sprintf("agy usage 排队等待超时: %v", slotErr),
		}
	}
	defer releaseAgySlot()

	windows, cliTier, cliEmail, err := fetchAntigravityQuotaViaCLI(ctx, dirs, slot, cred)
	email := strings.TrimSpace(cred.Email)
	if cliEmail != "" {
		email = cliEmail
	}
	if email == "" {
		if refreshedCred, ok2 := loadAntigravityCred(dirs); ok2 && strings.TrimSpace(refreshedCred.Email) != "" {
			email = strings.TrimSpace(refreshedCred.Email)
		}
	}
	if cliTier != "" {
		planTier = cliTier
	}
	if err != nil {
		if errors.Is(err, errAgyBinaryNotInstalled) && strings.TrimSpace(slot.CLIBinary) == "" {
			return AccountQuotaSnapshot{
				SlotID:   slot.SlotID,
				Source:   "local",
				Email:    email,
				PlanTier: planTier,
			}
		}
		return AccountQuotaSnapshot{
			SlotID:   slot.SlotID,
			Source:   "error",
			Email:    email,
			PlanTier: planTier,
			Error:    err.Error(),
		}
	}
	return AccountQuotaSnapshot{
		SlotID:   slot.SlotID,
		Source:   "live",
		Email:    email,
		PlanTier: planTier,
		Windows:  windows,
	}
}

var errAgyBinaryNotInstalled = errors.New("agy CLI 未安装")

func fetchAntigravityQuotaViaCLI(ctx context.Context, dirs []string, slot config.SlotConfig, cred antigravityLocalCred) ([]QuotaWindow, string, string, error) {
	bin, extraPathDir, _, _ := tdruntime.ResolveBinary(tdruntime.VendorAntigravity, slot.CLIBinary)
	if strings.TrimSpace(bin) == "" {
		return nil, "", "", errAgyBinaryNotInstalled
	}
	execBin, pathErr := exec.LookPath(bin)
	if pathErr != nil {
		if info, statErr := os.Stat(bin); statErr == nil && !info.IsDir() {
			execBin = bin
		} else {
			if strings.TrimSpace(slot.CLIBinary) != "" {
				return nil, "", "", fmt.Errorf("未找到指定的 agy 二进制 (%s)", bin)
			}
			return nil, "", "", errAgyBinaryNotInstalled
		}
	}

	var targetHome string
	for _, d := range dirs {
		if st, err := os.Stat(d); err == nil && st.IsDir() {
			targetHome = d
			break
		}
	}
	if targetHome == "" {
		return nil, "", "", errors.New("未找到可用的 Antigravity 隔离 HOME 目录")
	}

	unlockSlot, lockErr := tdruntime.AcquireSlotHomeLock(ctx, targetHome)
	if lockErr != nil {
		return nil, "", "", lockErr
	}
	defer unlockSlot()

	var overrides []string
	if _, exists := os.LookupEnv("AGY_CLI_DISABLE_AUTO_UPDATE"); !exists {
		overrides = append(overrides, "AGY_CLI_DISABLE_AUTO_UPDATE=true")
	}
	overrides = append(overrides, "NO_COLOR=1")
	if cred.HasCLIAuth {
		overrides = append(overrides, "AGY_CLI_FORCE_FILE_TOKEN_STORAGE=true")
	}
	if cred.ADCEnabled {
		overrides = append(overrides, "AGY_ADC_AUTH=true")
		if strings.TrimSpace(cred.ProjectID) != "" {
			overrides = append(overrides, "GOOGLE_CLOUD_QUOTA_PROJECT="+strings.TrimSpace(cred.ProjectID))
		}
	}
	env := tdruntime.BuildSlotEnv(tdruntime.SlotEnvOptions{
		ExtraPathDir: extraPathDir,
		SlotHome:     targetHome,
		ProxyURL:     slot.ProxyURL,
		Provider:     "antigravity",
		Overrides:    overrides,
	})

	runOnce := func() ([]QuotaWindow, string, string, error) {
		_, _ = auth.EnsureHealthyAgyTokenFile(targetHome)
		// 1. 优先尝试 agy >= 1.5.22 原生子命令 `agy usage --json`（最快且不启动交互登录）
		stdoutBytes, stderrStr, authPromptHit, cliCtxErr, elapsed, runErr := runAntigravityQuotaCommand(ctx, defaultAgyUsageCmdTimeout, execBin, []string{"usage", "--json"}, env, true)
		if len(stdoutBytes) > 0 {
			if windows, tier, email, perr := parseAntigravityCLIUsageJSON(stdoutBytes); perr == nil && len(windows) > 0 {
				return windows, tier, email, nil
			} else if perr != nil && runErr == nil {
				if authPromptHit || isAgyAuthRequiredError(stderrStr, string(stdoutBytes)) {
					return nil, "", "", errors.New("agy usage 查询失败: Antigravity 登录态已失效或未登录，请重新登录账号")
				}
				if detail := firstNonEmptyTrimmed(stderrStr, string(stdoutBytes)); IsQuotaAuthFailure(detail) {
					return nil, "", "", fmt.Errorf("agy usage 查询失败: %s", compactCLIErrorDetail(detail))
				}
				return nil, "", "", perr
			}
		}

		// 2. 兼容旧版 agy（<= 1.5.21 无独立 usage 子命令，报 unexpected argument "usage"）：
		//    自动回退至同源官方 print 模式斜杠命令 `agy -p /usage --output-format json`
		if runErr != nil && cliCtxErr == nil && isAgyUsageSubcommandUnsupported(stderrStr, string(stdoutBytes)) {
			fbStdout, fbStderr, fbAuthPromptHit, fbCtxErr, fbElapsed, fbErr := runAntigravityQuotaCommand(ctx, defaultAgyFallbackCmdTimeout, execBin, []string{"-p", "/usage", "--output-format", "json"}, env, true)
			if len(fbStdout) > 0 {
				if windows, tier, email, perr := parseAntigravityCLIUsageJSON(fbStdout); perr == nil && len(windows) > 0 {
					return windows, tier, email, nil
				} else if perr != nil {
					if fbAuthPromptHit || isAgyAuthRequiredError(fbStderr, string(fbStdout)) {
						return nil, "", "", errors.New("agy /usage 查询失败: Antigravity 登录态已失效或未登录，请重新登录账号")
					}
					if detail := firstNonEmptyTrimmed(fbStderr, string(fbStdout)); IsQuotaAuthFailure(detail) {
						return nil, "", "", fmt.Errorf("agy /usage 查询失败: %s", compactCLIErrorDetail(detail))
					}
					return nil, "", "", fmt.Errorf("agy /usage 查询失败: %w", perr)
				}
			}
			if fbAuthPromptHit || isAgyAuthRequiredError(fbStderr, string(fbStdout)) {
				return nil, "", "", errors.New("agy /usage 查询失败: Antigravity 登录态已失效或未登录，请重新登录账号")
			}
			if fbErr != nil {
				return nil, "", "", formatAgyCLIRunError("agy /usage", fbErr, fbCtxErr, fbElapsed, fbStderr, fbStdout)
			}
			return nil, "", "", errors.New("agy /usage 未返回有效的配额窗口")
		}

		if authPromptHit || isAgyAuthRequiredError(stderrStr, string(stdoutBytes)) {
			return nil, "", "", errors.New("agy usage 查询失败: Antigravity 登录态已失效或未登录，请重新登录账号")
		}
		if runErr != nil {
			return nil, "", "", formatAgyCLIRunError("agy usage", runErr, cliCtxErr, elapsed, stderrStr, stdoutBytes)
		}
		return nil, "", "", errors.New("agy usage 未返回有效的配额窗口")
	}

	windows, tier, email, err := runOnce()
	repaired, _ := auth.EnsureHealthyAgyTokenFile(targetHome)
	if err != nil && repaired && ctx.Err() == nil {
		windows, tier, email, err = runOnce()
		_, _ = auth.EnsureHealthyAgyTokenFile(targetHome)
	}
	return windows, tier, email, err
}

func firstNonEmptyTrimmed(candidates ...string) string {
	for _, c := range candidates {
		if s := strings.TrimSpace(c); s != "" {
			return s
		}
	}
	return ""
}

func formatAgyCLIRunError(prefix string, runErr, ctxErr error, elapsed time.Duration, stderrStr string, stdoutBytes []byte) error {
	if errors.Is(ctxErr, context.DeadlineExceeded) {
		sec := int(elapsed.Round(time.Second) / time.Second)
		if sec <= 0 {
			sec = 1
		}
		return fmt.Errorf("%s 查询超时（耗时 %ds，可能因代理较慢或进程冷启动拥堵，请稍后重试）", prefix, sec)
	}
	if errors.Is(ctxErr, context.Canceled) {
		return fmt.Errorf("%s 查询已取消", prefix)
	}
	detail := strings.TrimSpace(stderrStr)
	if detail == "" {
		detail = strings.TrimSpace(string(stdoutBytes))
	}
	if detail != "" {
		return fmt.Errorf("%s 查询失败: %s", prefix, compactCLIErrorDetail(detail))
	}
	if strings.Contains(strings.ToLower(runErr.Error()), "signal: killed") {
		return fmt.Errorf("%s 进程被系统终止 (signal: killed，可能因内存不足 OOM 或系统限制)", prefix)
	}
	return fmt.Errorf("%s 执行失败: %v", prefix, runErr)
}

type agyAuthPromptMonitor struct {
	mu           sync.Mutex
	cancel       context.CancelFunc
	hit          atomic.Bool
	pendingTimer *time.Timer
	stopped      bool
}

func (m *agyAuthPromptMonitor) observe(bufStr string) {
	if m.hit.Load() {
		return
	}
	lower := strings.ToLower(bufStr)
	if strings.Contains(lower, "waiting for authentication") {
		m.triggerCancel()
		return
	}
	if hasCompletedAuthURLPrompt(lower) {
		m.mu.Lock()
		if !m.stopped && !m.hit.Load() && m.pendingTimer == nil {
			m.pendingTimer = time.AfterFunc(150*time.Millisecond, func() {
				m.triggerCancel()
			})
		}
		m.mu.Unlock()
	}
}

func (m *agyAuthPromptMonitor) triggerCancel() {
	m.mu.Lock()
	if m.stopped || m.hit.Load() {
		m.mu.Unlock()
		return
	}
	m.hit.Store(true)
	if m.pendingTimer != nil {
		m.pendingTimer.Stop()
		m.pendingTimer = nil
	}
	cancel := m.cancel
	m.mu.Unlock()
	if cancel != nil {
		cancel()
	}
}

func (m *agyAuthPromptMonitor) stop() {
	m.mu.Lock()
	m.stopped = true
	if m.pendingTimer != nil {
		m.pendingTimer.Stop()
		m.pendingTimer = nil
	}
	m.mu.Unlock()
}

func hasCompletedAuthURLPrompt(lower string) bool {
	for _, marker := range []string{"accounts.google.com/v3/signin", "accounts.google.com/o/oauth2"} {
		if idx := strings.Index(lower, marker); idx >= 0 && strings.Contains(lower[idx:], "\n") {
			return true
		}
	}
	return false
}

type agyStreamWatcher struct {
	mu      sync.Mutex
	buf     bytes.Buffer
	monitor *agyAuthPromptMonitor
}

func (w *agyStreamWatcher) Write(p []byte) (int, error) {
	w.mu.Lock()
	n, err := w.buf.Write(p)
	snap := w.buf.String()
	w.mu.Unlock()
	if w.monitor != nil {
		w.monitor.observe(snap)
	}
	return n, err
}

func (w *agyStreamWatcher) Bytes() []byte {
	w.mu.Lock()
	defer w.mu.Unlock()
	return append([]byte(nil), w.buf.Bytes()...)
}

func (w *agyStreamWatcher) String() string {
	w.mu.Lock()
	defer w.mu.Unlock()
	return w.buf.String()
}

func runAntigravityQuotaCommand(ctx context.Context, timeout time.Duration, execBin string, args []string, env []string, watchAuthPrompt bool) ([]byte, string, bool, error, time.Duration, error) {
	cliCtx, cancel := context.WithTimeout(ctx, timeout)
	defer cancel()

	start := time.Now()
	cmd := exec.CommandContext(cliCtx, execBin, args...)
	cmd.Env = env
	cmd.WaitDelay = 2 * time.Second
	configureQuotaCmdProcessGroup(cmd)

	if watchAuthPrompt {
		monitor := &agyAuthPromptMonitor{cancel: cancel}
		stdoutWatcher := &agyStreamWatcher{monitor: monitor}
		stderrWatcher := &agyStreamWatcher{monitor: monitor}
		cmd.Stdout = stdoutWatcher
		cmd.Stderr = stderrWatcher
		runErr := cmd.Run()
		monitor.stop()
		return bytes.TrimSpace(stdoutWatcher.Bytes()), strings.TrimSpace(stderrWatcher.String()), monitor.hit.Load(), cliCtx.Err(), time.Since(start), runErr
	}

	var stdoutBuf, stderrBuf bytes.Buffer
	cmd.Stdout = &stdoutBuf
	cmd.Stderr = &stderrBuf
	runErr := cmd.Run()
	return bytes.TrimSpace(stdoutBuf.Bytes()), strings.TrimSpace(stderrBuf.String()), false, cliCtx.Err(), time.Since(start), runErr
}

func isAgyUsageSubcommandUnsupported(stderrStr, stdoutStr string) bool {
	combined := strings.ToLower(strings.TrimSpace(stderrStr + "\n" + stdoutStr))
	if combined == "" {
		return false
	}
	if strings.Contains(combined, `unexpected argument "usage"`) ||
		strings.Contains(combined, "unexpected argument 'usage'") ||
		strings.Contains(combined, "unexpected argument usage") {
		return true
	}
	if strings.Contains(combined, "usage") &&
		(strings.Contains(combined, "unknown subcommand") ||
			strings.Contains(combined, "unknown command") ||
			strings.Contains(combined, "prompts are read only from -p/--print")) {
		return true
	}
	return false
}

func isAgyAuthRequiredError(stderrStr, stdoutStr string) bool {
	combined := strings.ToLower(strings.TrimSpace(stderrStr + "\n" + stdoutStr))
	return strings.Contains(combined, "waiting for authentication") ||
		strings.Contains(combined, "you are not logged into antigravity")
}

func compactCLIErrorDetail(raw string) string {
	s := strings.TrimSpace(raw)
	if len(s) <= 400 {
		return s
	}
	// 取尾部关键错误行，避免将大段启动日志拼入前端提示
	lines := strings.Split(s, "\n")
	var kept []string
	total := 0
	for i := len(lines) - 1; i >= 0; i-- {
		line := strings.TrimSpace(lines[i])
		if line == "" {
			continue
		}
		if total+len(line) > 360 && len(kept) > 0 {
			break
		}
		kept = append(kept, line)
		total += len(line) + 1
	}
	for i, j := 0, len(kept)-1; i < j; i, j = i+1, j-1 {
		kept[i], kept[j] = kept[j], kept[i]
	}
	if len(kept) == 0 {
		return s[:400]
	}
	return strings.Join(kept, " | ")
}

type agyUsageBucketJSON struct {
	ID                  string   `json:"id"`
	Name                string   `json:"name"`
	Window              string   `json:"window"`
	RemainingFraction   *float64 `json:"remaining_fraction"`
	RemainingPercentage *float64 `json:"remaining_percentage"`
	Disabled            bool     `json:"disabled"`
	ResetTime           string   `json:"reset_time"`
}

type agyUsageGroupJSON struct {
	Name        string               `json:"name"`
	Description string               `json:"description"`
	Buckets     []agyUsageBucketJSON `json:"buckets"`
}

type agyUsageDataJSON struct {
	Email    string              `json:"email"`
	Tier     string              `json:"tier"`
	Plan     string              `json:"plan"`
	PlanName string              `json:"plan_name"`
	PlanTier string              `json:"plan_tier"`
	Groups   []agyUsageGroupJSON `json:"groups"`
}

func parseAntigravityCLIUsageJSON(raw []byte) (windows []QuotaWindow, planTier string, email string, err error) {
	trimmed := bytes.TrimSpace(raw)
	if len(trimmed) == 0 {
		return nil, "", "", errors.New("agy usage 返回空响应")
	}
	if idx := bytes.IndexByte(trimmed, '{'); idx > 0 {
		trimmed = trimmed[idx:]
	}

	var doc struct {
		Status   string              `json:"status"`
		Error    string              `json:"error"`
		Email    string              `json:"email"`
		Tier     string              `json:"tier"`
		Plan     string              `json:"plan"`
		PlanName string              `json:"plan_name"`
		PlanTier string              `json:"plan_tier"`
		Groups   []agyUsageGroupJSON `json:"groups"`
		Data     *agyUsageDataJSON   `json:"data"`
		Command  *struct {
			Name string            `json:"name"`
			Data *agyUsageDataJSON `json:"data"`
		} `json:"command"`
	}
	if err := json.NewDecoder(bytes.NewReader(trimmed)).Decode(&doc); err != nil {
		return nil, "", "", fmt.Errorf("解析 agy usage JSON 失败: %w", err)
	}
	if doc.Error != "" {
		return nil, "", "", errors.New(strings.TrimSpace(doc.Error))
	}
	if doc.Status != "" && !strings.EqualFold(strings.TrimSpace(doc.Status), "SUCCESS") {
		return nil, "", "", fmt.Errorf("agy usage 返回状态 %s", doc.Status)
	}

	var data *agyUsageDataJSON
	if doc.Command != nil && doc.Command.Data != nil {
		data = doc.Command.Data
	} else if doc.Data != nil {
		data = doc.Data
	}

	email = strings.TrimSpace(doc.Email)
	if email == "" && data != nil {
		email = strings.TrimSpace(data.Email)
	}
	for _, candidate := range []string{doc.PlanTier, doc.Tier, doc.PlanName, doc.Plan} {
		if v := strings.ToUpper(strings.TrimSpace(candidate)); v != "" {
			planTier = v
			break
		}
	}
	if planTier == "" && data != nil {
		for _, candidate := range []string{data.PlanTier, data.Tier, data.PlanName, data.Plan} {
			if v := strings.ToUpper(strings.TrimSpace(candidate)); v != "" {
				planTier = v
				break
			}
		}
	}

	var groups []agyUsageGroupJSON
	if data != nil && len(data.Groups) > 0 {
		groups = data.Groups
	} else if len(doc.Groups) > 0 {
		groups = doc.Groups
	}
	if len(groups) == 0 {
		if data == nil {
			return nil, planTier, email, errors.New("agy usage 缺少 command.data")
		}
		return nil, planTier, email, errors.New("agy usage 未返回可用配额分组")
	}

	seen := make(map[string]bool)
	for _, g := range groups {
		groupName := normalizeAgyGroupName(g.Name)
		for _, b := range g.Buckets {
			if b.RemainingFraction == nil && b.RemainingPercentage == nil && !b.Disabled {
				continue
			}
			remain := 0.0
			if b.RemainingFraction != nil {
				remain = clampPercent(*b.RemainingFraction * 100.0)
			} else if b.RemainingPercentage != nil {
				remain = clampPercent(*b.RemainingPercentage)
			}
			used := clampPercent(100.0 - remain)

			winKind := normalizeAgyWindowKind(b.Window, b.ID, b.Name)
			key := strings.TrimSpace(b.ID)
			if key == "" {
				key = strings.ToLower(strings.TrimSpace(groupName)) + "-" + winKind
			}
			if seen[key] {
				continue
			}
			seen[key] = true

			label := buildAgyWindowLabel(groupName, winKind, b.Name)
			status := ""
			if b.Disabled {
				status = "disabled"
			}
			windows = append(windows, QuotaWindow{
				Key:              key,
				Label:            label,
				Group:            groupName,
				Window:           winKind,
				RemainingPercent: remain,
				UsedPercent:      used,
				ResetAt:          normalizeRFC3339Time(b.ResetTime),
				Status:           status,
			})
		}
	}
	if len(windows) == 0 {
		return nil, planTier, email, errors.New("agy usage 未返回可用配额分组")
	}

	sort.SliceStable(windows, func(i, j int) bool {
		gi, gj := agyGroupSortRank(windows[i].Group), agyGroupSortRank(windows[j].Group)
		if gi != gj {
			return gi < gj
		}
		wi, wj := agyWindowSortRank(windows[i].Window), agyWindowSortRank(windows[j].Window)
		if wi != wj {
			return wi < wj
		}
		return windows[i].Key < windows[j].Key
	})
	return windows, planTier, email, nil
}

func normalizeAgyGroupName(raw string) string {
	s := strings.TrimSpace(raw)
	lower := strings.ToLower(s)
	switch {
	case strings.Contains(lower, "claude"):
		return "Claude"
	case strings.Contains(lower, "gemini"):
		return "Gemini"
	}
	s = strings.TrimSpace(strings.TrimSuffix(s, "Models"))
	s = strings.TrimSpace(strings.TrimSuffix(s, "models"))
	if s == "" {
		return "Antigravity"
	}
	return s
}

func normalizeAgyWindowKind(rawWin, id, name string) string {
	combined := strings.ToLower(strings.TrimSpace(rawWin + " " + id + " " + name))
	switch {
	case strings.Contains(combined, "5h") || strings.Contains(combined, "five hour") || strings.Contains(combined, "five_hour"):
		return "5h"
	case strings.Contains(combined, "weekly") || strings.Contains(combined, "7d") || strings.Contains(combined, "week"):
		return "weekly"
	}
	if w := strings.ToLower(strings.TrimSpace(rawWin)); w != "" {
		return w
	}
	return "5h"
}

func buildAgyWindowLabel(groupName, winKind, fallbackName string) string {
	winText := winKind
	if winKind == "weekly" {
		winText = "Weekly"
	} else if winKind == "5h" {
		winText = "5h"
	}
	if strings.TrimSpace(groupName) != "" && winText != "" {
		return groupName + " · " + winText
	}
	if strings.TrimSpace(fallbackName) != "" {
		return strings.TrimSpace(fallbackName)
	}
	return groupName
}

func agyGroupSortRank(g string) int {
	switch strings.ToLower(strings.TrimSpace(g)) {
	case "claude":
		return 0
	case "gemini":
		return 1
	default:
		return 2
	}
}

func agyWindowSortRank(w string) int {
	switch strings.ToLower(strings.TrimSpace(w)) {
	case "5h":
		return 0
	case "weekly", "7d":
		return 1
	default:
		return 2
	}
}

// ── Claude 配额快照（禁止伪造 claude-code UA 轮询 /api/oauth/usage；从 stream-json rate_limit_event 捕获真实 5h/7d 窗口） ──

func (q *QuotaService) fetchClaudeQuotaSnapshot(dirs []string, slotID string) AccountQuotaSnapshot {
	cred, ok := loadClaudeCred(dirs)
	var email, planTier string
	if ok {
		email = strings.TrimSpace(cred.Email)
		if !cred.IsOAuth && cred.APIKey != "" {
			planTier = "ANTHROPIC_API_KEY"
		} else if cred.SubscriptionType != "" {
			planTier = strings.ToUpper(strings.TrimSpace(cred.SubscriptionType))
		}
	}

	// API Key 按量通道没有周期订阅窗口
	if planTier == "ANTHROPIC_API_KEY" {
		return AccountQuotaSnapshot{
			SlotID:   slotID,
			Source:   "local",
			Email:    email,
			PlanTier: planTier,
		}
	}

	// 若内存/持久化已有通过 rate_limit_event 捕获的真实官方窗口，刷新身份元信息后保留真实窗口
	if sid := strings.TrimSpace(slotID); sid != "" {
		q.mu.RLock()
		prevEntry, exists := q.cache[sid]
		q.mu.RUnlock()
		if exists && prevEntry.snap.Source == "live" && len(prevEntry.snap.Windows) > 0 {
			snap := prevEntry.snap
			snap.Windows = append([]QuotaWindow(nil), prevEntry.snap.Windows...)
			if email != "" {
				snap.Email = email
			}
			if planTier != "" {
				snap.PlanTier = planTier
			}
			return snap
		}
	}

	return AccountQuotaSnapshot{
		SlotID:   slotID,
		Source:   "local",
		Email:    email,
		PlanTier: planTier,
	}
}

func parseClaudeRateLimitInfo(rawInfo json.RawMessage) ([]QuotaWindow, error) {
	trimmed := bytes.TrimSpace(rawInfo)
	if len(trimmed) == 0 {
		return nil, errors.New("claude rate_limit_info 为空")
	}
	type rawWindow struct {
		Utilization *float64 `json:"utilization"`
		ResetsAt    *int64   `json:"resetsAt"`
		Status      string   `json:"status"`
	}
	var payload struct {
		Status         string               `json:"status"`
		ResetsAt       *int64               `json:"resetsAt"`
		RateLimitType  string               `json:"rateLimitType"`
		Utilization    *float64             `json:"utilization"`
		UnifiedWindows map[string]rawWindow `json:"unifiedWindows"`
	}
	if err := json.Unmarshal(trimmed, &payload); err != nil {
		return nil, err
	}

	buildWin := func(winType string, util *float64, resetsAt *int64, status string) (QuotaWindow, bool) {
		if util == nil && !strings.EqualFold(strings.TrimSpace(status), "rejected") {
			return QuotaWindow{}, false
		}
		key, label, winKind, ok := mapClaudeRateLimitType(winType)
		if !ok {
			return QuotaWindow{}, false
		}
		used := 0.0
		if util != nil {
			used = clampPercent(*util * 100.0)
		}
		if strings.EqualFold(strings.TrimSpace(status), "rejected") && used < 100 {
			used = 100
		}
		var resetStr string
		if resetsAt != nil && *resetsAt > 0 {
			sec := *resetsAt
			if sec >= 1_000_000_000_000 {
				resetStr = time.UnixMilli(sec).UTC().Format(time.RFC3339)
			} else {
				resetStr = time.Unix(sec, 0).UTC().Format(time.RFC3339)
			}
		}
		return QuotaWindow{
			Key:              key,
			Label:            label,
			Group:            "Claude",
			Window:           winKind,
			RemainingPercent: clampPercent(100.0 - used),
			UsedPercent:      used,
			ResetAt:          resetStr,
			Status:           strings.TrimSpace(status),
		}, true
	}

	var windows []QuotaWindow
	seen := make(map[string]bool)
	for _, k := range []string{"five_hour", "seven_day", "seven_day_sonnet", "seven_day_opus", "seven_day_overage_included"} {
		if rw, ok := payload.UnifiedWindows[k]; ok {
			if w, valid := buildWin(k, rw.Utilization, rw.ResetsAt, rw.Status); valid && !seen[w.Key] {
				seen[w.Key] = true
				windows = append(windows, w)
			}
		}
	}
	for k, rw := range payload.UnifiedWindows {
		if w, valid := buildWin(k, rw.Utilization, rw.ResetsAt, rw.Status); valid && !seen[w.Key] {
			seen[w.Key] = true
			windows = append(windows, w)
		}
	}
	if len(windows) == 0 && strings.TrimSpace(payload.RateLimitType) != "" {
		if w, valid := buildWin(payload.RateLimitType, payload.Utilization, payload.ResetsAt, payload.Status); valid {
			windows = append(windows, w)
		}
	}
	if len(windows) == 0 {
		return nil, errors.New("claude rate_limit_info 未包含可用窗口利用率")
	}
	sortClaudeQuotaWindows(windows)
	return windows, nil
}

func mapClaudeRateLimitType(rawType string) (key, label, windowKind string, ok bool) {
	switch strings.ToLower(strings.TrimSpace(rawType)) {
	case "five_hour", "5h":
		return "claude-5h", "Claude · 5h", "5h", true
	case "seven_day", "7d":
		return "claude-7d", "Claude · 7d", "7d", true
	case "seven_day_sonnet":
		return "claude-7d-sonnet", "Claude · 7d (Sonnet)", "7d", true
	case "seven_day_opus":
		return "claude-7d-opus", "Claude · 7d (Opus)", "7d", true
	case "seven_day_overage_included", "7d_oi":
		return "claude-7d-overage", "Claude · 7d (Overage)", "7d", true
	default:
		return "", "", "", false
	}
}

func mergeActiveQuotaWindows(prev []QuotaWindow, incoming []QuotaWindow, now time.Time) []QuotaWindow {
	out := make([]QuotaWindow, 0, len(prev)+len(incoming))
	seen := make(map[string]bool, len(incoming))
	for _, w := range incoming {
		seen[w.Key] = true
		out = append(out, w)
	}
	for _, w := range prev {
		if seen[w.Key] {
			continue
		}
		if w.ResetAt != "" {
			if parsed, err := time.Parse(time.RFC3339, strings.TrimSpace(w.ResetAt)); err == nil && !now.Before(parsed) {
				continue
			}
		}
		seen[w.Key] = true
		out = append(out, w)
	}
	return out
}

func sortClaudeQuotaWindows(windows []QuotaWindow) {
	rank := func(k string) int {
		switch k {
		case "claude-5h":
			return 0
		case "claude-7d":
			return 1
		case "claude-7d-sonnet":
			return 2
		case "claude-7d-opus":
			return 3
		case "claude-7d-overage":
			return 4
		default:
			return 5
		}
	}
	sort.SliceStable(windows, func(i, j int) bool {
		ri, rj := rank(windows[i].Key), rank(windows[j].Key)
		if ri != rj {
			return ri < rj
		}
		return windows[i].Key < windows[j].Key
	})
}

// ── Codex 原生 app-server JSON-RPC 配额查询与重置卡消耗（零 chatgpt.com/backend-api/* 私域 HTTP 直连） ──

// ResetCodexQuota 通过官方 codex app-server 原生 JSON-RPC (account/rateLimitResetCredit/consume) 消耗 1 次重置卡，
// 随后调用 account/rateLimits/read 刷新最新配额快照。
func (q *QuotaService) ResetCodexQuota(ctx context.Context, slot config.SlotConfig) (CodexResetResult, error) {
	if !strings.EqualFold(strings.TrimSpace(slot.EngineType), config.EngineCodexAppServer) {
		return CodexResetResult{}, errors.New("仅 Codex 账号支持额度重置")
	}

	q.mu.RLock()
	basePath := q.defaultBasePath
	resolver := q.codexResolver
	q.mu.RUnlock()

	dirs := candidateHomeDirs(slot.HomeDir, slot.SlotID, basePath)
	if cred, _, ok := loadCodexCred(dirs); ok && cred.OpenAIAPIKey != "" && cred.AccessToken == "" && cred.RefreshToken == "" {
		return CodexResetResult{}, errors.New("OpenAI API Key 模式不支持订阅限流重置卡")
	}

	sess, err := openCodexRPCSession(ctx, resolver, basePath, slot)
	if err != nil {
		return CodexResetResult{}, err
	}
	defer func() {
		if sess != nil {
			_ = sess.Close()
		}
	}()

	redeemID, err := generateRedeemUUID()
	if err != nil {
		return CodexResetResult{}, err
	}

	res, err := callCodexResetConsumeRPC(ctx, sess, redeemID)
	_ = sess.Close()
	sess = nil
	if err != nil {
		return CodexResetResult{}, err
	}

	snapCtx, cancel := context.WithTimeout(ctx, defaultQuotaSlotTimeout)
	defer cancel()
	snap := q.QuerySlot(snapCtx, slot, true)
	if snap.Source != "error" {
		res.Quota = &snap
	}
	return res, nil
}

func fetchCodexQuotaSnapshotViaAppServer(ctx context.Context, basePath string, resolver CodexRPCResolver, dirs []string, slot config.SlotConfig) AccountQuotaSnapshot {
	cred, _, hasCred := loadCodexCred(dirs)
	if hasCred && cred.OpenAIAPIKey != "" && cred.AccessToken == "" && cred.RefreshToken == "" {
		return AccountQuotaSnapshot{
			SlotID:   slot.SlotID,
			Source:   "local",
			Email:    "openai-api-key",
			PlanTier: "OPENAI_API_KEY",
		}
	}
	// 无本地凭据且未绑定运行中引擎时返回 local，避免无意义拉起空进程
	if !hasCred && resolver == nil {
		return AccountQuotaSnapshot{SlotID: slot.SlotID, Source: "local"}
	}

	email := strings.TrimSpace(cred.Email)
	planTier := strings.ToUpper(strings.TrimSpace(cred.PlanType))
	subExpiresAt := normalizeRFC3339Time(cred.SubscriptionActiveUntil)

	sess, err := openCodexRPCSession(ctx, resolver, basePath, slot)
	if err != nil {
		return AccountQuotaSnapshot{
			SlotID:                slot.SlotID,
			Source:                "error",
			Email:                 email,
			PlanTier:              planTier,
			SubscriptionExpiresAt: subExpiresAt,
			Error:                 err.Error(),
		}
	}
	defer sess.Close()

	// best-effort 读取官方 account/read 补全邮箱、套餐与登录态类型
	var unauthenticatedAccount bool
	if accInfo, aerr := callCodexAccountReadRPC(ctx, sess); aerr == nil {
		if strings.EqualFold(accInfo.AccountType, "apiKey") {
			return AccountQuotaSnapshot{
				SlotID:   slot.SlotID,
				Source:   "local",
				Email:    "openai-api-key",
				PlanTier: "OPENAI_API_KEY",
			}
		}
		if accInfo.Email != "" {
			email = accInfo.Email
		}
		if accInfo.PlanTier != "" {
			planTier = accInfo.PlanTier
		}
		unauthenticatedAccount = !accInfo.HasAccount && accInfo.RequiresOpenAIAuth
	}

	rawLimits, err := sess.Call(ctx, "account/rateLimits/read", nil)
	if err != nil {
		errMsg := fmt.Sprintf("codex account/rateLimits/read 失败: %v", err)
		if unauthenticatedAccount && !IsQuotaAuthFailure(errMsg) {
			errMsg = fmt.Sprintf("codex account/rateLimits/read 失败: Codex 登录态已失效或未登录 (%v)", err)
		}
		return AccountQuotaSnapshot{
			SlotID:                slot.SlotID,
			Source:                "error",
			Email:                 email,
			PlanTier:              planTier,
			SubscriptionExpiresAt: subExpiresAt,
			Error:                 errMsg,
			AuthInvalid:           IsQuotaAuthFailure(errMsg),
		}
	}

	windows, rpcPlan, resetCredits, err := parseCodexRPCRateLimits(rawLimits)
	if err != nil {
		return AccountQuotaSnapshot{
			SlotID:                slot.SlotID,
			Source:                "error",
			Email:                 email,
			PlanTier:              planTier,
			SubscriptionExpiresAt: subExpiresAt,
			Error:                 err.Error(),
			AuthInvalid:           IsQuotaAuthFailure(err.Error()),
		}
	}
	if len(windows) == 0 && unauthenticatedAccount {
		errMsg := "codex account/rateLimits/read 失败: Codex 登录态已失效或未登录，请重新登录账号"
		return AccountQuotaSnapshot{
			SlotID:                slot.SlotID,
			Source:                "error",
			Email:                 email,
			PlanTier:              planTier,
			SubscriptionExpiresAt: subExpiresAt,
			Error:                 errMsg,
			AuthInvalid:           true,
		}
	}
	if rpcPlan != "" {
		planTier = rpcPlan
	}

	return AccountQuotaSnapshot{
		SlotID:                slot.SlotID,
		Source:                "live",
		Email:                 email,
		PlanTier:              planTier,
		SubscriptionExpiresAt: subExpiresAt,
		ResetCredits:          resetCredits,
		Windows:               windows,
	}
}

type parsedResetCreditDetails struct {
	AvailableCount       *int
	AvailableCreditCount int
	CreditListPresent    bool
	Credits              []CodexResetCreditItem
}

func parseCodexResetCreditDetails(body []byte) (parsedResetCreditDetails, error) {
	trimmed := bytes.TrimSpace(body)
	if len(trimmed) == 0 {
		return parsedResetCreditDetails{}, nil
	}
	type rawCreditItem struct {
		ExpiresAt      json.RawMessage `json:"expires_at,omitempty"`
		ExpiresAtCamel json.RawMessage `json:"expiresAt,omitempty"`
		ResetType      string          `json:"reset_type,omitempty"`
		ResetTypeCamel string          `json:"resetType,omitempty"`
		Status         string          `json:"status,omitempty"`
	}
	var rawCredits []*rawCreditItem
	var availableCount *int
	var listPresent bool
	if trimmed[0] == '[' {
		if err := json.Unmarshal(trimmed, &rawCredits); err != nil {
			return parsedResetCreditDetails{}, err
		}
		listPresent = true
	} else {
		var payload struct {
			AvailableCount        json.RawMessage `json:"available_count,omitempty"`
			AvailableCountCamel   json.RawMessage `json:"availableCount,omitempty"`
			Credits               json.RawMessage `json:"credits,omitempty"`
			RateLimitResetCredits json.RawMessage `json:"rate_limit_reset_credits,omitempty"`
			Items                 json.RawMessage `json:"items,omitempty"`
			Data                  json.RawMessage `json:"data,omitempty"`
		}
		if err := json.Unmarshal(trimmed, &payload); err != nil {
			return parsedResetCreditDetails{}, err
		}
		availableCount = parseIntFromJSONRaw(payload.AvailableCount, payload.AvailableCountCamel)
		for _, cand := range []json.RawMessage{payload.Credits, payload.RateLimitResetCredits, payload.Items, payload.Data} {
			cTrim := bytes.TrimSpace(cand)
			if len(cTrim) == 0 || bytes.Equal(cTrim, []byte("null")) {
				continue
			}
			if err := json.Unmarshal(cTrim, &rawCredits); err != nil {
				return parsedResetCreditDetails{AvailableCount: availableCount}, err
			}
			listPresent = true
			break
		}
	}

	credits := make([]CodexResetCreditItem, 0, len(rawCredits))
	available := 0
	for _, raw := range rawCredits {
		if raw == nil {
			continue
		}
		rt := strings.TrimSpace(raw.ResetType)
		if rt == "" {
			rt = strings.TrimSpace(raw.ResetTypeCamel)
		}
		if rt != "" && !strings.EqualFold(rt, "codex_rate_limits") && !strings.EqualFold(rt, "codexRateLimits") {
			continue
		}
		if st := strings.TrimSpace(raw.Status); st != "" && !strings.EqualFold(st, "available") {
			continue
		}
		available++
		exp := parseFlexibleRFC3339(raw.ExpiresAtCamel)
		if exp == "" {
			exp = parseFlexibleRFC3339(raw.ExpiresAt)
		}
		if exp == "" {
			continue
		}
		credits = append(credits, CodexResetCreditItem{ExpiresAt: exp})
	}
	return parsedResetCreditDetails{
		AvailableCount:       availableCount,
		AvailableCreditCount: available,
		CreditListPresent:    listPresent,
		Credits:              credits,
	}, nil
}

func parseIntFromJSONRaw(values ...json.RawMessage) *int {
	for _, value := range values {
		trimmed := bytes.TrimSpace(value)
		if len(trimmed) == 0 || bytes.Equal(trimmed, []byte("null")) {
			continue
		}
		var count int
		if trimmed[0] == '"' {
			var text string
			if err := json.Unmarshal(trimmed, &text); err != nil {
				continue
			}
			parsed, err := strconv.Atoi(strings.TrimSpace(text))
			if err != nil {
				continue
			}
			count = parsed
		} else if err := json.Unmarshal(trimmed, &count); err != nil {
			continue
		}
		if count >= 0 {
			return &count
		}
	}
	return nil
}

func normalizeRFC3339Time(raw string) string {
	s := strings.TrimSpace(raw)
	if s == "" {
		return ""
	}
	for _, layout := range []string{time.RFC3339Nano, time.RFC3339} {
		if t, err := time.Parse(layout, s); err == nil {
			return t.UTC().Format(time.RFC3339)
		}
	}
	return ""
}

func parseExpiryUnixNano(raw string) int64 {
	s := strings.TrimSpace(raw)
	if s == "" {
		return 1<<63 - 1
	}
	for _, layout := range []string{time.RFC3339Nano, time.RFC3339} {
		if t, err := time.Parse(layout, s); err == nil {
			return t.UnixNano()
		}
	}
	return 1<<63 - 1
}

func generateRedeemUUID() (string, error) {
	b := make([]byte, 16)
	if _, err := rand.Read(b); err != nil {
		return "", err
	}
	b[6] = (b[6] & 0x0f) | 0x40
	b[8] = (b[8] & 0x3f) | 0x80
	h := hex.EncodeToString(b)
	return fmt.Sprintf("%s-%s-%s-%s-%s", h[0:8], h[8:12], h[12:16], h[16:20], h[20:]), nil
}

func codexResetTimeRFC3339(resetAtUnix, resetAfterSec int64) string {
	if resetAtUnix > 0 {
		return time.Unix(resetAtUnix, 0).UTC().Format(time.RFC3339)
	}
	if resetAfterSec > 0 {
		return time.Now().UTC().Add(time.Duration(resetAfterSec) * time.Second).Format(time.RFC3339)
	}
	return ""
}

func clampPercent(v float64) float64 {
	if v < 0 {
		return 0
	}
	if v > 100 {
		return 100
	}
	return v
}
