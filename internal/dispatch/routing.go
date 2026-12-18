package dispatch

import (
	"fmt"
	"math"
	mathrand "math/rand/v2"
	"sort"
	"strings"
	"time"

	"github.com/codefarmer4GDP/tokendos-worker/internal/config"
	"github.com/codefarmer4GDP/tokendos-worker/internal/engine"
	edgepb "github.com/codefarmer4GDP/tokendos-worker/internal/proto"
)

// QuotaWindowSnapshot 表示调度池持有的单窗口配额快照（与 discovery 包解耦，避免循环依赖）
type QuotaWindowSnapshot struct {
	Key              string
	Label            string
	Group            string
	Window           string
	RemainingPercent float64
	UsedPercent      float64
	ResetAt          string
	Status           string
}

// SlotQuotaSnapshot 表示单账号的上游多窗口配额快照
type SlotQuotaSnapshot struct {
	SlotID      string
	Source      string
	Email       string
	PlanTier    string
	Windows     []QuotaWindowSnapshot
	FetchedAt   string
	Error       string
	AuthInvalid bool
}

type autoDrainEntry struct {
	Scope        string
	Reason       string
	Detail       string
	Until        time.Time
	UpdatedAt    time.Time
	FromSnapshot bool
}

const (
	scopeAll              = "all"
	scopeClaude           = "claude"
	scopeGemini           = "gemini"
	modelDrainScopePrefix = "model:"
)

func modelUnavailableScope(model string) string {
	trimmed := strings.ToLower(strings.TrimSpace(model))
	if trimmed == "" {
		return scopeAll
	}
	base := stripThinkingTierSuffix(trimmed)
	if base == "" {
		base = trimmed
	}
	return modelDrainScopePrefix + base
}

func modelQuotaScope(engineType, model string) string {
	if strings.EqualFold(strings.TrimSpace(engineType), config.EngineAntigravityCLI) {
		lower := strings.ToLower(strings.TrimSpace(model))
		switch {
		case strings.Contains(lower, "claude"):
			return scopeClaude
		case strings.Contains(lower, "gemini"):
			return scopeGemini
		}
	}
	return scopeAll
}

func quotaWindowScope(engineType string, w QuotaWindowSnapshot) string {
	if strings.EqualFold(strings.TrimSpace(engineType), config.EngineAntigravityCLI) {
		combined := strings.ToLower(strings.TrimSpace(w.Group + " " + w.Key + " " + w.Label))
		switch {
		case strings.Contains(combined, "claude"):
			return scopeClaude
		case strings.Contains(combined, "gemini"):
			return scopeGemini
		}
	}
	return scopeAll
}

func (p *Pool) getRoutingConfig() config.RoutingConfig {
	p.mu.RLock()
	r := p.cfg.Inference.Routing
	p.mu.RUnlock()
	r.ApplyDefaults()
	return r
}

// SetOnSlotRateLimited 注册账号触发 429/额度耗尽后的异步回调（通常用于立刻触发上游配额查询拿到精确 reset_at）
func (p *Pool) SetOnSlotRateLimited(fn func(slotID string)) {
	p.onRateLimitMu.Lock()
	defer p.onRateLimitMu.Unlock()
	p.onSlotRateLimited = fn
}

func (p *Pool) emitSlotRateLimited(slotID string) {
	if strings.TrimSpace(slotID) == "" {
		return
	}
	p.onRateLimitMu.RLock()
	fn := p.onSlotRateLimited
	p.onRateLimitMu.RUnlock()
	if fn != nil {
		go fn(slotID)
	}
}

// ApplyQuotaSnapshot 将上游多窗口配额快照写入账号状态，并按阈值自动执行/解除摘流
func (p *Pool) ApplyQuotaSnapshot(slotID string, snap SlotQuotaSnapshot) {
	sid := strings.TrimSpace(slotID)
	if sid == "" {
		return
	}
	p.mu.RLock()
	ms := p.slots[sid]
	p.mu.RUnlock()
	if ms == nil {
		return
	}

	routing := p.getRoutingConfig()
	now := time.Now().UTC()
	threshold := float64(routing.QuotaDrainThresholdPct)
	if threshold <= 0 || threshold > 100 {
		threshold = config.DefaultQuotaDrainThresholdPct
	}

	snapCopy := snap
	snapCopy.Windows = append([]QuotaWindowSnapshot(nil), snap.Windows...)
	isAuthErr := snapCopy.AuthInvalid || (snapCopy.Source == "error" && engine.IsAuthFailureError(snapCopy.Error))

	ms.mu.Lock()
	if !isAuthErr && (snapCopy.Source == "local" || snapCopy.Source == "" || snapCopy.Source == "error") && len(snapCopy.Windows) == 0 &&
		ms.QuotaSnap != nil && len(ms.QuotaSnap.Windows) > 0 {
		// 保留已通过被动推送/持久化恢复/近期查询获取的真实多窗口快照，不被空 local 或瞬时 error 快照冲掉
		if snapCopy.Email != "" {
			ms.QuotaSnap.Email = snapCopy.Email
		}
		if snapCopy.PlanTier != "" {
			ms.QuotaSnap.PlanTier = snapCopy.PlanTier
		}
		ms.mu.Unlock()
		return
	}
	if isAuthErr && ms.QuotaSnap != nil {
		if snapCopy.Email == "" {
			snapCopy.Email = ms.QuotaSnap.Email
		}
		if snapCopy.PlanTier == "" {
			snapCopy.PlanTier = ms.QuotaSnap.PlanTier
		}
	}
	ms.QuotaSnap = &snapCopy
	if ms.AutoDrains == nil {
		ms.AutoDrains = make(map[string]autoDrainEntry)
	}

	if isAuthErr {
		// 账号登录态已失效/被吊销/未登录：无论是否开启“额度打满自动摘流”，都必须立即整号摘流
		for sc, entry := range ms.AutoDrains {
			if entry.Reason == "quota_exhausted" || entry.Reason == "rate_limited" || entry.Reason == "overloaded" {
				delete(ms.AutoDrains, sc)
			}
		}
		detail := strings.TrimSpace(snapCopy.Error)
		if detail == "" {
			detail = "账号登录状态已失效，请重新登录"
		}
		ms.AutoDrains[scopeAll] = autoDrainEntry{
			Scope:     scopeAll,
			Reason:    "auth_error",
			Detail:    detail,
			Until:     time.Time{}, // 零值表示持久摘流，直至重新登录/手动恢复/后续余量刷新恢复 live
			UpdatedAt: now,
		}
		ms.mu.Unlock()
		p.clearAllAffinityForSlot(sid)
		p.broadcastSlotEvent()
		return
	}

	if snapCopy.Source == "live" || snapCopy.Source == "fallback" {
		clearedAuth := false
		for sc, entry := range ms.AutoDrains {
			if entry.Reason == "auth_error" {
				delete(ms.AutoDrains, sc)
				clearedAuth = true
			}
		}
		if clearedAuth {
			ms.ConsecutiveFailures = 0
		}
	}

	// 清除非实时来源时不动既有 429；如关闭自动摘流开关则清理 quota_exhausted 记录
	if !routing.EffectiveAutoDrainOnQuotaExhausted() {
		for sc, entry := range ms.AutoDrains {
			if entry.Reason == "quota_exhausted" {
				delete(ms.AutoDrains, sc)
			}
		}
		ms.mu.Unlock()
		p.broadcastSlotEvent()
		return
	}

	if (snapCopy.Source == "live" || snapCopy.Source == "fallback") && len(snapCopy.Windows) > 0 {
		type scopeState struct {
			exhausted bool
			maxReset  time.Time
			detail    string
		}
		scopes := make(map[string]*scopeState)
		engineType := ms.Config.EngineType

		for _, w := range snapCopy.Windows {
			sc := quotaWindowScope(engineType, w)
			st := scopes[sc]
			if st == nil {
				st = &scopeState{}
				scopes[sc] = st
			}
			var resetAt time.Time
			if w.ResetAt != "" {
				if parsed, err := time.Parse(time.RFC3339, strings.TrimSpace(w.ResetAt)); err == nil {
					resetAt = parsed.UTC()
					// 如果窗口的 reset_at 已经过去，跳过旧窗口的超限判定
					if !now.Before(resetAt) {
						continue
					}
				}
			}
			usedPct := w.UsedPercent
			if usedPct <= 0 && w.RemainingPercent < 100 {
				usedPct = 100 - w.RemainingPercent
			}
			if strings.EqualFold(strings.TrimSpace(w.Status), "disabled") || usedPct >= threshold || w.RemainingPercent <= 0 {
				st.exhausted = true
				if st.detail == "" {
					lbl := strings.TrimSpace(w.Label)
					if lbl == "" {
						lbl = strings.TrimSpace(w.Window)
					}
					st.detail = fmt.Sprintf("%s 余量不足 (%.0f%%)", lbl, math.Max(0, w.RemainingPercent))
				}
				if resetAt.After(st.maxReset) {
					st.maxReset = resetAt
				}
			}
		}

		for sc, st := range scopes {
			if st.exhausted {
				until := st.maxReset
				if until.IsZero() || !now.Before(until) {
					until = now.Add(10 * time.Minute)
				}
				if existing, ok := ms.AutoDrains[sc]; ok && existing.Reason == "quota_exhausted" && !existing.FromSnapshot && now.Before(existing.Until) && existing.Until.After(until) {
					continue
				}
				ms.AutoDrains[sc] = autoDrainEntry{
					Scope:        sc,
					Reason:       "quota_exhausted",
					Detail:       st.detail,
					Until:        until,
					UpdatedAt:    now,
					FromSnapshot: true,
				}
			} else if existing, ok := ms.AutoDrains[sc]; ok && existing.Reason == "quota_exhausted" && existing.FromSnapshot {
				delete(ms.AutoDrains, sc)
			}
		}
		// 如果 Antigravity 存在全局旧 quota_exhausted 且细分窗口均未耗尽，顺带清理
		if existing, ok := ms.AutoDrains[scopeAll]; ok && existing.Reason == "quota_exhausted" && existing.FromSnapshot {
			if _, hasAll := scopes[scopeAll]; !hasAll {
				delete(ms.AutoDrains, scopeAll)
			}
		}
	}
	ms.mu.Unlock()
	p.broadcastSlotEvent()
}

// MarkSlotAutoDrain 在运行时发生 429 / 额度打满 / 过载 / 鉴权失败时将指定账号（或模型组）自动摘流进入冷却期
func (p *Pool) MarkSlotAutoDrain(slotID, scope, reason, detail string, until time.Time) {
	sid := strings.TrimSpace(slotID)
	if sid == "" {
		return
	}
	p.mu.RLock()
	ms := p.slots[sid]
	p.mu.RUnlock()
	if ms == nil {
		return
	}

	routing := p.getRoutingConfig()
	scope = strings.ToLower(strings.TrimSpace(scope))
	if scope == "" {
		scope = scopeAll
	}
	reason = strings.ToLower(strings.TrimSpace(reason))
	if reason == "" {
		reason = "rate_limited"
	}

	now := time.Now().UTC()
	ms.mu.Lock()
	if ms.AutoDrains == nil {
		ms.AutoDrains = make(map[string]autoDrainEntry)
	}
	ms.ConsecutiveFailures++
	effectiveUntil := until.UTC()
	if reason == "auth_error" && effectiveUntil.IsZero() {
		// 鉴权/封禁类错误传入零值时保持持久摘流，直至人工恢复或重新登录成功
		effectiveUntil = time.Time{}
	} else if effectiveUntil.IsZero() || !now.Before(effectiveUntil) {
		baseSec := routing.RateLimitCooldownSec
		if baseSec <= 0 {
			baseSec = config.DefaultRateLimitCooldownSec
		}
		shift := ms.ConsecutiveFailures - 1
		if shift < 0 {
			shift = 0
		} else if shift > 2 {
			shift = 2
		}
		cooldown := time.Duration(baseSec*(1<<shift)) * time.Second
		if reason == "overloaded" && cooldown > 45*time.Second {
			cooldown = 30 * time.Second
		}
		effectiveUntil = now.Add(cooldown)
	}
	ms.AutoDrains[scope] = autoDrainEntry{
		Scope:     scope,
		Reason:    reason,
		Detail:    strings.TrimSpace(detail),
		Until:     effectiveUntil,
		UpdatedAt: now,
	}
	ms.mu.Unlock()

	p.broadcastSlotEvent()
	if reason == "rate_limited" || reason == "quota_exhausted" {
		p.emitSlotRateLimited(sid)
	}
}

// ClearSlotAutoDrain 手动清除账号的所有自动摘流与连续失败计数
func (p *Pool) ClearSlotAutoDrain(slotID string) {
	sid := strings.TrimSpace(slotID)
	if sid == "" {
		return
	}
	p.mu.RLock()
	ms := p.slots[sid]
	p.mu.RUnlock()
	if ms == nil {
		return
	}
	ms.mu.Lock()
	ms.AutoDrains = nil
	ms.ConsecutiveFailures = 0
	ms.Config.DisabledReason = ""
	ms.mu.Unlock()
	p.broadcastSlotEvent()
}

func pruneExpiredAutoDrainsLocked(ms *ManagedSlot, now time.Time) {
	if len(ms.AutoDrains) == 0 {
		return
	}
	for k, entry := range ms.AutoDrains {
		if !entry.Until.IsZero() && !now.Before(entry.Until) {
			delete(ms.AutoDrains, k)
		}
	}
}

func isSlotAutoDrainedForModelLocked(ms *ManagedSlot, model string, now time.Time) bool {
	if ms == nil {
		return false
	}
	scope := modelQuotaScope(ms.Config.EngineType, model)
	if isSlotAutoDrainedLocked(ms, scope, now) {
		return true
	}
	if modelScope := modelUnavailableScope(model); modelScope != scopeAll {
		return isSlotAutoDrainedLocked(ms, modelScope, now)
	}
	return false
}

func isSlotAutoDrainedLocked(ms *ManagedSlot, scope string, now time.Time) bool {
	pruneExpiredAutoDrainsLocked(ms, now)
	if len(ms.AutoDrains) == 0 {
		return false
	}
	if _, ok := ms.AutoDrains[scopeAll]; ok {
		return true
	}
	sc := strings.ToLower(strings.TrimSpace(scope))
	if sc != "" && sc != scopeAll {
		if _, ok := ms.AutoDrains[sc]; ok {
			return true
		}
	}
	return false
}

func slotScopeRemainingPercentLocked(ms *ManagedSlot, scope string, now time.Time) float64 {
	if ms.QuotaSnap != nil && len(ms.QuotaSnap.Windows) > 0 {
		engineType := ms.Config.EngineType
		sc := strings.ToLower(strings.TrimSpace(scope))
		var matchedMin *float64
		var allMin *float64
		for _, w := range ms.QuotaSnap.Windows {
			rem := math.Max(0, math.Min(100, w.RemainingPercent))
			if w.ResetAt != "" {
				if parsed, err := time.Parse(time.RFC3339, strings.TrimSpace(w.ResetAt)); err == nil && !now.Before(parsed) {
					// 该配额窗口已到重置时间，可视为满额余量
					rem = 100
				}
			}
			if allMin == nil || rem < *allMin {
				v := rem
				allMin = &v
			}
			wScope := quotaWindowScope(engineType, w)
			if sc == scopeAll || wScope == sc || wScope == scopeAll {
				if matchedMin == nil || rem < *matchedMin {
					v := rem
					matchedMin = &v
				}
			}
		}
		if matchedMin != nil {
			return *matchedMin
		}
		if allMin != nil {
			return *allMin
		}
	}
	rem := 100 - ms.Usage5hPct
	if rem < 0 {
		return 0
	}
	if rem > 100 {
		return 100
	}
	return rem
}

func collectActiveAutoDrainsLocked(ms *ManagedSlot, engineType string, now time.Time) (autoDrained, partialDrained bool, drainReason, drainUntil string, items []engine.SlotAutoDrainState) {
	pruneExpiredAutoDrainsLocked(ms, now)
	if len(ms.AutoDrains) == 0 {
		return false, false, "", "", nil
	}
	keys := make([]string, 0, len(ms.AutoDrains))
	for k := range ms.AutoDrains {
		keys = append(keys, k)
	}
	sort.Strings(keys)

	var hasAll, hasClaude, hasGemini, hasOtherFull bool
	var maxUntil time.Time
	for _, k := range keys {
		e := ms.AutoDrains[k]
		untilStr := ""
		if !e.Until.IsZero() {
			untilStr = e.Until.UTC().Format(time.RFC3339)
			if e.Until.After(maxUntil) {
				maxUntil = e.Until
			}
		}
		items = append(items, engine.SlotAutoDrainState{
			Scope:  e.Scope,
			Reason: e.Reason,
			Detail: e.Detail,
			Until:  untilStr,
		})
		switch e.Scope {
		case scopeAll:
			hasAll = true
		case scopeClaude:
			hasClaude = true
		case scopeGemini:
			hasGemini = true
		default:
			if !strings.HasPrefix(e.Scope, modelDrainScopePrefix) && !strings.EqualFold(engineType, config.EngineAntigravityCLI) {
				hasOtherFull = true
			}
		}
		if drainReason == "" {
			if e.Detail != "" {
				drainReason = e.Detail
			} else {
				drainReason = e.Reason
			}
		}
	}

	if hasAll || hasOtherFull || (strings.EqualFold(engineType, config.EngineAntigravityCLI) && hasClaude && hasGemini) {
		autoDrained = true
	} else if len(items) > 0 {
		partialDrained = true
	}
	if !maxUntil.IsZero() {
		drainUntil = maxUntil.UTC().Format(time.RFC3339)
	}
	return autoDrained, partialDrained, drainReason, drainUntil, items
}

func (p *Pool) clearAffinityForSlot(convKey, slotID string) {
	k := strings.TrimSpace(convKey)
	sid := strings.TrimSpace(slotID)
	if k == "" || sid == "" {
		return
	}
	p.affinityMu.Lock()
	if entry, ok := p.affinity[k]; ok && entry.slotID == sid {
		delete(p.affinity, k)
	}
	p.affinityMu.Unlock()
}

func (p *Pool) clearAllAffinityForSlot(slotID string) {
	sid := strings.TrimSpace(slotID)
	if sid == "" {
		return
	}
	p.affinityMu.Lock()
	for k, entry := range p.affinity {
		if entry.slotID == sid {
			delete(p.affinity, k)
		}
	}
	p.affinityMu.Unlock()
}

type slotCandidateScore struct {
	ms         *ManagedSlot
	sc         config.SlotConfig
	eng        engine.Engine
	priority   int
	orderIdx   int
	inflight   int32
	loadRate   float64
	remPct     float64
	lastUsedAt time.Time
}

// sortCandidatesByStrategy 借鉴 sub2api 调度算法：
// - balanced: Priority 升序 -> LoadRate 升序 -> LastUsedAt 升序（最久未用优先，同秒内随机打散避免并发热点）-> RemainingPct 降序
// - quota_first: Priority 升序 -> LoadRate 升序 -> RemainingPct 降序（高余量优先）-> LastUsedAt 升序（同秒随机打散）
// - round_robin: Priority 升序 -> LoadRate 升序 -> 按 rrCursor 轮询起点的循环顺序选择
// - sequential: Priority 升序 -> 账号列表顺序（优先打满当前账号并发槽位，满载或摘流后再切下一个）
func (p *Pool) sortCandidatesByStrategy(list []slotCandidateScore, strategy string) {
	if len(list) <= 1 {
		return
	}
	st := strings.ToLower(strings.TrimSpace(strategy))
	switch st {
	case config.RoutingStrategySequential:
		sort.SliceStable(list, func(i, j int) bool {
			if list[i].priority != list[j].priority {
				return list[i].priority < list[j].priority
			}
			return list[i].orderIdx < list[j].orderIdx
		})
		return

	case config.RoutingStrategyRoundRobin:
		sort.SliceStable(list, func(i, j int) bool {
			if list[i].priority != list[j].priority {
				return list[i].priority < list[j].priority
			}
			if math.Abs(list[i].loadRate-list[j].loadRate) > 1e-6 {
				return list[i].loadRate < list[j].loadRate
			}
			return list[i].sc.SlotID < list[j].sc.SlotID
		})
		// 在同等最高优先级 & 最低负载率的子切片内部做循环轮询偏移
		bestPrio := list[0].priority
		bestLoad := list[0].loadRate
		end := 1
		for end < len(list) && list[end].priority == bestPrio && math.Abs(list[end].loadRate-bestLoad) <= 1e-6 {
			end++
		}
		if end > 1 {
			offset := int(p.rrCursor.Add(1)-1) % end
			if offset > 0 {
				rotated := make([]slotCandidateScore, end)
				copy(rotated, list[offset:end])
				copy(rotated[end-offset:], list[:offset])
				copy(list[:end], rotated)
			}
		}
		return

	case config.RoutingStrategyQuotaFirst:
		sort.SliceStable(list, func(i, j int) bool {
			if list[i].priority != list[j].priority {
				return list[i].priority < list[j].priority
			}
			if math.Abs(list[i].loadRate-list[j].loadRate) > 1e-6 {
				return list[i].loadRate < list[j].loadRate
			}
			if math.Abs(list[i].remPct-list[j].remPct) > 3.0 {
				return list[i].remPct > list[j].remPct
			}
			return compareLastUsedAsc(list[i].lastUsedAt, list[j].lastUsedAt)
		})
		shuffleSameQuotaGroups(list)
		return

	default: // balanced
		sort.SliceStable(list, func(i, j int) bool {
			if list[i].priority != list[j].priority {
				return list[i].priority < list[j].priority
			}
			if math.Abs(list[i].loadRate-list[j].loadRate) > 1e-6 {
				return list[i].loadRate < list[j].loadRate
			}
			if !sameSecTime(list[i].lastUsedAt, list[j].lastUsedAt) {
				return compareLastUsedAsc(list[i].lastUsedAt, list[j].lastUsedAt)
			}
			return list[i].remPct > list[j].remPct
		})
		shuffleSameBalancedGroups(list)
	}
}

func compareLastUsedAsc(a, b time.Time) bool {
	if a.IsZero() && b.IsZero() {
		return false
	}
	if a.IsZero() {
		return true
	}
	if b.IsZero() {
		return false
	}
	return a.Before(b)
}

func sameSecTime(a, b time.Time) bool {
	if a.IsZero() && b.IsZero() {
		return true
	}
	if a.IsZero() || b.IsZero() {
		return false
	}
	return a.Unix() == b.Unix()
}

func shuffleSameBalancedGroups(list []slotCandidateScore) {
	i := 0
	for i < len(list) {
		j := i + 1
		for j < len(list) &&
			list[i].priority == list[j].priority &&
			math.Abs(list[i].loadRate-list[j].loadRate) <= 1e-6 &&
			sameSecTime(list[i].lastUsedAt, list[j].lastUsedAt) &&
			math.Abs(list[i].remPct-list[j].remPct) <= 3.0 {
			j++
		}
		if j-i > 1 {
			mathrand.Shuffle(j-i, func(a, b int) {
				list[i+a], list[i+b] = list[i+b], list[i+a]
			})
		}
		i = j
	}
}

func shuffleSameQuotaGroups(list []slotCandidateScore) {
	i := 0
	for i < len(list) {
		j := i + 1
		for j < len(list) &&
			list[i].priority == list[j].priority &&
			math.Abs(list[i].loadRate-list[j].loadRate) <= 1e-6 &&
			math.Abs(list[i].remPct-list[j].remPct) <= 3.0 &&
			sameSecTime(list[i].lastUsedAt, list[j].lastUsedAt) {
			j++
		}
		if j-i > 1 {
			mathrand.Shuffle(j-i, func(a, b int) {
				list[i+a], list[i+b] = list[i+b], list[i+a]
			})
		}
		i = j
	}
}

func isOutputCanonicalEvent(ev *edgepb.CanonicalEvent) bool {
	if ev == nil {
		return false
	}
	switch ev.EventType {
	case edgepb.EventTextDelta, edgepb.EventThinkingDelta,
		edgepb.EventToolCallStart, edgepb.EventToolCallArgsDelta,
		edgepb.EventToolCallEnd, edgepb.EventFinish:
		return true
	default:
		return false
	}
}

func isPermanentAccountBan(evErr *edgepb.ErrorDetail, goErr error) bool {
	if evErr != nil {
		if engine.IsAccountSuspendedError(evErr.Message) {
			return true
		}
		if evErr.HTTPStatus == 403 && (evErr.AuthExpired || strings.EqualFold(strings.TrimSpace(evErr.Code), "authentication_error")) {
			return true
		}
	}
	if goErr != nil && engine.IsAccountSuspendedError(goErr.Error()) {
		return true
	}
	return false
}

func classifyFailoverOutcome(evErr *edgepb.ErrorDetail, goErr error) (shouldSwitch bool, reason, detail string, until time.Time) {
	now := time.Now().UTC()
	if evErr != nil {
		if evErr.RetryAfterSeconds > 0 {
			until = now.Add(time.Duration(evErr.RetryAfterSeconds) * time.Second)
		}
		_, rateLim, retrySec, quotaExh, authFail := engine.ClassifyCLIError(evErr.Message)
		if until.IsZero() && retrySec > 0 {
			until = now.Add(time.Duration(retrySec) * time.Second)
		}
		switch {
		case quotaExh:
			return true, "quota_exhausted", evErr.Message, until
		case evErr.RateLimited || evErr.HTTPStatus == 429 || rateLim:
			if evErr.HTTPStatus == 503 || evErr.HTTPStatus == 529 {
				return true, "overloaded", evErr.Message, until
			}
			return true, "rate_limited", evErr.Message, until
		case evErr.HTTPStatus == 529 || evErr.HTTPStatus == 503:
			return true, "overloaded", evErr.Message, until
		case evErr.AuthExpired || evErr.HTTPStatus == 401 || authFail || isPermanentAccountBan(evErr, nil):
			return true, "auth_error", evErr.Message, time.Time{}
		case engine.IsModelUnavailableError(evErr.Message):
			return true, "model_unavailable", evErr.Message, now.Add(30 * time.Minute)
		}
		return false, "", "", time.Time{}
	}
	if goErr != nil {
		httpSt, rateLim, retrySec, quotaExh, authFail := engine.ClassifyCLIError(goErr.Error())
		if retrySec > 0 {
			until = now.Add(time.Duration(retrySec) * time.Second)
		}
		switch {
		case quotaExh:
			return true, "quota_exhausted", goErr.Error(), until
		case rateLim || httpSt == 429:
			return true, "rate_limited", goErr.Error(), until
		case httpSt == 503:
			return true, "overloaded", goErr.Error(), until
		case authFail || httpSt == 401 || isPermanentAccountBan(nil, goErr):
			return true, "auth_error", goErr.Error(), time.Time{}
		case engine.IsModelUnavailableError(goErr.Error()):
			return true, "model_unavailable", goErr.Error(), now.Add(30 * time.Minute)
		}
	}
	return false, "", "", time.Time{}
}

func summarizeUnavailableReasons(slots []*ManagedSlot, model string) string {
	if len(slots) == 0 {
		return ""
	}
	now := time.Now().UTC()
	var parts []string
	for _, ms := range slots {
		if ms == nil {
			continue
		}
		ms.mu.Lock()
		sc := ms.Config
		label := strings.TrimSpace(sc.Name)
		if label == "" {
			label = sc.SlotID
		}
		scope := modelQuotaScope(sc.EngineType, model)
		modelScope := modelUnavailableScope(model)
		autoDrained := isSlotAutoDrainedForModelLocked(ms, model, now)
		var drainDesc string
		if autoDrained {
			if e, ok := ms.AutoDrains[modelScope]; ok {
				drainDesc = e.Reason
			} else if e, ok := ms.AutoDrains[scope]; ok {
				drainDesc = e.Reason
			} else if e, ok := ms.AutoDrains[scopeAll]; ok {
				drainDesc = e.Reason
			} else {
				for _, e := range ms.AutoDrains {
					drainDesc = e.Reason
					break
				}
			}
		}
		manualDrain := ms.ManualDrain
		cooling := ms.Cooling
		ms.mu.Unlock()

		reason := ""
		switch {
		case manualDrain:
			reason = "manual drain"
		case autoDrained:
			if drainDesc != "" {
				reason = fmt.Sprintf("auto-drained (%s)", drainDesc)
			} else {
				reason = "auto-drained"
			}
		case !sc.IsWithinActiveWindow(now):
			reason = "outside active window"
		case cooling:
			reason = "cooling"
		}
		if reason != "" {
			parts = append(parts, fmt.Sprintf("%s: %s", label, reason))
		}
		if len(parts) >= 3 {
			break
		}
	}
	if len(parts) == 0 {
		return ""
	}
	return strings.Join(parts, "; ")
}
