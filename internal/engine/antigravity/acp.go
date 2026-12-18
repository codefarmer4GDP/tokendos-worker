package antigravity

import (
	"bufio"
	"bytes"
	"context"
	"encoding/base64"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"log"
	"net"
	"net/http"
	"net/url"
	"os"
	"os/exec"
	"path/filepath"
	"sort"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"syscall"
	"time"

	"github.com/codefarmer4GDP/tokendos-worker/internal/auth"
	"github.com/codefarmer4GDP/tokendos-worker/internal/config"
	"github.com/codefarmer4GDP/tokendos-worker/internal/engine"
	edgepb "github.com/codefarmer4GDP/tokendos-worker/internal/proto"
	tdruntime "github.com/codefarmer4GDP/tokendos-worker/internal/runtime"
)

const (
	agyProcModeNone       = ""
	agyProcModeStreamJSON = "stream-json"
	agyProcModeACP        = "acp"

	acpImageFetchTimeout        = 20 * time.Second
	acpHandshakeTimeout         = 25 * time.Second
	acpRPCCleanupGrace          = 300 * time.Millisecond
	defaultACPFirstFrameTimeout = 60 * time.Second
	defaultACPLogPollInterval   = 200 * time.Millisecond
	acpExecutorErrPrefix1 = "\n⚠ agent executor error:"
	acpExecutorErrPrefix2 = "⚠ agent executor error:"
	acpExecutorErrPrefix3 = "\r\n⚠ agent executor error:"
	acpExecutorErrPrefix4 = "agent executor error:"
	acpBannerErrPrefix1   = "\n⚠ this service has been disabled"
	acpBannerErrPrefix2   = "⚠ this service has been disabled"
	acpBannerErrPrefix3   = "\r\n⚠ this service has been disabled"
	acpBannerErrPrefix4   = "this service has been disabled in this account"
	acpBannerErrPrefix4N  = "\nthis service has been disabled in this account"
	acpBannerErrPrefix4RN = "\r\nthis service has been disabled in this account"
	acpBannerErrPrefix5   = "\n⚠ your antigravity access has been suspended"
	acpBannerErrPrefix6   = "⚠ your antigravity access has been suspended"
	acpBannerErrPrefix7   = "\r\n⚠ your antigravity access has been suspended"
	acpBannerErrPrefix8   = "\n⚠ individual quota reached"
	acpBannerErrPrefix9   = "⚠ individual quota reached"
	acpBannerErrPrefix10  = "\r\n⚠ individual quota reached"
	acpBannerErrPrefix11  = "individual quota reached"
	acpBannerErrPrefix12  = "\n⚠ weekly quota reached"
	acpBannerErrPrefix13  = "⚠ weekly quota reached"
	acpBannerErrPrefix14  = "\r\n⚠ weekly quota reached"
	acpBannerErrPrefix15  = "\n⚠ quota reached"
	acpBannerErrPrefix16  = "⚠ quota reached"
	acpBannerErrPrefix17  = "\r\n⚠ quota reached"
	acpBannerErrPrefix18  = "\n⚠ you've reached your"
	acpBannerErrPrefix19  = "⚠ you've reached your"
	acpBannerErrPrefix20  = "\r\n⚠ you've reached your"
)

type acpContentBlock struct {
	Type     string `json:"type"`
	Text     string `json:"text,omitempty"`
	MimeType string `json:"mimeType,omitempty"`
	Data     string `json:"data,omitempty"`
}

type acpRPCError struct {
	Code    int    `json:"code"`
	Message string `json:"message"`
}

type acpRPCResponse struct {
	ID     int64           `json:"id"`
	Result json.RawMessage `json:"result,omitempty"`
	Error  *acpRPCError    `json:"error,omitempty"`
}

type acpConfigOptionValue struct {
	Value string `json:"value"`
	Name  string `json:"name"`
}

type acpConfigOption struct {
	ID           string                 `json:"id"`
	Category     string                 `json:"category"`
	CurrentValue string                 `json:"currentValue"`
	Options      []acpConfigOptionValue `json:"options"`
}

type acpModelInfo struct {
	ModelID string `json:"modelId"`
	Name    string `json:"name"`
}

type acpNewSessionResult struct {
	SessionID string `json:"sessionId"`
	Models    *struct {
		AvailableModels []acpModelInfo `json:"availableModels"`
		CurrentModelID  string         `json:"currentModelId"`
	} `json:"models"`
	ConfigOptions []acpConfigOption `json:"configOptions"`
}

type acpPromptUsage struct {
	InputTokens       int32 `json:"inputTokens"`
	OutputTokens      int32 `json:"outputTokens"`
	CachedReadTokens  int32 `json:"cachedReadTokens"`
	CachedWriteTokens int32 `json:"cachedWriteTokens"`
	ThoughtTokens     int32 `json:"thoughtTokens"`
	TotalTokens       int32 `json:"totalTokens"`
}

type acpPromptResult struct {
	StopReason string          `json:"stopReason"`
	Usage      *acpPromptUsage `json:"usage"`
}

type acpErrDetectState int

const (
	acpErrDetectPending acpErrDetectState = iota
	acpErrDetectPassthrough
	acpErrDetectCapturing
)

// acpExecutorErrorDetector 在流式首块缓冲检测 "\n⚠ agent executor error:" 前缀：
// 正常文本首字符即刻放行零延迟，错误前缀完整拦截并转为 EventError 以触发无感切号。
type acpExecutorErrorDetector struct {
	state  acpErrDetectState
	buf    strings.Builder
	errBuf strings.Builder
}

var acpExecutorErrPrefixes = []string{
	acpExecutorErrPrefix1,
	acpExecutorErrPrefix2,
	acpExecutorErrPrefix3,
	acpExecutorErrPrefix4,
	acpBannerErrPrefix1,
	acpBannerErrPrefix2,
	acpBannerErrPrefix3,
	acpBannerErrPrefix4,
	acpBannerErrPrefix4N,
	acpBannerErrPrefix4RN,
	acpBannerErrPrefix5,
	acpBannerErrPrefix6,
	acpBannerErrPrefix7,
	acpBannerErrPrefix8,
	acpBannerErrPrefix9,
	acpBannerErrPrefix10,
	acpBannerErrPrefix11,
	acpBannerErrPrefix12,
	acpBannerErrPrefix13,
	acpBannerErrPrefix14,
	acpBannerErrPrefix15,
	acpBannerErrPrefix16,
	acpBannerErrPrefix17,
	acpBannerErrPrefix18,
	acpBannerErrPrefix19,
	acpBannerErrPrefix20,
}

func (d *acpExecutorErrorDetector) Feed(chunk string) (safeText string, capturedErr bool) {
	if chunk == "" {
		return "", d.state == acpErrDetectCapturing
	}
	switch d.state {
	case acpErrDetectPassthrough:
		return chunk, false
	case acpErrDetectCapturing:
		d.errBuf.WriteString(chunk)
		return "", true
	}

	d.buf.WriteString(chunk)
	cur := d.buf.String()
	lowerCur := strings.ToLower(cur)

	for _, p := range acpExecutorErrPrefixes {
		if strings.HasPrefix(lowerCur, p) {
			d.state = acpErrDetectCapturing
			d.errBuf.WriteString(cur)
			d.buf.Reset()
			return "", true
		}
	}

	maybePrefix := false
	for _, p := range acpExecutorErrPrefixes {
		if strings.HasPrefix(p, lowerCur) {
			maybePrefix = true
			break
		}
	}
	if maybePrefix && len(cur) < 64 {
		return "", false
	}

	d.state = acpErrDetectPassthrough
	d.buf.Reset()
	return cur, false
}

func (d *acpExecutorErrorDetector) Finish() (pendingText string, errMsg string, isErr bool) {
	if d.state == acpErrDetectCapturing {
		raw := strings.TrimSpace(d.errBuf.String())
		raw = strings.TrimSpace(strings.TrimPrefix(raw, "⚠"))
		return "", raw, true
	}
	if d.state == acpErrDetectPending && d.buf.Len() > 0 {
		txt := d.buf.String()
		d.buf.Reset()
		d.state = acpErrDetectPassthrough
		return txt, "", false
	}
	return "", "", false
}

type acpProcHandle struct {
	cmd          *exec.Cmd
	stdin        io.WriteCloser
	stdinMu      sync.Mutex
	stdinGone    bool
	exitCh       chan struct{}
	pid          int
	logDir       string
	logMu        sync.Mutex
	logPath      string
	authFP       string
	proxy        string
	credEpoch    uint64
	authFailed   atomic.Bool
	fastFailed   atomic.Bool
	startedAt    time.Time
	sessionCount atomic.Int32
	idleSince    time.Time
	owner        atomic.Pointer[agySession]
}

func (h *acpProcHandle) reusableBase(curAuthFP, curProxy string, curCredEpoch uint64) bool {
	return h != nil &&
		h.alive() &&
		!h.authFailed.Load() &&
		!h.fastFailed.Load() &&
		h.authFP == curAuthFP &&
		h.proxy == curProxy &&
		h.credEpoch == curCredEpoch
}

func (h *acpProcHandle) shouldRecycle(now time.Time, maxAge time.Duration, maxSessions int32) bool {
	if h == nil {
		return true
	}
	if maxAge > 0 && !h.startedAt.IsZero() && now.Sub(h.startedAt) >= maxAge {
		return true
	}
	if maxSessions > 0 && h.sessionCount.Load() >= maxSessions {
		return true
	}
	return false
}

func (h *acpProcHandle) alive() bool {
	if h == nil || h.cmd == nil || h.stdin == nil {
		return false
	}
	h.stdinMu.Lock()
	gone := h.stdinGone
	h.stdinMu.Unlock()
	if gone {
		return false
	}
	if h.exitCh == nil {
		return true
	}
	select {
	case <-h.exitCh:
		return false
	default:
		return true
	}
}

func (h *acpProcHandle) writeRawLine(payload any) error {
	if h == nil {
		return errors.New("antigravity: ACP 进程不可用")
	}
	raw, err := json.Marshal(payload)
	if err != nil {
		return err
	}
	raw = append(raw, '\n')

	h.stdinMu.Lock()
	defer h.stdinMu.Unlock()
	if h.stdinGone || h.stdin == nil {
		return errors.New("antigravity: ACP stdin 不可用")
	}
	_, err = h.stdin.Write(raw)
	return err
}

func gracefulStopAgyProcess(stdin io.WriteCloser, cmd *exec.Cmd, exitCh chan struct{}) {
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
		case <-time.After(acpRPCCleanupGrace):
		}
	}
	killAgyCmdProcess(cmd)
	if exitCh != nil {
		select {
		case <-exitCh:
		case <-time.After(500 * time.Millisecond):
		}
	}
}

func (h *acpProcHandle) forceClose() {
	if h == nil {
		return
	}
	h.stdinMu.Lock()
	stdin := h.stdin
	if !h.stdinGone {
		h.stdinGone = true
	}
	h.stdinMu.Unlock()
	gracefulStopAgyProcess(stdin, h.cmd, h.exitCh)
	globalWarmACPRegistry.notifyWaiters()
}

type warmACPEngineRegistry struct {
	spawnMu        sync.Mutex
	mu             sync.Mutex
	engines        map[*Engine]struct{}
	limit          atomic.Int32 // <=0 表示走环境变量 TOKENDOS_AGY_MAX_WARM_PROCS 或内存自适应默认值
	liveLimit      atomic.Int32 // <=0 表示走环境变量 TOKENDOS_AGY_MAX_PROCS 或内存自适应默认值
	reservedSpawns int
	externalLive   int
	waitCh         chan struct{}
}

var globalWarmACPRegistry = &warmACPEngineRegistry{
	engines: make(map[*Engine]struct{}),
}

// SetGlobalMaxWarmACPProcs 覆盖跨槽位全局热备 ACP 进程上限（<=0 恢复默认/环境变量）
func SetGlobalMaxWarmACPProcs(limit int) {
	globalWarmACPRegistry.limit.Store(int32(limit))
}

// SetGlobalMaxLiveAgyProcs 覆盖跨槽位全类型活体 agy 子进程硬上限（<=0 恢复默认/环境变量）
func SetGlobalMaxLiveAgyProcs(limit int) {
	globalWarmACPRegistry.liveLimit.Store(int32(limit))
	globalWarmACPRegistry.notifyWaiters()
}

// GlobalMaxLiveAgyProcs 返回当前生效的跨槽位全局活体 agy 进程硬上限（<0 表示不限制）。
func GlobalMaxLiveAgyProcs() int {
	return globalMaxLiveAgyProcs()
}

func globalMaxWarmACPProcs() int {
	if v := int(globalWarmACPRegistry.limit.Load()); v > 0 {
		return v
	}
	if raw := strings.TrimSpace(os.Getenv("TOKENDOS_AGY_MAX_WARM_PROCS")); raw != "" {
		if n, err := strconv.Atoi(raw); err == nil && n >= 0 {
			return n
		}
	}
	return defaultGlobalMaxWarmACPProcs()
}

func globalMaxLiveAgyProcs() int {
	if v := int(globalWarmACPRegistry.liveLimit.Load()); v != 0 {
		return v
	}
	if raw := strings.TrimSpace(os.Getenv("TOKENDOS_AGY_MAX_PROCS")); raw != "" {
		if n, err := strconv.Atoi(raw); err == nil {
			return n
		}
	}
	return defaultGlobalMaxLiveAgyProcs()
}

func (r *warmACPEngineRegistry) register(e *Engine) {
	if e == nil {
		return
	}
	r.mu.Lock()
	if r.engines == nil {
		r.engines = make(map[*Engine]struct{})
	}
	r.engines[e] = struct{}{}
	r.mu.Unlock()
}

func (r *warmACPEngineRegistry) unregister(e *Engine) {
	if e == nil {
		return
	}
	r.mu.Lock()
	delete(r.engines, e)
	r.mu.Unlock()
	r.notifyWaiters()
}

func (r *warmACPEngineRegistry) snapshotEngines() []*Engine {
	r.mu.Lock()
	engines := make([]*Engine, 0, len(r.engines))
	for e := range r.engines {
		engines = append(engines, e)
	}
	r.mu.Unlock()
	return engines
}

func (r *warmACPEngineRegistry) subscribeWaiter() <-chan struct{} {
	r.mu.Lock()
	if r.waitCh == nil {
		r.waitCh = make(chan struct{})
	}
	ch := r.waitCh
	r.mu.Unlock()
	return ch
}

func (r *warmACPEngineRegistry) notifyWaiters() {
	r.mu.Lock()
	ch := r.waitCh
	r.waitCh = nil
	r.mu.Unlock()
	if ch != nil {
		close(ch)
	}
}

type agyIdleCandidate struct {
	eng        *Engine
	warmProc   *acpProcHandle
	sess       *agySession
	tier       int // 0=detached warm ACP, 1=idle !hasTools session, 2=idle hasTools session
	lastActive time.Time
}

func collectGlobalAgyStats(engines []*Engine, excludeSess *agySession) (totalAttached int, warmCount int, cands []agyIdleCandidate) {
	for _, eng := range engines {
		eng.mu.Lock()
		for _, p := range eng.idleACPProcs {
			if p == nil {
				continue
			}
			warmCount++
			cands = append(cands, agyIdleCandidate{
				eng:        eng,
				warmProc:   p,
				tier:       0,
				lastActive: p.idleSince,
			})
		}
		for _, s := range eng.sessions {
			if s == nil {
				continue
			}
			s.mu.Lock()
			hasLive := !s.closed && s.procRunning && (s.acpProc != nil || s.cmd != nil)
			idleEvictable := hasLive && s != excludeSess && !s.inFlight && len(s.dispatchedPending) == 0 && len(s.queuedTools) == 0
			hasTools := s.hasTools
			lastUsed := s.lastUsedAt
			s.mu.Unlock()
			if hasLive {
				totalAttached++
			}
			if idleEvictable {
				tier := 2
				if !hasTools {
					tier = 1
				}
				cands = append(cands, agyIdleCandidate{
					eng:        eng,
					sess:       s,
					tier:       tier,
					lastActive: lastUsed,
				})
			}
		}
		eng.mu.Unlock()
	}
	return totalAttached, warmCount, cands
}

func evictAgyCandidates(cands []agyIdleCandidate, need int) int {
	if need <= 0 || len(cands) == 0 {
		return 0
	}
	sort.Slice(cands, func(i, j int) bool {
		if cands[i].tier != cands[j].tier {
			return cands[i].tier < cands[j].tier
		}
		return cands[i].lastActive.Before(cands[j].lastActive)
	})

	var toCloseProcs []*acpProcHandle
	var toCloseSessions []*agySession
	evicted := 0

	for _, c := range cands {
		if evicted >= need {
			break
		}
		if c.warmProc != nil {
			removed := false
			c.eng.mu.Lock()
			kept := c.eng.idleACPProcs[:0]
			for _, p := range c.eng.idleACPProcs {
				if !removed && p == c.warmProc {
					removed = true
					continue
				}
				kept = append(kept, p)
			}
			c.eng.idleACPProcs = kept
			c.eng.mu.Unlock()
			if removed {
				toCloseProcs = append(toCloseProcs, c.warmProc)
				evicted++
			}
			continue
		}
		if c.sess != nil {
			removed := false
			c.eng.mu.Lock()
			if cur := c.eng.sessions[c.sess.convKey]; cur == c.sess {
				c.sess.mu.Lock()
				stillIdle := !c.sess.closed && !c.sess.inFlight && len(c.sess.dispatchedPending) == 0 && len(c.sess.queuedTools) == 0 && c.sess.procRunning && (c.sess.acpProc != nil || c.sess.cmd != nil)
				c.sess.mu.Unlock()
				if stillIdle {
					delete(c.eng.sessions, c.sess.convKey)
					delete(c.eng.sessionsByID, c.sess.id)
					removed = true
				}
			}
			c.eng.mu.Unlock()
			if removed {
				toCloseSessions = append(toCloseSessions, c.sess)
				evicted++
			}
		}
	}

	for _, p := range toCloseProcs {
		p.forceClose()
	}
	for _, s := range toCloseSessions {
		s.close("Evicted by global agy process cap")
	}
	return evicted
}

// acquireLiveSlot 在拉起新的 agy 子进程（推理/ACP 或外部 usage）前强制确保全局活体 agy 进程数不超过预算，
// 超出时按 LRU 优先级先驱逐空闲备用池与无挂起工具的空闲会话进程，若全部在途则等待释放或 ctx 取消。
func (r *warmACPEngineRegistry) acquireLiveSlot(ctx context.Context, excludeSess *agySession, isExternal bool, nonBlocking bool) (func(), bool, error) {
	if ctx == nil {
		ctx = context.Background()
	}
	for {
		if err := ctx.Err(); err != nil {
			return nil, false, err
		}
		limit := globalMaxLiveAgyProcs()
		if limit < 0 {
			if isExternal {
				r.mu.Lock()
				r.externalLive++
				r.mu.Unlock()
				var once sync.Once
				return func() {
					once.Do(func() {
						r.mu.Lock()
						if r.externalLive > 0 {
							r.externalLive--
						}
						r.mu.Unlock()
						r.notifyWaiters()
					})
				}, true, nil
			}
			return func() {}, true, nil
		}

		r.spawnMu.Lock()
		engines := r.snapshotEngines()
		totalAttached, warmCount, cands := collectGlobalAgyStats(engines, excludeSess)

		r.mu.Lock()
		reserved := r.reservedSpawns
		extLive := r.externalLive
		r.mu.Unlock()

		total := totalAttached + warmCount + reserved + extLive
		if total < limit {
			r.mu.Lock()
			if isExternal {
				r.externalLive++
			} else {
				r.reservedSpawns++
			}
			r.mu.Unlock()
			r.spawnMu.Unlock()

			var once sync.Once
			return func() {
				once.Do(func() {
					r.mu.Lock()
					if isExternal {
						if r.externalLive > 0 {
							r.externalLive--
						}
					} else if r.reservedSpawns > 0 {
						r.reservedSpawns--
					}
					r.mu.Unlock()
					r.notifyWaiters()
				})
			}, true, nil
		}

		need := total - limit + 1
		evicted := evictAgyCandidates(cands, need)
		r.spawnMu.Unlock()

		if evicted > 0 {
			continue
		}
		if nonBlocking {
			return nil, false, nil
		}

		waitCh := r.subscribeWaiter()
		timer := time.NewTimer(500 * time.Millisecond)
		select {
		case <-waitCh:
			timer.Stop()
		case <-timer.C:
		case <-ctx.Done():
			timer.Stop()
			return nil, false, ctx.Err()
		}
	}
}

// AcquireExternalAgySlot 为外部短时 agy 命令（如手动配额刷新 agy usage）预留全局 agy 进程槽位。
func AcquireExternalAgySlot(ctx context.Context) (func(), error) {
	rel, _, err := globalWarmACPRegistry.acquireLiveSlot(ctx, nil, true, false)
	return rel, err
}

// TryReserveBackgroundQuotaSlot 尝试非阻塞为后台周期性配额刷新预留 1 个全局 agy 进程槽位；
// 若当前所有全局槽位均处于在途推理或挂起工具等待中且无空闲进程可驱逐，则返回 false 延后到下一周期，避免叠加内存尖峰。
func TryReserveBackgroundQuotaSlot() (func(), bool) {
	rel, ok, _ := globalWarmACPRegistry.acquireLiveSlot(context.Background(), nil, true, true)
	return rel, ok
}

func (r *warmACPEngineRegistry) enforceGlobalCap() {
	engines := r.snapshotEngines()
	warmLimit := globalMaxWarmACPProcs()
	if warmLimit >= 0 {
		type warmEntry struct {
			eng       *Engine
			proc      *acpProcHandle
			idleSince time.Time
		}
		var all []warmEntry
		for _, eng := range engines {
			eng.mu.Lock()
			for _, p := range eng.idleACPProcs {
				if p == nil {
					continue
				}
				all = append(all, warmEntry{eng: eng, proc: p, idleSince: p.idleSince})
			}
			eng.mu.Unlock()
		}
		if len(all) > warmLimit {
			sort.Slice(all, func(i, j int) bool {
				return all[i].idleSince.Before(all[j].idleSince)
			})
			excess := len(all) - warmLimit
			var toClose []*acpProcHandle
			for i := 0; i < excess; i++ {
				ent := all[i]
				removed := false
				ent.eng.mu.Lock()
				kept := ent.eng.idleACPProcs[:0]
				for _, p := range ent.eng.idleACPProcs {
					if !removed && p == ent.proc {
						removed = true
						continue
					}
					kept = append(kept, p)
				}
				ent.eng.idleACPProcs = kept
				ent.eng.mu.Unlock()
				if removed {
					toClose = append(toClose, ent.proc)
				}
			}
			for _, p := range toClose {
				p.forceClose()
			}
		}
	}

	liveLimit := globalMaxLiveAgyProcs()
	if liveLimit < 0 {
		return
	}
	r.spawnMu.Lock()
	engines = r.snapshotEngines()
	totalAttached, warmCount, cands := collectGlobalAgyStats(engines, nil)
	r.mu.Lock()
	reserved := r.reservedSpawns
	extLive := r.externalLive
	r.mu.Unlock()
	total := totalAttached + warmCount + reserved + extLive
	if total > liveLimit {
		evictAgyCandidates(cands, total-liveLimit)
	}
	r.spawnMu.Unlock()
}

func (e *Engine) warmACPLimitsLocked() (maxWarm int, idleTTL, maxAge time.Duration, maxSessions int32) {
	maxWarm = e.maxWarmACPProcs
	if maxWarm > 0 && e.slot.MaxConcurrency > 0 && e.slot.MaxConcurrency < maxWarm {
		maxWarm = e.slot.MaxConcurrency
	}
	idleTTL = e.warmACPIdleTTL
	if idleTTL <= 0 {
		idleTTL = DefaultWarmACPIdleTTL
	}
	maxAge = e.warmACPMaxAge
	maxSessions = e.warmACPMaxSessions
	return maxWarm, idleTTL, maxAge, maxSessions
}

func (e *Engine) putWarmACPProc(proc *acpProcHandle, idleSince time.Time) {
	if proc == nil {
		return
	}
	curAuthFP := auth.AgyAuthFingerprint(e.slotHomeSnapshot())
	curProxy := strings.TrimSpace(e.slotProxySnapshot())
	curCredEpoch := e.credEpoch.Load()
	now := time.Now()
	if idleSince.IsZero() || idleSince.After(now) {
		idleSince = now
	}

	var toClose []*acpProcHandle
	e.mu.Lock()
	maxWarm, idleTTL, maxAge, maxSessions := e.warmACPLimitsLocked()
	kept := e.idleACPProcs[:0]
	for _, p := range e.idleACPProcs {
		if p == nil || !p.reusableBase(curAuthFP, curProxy, curCredEpoch) || (!p.idleSince.IsZero() && now.Sub(p.idleSince) >= idleTTL) || p.shouldRecycle(now, maxAge, maxSessions) {
			if p != nil {
				toClose = append(toClose, p)
			}
			continue
		}
		kept = append(kept, p)
	}
	e.idleACPProcs = kept

	accepted := false
	eligible := !e.closed && maxWarm > 0 && proc.reusableBase(curAuthFP, curProxy, curCredEpoch) &&
		now.Sub(idleSince) < idleTTL && !proc.shouldRecycle(now, maxAge, maxSessions)
	if eligible {
		if len(e.idleACPProcs) >= maxWarm {
			// 仅保留最新活跃的 maxWarm 个热进程，淘汰最老的冗余进程
			oldestIdx := 0
			for i := 1; i < len(e.idleACPProcs); i++ {
				if e.idleACPProcs[i].idleSince.Before(e.idleACPProcs[oldestIdx].idleSince) {
					oldestIdx = i
				}
			}
			if idleSince.After(e.idleACPProcs[oldestIdx].idleSince) {
				toClose = append(toClose, e.idleACPProcs[oldestIdx])
				e.idleACPProcs = append(e.idleACPProcs[:oldestIdx], e.idleACPProcs[oldestIdx+1:]...)
			}
		}
		if len(e.idleACPProcs) < maxWarm {
			proc.owner.Store(nil)
			proc.idleSince = idleSince
			e.idleACPProcs = append(e.idleACPProcs, proc)
			accepted = true
		}
	}
	e.mu.Unlock()

	if !accepted {
		toClose = append(toClose, proc)
	}
	for _, p := range toClose {
		p.forceClose()
	}
	if accepted {
		globalWarmACPRegistry.enforceGlobalCap()
	}
}

func (e *Engine) acquireWarmACPProc(curAuthFP, curProxy string, curCredEpoch uint64, excludeSess *agySession) *acpProcHandle {
	now := time.Now()
	var stale []*acpProcHandle
	var chosen *acpProcHandle

	e.mu.Lock()
	_, idleTTL, maxAge, maxSessions := e.warmACPLimitsLocked()
	for len(e.idleACPProcs) > 0 {
		lastIdx := len(e.idleACPProcs) - 1
		p := e.idleACPProcs[lastIdx]
		e.idleACPProcs = e.idleACPProcs[:lastIdx]
		if p == nil {
			continue
		}
		if !p.reusableBase(curAuthFP, curProxy, curCredEpoch) || (!p.idleSince.IsZero() && now.Sub(p.idleSince) >= idleTTL) || p.shouldRecycle(now, maxAge, maxSessions) {
			stale = append(stale, p)
			continue
		}
		chosen = p
		break
	}

	// 若空闲备用池为空，按最近活跃时间（MRU）借用处于闲置状态且无工具的纯聊天 ACP 会话底层进程，
	// 避免 map 随机遍历把低频流量分散到多个 ACP 进程上轮流续命导致进程堆积。
	if chosen == nil {
		type borrowCand struct {
			sess       *agySession
			lastUsedAt time.Time
		}
		cands := make([]borrowCand, 0, len(e.sessions))
		for _, s := range e.sessions {
			if s == nil || s == excludeSess {
				continue
			}
			s.mu.Lock()
			eligible := !s.closed && !s.inFlight && !s.hasTools && s.procRunning && s.procMode == agyProcModeACP && s.acpProc != nil &&
				s.activeRound == nil && s.acpPromptRPCID == 0 && len(s.acpPendingRPCs) == 0 && len(s.dispatchedPending) == 0 && len(s.queuedTools) == 0
			lastUsed := s.lastUsedAt
			s.mu.Unlock()
			if eligible {
				cands = append(cands, borrowCand{sess: s, lastUsedAt: lastUsed})
			}
		}
		sort.Slice(cands, func(i, j int) bool {
			return cands[i].lastUsedAt.After(cands[j].lastUsedAt)
		})
		for _, c := range cands {
			proc, expired := c.sess.borrowIdleNoToolsACPProc(curAuthFP, curProxy, curCredEpoch, now, maxAge, maxSessions)
			if expired != nil {
				stale = append(stale, expired)
			}
			if proc != nil {
				chosen = proc
				break
			}
		}
	}
	e.mu.Unlock()

	for _, p := range stale {
		p.forceClose()
	}
	return chosen
}

func (e *Engine) removeIdleACPProc(target *acpProcHandle) {
	if target == nil {
		return
	}
	e.mu.Lock()
	kept := e.idleACPProcs[:0]
	for _, p := range e.idleACPProcs {
		if p != target {
			kept = append(kept, p)
		}
	}
	e.idleACPProcs = kept
	e.mu.Unlock()
}

func (e *Engine) waitACPProcessExit(proc *acpProcHandle, stdoutDone, stderrDone chan struct{}) {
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
	err := proc.cmd.Wait()
	if proc.exitCh != nil {
		close(proc.exitCh)
	}
	e.removeIdleACPProc(proc)
	if owner := proc.owner.Load(); owner != nil {
		owner.handleACPProcExited(proc, err)
	}
	globalWarmACPRegistry.notifyWaiters()
}

func (s *agySession) handleACPProcExited(proc *acpProcHandle, err error) {
	s.mu.Lock()
	isCurrent := s.acpProc == proc
	var round *agyRound
	var pending map[int64]chan acpRPCResponse
	if isCurrent {
		s.acpProc = nil
		s.cmd = nil
		s.stdin = nil
		s.procExitCh = nil
		s.procRunning = false
		s.procMode = agyProcModeNone
		s.acpSessionID = ""
		s.acpPromptRPCID = 0
		round = s.activeRound
		pending = s.acpPendingRPCs
		s.acpPendingRPCs = nil
	}
	s.mu.Unlock()
	proc.owner.CompareAndSwap(s, nil)
	globalWarmACPRegistry.notifyWaiters()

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
}

func (s *agySession) detachReusableACPProc() (*acpProcHandle, time.Time) {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.closed || s.inFlight || s.hasTools || !s.procRunning || s.procMode != agyProcModeACP || s.acpProc == nil {
		return nil, time.Time{}
	}
	if s.activeRound != nil || s.acpPromptRPCID != 0 || len(s.acpPendingRPCs) > 0 || len(s.dispatchedPending) > 0 || len(s.queuedTools) > 0 {
		return nil, time.Time{}
	}
	proc := s.acpProc
	lastUsed := s.lastUsedAt
	if !proc.alive() || proc.authFailed.Load() || proc.fastFailed.Load() {
		return nil, time.Time{}
	}
	s.clearAttachedACPFieldsLocked()
	proc.owner.CompareAndSwap(s, nil)
	return proc, lastUsed
}

func (s *agySession) detachAgedIdleACPProc(now time.Time, maxAge time.Duration, maxSessions int32) *acpProcHandle {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.closed || s.inFlight || !s.procRunning || s.procMode != agyProcModeACP || s.acpProc == nil {
		return nil
	}
	if s.activeRound != nil || s.acpPromptRPCID != 0 || len(s.acpPendingRPCs) > 0 || len(s.dispatchedPending) > 0 || len(s.queuedTools) > 0 {
		return nil
	}
	proc := s.acpProc
	if !proc.shouldRecycle(now, maxAge, maxSessions) {
		return nil
	}
	s.clearAttachedACPFieldsLocked()
	proc.owner.CompareAndSwap(s, nil)
	return proc
}

func (s *agySession) borrowIdleNoToolsACPProc(curAuthFP, curProxy string, curCredEpoch uint64, now time.Time, maxAge time.Duration, maxSessions int32) (borrowed *acpProcHandle, recycled *acpProcHandle) {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.closed || s.inFlight || s.hasTools || !s.procRunning || s.procMode != agyProcModeACP || s.acpProc == nil {
		return nil, nil
	}
	if s.activeRound != nil || s.acpPromptRPCID != 0 || len(s.acpPendingRPCs) > 0 || len(s.dispatchedPending) > 0 || len(s.queuedTools) > 0 {
		return nil, nil
	}
	proc := s.acpProc
	if proc.shouldRecycle(now, maxAge, maxSessions) {
		s.clearAttachedACPFieldsLocked()
		proc.owner.CompareAndSwap(s, nil)
		return nil, proc
	}
	if !proc.reusableBase(curAuthFP, curProxy, curCredEpoch) {
		return nil, nil
	}
	s.clearAttachedACPFieldsLocked()
	proc.owner.CompareAndSwap(s, nil)
	return proc, nil
}

func (s *agySession) clearAttachedACPFieldsLocked() {
	s.acpProc = nil
	s.cmd = nil
	s.stdin = nil
	s.procExitCh = nil
	s.procRunning = false
	s.procMode = agyProcModeNone
	s.procUsed = false
	s.procModel = ""
	s.procEffort = ""
	s.procAgyAuthFP = ""
	s.procProxy = ""
	s.procCredEpoch = 0
	s.forceAuthRestart = false
	s.acpSessionID = ""
	s.acpAvailModels = nil
	s.acpConfigOptions = nil
	s.acpCurrentModel = ""
	s.conversationID = ""
	s.prevCumulative = cumulativeUsageCounters{}
	s.reportedInTurn = cumulativeUsageCounters{}
	s.acpPendingRPCs = nil
	s.acpPromptRPCID = 0
}

func (s *agySession) attachWarmACPProc(proc *acpProcHandle) {
	s.mu.Lock()
	s.acpProc = proc
	s.cmd = proc.cmd
	s.stdin = proc.stdin
	s.procExitCh = proc.exitCh
	s.procRunning = true
	s.procMode = agyProcModeACP
	s.procUsed = false
	s.procModel = ""
	s.procEffort = ""
	s.procAgyAuthFP = proc.authFP
	s.procProxy = proc.proxy
	s.procCredEpoch = proc.credEpoch
	s.forceAuthRestart = false
	s.acpSessionID = ""
	s.acpAvailModels = nil
	s.acpConfigOptions = nil
	s.acpCurrentModel = ""
	s.conversationID = ""
	s.prevCumulative = cumulativeUsageCounters{}
	s.reportedInTurn = cumulativeUsageCounters{}
	s.acpPendingRPCs = make(map[int64]chan acpRPCResponse)
	s.acpSeenBuiltinCalls = make(map[string]bool)
	s.acpPromptRPCID = 0
	s.mu.Unlock()
	proc.owner.Store(s)
}

func (s *agySession) resetACPSessionInPlaceLocked() {
	s.procUsed = false
	s.procModel = ""
	s.procEffort = ""
	s.acpSessionID = ""
	s.acpCurrentModel = ""
	s.conversationID = ""
	s.prevCumulative = cumulativeUsageCounters{}
	s.reportedInTurn = cumulativeUsageCounters{}
	s.acpSeenBuiltinCalls = make(map[string]bool)
}

func (s *agySession) isACPProcAlive() bool {
	s.mu.Lock()
	proc := s.acpProc
	running := s.procRunning && s.procMode == agyProcModeACP
	s.mu.Unlock()
	return running && proc != nil && proc.alive()
}

func (e *Engine) inferACP(
	ctx context.Context,
	req *edgepb.CanonicalRequest,
	sess *agySession,
	round *agyRound,
	match engine.PrefixMatchResult,
	clientHint string,
	resolvedModel string,
	resolvedEffort string,
	needCleanProcess bool,
	toolsChanged bool,
) error {
	e.mu.Lock()
	maxPromptBytes := e.maxPromptBytes
	e.mu.Unlock()

	needFullReplay := match.Mode == engine.MatchNew || match.Mode == engine.MatchDiverged || needCleanProcess
	sysPrompt, promptBlocks, err := e.buildACPPromptPayload(ctx, req, match, clientHint, needFullReplay, maxPromptBytes)
	if err != nil {
		return err
	}

	// 同进程热重置：如果当前已是同凭据同代理的 ACP 进程，无需强杀 OS 进程，只重置 acpSessionID 调 session/new 即可；
	// 但若进程已达最大寿命或最大 session/new 复用次数，则在开启新会话时主动回收重建，防止长驻进程内存单调膨胀。
	recycleBeforeClean := false
	if needCleanProcess {
		e.mu.Lock()
		_, _, warmMaxAge, warmMaxSessions := e.warmACPLimitsLocked()
		e.mu.Unlock()
		sess.mu.Lock()
		if len(sess.currentTools) > 0 || (sess.acpProc != nil && sess.acpProc.shouldRecycle(time.Now(), warmMaxAge, warmMaxSessions)) {
			recycleBeforeClean = true
		}
		sess.mu.Unlock()
	}
	restarted, warmAdopted, err := sess.ensureACPProcess(ctx, resolvedModel, resolvedEffort, recycleBeforeClean)
	if err != nil {
		return err
	}
	if !restarted && needCleanProcess {
		sess.mu.Lock()
		sess.resetACPSessionInPlaceLocked()
		sess.mu.Unlock()
	}

	// 若进程因冷启动/切模式/借用热进程重启但原本判定为增量续接，重新用全量重放构建文本+历史图片块
	if restarted && !needFullReplay {
		sysPrompt, promptBlocks, err = e.buildACPPromptPayload(ctx, req, match, clientHint, true, maxPromptBytes)
		if err != nil {
			return err
		}
	}

	sess.mu.Lock()
	hasTools := len(sess.currentTools) > 0
	sess.mu.Unlock()
	if err := sess.ensureACPSessionAndModel(ctx, sysPrompt, hasTools, req.Model, resolvedModel, resolvedEffort); err != nil {
		// 若借用的空闲 ACP 进程在分配瞬间恰好退出，回退为冷起新进程重试一次
		if warmAdopted && !sess.isACPProcAlive() && ctx.Err() == nil {
			sess.resetSubprocessLockedState()
			restarted, warmAdopted, err = sess.ensureACPProcess(ctx, resolvedModel, resolvedEffort, true)
			if err != nil {
				return err
			}
			if !needFullReplay {
				sysPrompt, promptBlocks, err = e.buildACPPromptPayload(ctx, req, match, clientHint, true, maxPromptBytes)
				if err != nil {
					return err
				}
			}
			if err := sess.ensureACPSessionAndModel(ctx, sysPrompt, hasTools, req.Model, resolvedModel, resolvedEffort); err != nil {
				return err
			}
		} else {
			return err
		}
	}

	if !restarted && !needCleanProcess && toolsChanged {
		sess.notifyToolsListChanged()
	}

	round.acpMode = true
	round.acpErrDetector = &acpExecutorErrorDetector{}

	sess.mu.Lock()
	sess.activeRound = round
	proc := sess.acpProc
	sess.mu.Unlock()

	log.Printf("[agy-acp:%s] req=%s conv=%.12s sess=%s mode=%s reason=%q model=%s/%s clean=%v warm=%v restarted=%v tools=%d blocks=%d",
		e.slotSnapshot().SlotID, req.RequestID, sess.convKey, sess.id, match.Mode, match.DivergedReason, resolvedModel, resolvedEffort, needCleanProcess, warmAdopted, restarted, len(req.Tools), len(promptBlocks))

	logCursor := captureACPLogCursor(proc)
	if err := sess.sendACPPrompt(round, promptBlocks); err != nil {
		return err
	}

	stopWatchdog := e.startACPPreFirstFrameWatchdog(ctx, sess, round, proc, logCursor)
	err = sess.waitRound(ctx, round)
	stopWatchdog()
	if proc != nil && proc.fastFailed.Load() {
		sess.detachACPProcIfMatches(proc)
		go proc.forceClose()
	}
	if err != nil && errors.Is(err, context.Canceled) {
		sess.sendACPCancel()
	}
	return err
}

func (e *Engine) buildACPPromptPayload(
	ctx context.Context,
	req *edgepb.CanonicalRequest,
	match engine.PrefixMatchResult,
	clientHint string,
	needFullReplay bool,
	maxPromptBytes int,
) (sysPrompt string, blocks []acpContentBlock, err error) {
	if !needFullReplay {
		userText := match.IncrementalUserText
		if maxPromptBytes > 0 && len(userText) > maxPromptBytes {
			userText = engine.CompactMiddleUTF8(userText, maxPromptBytes, "\n...[prompt compacted to fit antigravity input limit]...\n")
		}
		imgs := engine.ExtractIncrementalUserImages(req)
		blocks, err = e.convertUserTurnBlocks(ctx, userText, imgs, len(imgs) == 0)
		return "", blocks, err
	}

	if optPrompt, _, _, matched := engine.BuildOptimizedAuxiliaryPrompt(req); matched {
		if maxPromptBytes > 0 && len(optPrompt) > maxPromptBytes {
			optPrompt = engine.CompactMiddleUTF8(optPrompt, maxPromptBytes, "\n...[aux prompt compacted]...\n")
		}
		imgs := engine.ExtractLastUserImages(req)
		blocks, err = e.convertUserTurnBlocks(ctx, optPrompt, imgs, len(imgs) == 0)
		return "", blocks, err
	}

	rawSys := engine.ScrubAntigravitySystemIdentity(engine.StripVolatileSystemLines(engine.ExtractSystemText(req)))
	combinedSys := engine.BuildWorkspaceAlignPrompt(rawSys, clientHint, len(req.Tools) > 0)
	if bridge := engine.BuildAntigravityACPToolBridgePrompt(req.Tools); bridge != "" {
		if strings.TrimSpace(combinedSys) != "" {
			combinedSys = combinedSys + "\n\n" + bridge
		} else {
			combinedSys = bridge
		}
	}
	histBudget := 0
	if maxPromptBytes > 0 {
		combinedSys, histBudget = fitReplayBudgetedSystemPrompt(combinedSys, maxPromptBytes)
	}
	// 与 stream-json 模式一致，把脱敏后的 [System Instructions] 放入首轮用户文本而不写入 systemInstruction，
	// 避免 Antigravity 上游对第三方系统提示词执行隐性校验返回 429 RESOURCE_EXHAUSTED。
	blocks, err = e.buildACPReplayBlocks(ctx, req, combinedSys, histBudget, maxPromptBytes)
	return "", blocks, err
}

func (e *Engine) convertUserTurnBlocks(ctx context.Context, text string, images []*edgepb.ContentBlock, fallbackHello bool) ([]acpContentBlock, error) {
	var out []acpContentBlock
	if strings.TrimSpace(text) != "" || (fallbackHello && len(images) == 0) {
		t := text
		if strings.TrimSpace(t) == "" {
			t = "Hello"
		}
		out = append(out, acpContentBlock{Type: "text", Text: t})
	}
	for _, img := range images {
		blk, err := e.convertImageBlockToACP(ctx, img)
		if err != nil {
			return nil, err
		}
		if blk != nil {
			out = append(out, *blk)
		}
	}
	if len(out) == 0 {
		out = append(out, acpContentBlock{Type: "text", Text: "Hello"})
	}
	return out, nil
}

func (e *Engine) buildACPReplayBlocks(ctx context.Context, req *edgepb.CanonicalRequest, sysPrompt string, histBudget, maxPromptBytes int) ([]acpContentBlock, error) {
	if req == nil || len(req.Messages) == 0 {
		if strings.TrimSpace(sysPrompt) != "" {
			return []acpContentBlock{{Type: "text", Text: "[System Instructions]\n" + sysPrompt}}, nil
		}
		return []acpContentBlock{{Type: "text", Text: "Hello"}}, nil
	}

	if !engine.HasEarlierImages(req) {
		var textPrompt string
		if histBudget > 0 {
			textPrompt = engine.FormatHistoryReplayPromptWithBudget(req, histBudget)
		} else {
			textPrompt = engine.FormatHistoryReplayPrompt(req)
		}
		if strings.TrimSpace(sysPrompt) != "" {
			if strings.TrimSpace(textPrompt) != "" {
				textPrompt = "[System Instructions]\n" + sysPrompt + "\n\n" + textPrompt
			} else {
				textPrompt = "[System Instructions]\n" + sysPrompt
			}
		}
		imgs := engine.ExtractLastUserImages(req)
		return e.convertUserTurnBlocks(ctx, textPrompt, imgs, len(imgs) == 0)
	}

	// 多轮对话中早期轮次也包含图片：按消息顺序保留图片位置（超上限时仅保留最近 N 张）
	items := engine.BuildReplayItems(req, engine.DefaultMaxReplayedImages)
	var out []acpContentBlock
	if strings.TrimSpace(sysPrompt) != "" {
		out = append(out, acpContentBlock{Type: "text", Text: "[System Instructions]\n" + sysPrompt})
	}
	for _, it := range items {
		switch it.Type {
		case "text":
			if it.Text != "" {
				out = append(out, acpContentBlock{Type: "text", Text: it.Text})
			}
		case "image":
			blk, err := e.convertImageBlockToACP(ctx, it.Image)
			if err != nil {
				return nil, err
			}
			if blk != nil {
				out = append(out, *blk)
			}
		}
	}
	if maxPromptBytes > 0 {
		out = compactACPTextBlocksToBudget(out, maxPromptBytes)
	} else if histBudget > 0 {
		out = compactACPTextBlocksToBudget(out, histBudget)
	}
	if len(out) == 0 {
		out = append(out, acpContentBlock{Type: "text", Text: "Hello"})
	}
	return out, nil
}

func compactACPTextBlocksToBudget(blocks []acpContentBlock, budget int) []acpContentBlock {
	totalText := 0
	for _, b := range blocks {
		if b.Type == "text" {
			totalText += len(b.Text)
		}
	}
	if totalText <= budget || budget <= 0 {
		return blocks
	}
	excess := totalText - budget
	// 优先压缩较早的文本块，尽量保留末尾最新对话文本
	for i := 0; i < len(blocks)-1 && excess > 0; i++ {
		if blocks[i].Type != "text" || len(blocks[i].Text) <= 256 {
			continue
		}
		shrink := len(blocks[i].Text) - 256
		if shrink > excess {
			shrink = excess
		}
		target := len(blocks[i].Text) - shrink
		blocks[i].Text = engine.CompactMiddleUTF8(blocks[i].Text, target, "\n...[earlier text compacted]...\n")
		excess -= shrink
	}
	if excess > 0 {
		for i := len(blocks) - 1; i >= 0 && excess > 0; i-- {
			if blocks[i].Type != "text" || len(blocks[i].Text) <= 256 {
				continue
			}
			target := len(blocks[i].Text) - excess
			if target < 256 {
				target = 256
			}
			blocks[i].Text = engine.CompactMiddleUTF8(blocks[i].Text, target, "\n...[text compacted]...\n")
			break
		}
	}
	return blocks
}

func (e *Engine) convertImageBlockToACP(ctx context.Context, img *edgepb.ContentBlock) (*acpContentBlock, error) {
	if img == nil {
		return nil, nil
	}
	raw := strings.TrimSpace(img.DataOrURL)
	if raw == "" {
		return nil, nil
	}

	mimeType := engine.NormalizeImageMIME(img.MediaType)

	if strings.HasPrefix(strings.ToLower(raw), "http://") || strings.HasPrefix(strings.ToLower(raw), "https://") {
		rawBytes, fetchedMIME, err := e.fetchRemoteImageBytes(ctx, raw)
		if err != nil {
			return nil, err
		}
		if len(rawBytes) == 0 {
			return nil, errors.New("antigravity: 远程图片内容为空")
		}
		finalMIME := engine.PickImageMIME(fetchedMIME, mimeType, rawBytes)
		if !engine.IsSupportedImageMIME(finalMIME) {
			return nil, fmt.Errorf("antigravity: 不支持的图片 MIME 类型 (%s)", fetchedMIME)
		}
		return &acpContentBlock{
			Type:     "image",
			MimeType: finalMIME,
			Data:     base64.StdEncoding.EncodeToString(rawBytes),
		}, nil
	}

	resolved, err := engine.ResolveImageSource(img)
	if err != nil {
		return nil, fmt.Errorf("antigravity: %w", err)
	}
	if resolved == nil {
		return nil, nil
	}
	if !engine.IsSupportedImageMIME(resolved.MIMEType) {
		return nil, fmt.Errorf("antigravity: 不支持的图片 MIME 类型 (%s)", resolved.MIMEType)
	}
	return &acpContentBlock{
		Type:     "image",
		MimeType: resolved.MIMEType,
		Data:     resolved.Base64,
	}, nil
}

func (e *Engine) fetchRemoteImageBytes(ctx context.Context, rawURL string) ([]byte, string, error) {
	parsed, err := url.Parse(strings.TrimSpace(rawURL))
	if err != nil || parsed == nil {
		return nil, "", errors.New("antigravity: 无效的图片 URL")
	}
	scheme := strings.ToLower(parsed.Scheme)
	if scheme != "http" && scheme != "https" {
		return nil, "", fmt.Errorf("antigravity: 不支持的图片 URL 协议 %q", parsed.Scheme)
	}
	if strings.TrimSpace(parsed.Hostname()) == "" {
		return nil, "", errors.New("antigravity: 图片 URL 缺少主机名")
	}

	e.mu.Lock()
	customClient := e.imageHTTPClient
	allowPrivate := e.allowPrivateImageURLs
	proxyRaw := strings.TrimSpace(e.slot.ProxyURL)
	e.mu.Unlock()

	if !allowPrivate {
		if err := validatePublicHostIPs(ctx, parsed.Hostname()); err != nil {
			return nil, "", err
		}
	}

	client := customClient
	if client == nil {
		tr := &http.Transport{
			Proxy: nil,
		}
		if proxyRaw != "" && !strings.EqualFold(proxyRaw, "direct") {
			if pURL, pErr := url.Parse(proxyRaw); pErr == nil {
				tr.Proxy = http.ProxyURL(pURL)
			}
		} else {
			tr.Proxy = http.ProxyFromEnvironment
		}
		dialer := &net.Dialer{
			Timeout:   10 * time.Second,
			KeepAlive: 30 * time.Second,
		}
		if !allowPrivate {
			dialer.Control = func(_ string, address string, _ syscall.RawConn) error {
				host, _, err := net.SplitHostPort(address)
				if err != nil {
					host = address
				}
				if ip := net.ParseIP(host); ip != nil && isDisallowedRemoteIP(ip) {
					return fmt.Errorf("antigravity: 禁止访问内网或回环图片地址 (%s)", host)
				}
				return nil
			}
		}
		tr.DialContext = dialer.DialContext
		client = &http.Client{
			Timeout:   acpImageFetchTimeout,
			Transport: tr,
			CheckRedirect: func(req *http.Request, via []*http.Request) error {
				if len(via) >= 5 {
					return errors.New("antigravity: 图片 URL 重定向次数过多")
				}
				rs := strings.ToLower(req.URL.Scheme)
				if rs != "http" && rs != "https" {
					return fmt.Errorf("antigravity: 重定向协议不受支持 (%s)", req.URL.Scheme)
				}
				if !allowPrivate {
					return validatePublicHostIPs(req.Context(), req.URL.Hostname())
				}
				return nil
			},
		}
	}

	reqCtx, cancel := context.WithTimeout(ctx, acpImageFetchTimeout)
	defer cancel()

	httpReq, err := http.NewRequestWithContext(reqCtx, http.MethodGet, parsed.String(), nil)
	if err != nil {
		return nil, "", fmt.Errorf("antigravity: 构建图片请求失败: %w", err)
	}
	httpReq.Header.Set("Accept", "image/*,*/*;q=0.8")
	httpReq.Header.Set("User-Agent", "tokendos-worker/3.0")

	resp, err := client.Do(httpReq)
	if err != nil {
		return nil, "", fmt.Errorf("antigravity: 下载远程图片失败: %w", err)
	}
	defer resp.Body.Close()

	if resp.StatusCode < 200 || resp.StatusCode >= 300 {
		return nil, "", fmt.Errorf("antigravity: 远程图片响应异常 HTTP %d", resp.StatusCode)
	}

	limited := io.LimitReader(resp.Body, engine.MaxImageBytes+1)
	data, err := io.ReadAll(limited)
	if err != nil {
		return nil, "", fmt.Errorf("antigravity: 读取远程图片内容失败: %w", err)
	}
	if len(data) > engine.MaxImageBytes {
		return nil, "", fmt.Errorf("antigravity: 远程图片超过 %d MB 上限", engine.MaxImageBytes/(1024*1024))
	}

	return data, engine.NormalizeImageMIME(resp.Header.Get("Content-Type")), nil
}

func validatePublicHostIPs(ctx context.Context, host string) error {
	h := strings.TrimSpace(strings.Trim(host, "[]"))
	if h == "" {
		return errors.New("antigravity: 图片 URL 主机名为空")
	}
	if strings.EqualFold(h, "localhost") || strings.HasSuffix(strings.ToLower(h), ".localhost") {
		return fmt.Errorf("antigravity: 禁止访问本地图片主机 (%s)", h)
	}
	if ip := net.ParseIP(h); ip != nil {
		if isDisallowedRemoteIP(ip) {
			return fmt.Errorf("antigravity: 禁止访问内网或回环图片地址 (%s)", h)
		}
		return nil
	}
	ips, err := net.DefaultResolver.LookupIPAddr(ctx, h)
	if err != nil {
		return fmt.Errorf("antigravity: 解析图片域名 %q 失败: %w", h, err)
	}
	if len(ips) == 0 {
		return fmt.Errorf("antigravity: 图片域名 %q 未解析到 IP", h)
	}
	for _, ipa := range ips {
		if isDisallowedRemoteIP(ipa.IP) {
			return fmt.Errorf("antigravity: 图片域名 %q 解析到内网或受限地址 (%s)", h, ipa.IP.String())
		}
	}
	return nil
}

func isDisallowedRemoteIP(ip net.IP) bool {
	if ip == nil {
		return true
	}
	if ip.IsLoopback() || ip.IsPrivate() || ip.IsLinkLocalUnicast() || ip.IsLinkLocalMulticast() || ip.IsMulticast() || ip.IsUnspecified() {
		return true
	}
	// 拦截 CGNAT 100.64.0.0/10
	if ip4 := ip.To4(); ip4 != nil {
		if ip4[0] == 100 && ip4[1] >= 64 && ip4[1] <= 127 {
			return true
		}
	}
	return false
}

func (s *agySession) ensureACPProcess(ctx context.Context, model, effort string, forceRestart bool) (restarted bool, warmAdopted bool, err error) {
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

	s.engine.mu.Lock()
	_, _, warmMaxAge, warmMaxSessions := s.engine.warmACPLimitsLocked()
	s.engine.mu.Unlock()

	s.mu.Lock()
	reuseCurrent := !forceRestart && !s.forceAuthRestart && s.procRunning && s.procMode == agyProcModeACP && s.acpProc.reusableBase(curAuthFP, curProxy, curCredEpoch)
	if reuseCurrent && s.acpSessionID == "" && s.acpProc.shouldRecycle(time.Now(), warmMaxAge, warmMaxSessions) {
		reuseCurrent = false
	}
	if reuseCurrent {
		s.mu.Unlock()
		return false, false, nil
	}
	s.mu.Unlock()

	s.resetSubprocessLockedState()

	s.mu.Lock()
	hasTools := len(s.currentTools) > 0
	s.mu.Unlock()

	if err := os.MkdirAll(s.sandboxDir, 0o755); err != nil {
		return false, false, err
	}
	// ACP 模式删除可能残留的 .agents/mcp_config.json，MCP 服务完全通过 session/new 内存传入
	_ = os.Remove(filepath.Join(s.sandboxDir, ".agents", "mcp_config.json"))
	if err := writeSessionAgentFiles(s.sandboxDir, slotCfg.HomeDir, hasTools, true); err != nil {
		return false, false, fmt.Errorf("antigravity: 写入 ACP 会话沙箱规则文件失败: %w", err)
	}

	// 带工具会话每次新会话/重建需独立冷起 agy acp 进程绑定 mcpServers，避免复用无工具热进程后 mcp_td_* 未暴露
	if !forceRestart && !hasTools {
		if warm := s.engine.acquireWarmACPProc(curAuthFP, curProxy, curCredEpoch, s); warm != nil {
			s.attachWarmACPProc(warm)
			return true, true, nil
		}
	}

	releaseSpawn, _, spawnErr := globalWarmACPRegistry.acquireLiveSlot(ctx, s, false, false)
	if spawnErr != nil {
		return false, false, spawnErr
	}
	defer releaseSpawn()

	unlockSlot, lockErr := tdruntime.AcquireSlotHomeLock(ctx, slotCfg.HomeDir)
	if lockErr != nil {
		return false, false, lockErr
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

	if err := os.MkdirAll(s.engine.sandboxDir, 0o755); err != nil {
		return false, false, err
	}

	acpArgs := buildAntigravityACPArgs(slotCfg.CLIExtraArgs)
	cmd := exec.Command(bin, acpArgs...)
	configureAgyCmdProcessGroup(cmd)
	// ACP 进程跨会话热复用，CWD 固定在槽位级沙箱根目录，避免原会话目录删除后出现 (deleted) CWD；
	// 每个会话自身的隔离目录仍通过 session/new 的 cwd 参数传入。
	cmd.Dir = s.engine.sandboxDir
	cmd.Env = s.engine.buildEnv(extraPathDir, authOv)

	stdin, err := cmd.StdinPipe()
	if err != nil {
		return false, false, err
	}
	stdout, err := cmd.StdoutPipe()
	if err != nil {
		return false, false, err
	}
	stderr, err := cmd.StderrPipe()
	if err != nil {
		return false, false, err
	}

	if err := cmd.Start(); err != nil {
		s.engine.lastErr.Store(err.Error())
		return false, false, fmt.Errorf("antigravity: 启动 ACP 常驻进程失败: %w", err)
	}

	pid := 0
	if cmd.Process != nil {
		pid = cmd.Process.Pid
	}
	procExitCh := make(chan struct{})
	proc := &acpProcHandle{
		cmd:       cmd,
		stdin:     stdin,
		exitCh:    procExitCh,
		pid:       pid,
		logDir:    resolveACPLogDir(cmd.Env, acpArgs),
		authFP:    curAuthFP,
		proxy:     curProxy,
		credEpoch: curCredEpoch,
		startedAt: time.Now(),
	}
	s.attachWarmACPProc(proc)
	releaseSpawn()

	stdoutDone := make(chan struct{})
	stderrDone := make(chan struct{})
	go s.engine.readACPStdoutLoop(stdout, stdoutDone, proc)
	go s.drainStderrLoopDone(stderr, stderrDone)
	go s.engine.waitACPProcessExit(proc, stdoutDone, stderrDone)

	hsCtx, cancel := context.WithTimeout(ctx, acpHandshakeTimeout)
	defer cancel()

	if _, err := s.callACPRPC(hsCtx, "initialize", map[string]any{
		"protocolVersion": 1,
		"clientCapabilities": map[string]any{
			"fs":       map[string]any{"readTextFile": false, "writeTextFile": false},
			"terminal": false,
		},
		"clientInfo": map[string]any{
			"name":    "tokendos-worker",
			"version": "3.0.11",
		},
	}); err != nil {
		s.resetSubprocessLockedState()
		return false, false, fmt.Errorf("antigravity: ACP initialize 失败: %w", err)
	}

	if authMethod := resolveInitialACPAuthMethod(authOv); authMethod != "" {
		if _, err := s.callACPRPC(hsCtx, "authenticate", map[string]any{"methodId": authMethod}); err != nil {
			s.resetSubprocessLockedState()
			return false, false, fmt.Errorf("antigravity: ACP authenticate(%s) 失败: %w", authMethod, err)
		}
	}

	return true, false, nil
}

func buildAntigravityACPArgs(extraArgs []string) []string {
	acpBoolFlags := map[string]bool{
		"--disable-telemetry":            true,
		"--disable_telemetry":            true,
		"--dangerously-skip-permissions": true,
		"--sandbox":                      true,
		"--include-default-customizations": true,
		"--is_google3_workspace":         true,
		"--is_google_internal":           true,
		"--use_stubby_auth":              true,
	}
	acpValFlags := map[string]bool{
		"--cloud_code_endpoint":      true,
		"--add-dir":                  true,
		"--agent":                    true,
		"--app-data-dir":             true,
		"--app_data_dir":             true,
		"--cli_dir_name":             true,
		"--cli_log_file":             true,
		"--gemini-dir":               true,
		"--gemini_dir":               true,
		"--ide-mcp-port":             true,
		"--ide_mcp_port":             true,
		"--log-file":                 true,
		"--override_user_agent_name": true,
	}
	streamJSONBoolOnly := map[string]bool{
		"--disable-slash-commands": true,
		"--continue":               true,
		"-c":                       true,
		"--new-project":            true,
		"--remote-control":         true,
		"-p":                       true,
		"--print":                  true,
		"-i":                       true,
	}

	args := []string{"acp"}
	hasTelemetryFlag := false
	for i := 0; i < len(extraArgs); i++ {
		tok := strings.TrimSpace(extraArgs[i])
		if tok == "" {
			continue
		}
		name := tok
		hasEq := false
		if eq := strings.IndexByte(tok, '='); eq > 0 {
			name = tok[:eq]
			hasEq = true
		}
		if name == "--disable-telemetry" || name == "--disable_telemetry" {
			hasTelemetryFlag = true
		}
		if acpBoolFlags[name] {
			args = append(args, tok)
			continue
		}
		if acpValFlags[name] {
			args = append(args, tok)
			if !hasEq && i+1 < len(extraArgs) && !strings.HasPrefix(strings.TrimSpace(extraArgs[i+1]), "-") {
				i++
				args = append(args, extraArgs[i])
			}
			continue
		}
		// 跳过不兼容 ACP 的 stream-json 键值参数（如 --model / --settings）及其附带值
		if strings.HasPrefix(tok, "-") && !hasEq && !streamJSONBoolOnly[name] &&
			i+1 < len(extraArgs) && !strings.HasPrefix(strings.TrimSpace(extraArgs[i+1]), "-") {
			i++
		}
	}
	if !hasTelemetryFlag {
		args = append(args, "--disable-telemetry")
	}
	return args
}

func resolveInitialACPAuthMethod(ov slotAuthOverrides) string {
	if ov.GeminiAPIKey != "" {
		return "gemini-api-key"
	}
	if ov.ADCEnabled {
		return "agent-platform"
	}
	return ""
}

func (s *agySession) resetSubprocessLockedState() {
	s.mu.Lock()
	acpProc := s.acpProc
	s.acpProc = nil
	if acpProc != nil {
		acpProc.owner.CompareAndSwap(s, nil)
	}
	oldCmd := s.cmd
	oldStdin := s.stdin
	oldExitCh := s.procExitCh
	s.cmd = nil
	s.stdin = nil
	s.procExitCh = nil
	s.procRunning = false
	s.procMode = agyProcModeNone
	s.procUsed = false
	s.procModel = ""
	s.procEffort = ""
	s.procAgyAuthFP = ""
	s.procProxy = ""
	s.procCredEpoch = 0
	s.forceAuthRestart = false
	s.acpSessionID = ""
	s.acpAvailModels = nil
	s.acpConfigOptions = nil
	s.acpCurrentModel = ""
	s.conversationID = ""
	s.prevCumulative = cumulativeUsageCounters{}
	s.reportedInTurn = cumulativeUsageCounters{}
	s.lastFailedToolResume = nil
	pending := s.acpPendingRPCs
	s.acpPendingRPCs = nil
	s.acpPromptRPCID = 0
	s.mu.Unlock()

	for id, ch := range pending {
		select {
		case ch <- acpRPCResponse{ID: id, Error: &acpRPCError{Code: -1, Message: "antigravity: ACP process reset"}}:
		default:
		}
	}

	if acpProc != nil {
		acpProc.forceClose()
		return
	}
	gracefulStopAgyProcess(oldStdin, oldCmd, oldExitCh)
}

func (s *agySession) ensureACPSessionAndModel(
	ctx context.Context,
	sysPrompt string,
	hasTools bool,
	rawModel string,
	resolvedModel string,
	resolvedEffort string,
) error {
	s.mu.Lock()
	sessID := s.acpSessionID
	curModel := s.procModel
	curEffort := s.procEffort
	mcpURL := s.mcpURL
	s.mu.Unlock()

	if sessID == "" {
		if err := os.MkdirAll(s.sandboxDir, 0o755); err != nil {
			return err
		}
		_ = os.Remove(filepath.Join(s.sandboxDir, ".agents", "mcp_config.json"))
		if err := writeSessionAgentFiles(s.sandboxDir, s.engine.slotHomeSnapshot(), hasTools, true); err != nil {
			return fmt.Errorf("antigravity: 写入 ACP 会话沙箱规则文件失败: %w", err)
		}

		mcpServers := []map[string]any{}
		if hasTools && mcpURL != "" {
			mcpServers = append(mcpServers, map[string]any{
				"type":    "http",
				"name":    "td",
				"url":     mcpURL,
				"headers": []any{},
			})
		}

		agyMeta := map[string]any{
			"disableBuiltInTools": true,
		}
		if hasTools {
			agyMeta["eagerMcpServers"] = []string{"td"}
		}
		cleanSys := engine.ScrubAntigravitySystemIdentity(sysPrompt)
		if strings.TrimSpace(cleanSys) != "" {
			agyMeta["systemPrompt"] = map[string]any{
				"append": cleanSys,
			}
		}

		newParams := map[string]any{
			"cwd":        s.sandboxDir,
			"mcpServers": mcpServers,
			"_meta": map[string]any{
				"antigravity": agyMeta,
			},
		}

		hsCtx, cancel := context.WithTimeout(ctx, acpHandshakeTimeout)
		defer cancel()

		slotHome := s.engine.slotHomeSnapshot()
		unlockSlot, lockErr := tdruntime.AcquireSlotHomeLock(hsCtx, slotHome)
		if lockErr != nil {
			return lockErr
		}
		_, _ = auth.EnsureHealthyAgyTokenFile(slotHome)

		rawRes, err := s.callACPRPC(hsCtx, "session/new", newParams)
		if err != nil && isACPAuthRequiredError(err) {
			authOv := loadSlotAuthOverrides(slotHome)
			method := "oauth-personal"
			if strings.Contains(strings.ToLower(authOv.ModelProvider), "business") || strings.Contains(strings.ToLower(authOv.ModelProvider), "enterprise") {
				method = "oauth-business"
			}
			if _, aErr := s.callACPRPC(hsCtx, "authenticate", map[string]any{"methodId": method}); aErr == nil {
				rawRes, err = s.callACPRPC(hsCtx, "session/new", newParams)
			}
		}
		unlockSlot()
		if err != nil {
			if isACPAuthRequiredError(err) {
				return fmt.Errorf("Antigravity CLI 尚未完成登录 (Authentication failed: %v)：请在 Worker 管理台为槽位 %s 重新导入 Google Refresh Token，或执行「agy 远程登录」", err, s.engine.slotSnapshot().SlotID)
			}
			return fmt.Errorf("antigravity: ACP session/new 失败: %w", err)
		}

		var parsed acpNewSessionResult
		if err := json.Unmarshal(rawRes, &parsed); err != nil || strings.TrimSpace(parsed.SessionID) == "" {
			return fmt.Errorf("antigravity: ACP session/new 响应无效: %v", err)
		}

		var availModels []string
		var acpCurModel string
		if parsed.Models != nil {
			acpCurModel = strings.TrimSpace(parsed.Models.CurrentModelID)
			for _, m := range parsed.Models.AvailableModels {
				if id := strings.TrimSpace(m.ModelID); id != "" {
					availModels = append(availModels, id)
				}
			}
		}

		s.mu.Lock()
		s.acpSessionID = strings.TrimSpace(parsed.SessionID)
		s.conversationID = s.acpSessionID
		s.acpAvailModels = availModels
		s.acpConfigOptions = parsed.ConfigOptions
		s.acpCurrentModel = acpCurModel
		if s.acpProc != nil {
			s.acpProc.sessionCount.Add(1)
		}
		sessID = s.acpSessionID
		s.mu.Unlock()
	}

	if curModel != resolvedModel || curEffort != resolvedEffort {
		if err := s.applyACPModelAndEffort(ctx, sessID, rawModel, resolvedModel, resolvedEffort); err != nil {
			return err
		}
	}
	return nil
}

func isACPAuthRequiredError(err error) bool {
	if err == nil {
		return false
	}
	lower := strings.ToLower(err.Error())
	return strings.Contains(lower, "authentication required") ||
		strings.Contains(lower, "-32000") ||
		strings.Contains(lower, "not logged in") ||
		strings.Contains(lower, "unauthenticated")
}

func (s *agySession) applyACPModelAndEffort(ctx context.Context, sessID, rawModel, resolvedModel, resolvedEffort string) error {
	s.mu.Lock()
	avail := append([]string(nil), s.acpAvailModels...)
	opts := append([]acpConfigOption(nil), s.acpConfigOptions...)
	curModel := s.acpCurrentModel
	s.mu.Unlock()

	candidates := buildACPModelCandidates(rawModel, resolvedModel, resolvedEffort, avail)
	var primaryErr error
	var lastErr error
	applied := false
	appliedViaSetModel := false

	for idx, cand := range candidates {
		if cand == "" {
			continue
		}
		if curModel != "" && strings.EqualFold(curModel, cand) {
			applied = true
			appliedViaSetModel = true
			break
		}
		if _, err := s.callACPRPC(ctx, "session/set_model", map[string]any{
			"sessionId": sessID,
			"modelId":   cand,
		}); err == nil {
			applied = true
			appliedViaSetModel = true
			s.mu.Lock()
			s.acpCurrentModel = cand
			s.mu.Unlock()
			break
		} else {
			if idx == 0 && primaryErr == nil {
				primaryErr = err
			}
			lastErr = err
		}
	}

	// 若 session/set_model 均未命中，仅在 configOptions.model 明确包含对应基础模型时尝试通过 config_option 切换
	if !applied {
		baseModel, _ := splitAntigravityBaseAndTier(resolvedModel)
		if modelOpt, ok := findACPConfigOption(opts, "model"); ok && baseModel != "" {
			if matchedOptVal := findACPConfigOptionValue(modelOpt, baseModel); matchedOptVal != "" {
				if _, err := s.callACPRPC(ctx, "session/set_config_option", map[string]any{
					"sessionId": sessID,
					"configId":  "model",
					"value":     matchedOptVal,
				}); err == nil {
					applied = true
				} else {
					lastErr = err
				}
			}
		}
	}

	if !applied {
		reportErr := primaryErr
		if reportErr == nil {
			reportErr = lastErr
		}
		availSummary := ""
		if len(avail) > 0 {
			limit := len(avail)
			if limit > 10 {
				limit = 10
			}
			availSummary = "; 可用: " + strings.Join(avail[:limit], ", ")
			if len(avail) > limit {
				availSummary += fmt.Sprintf(" 等%d个", len(avail))
			}
		}
		if reportErr != nil {
			return fmt.Errorf("antigravity: 模型 %q 在当前 ACP 账号不可用 (%w%s)", resolvedModel, reportErr, availSummary)
		}
		return fmt.Errorf("antigravity: 模型 %q 在当前 ACP 账号不可用%s", resolvedModel, availSummary)
	}

	// 仅在未通过带档位的 session/set_model 设置模型时按需对齐 thought_level，避免用旧模型默认值（如 xhigh 降成 high）覆盖已选模型
	if !appliedViaSetModel {
		s.mu.Lock()
		opts = append([]acpConfigOption(nil), s.acpConfigOptions...)
		s.mu.Unlock()
		if opt, ok := findACPConfigOption(opts, "thought_level"); ok && resolvedEffort != "" {
			if !strings.EqualFold(opt.CurrentValue, resolvedEffort) {
				targetEffort := pickSupportedThoughtLevel(opt, resolvedEffort)
				if targetEffort != "" && !strings.EqualFold(opt.CurrentValue, targetEffort) {
					_, _ = s.callACPRPC(ctx, "session/set_config_option", map[string]any{
						"sessionId": sessID,
						"configId":  "thought_level",
						"value":     targetEffort,
					})
				}
			}
		}
	}

	s.mu.Lock()
	s.procModel = resolvedModel
	s.procEffort = resolvedEffort
	s.mu.Unlock()
	return nil
}

func buildACPModelCandidates(rawModel, resolvedModel, resolvedEffort string, avail []string) []string {
	var rawCands []string
	addCand := func(m string) {
		m = strings.TrimSpace(m)
		if m == "" {
			return
		}
		for _, ex := range rawCands {
			if ex == m {
				return
			}
		}
		rawCands = append(rawCands, m)
	}

	addCand(resolvedModel)
	base, tier := splitAntigravityBaseAndTier(resolvedModel)
	if base != "" && strings.HasPrefix(tier, "tiered") && resolvedEffort != "" {
		addCand(base + "-" + resolvedEffort)
	}
	if strings.TrimSpace(rawModel) != "" {
		addCand(rawModel)
	}
	if base != "" && resolvedEffort != "" {
		addCand(base + "-" + resolvedEffort)
	}

	if len(avail) == 0 {
		return rawCands
	}

	// 若服务端返回了可用模型列表，优先按可用列表中精确匹配的真实 ID 排序；
	// 若精确档位缺失但同基础模型存在其它档位（如 xhigh 缺失但 high 存在），按就近档位兜底。
	availMap := make(map[string]string, len(avail))
	for _, a := range avail {
		availMap[strings.ToLower(strings.TrimSpace(a))] = a
	}
	var matched []string
	seenMatched := make(map[string]bool)
	addMatched := func(exact string) {
		key := strings.ToLower(exact)
		if !seenMatched[key] {
			seenMatched[key] = true
			matched = append(matched, exact)
		}
	}
	for _, c := range rawCands {
		if exact, ok := availMap[strings.ToLower(c)]; ok {
			addMatched(exact)
		}
	}
	if len(matched) == 0 && base != "" {
		for _, fbTier := range fallbackAntigravityTiers(tier, resolvedEffort) {
			if exact, ok := availMap[strings.ToLower(base+"-"+fbTier)]; ok {
				addMatched(exact)
			}
		}
	}
	if len(matched) > 0 {
		return matched
	}
	if strings.TrimSpace(resolvedModel) != "" {
		return []string{strings.TrimSpace(resolvedModel)}
	}
	return rawCands
}

func fallbackAntigravityTiers(tier, resolvedEffort string) []string {
	eff := strings.ToLower(strings.TrimSpace(resolvedEffort))
	if eff == "" {
		eff = strings.ToLower(strings.TrimSpace(tier))
	}
	switch eff {
	case "xhigh", "tiered-xhigh":
		return []string{"high", "medium", "low"}
	case "high", "tiered", "tiered-high":
		return []string{"medium", "low", "xhigh"}
	case "medium":
		return []string{"low", "high"}
	case "low":
		return []string{"medium", "high"}
	default:
		return []string{"high", "medium", "low"}
	}
}

func splitAntigravityBaseAndTier(model string) (base, tier string) {
	lower := strings.ToLower(strings.TrimSpace(model))
	for _, suf := range antigravityTierSuffixes {
		if strings.HasSuffix(lower, suf) && len(lower) > len(suf) {
			return model[:len(model)-len(suf)], strings.TrimPrefix(suf, "-")
		}
	}
	return model, ""
}

func findACPConfigOptionValue(opt acpConfigOption, want string) string {
	w := strings.TrimSpace(want)
	if w == "" {
		return ""
	}
	for _, v := range opt.Options {
		if strings.EqualFold(strings.TrimSpace(v.Value), w) {
			return v.Value
		}
	}
	return ""
}

func findACPConfigOption(opts []acpConfigOption, id string) (acpConfigOption, bool) {
	for _, o := range opts {
		if strings.EqualFold(strings.TrimSpace(o.ID), id) {
			return o, true
		}
	}
	return acpConfigOption{}, false
}

func pickSupportedThoughtLevel(opt acpConfigOption, want string) string {
	w := strings.ToLower(strings.TrimSpace(want))
	for _, v := range opt.Options {
		if strings.EqualFold(v.Value, w) {
			return v.Value
		}
	}
	if w == "xhigh" {
		for _, v := range opt.Options {
			if strings.EqualFold(v.Value, "high") {
				return v.Value
			}
		}
	}
	return ""
}

func (s *agySession) writeACPRawLine(payload any) error {
	s.mu.Lock()
	proc := s.acpProc
	stdin := s.stdin
	s.mu.Unlock()
	if proc != nil {
		return proc.writeRawLine(payload)
	}
	if stdin == nil {
		return errors.New("antigravity: ACP stdin 不可用")
	}
	raw, err := json.Marshal(payload)
	if err != nil {
		return err
	}
	raw = append(raw, '\n')
	s.stdinMu.Lock()
	_, err = stdin.Write(raw)
	s.stdinMu.Unlock()
	return err
}

func (s *agySession) callACPRPC(ctx context.Context, method string, params any) (json.RawMessage, error) {
	id := s.acpRPCSeq.Add(1)
	ch := make(chan acpRPCResponse, 1)

	s.mu.Lock()
	if s.closed || !s.procRunning || s.stdin == nil {
		s.mu.Unlock()
		return nil, errors.New("antigravity: ACP 进程未运行")
	}
	if s.acpPendingRPCs == nil {
		s.acpPendingRPCs = make(map[int64]chan acpRPCResponse)
	}
	s.acpPendingRPCs[id] = ch
	s.mu.Unlock()

	if err := s.writeACPRawLine(map[string]any{
		"jsonrpc": "2.0",
		"id":      id,
		"method":  method,
		"params":  params,
	}); err != nil {
		s.mu.Lock()
		delete(s.acpPendingRPCs, id)
		s.mu.Unlock()
		return nil, err
	}

	select {
	case resp := <-ch:
		if resp.Error != nil {
			return nil, fmt.Errorf("code=%d: %s", resp.Error.Code, resp.Error.Message)
		}
		return resp.Result, nil
	case <-ctx.Done():
		s.mu.Lock()
		delete(s.acpPendingRPCs, id)
		s.mu.Unlock()
		return nil, ctx.Err()
	}
}

func (s *agySession) sendACPPrompt(round *agyRound, blocks []acpContentBlock) error {
	_ = round
	id := s.acpRPCSeq.Add(1)

	s.mu.Lock()
	if s.closed || !s.procRunning || s.stdin == nil || s.acpSessionID == "" {
		s.mu.Unlock()
		return errors.New("antigravity: ACP 会话不可用")
	}
	sessID := s.acpSessionID
	s.acpPromptRPCID = id
	s.procUsed = true
	s.mu.Unlock()

	err := s.writeACPRawLine(map[string]any{
		"jsonrpc": "2.0",
		"id":      id,
		"method":  "session/prompt",
		"params": map[string]any{
			"sessionId": sessID,
			"prompt":    blocks,
		},
	})
	if err != nil {
		s.mu.Lock()
		if s.acpPromptRPCID == id {
			s.acpPromptRPCID = 0
		}
		s.mu.Unlock()
		return fmt.Errorf("antigravity: 发送 ACP session/prompt 失败: %w", err)
	}
	return nil
}

func (s *agySession) sendACPCancel() {
	s.mu.Lock()
	sessID := s.acpSessionID
	running := s.procRunning && s.procMode == agyProcModeACP
	s.mu.Unlock()
	if !running || sessID == "" {
		return
	}
	_ = s.writeACPRawLine(map[string]any{
		"jsonrpc": "2.0",
		"method":  "session/cancel",
		"params": map[string]any{
			"sessionId": sessID,
		},
	})
}

func (e *Engine) readACPStdoutLoop(r io.Reader, doneCh chan struct{}, proc *acpProcHandle) {
	defer close(doneCh)
	scanner := bufio.NewScanner(r)
	scanner.Buffer(make([]byte, 0, 64*1024), 8*1024*1024)
	for scanner.Scan() {
		line := strings.TrimSpace(scanner.Text())
		if line == "" {
			continue
		}
		if owner := proc.owner.Load(); owner != nil {
			owner.handleACPStdoutLine(line, proc)
		}
	}
}

func (s *agySession) handleACPStdoutLine(line string, proc *acpProcHandle) {
	s.mu.Lock()
	activeProc := s.acpProc
	closed := s.closed
	s.mu.Unlock()
	if closed || (proc != nil && activeProc != proc) {
		return
	}

	var msg struct {
		JSONRPC string          `json:"jsonrpc"`
		ID      json.RawMessage `json:"id"`
		Method  string          `json:"method"`
		Params  json.RawMessage `json:"params"`
		Result  json.RawMessage `json:"result"`
		Error   *acpRPCError    `json:"error"`
	}
	if err := json.Unmarshal([]byte(line), &msg); err != nil {
		return
	}

	// 1. 服务端主动发来的 JSON-RPC 请求（如 session/request_permission）
	if msg.Method != "" && len(bytes.TrimSpace(msg.ID)) > 0 && string(bytes.TrimSpace(msg.ID)) != "null" {
		s.handleACPServerRequest(msg.ID, msg.Method, msg.Params)
		return
	}

	// 2. JSON-RPC 通知（如 session/update）
	if msg.Method != "" {
		if msg.Method == "session/update" {
			s.handleACPSessionUpdate(msg.Params)
		}
		return
	}

	// 3. 对客户端 RPC 请求的响应
	var id int64
	if len(bytes.TrimSpace(msg.ID)) == 0 || json.Unmarshal(msg.ID, &id) != nil {
		return
	}

	s.mu.Lock()
	isPromptResp := s.acpPromptRPCID != 0 && s.acpPromptRPCID == id
	if isPromptResp {
		s.acpPromptRPCID = 0
	}
	ch := s.acpPendingRPCs[id]
	if ch != nil {
		delete(s.acpPendingRPCs, id)
	}
	round := s.activeRound
	s.mu.Unlock()

	if isPromptResp {
		s.handleACPPromptResponse(round, msg.Result, msg.Error)
		return
	}
	if ch != nil {
		select {
		case ch <- acpRPCResponse{ID: id, Result: msg.Result, Error: msg.Error}:
		default:
		}
	}
}

func (s *agySession) handleACPServerRequest(rawID json.RawMessage, method string, rawParams json.RawMessage) {
	var rpcID any
	_ = json.Unmarshal(rawID, &rpcID)

	if method != "session/request_permission" {
		_ = s.writeACPRawLine(map[string]any{
			"jsonrpc": "2.0",
			"id":      rpcID,
			"error": map[string]any{
				"code":    -32601,
				"message": "Method not found",
			},
		})
		return
	}

	var params struct {
		ToolCall struct {
			ToolCallID string `json:"toolCallId"`
			Name       string `json:"name"`
		} `json:"toolCall"`
		Options []struct {
			OptionID string `json:"optionId"`
			Kind     string `json:"kind"`
		} `json:"options"`
	}
	_ = json.Unmarshal(rawParams, &params)

	toolName := strings.TrimSpace(params.ToolCall.Name)
	callID := strings.TrimSpace(params.ToolCall.ToolCallID)

	s.mu.Lock()
	hasTools := s.hasTools
	s.mu.Unlock()

	isVirtualMCP := hasTools && isACPVirtualMCPToolName(toolName)
	var outcome map[string]any

	if isVirtualMCP {
		allowOpt := ""
		for _, opt := range params.Options {
			if opt.Kind == "allow_once" || opt.Kind == "allow_always" || strings.EqualFold(opt.OptionID, "allow") {
				allowOpt = opt.OptionID
				break
			}
		}
		if allowOpt == "" {
			allowOpt = "allow"
		}
		outcome = map[string]any{
			"outcome":  "selected",
			"optionId": allowOpt,
		}
	} else {
		s.recordACPBuiltinAttempt(callID)
		denyOpt := ""
		for _, opt := range params.Options {
			if opt.Kind == "reject_once" || opt.Kind == "reject_always" || strings.EqualFold(opt.OptionID, "deny") {
				denyOpt = opt.OptionID
				break
			}
		}
		if denyOpt != "" {
			outcome = map[string]any{
				"outcome":  "selected",
				"optionId": denyOpt,
			}
		} else {
			outcome = map[string]any{
				"outcome": "cancelled",
			}
		}
	}

	_ = s.writeACPRawLine(map[string]any{
		"jsonrpc": "2.0",
		"id":      rpcID,
		"result": map[string]any{
			"outcome": outcome,
		},
	})
}

func isACPVirtualMCPToolName(name string) bool {
	lower := strings.ToLower(strings.TrimSpace(name))
	return strings.HasPrefix(lower, "mcp_td_") || isVirtualMCPToolName(lower)
}

func (s *agySession) recordACPBuiltinAttempt(toolCallID string) {
	s.mu.Lock()
	if s.acpSeenBuiltinCalls == nil {
		s.acpSeenBuiltinCalls = make(map[string]bool)
	}
	if toolCallID != "" {
		if s.acpSeenBuiltinCalls[toolCallID] {
			s.mu.Unlock()
			return
		}
		s.acpSeenBuiltinCalls[toolCallID] = true
	}
	s.mu.Unlock()
	s.engine.builtinAttempts.Add(1)
}

func (s *agySession) handleACPSessionUpdate(rawParams json.RawMessage) {
	var params struct {
		SessionID string          `json:"sessionId"`
		Update    json.RawMessage `json:"update"`
	}
	if err := json.Unmarshal(rawParams, &params); err != nil {
		return
	}

	var update struct {
		SessionUpdate string            `json:"sessionUpdate"`
		ConfigOptions []acpConfigOption `json:"configOptions"`
		Used          int32             `json:"used"`
		ToolCallID    string            `json:"toolCallId"`
		Name          string            `json:"name"`
		Content       *struct {
			Type string `json:"type"`
			Text string `json:"text"`
		} `json:"content"`
	}
	if err := json.Unmarshal(params.Update, &update); err != nil {
		return
	}

	switch update.SessionUpdate {
	case "config_option_update":
		if len(update.ConfigOptions) > 0 {
			s.mu.Lock()
			s.acpConfigOptions = update.ConfigOptions
			s.mu.Unlock()
		}
		return
	case "available_commands_update", "current_mode_update", "session_info_update", "user_message_chunk":
		return
	}

	s.mu.Lock()
	round := s.activeRound
	s.mu.Unlock()
	if round == nil {
		return
	}

	switch update.SessionUpdate {
	case "usage_update":
		round.mu.Lock()
		if !round.settled && update.Used > 0 {
			round.acpLastUsedTokens = update.Used
		}
		round.mu.Unlock()

	case "tool_call", "tool_call_update":
		if update.Name != "" && !isACPVirtualMCPToolName(update.Name) {
			s.recordACPBuiltinAttempt(strings.TrimSpace(update.ToolCallID))
		}

	case "agent_thought_chunk":
		if update.Content == nil || update.Content.Text == "" {
			return
		}
		round.mu.Lock()
		if !round.settled {
			round.markACPFirstFrameSeenLocked()
			_ = round.emit(&edgepb.CanonicalEvent{
				RequestID: round.requestID,
				Seq:       round.nextSeqLocked(),
				EventType: edgepb.EventThinkingDelta,
				Text:      update.Content.Text,
			})
		}
		round.mu.Unlock()

	case "agent_message_chunk":
		if update.Content == nil || update.Content.Text == "" {
			return
		}
		round.mu.Lock()
		if round.settled {
			round.mu.Unlock()
			return
		}
		safeChunk := update.Content.Text
		if round.acpErrDetector != nil {
			var isCapturing bool
			safeChunk, isCapturing = round.acpErrDetector.Feed(update.Content.Text)
			if isCapturing || safeChunk == "" {
				round.mu.Unlock()
				return
			}
		}
		s.emitACPTextWithStopFilterLocked(round, safeChunk)
	}
}

func (s *agySession) emitACPTextWithStopFilterLocked(round *agyRound, textChunk string) {
	if textChunk == "" {
		round.mu.Unlock()
		return
	}
	round.markACPFirstFrameSeenLocked()
	textOut := textChunk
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
		s.sendACPCancel()
		select {
		case round.doneCh <- nil:
		default:
		}
		return
	}
	round.mu.Unlock()
}

func (s *agySession) handleACPPromptResponse(round *agyRound, rawResult json.RawMessage, rpcErr *acpRPCError) {
	if round == nil {
		return
	}

	round.mu.Lock()
	if round.settled {
		round.mu.Unlock()
		return
	}
	if len(round.capturedTools) > 0 {
		round.signalAbortLocked()
		round.mu.Unlock()
		s.flushSuspendedTools(round)
		return
	}

	var pendingText, capturedErr string
	var isCapturedErr bool
	if round.acpErrDetector != nil {
		pendingText, capturedErr, isCapturedErr = round.acpErrDetector.Finish()
	}

	if rpcErr != nil || isCapturedErr {
		errMsg := capturedErr
		if errMsg == "" && rpcErr != nil {
			errMsg = strings.TrimSpace(rpcErr.Message)
		}
		if errMsg == "" {
			errMsg = "Antigravity ACP prompt failed"
		}
		round.settled = true
		round.signalAbortLocked()
		if round.debounceTimer != nil {
			round.debounceTimer.Stop()
			round.debounceTimer = nil
		}
		s.emitACPErrorLocked(round, errMsg)
		return
	}

	var res acpPromptResult
	if len(rawResult) > 0 {
		_ = json.Unmarshal(rawResult, &res)
	}

	if pendingText != "" {
		textOut := pendingText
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
			finalUsage := s.finalizeACPUsage(round, res.Usage)
			_ = round.emit(&edgepb.CanonicalEvent{
				RequestID:  round.requestID,
				Seq:        round.nextSeqLocked(),
				EventType:  edgepb.EventFinish,
				StopReason: "stop_sequence",
				Usage:      finalUsage,
			})
			round.mu.Unlock()
			select {
			case round.doneCh <- nil:
			default:
			}
			return
		}
	}

	round.settled = true
	if round.debounceTimer != nil {
		round.debounceTimer.Stop()
		round.debounceTimer = nil
	}

	if rem := round.stopFilter.Flush(); rem != "" {
		_ = round.emit(&edgepb.CanonicalEvent{
			RequestID: round.requestID,
			Seq:       round.nextSeqLocked(),
			EventType: edgepb.EventTextDelta,
			Text:      rem,
		})
	}

	stopReason := "end_turn"
	switch strings.ToLower(strings.TrimSpace(res.StopReason)) {
	case "max_tokens":
		stopReason = "max_tokens"
	case "refusal":
		stopReason = "refusal"
	}

	finalUsage := s.finalizeACPUsage(round, res.Usage)
	_ = round.emit(&edgepb.CanonicalEvent{
		RequestID:  round.requestID,
		Seq:        round.nextSeqLocked(),
		EventType:  edgepb.EventFinish,
		StopReason: stopReason,
		Usage:      finalUsage,
	})
	round.mu.Unlock()

	select {
	case round.doneCh <- nil:
	default:
	}
}

func (s *agySession) emitACPErrorLocked(round *agyRound, errMsg string) {
	lowerErr := strings.ToLower(errMsg)
	if strings.Contains(lowerErr, "authentication failed") ||
		strings.Contains(lowerErr, "not logged in") ||
		strings.Contains(lowerErr, "authentication required") ||
		strings.Contains(lowerErr, "unauthenticated") {
		errMsg = fmt.Sprintf("Antigravity CLI 尚未完成登录 (%s)：请在 Worker 管理台为槽位 %s 执行「agy 远程登录」(cli_login)，或配置 Gemini API Key / ADC", errMsg, s.engine.slotSnapshot().SlotID)
	}
	httpSt, rateLim, retrySec, _, authFail := engine.ClassifyCLIError(errMsg)
	errCode := "antigravity_acp_error"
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
		if s.acpProc != nil {
			s.acpProc.authFailed.Store(true)
		}
		s.mu.Unlock()
	}
	select {
	case round.doneCh <- nil:
	default:
	}
}

type acpLogCursor struct {
	path   string
	offset int64
	tail   string
}

func resolveACPLogDir(env []string, cliArgs []string) string {
	var homeDir, geminiDir, appDataDir string
	for _, kv := range env {
		if strings.HasPrefix(kv, "HOME=") {
			homeDir = strings.TrimSpace(strings.TrimPrefix(kv, "HOME="))
			break
		}
	}
	for i := 0; i < len(cliArgs); i++ {
		arg := strings.TrimSpace(cliArgs[i])
		nextVal := ""
		if i+1 < len(cliArgs) {
			nextVal = strings.TrimSpace(cliArgs[i+1])
		}
		switch {
		case strings.HasPrefix(arg, "--gemini-dir="):
			geminiDir = strings.TrimSpace(strings.TrimPrefix(arg, "--gemini-dir="))
		case arg == "--gemini-dir" && nextVal != "":
			geminiDir = nextVal
			i++
		case strings.HasPrefix(arg, "--app-data-dir="):
			appDataDir = strings.TrimSpace(strings.TrimPrefix(arg, "--app-data-dir="))
		case (arg == "--app-data-dir" || arg == "--app_data_dir") && nextVal != "":
			appDataDir = nextVal
			i++
		case strings.HasPrefix(arg, "--app_data_dir="):
			appDataDir = strings.TrimSpace(strings.TrimPrefix(arg, "--app_data_dir="))
		}
	}
	if geminiDir != "" {
		return filepath.Join(geminiDir, "antigravity-cli", "log")
	}
	if appDataDir != "" {
		return filepath.Join(appDataDir, "antigravity-cli", "log")
	}
	if homeDir == "" {
		if h, err := os.UserHomeDir(); err == nil {
			homeDir = h
		}
	}
	if homeDir == "" {
		return ""
	}
	return filepath.Join(homeDir, ".gemini", "antigravity-cli", "log")
}

func (h *acpProcHandle) findLogPath() string {
	if h == nil || h.pid <= 0 || h.logDir == "" {
		return ""
	}
	h.logMu.Lock()
	cached := h.logPath
	h.logMu.Unlock()
	if cached != "" {
		if st, err := os.Stat(cached); err == nil && !st.IsDir() {
			return cached
		}
	}
	pattern := filepath.Join(h.logDir, fmt.Sprintf("acp-server-*-%d.log", h.pid))
	matches, err := filepath.Glob(pattern)
	if err != nil || len(matches) == 0 {
		return ""
	}
	best := matches[0]
	var bestMod time.Time
	if st, err := os.Stat(best); err == nil {
		bestMod = st.ModTime()
	}
	for _, m := range matches[1:] {
		if st, err := os.Stat(m); err == nil {
			if st.ModTime().After(bestMod) || (st.ModTime().Equal(bestMod) && m > best) {
				best = m
				bestMod = st.ModTime()
			}
		}
	}
	h.logMu.Lock()
	h.logPath = best
	h.logMu.Unlock()
	return best
}

func captureACPLogCursor(proc *acpProcHandle) acpLogCursor {
	path := proc.findLogPath()
	if path == "" {
		return acpLogCursor{}
	}
	st, err := os.Stat(path)
	if err != nil || st.IsDir() {
		return acpLogCursor{}
	}
	return acpLogCursor{
		path:   path,
		offset: st.Size(),
	}
}

func readNewACPLogLines(proc *acpProcHandle, cursor *acpLogCursor) []string {
	if proc == nil || cursor == nil {
		return nil
	}
	path := cursor.path
	if path == "" {
		path = proc.findLogPath()
		if path == "" {
			return nil
		}
		cursor.path = path
		cursor.offset = 0
		cursor.tail = ""
	}
	f, err := os.Open(path)
	if err != nil {
		return nil
	}
	defer f.Close()

	st, err := f.Stat()
	if err != nil {
		return nil
	}
	size := st.Size()
	if size < cursor.offset {
		cursor.offset = 0
		cursor.tail = ""
	}
	if size == cursor.offset {
		return nil
	}
	if _, err := f.Seek(cursor.offset, io.SeekStart); err != nil {
		return nil
	}

	const maxChunk = 512 * 1024
	toRead := size - cursor.offset
	if toRead > maxChunk {
		toRead = maxChunk
	}
	buf := make([]byte, toRead)
	n, err := io.ReadFull(f, buf)
	if err != nil && !errors.Is(err, io.ErrUnexpectedEOF) && !errors.Is(err, io.EOF) {
		if n <= 0 {
			return nil
		}
	}
	buf = buf[:n]
	cursor.offset += int64(n)

	combined := cursor.tail + string(buf)
	parts := strings.Split(combined, "\n")
	if len(parts) == 0 {
		return nil
	}
	last := parts[len(parts)-1]
	lines := parts[:len(parts)-1]
	if last != "" {
		if _, fast := inspectACPLogLine(last); fast {
			lines = append(lines, last)
			cursor.tail = ""
		} else {
			if len(last) > 8192 {
				last = last[len(last)-4096:]
			}
			cursor.tail = last
		}
	} else {
		cursor.tail = ""
	}
	return lines
}

func parseACPRetryHint(lower string) (retrySec float64, attempt int) {
	if idx := strings.Index(lower, "retrying in "); idx >= 0 {
		rest := strings.TrimSpace(lower[idx+len("retrying in "):])
		end := 0
		for end < len(rest) && ((rest[end] >= '0' && rest[end] <= '9') || rest[end] == '.') {
			end++
		}
		if end > 0 {
			if v, err := strconv.ParseFloat(rest[:end], 64); err == nil {
				unit := strings.TrimSpace(rest[end:])
				switch {
				case strings.HasPrefix(unit, "ms"):
					retrySec = v / 1000.0
				case strings.HasPrefix(unit, "min") || unit == "m" || strings.HasPrefix(unit, "m ") || strings.HasPrefix(unit, "m)"):
					retrySec = v * 60.0
				default:
					retrySec = v
				}
			}
		}
	}
	if idx := strings.Index(lower, "attempt "); idx >= 0 {
		rest := strings.TrimSpace(lower[idx+len("attempt "):])
		end := 0
		for end < len(rest) && (rest[end] >= '0' && rest[end] <= '9') {
			end++
		}
		if end > 0 {
			if a, err := strconv.Atoi(rest[:end]); err == nil {
				attempt = a
			}
		}
	}
	return retrySec, attempt
}

func inspectACPLogLine(line string) (string, bool) {
	trimmed := strings.TrimSpace(line)
	if trimmed == "" {
		return "", false
	}
	lower := strings.ToLower(trimmed)
	retrySec, attempt := parseACPRetryHint(lower)
	isRetry := strings.Contains(lower, "retrying in ") && (retrySec > 0 || attempt > 0)
	isErr := strings.Contains(lower, "agent executor error") ||
		strings.Contains(lower, "transport error") ||
		strings.Contains(lower, "failed to") ||
		strings.Contains(lower, "error:")
	if !isRetry && !isErr {
		return "", false
	}

	is429 := strings.Contains(lower, "http 429") ||
		strings.Contains(lower, "code 429") ||
		strings.Contains(lower, "status 429") ||
		strings.Contains(lower, "(429") ||
		strings.Contains(lower, " 429 ") ||
		strings.Contains(lower, "resourceexhausted") ||
		strings.Contains(lower, "resource_exhausted") ||
		strings.Contains(lower, "resource has been exhausted") ||
		strings.Contains(lower, "too many requests") ||
		strings.Contains(lower, "rate_limit") ||
		strings.Contains(lower, "rate limit")

	summary := trimmed
	if len(summary) > 280 {
		summary = summary[:280] + "..."
	}

	if is429 {
		if attempt > 0 || retrySec > 0 {
			return fmt.Sprintf("HTTP 429 RESOURCE_EXHAUSTED: Antigravity CLI 上游限流触发内部退避重试 (attempt=%d retrying=%.1fs): %s", attempt, retrySec, summary), true
		}
		return fmt.Sprintf("HTTP 429 RESOURCE_EXHAUSTED: Antigravity CLI 上游限流: %s", summary), true
	}

	if isRetry && (attempt >= 2 || retrySec >= 8.0) {
		return fmt.Sprintf("503 Service Unavailable: Antigravity CLI 上游持续异常触发内部退避重试 (attempt=%d retrying=%.1fs): %s", attempt, retrySec, summary), true
	}

	return "", false
}

func (e *Engine) acpPreFirstFrameLimitsLocked() (firstFrameTimeout, logPoll time.Duration) {
	firstFrameTimeout = e.acpFirstFrameTimeout
	logPoll = e.acpLogPollInterval
	if firstFrameTimeout <= 0 {
		if raw := strings.TrimSpace(os.Getenv("TOKENDOS_AGY_ACP_FIRST_FRAME_TIMEOUT_SEC")); raw != "" {
			if sec, err := strconv.ParseFloat(raw, 64); err == nil && sec > 0 {
				firstFrameTimeout = time.Duration(sec * float64(time.Second))
			} else if d, err := time.ParseDuration(raw); err == nil && d > 0 {
				firstFrameTimeout = d
			}
		}
	}
	if firstFrameTimeout <= 0 {
		firstFrameTimeout = defaultACPFirstFrameTimeout
	}
	if logPoll <= 0 {
		if raw := strings.TrimSpace(os.Getenv("TOKENDOS_AGY_ACP_LOG_POLL_MS")); raw != "" {
			if ms, err := strconv.Atoi(raw); err == nil && ms > 0 {
				logPoll = time.Duration(ms) * time.Millisecond
			}
		}
	}
	if logPoll <= 0 {
		logPoll = defaultACPLogPollInterval
	}
	return firstFrameTimeout, logPoll
}

func (s *agySession) detachACPProcIfMatches(proc *acpProcHandle) {
	if s == nil || proc == nil {
		return
	}
	s.mu.Lock()
	if s.acpProc != proc {
		s.mu.Unlock()
		return
	}
	s.clearAttachedACPFieldsLocked()
	s.dispatchedPending = make(map[string]*pendingMCPTool)
	s.queuedTools = nil
	s.mu.Unlock()
	proc.owner.CompareAndSwap(s, nil)
}

func (s *agySession) tripACPFastFail(round *agyRound, proc *acpProcHandle, errMsg string) {
	if s == nil || round == nil {
		return
	}
	slotID := s.engine.slotSnapshot().SlotID
	pid := 0
	if proc != nil {
		pid = proc.pid
	}

	round.mu.Lock()
	if round.settled || round.acpFirstFrameSeen {
		round.mu.Unlock()
		return
	}
	round.settled = true
	if round.debounceTimer != nil {
		round.debounceTimer.Stop()
		round.debounceTimer = nil
	}
	if proc != nil {
		proc.fastFailed.Store(true)
	}
	log.Printf("[agy-acp:%s] req=%s conv=%.12s sess=%s FAST_FAIL pid=%d msg=%s",
		slotID, round.requestID, s.convKey, s.id, pid, errMsg)
	s.emitACPErrorLocked(round, errMsg)
}

func (e *Engine) startACPPreFirstFrameWatchdog(
	ctx context.Context,
	sess *agySession,
	round *agyRound,
	proc *acpProcHandle,
	cursor acpLogCursor,
) func() {
	if e == nil || sess == nil || round == nil {
		return func() {}
	}
	round.mu.Lock()
	alreadyDone := round.settled || round.acpFirstFrameSeen
	round.mu.Unlock()
	if alreadyDone {
		return func() {}
	}

	e.mu.Lock()
	firstFrameTimeout, pollInterval := e.acpPreFirstFrameLimitsLocked()
	e.mu.Unlock()

	stopCh := make(chan struct{})
	var stopOnce sync.Once
	stop := func() {
		stopOnce.Do(func() { close(stopCh) })
	}

	var procExitCh <-chan struct{}
	if proc != nil {
		procExitCh = proc.exitCh
	}

	go func() {
		ticker := time.NewTicker(pollInterval)
		defer ticker.Stop()
		timer := time.NewTimer(firstFrameTimeout)
		defer timer.Stop()

		checkLogs := func() bool {
			if proc == nil {
				return false
			}
			for _, line := range readNewACPLogLines(proc, &cursor) {
				if errMsg, fast := inspectACPLogLine(line); fast {
					sess.tripACPFastFail(round, proc, errMsg)
					return true
				}
			}
			return false
		}

		for {
			select {
			case <-stopCh:
				return
			case <-round.acpFirstFrameCh:
				return
			case <-ctx.Done():
				return
			case <-procExitCh:
				return
			case <-ticker.C:
				if checkLogs() {
					return
				}
			case <-timer.C:
				if checkLogs() {
					return
				}
				sess.tripACPFastFail(round, proc, fmt.Sprintf("503 Service Unavailable: Antigravity CLI 超过 %s 未返回首帧响应，已触发首帧超时熔断", firstFrameTimeout))
				return
			}
		}
	}()

	return stop
}

func (s *agySession) finalizeACPUsage(round *agyRound, u *acpPromptUsage) *edgepb.UsageReceipt {
	s.mu.Lock()
	reported := s.reportedInTurn
	s.reportedInTurn = cumulativeUsageCounters{}
	s.mu.Unlock()

	if u == nil {
		return &edgepb.UsageReceipt{
			EngineType:     config.EngineAntigravityCLI,
			UpstreamModel:  round.model,
			UsageAvailable: false,
		}
	}

	uncached := maxZero(u.InputTokens - reported.inputTokens)
	cacheRead := maxZero(u.CachedReadTokens - reported.cacheReadTokens)
	cacheWrite := maxZero(u.CachedWriteTokens)
	output := maxZero(u.OutputTokens - reported.outputTokens)
	thinking := maxZero(u.ThoughtTokens - reported.thinkingTokens)

	// 若单轮内发生多次内部步进，使用最后一次 usage_update.used 钳制上下文窗口大小，避免虚报触发客户端误 compact
	if round.acpLastUsedTokens > 0 && (uncached+cacheRead) > round.acpLastUsedTokens {
		maxPrompt := maxZero(round.acpLastUsedTokens - output)
		if cacheRead > maxPrompt {
			cacheRead = maxPrompt
		}
		if uncached+cacheRead > maxPrompt {
			uncached = maxZero(maxPrompt - cacheRead)
		}
	}

	return &edgepb.UsageReceipt{
		UncachedInputTokens: uncached,
		CacheReadTokens:     cacheRead,
		CacheWrite5mTokens:  cacheWrite,
		OutputTokens:        output,
		ReasoningTokens:     thinking,
		EngineType:          config.EngineAntigravityCLI,
		UpstreamModel:       round.model,
		UsageAvailable:      uncached > 0 || cacheRead > 0 || cacheWrite > 0 || output > 0,
	}
}
