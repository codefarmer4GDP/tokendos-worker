package egress

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"net/url"
	"os"
	"os/exec"
	"strings"
	"sync"
	"time"

	"github.com/codefarmer4GDP/tokendos-worker/internal/config"
	tdruntime "github.com/codefarmer4GDP/tokendos-worker/internal/runtime"
)

const (
	ASNResidential = "RESIDENTIAL"
	ASNDatacenter  = "DATACENTER"
	ASNUnknown     = "UNKNOWN"

	DefaultWindowDuration      = 5 * time.Hour
	DefaultWindow5hTokenBudget = 500000 // 默认 5h 窗口 100% 对应的估算 Token 基准
)

// ProbeResult 出口公网 IP 探测结果（严禁包含明文 IP 或明文代理密码用于跨网上报）
type ProbeResult struct {
	SlotID        string `json:"slot_id"`
	EgressIPHash  string `json:"egress_ip_hash"`
	EgressASNType string `json:"egress_asn_type"`
	ASNOrg        string `json:"asn_org,omitempty"`
	RedactedProxy string `json:"redacted_proxy,omitempty"`
	LatencyMs     int64  `json:"latency_ms"`
}

// HashIP 计算公网 IP 的 SHA-256 hex，避免明文上报用户家庭宽带或住宅代理 IP
func HashIP(ip string) string {
	cleaned := strings.TrimSpace(ip)
	if cleaned == "" {
		return ""
	}
	sum := sha256.Sum256([]byte(cleaned))
	return hex.EncodeToString(sum[:])
}

// RedactProxyURL 抹除代理 URL 中的明文账号密码
func RedactProxyURL(rawURL string) string {
	trimmed := strings.TrimSpace(rawURL)
	if trimmed == "" {
		return "direct"
	}
	u, err := url.Parse(trimmed)
	if err != nil {
		return "invalid-proxy-url"
	}
	if u.User != nil {
		u.User = url.UserPassword("***", "***")
	}
	return u.String()
}

// ClassifyASN 根据 ASN 组织或 ISP 描述粗判出口类型
func ClassifyASN(orgOrISP string) string {
	lower := strings.ToLower(strings.TrimSpace(orgOrISP))
	if lower == "" {
		return ASNUnknown
	}
	datacenterKeywords := []string{
		"amazon", "aws", "ec2", "google cloud", "gcp", "google llc",
		"microsoft", "azure", "digitalocean", "linode", "akamai",
		"vultr", "choopa", "hetzner", "ovh", "alibaba", "aliyun",
		"tencent", "huawei cloud", "oracle cloud", "cloudflare",
		"datacamp", "m247", "contabo", "leaseweb", "equinix",
		"zenlayer", "hostinger", "kamatera", "upcloud", "scaleway",
	}
	for _, kw := range datacenterKeywords {
		if strings.Contains(lower, kw) {
			return ASNDatacenter
		}
	}
	residentialKeywords := []string{
		"telecom", "unicom", "mobile", "comcast", "verizon", "at&t",
		"charter", "spectrum", "cox", "centurylink", "ntt", "kddi",
		"softbank", "deutsche telekom", "vodafone", "orange", "bt ",
		"british telecom", "bell", "rogers", "telus", "broadband",
		"residential", "cable", "fiber", "chinanet", "cmnet",
	}
	for _, kw := range residentialKeywords {
		if strings.Contains(lower, kw) {
			return ASNResidential
		}
	}
	return ASNResidential
}

// ProbeEgress 按槽位配置的代理探测出口 IP 哈希与 ASN 类型
func ProbeEgress(ctx context.Context, slotID, proxyURL, probeEndpoint string) (*ProbeResult, error) {
	start := time.Now()
	transport := &http.Transport{
		Proxy: nil,
	}
	if strings.TrimSpace(proxyURL) != "" {
		parsedProxy, err := url.Parse(strings.TrimSpace(proxyURL))
		if err != nil {
			return nil, fmt.Errorf("egress: 解析槽位 %s 代理地址失败: %v", slotID, RedactProxyURL(proxyURL))
		}
		transport.Proxy = http.ProxyURL(parsedProxy)
	}

	client := &http.Client{
		Transport: transport,
		Timeout:   8 * time.Second,
	}

	endpoint := strings.TrimSpace(probeEndpoint)
	if endpoint == "" {
		endpoint = "https://ipinfo.io/json"
	}

	req, err := http.NewRequestWithContext(ctx, http.MethodGet, endpoint, nil)
	if err != nil {
		return nil, err
	}
	req.Header.Set("User-Agent", "tokendos-worker/2.0")
	req.Header.Set("Accept", "application/json")

	resp, err := client.Do(req)
	if err != nil {
		return nil, fmt.Errorf("egress: 槽位 %s 出口探测请求失败 (%s): %w", slotID, RedactProxyURL(proxyURL), err)
	}
	defer resp.Body.Close()

	body, err := io.ReadAll(io.LimitReader(resp.Body, 16384))
	if err != nil {
		return nil, err
	}
	if resp.StatusCode >= 400 {
		return nil, fmt.Errorf("egress: 探测端点返回 HTTP %d", resp.StatusCode)
	}

	var ipStr, orgStr string
	var parsed map[string]any
	if err := json.Unmarshal(body, &parsed); err == nil {
		if v, ok := parsed["ip"].(string); ok {
			ipStr = v
		} else if v, ok := parsed["query"].(string); ok {
			ipStr = v
		}
		if v, ok := parsed["org"].(string); ok {
			orgStr = v
		} else if v, ok := parsed["isp"].(string); ok {
			orgStr = v
		} else if v, ok := parsed["asn_org"].(string); ok {
			orgStr = v
		}
	} else {
		ipStr = strings.TrimSpace(string(body))
	}

	if ipStr == "" {
		return nil, fmt.Errorf("egress: 未能从探测响应解析出有效 IP")
	}

	asnType := ClassifyASN(orgStr)
	return &ProbeResult{
		SlotID:        slotID,
		EgressIPHash:  HashIP(ipStr),
		EgressASNType: asnType,
		ASNOrg:        orgStr,
		RedactedProxy: RedactProxyURL(proxyURL),
		LatencyMs:     time.Since(start).Milliseconds(),
	}, nil
}

// SlotEgressInfo 用于同 IP 多账号冲突检测的槽位摘要
type SlotEgressInfo struct {
	SlotID       string `json:"slot_id"`
	EngineType   string `json:"engine_type"`
	EgressIPHash string `json:"egress_ip_hash"`
	ASNType      string `json:"asn_type"`
}

// IPConflictWarning 同公网 IP 挂载多同平台账号的风控警告
type IPConflictWarning struct {
	EngineType   string   `json:"engine_type"`
	EgressIPHash string   `json:"egress_ip_hash"`
	SlotIDs      []string `json:"slot_ids"`
	Severity     string   `json:"severity"` // WARN (2个) | HIGH_RISK (>2个)
	Message      string   `json:"message"`
}

// DetectIPConflicts 检测同一出口 IP 哈希下挂载多个同平台订阅账号的聚集风险
func DetectIPConflicts(slots []SlotEgressInfo) []IPConflictWarning {
	type groupKey struct {
		engine string
		ipHash string
	}
	groups := make(map[groupKey][]string)
	var order []groupKey

	for _, s := range slots {
		if s.EgressIPHash == "" || strings.ToUpper(s.EngineType) == config.EngineHTTPPassthrough {
			continue
		}
		k := groupKey{engine: strings.ToUpper(s.EngineType), ipHash: s.EgressIPHash}
		if _, exists := groups[k]; !exists {
			order = append(order, k)
		}
		groups[k] = append(groups[k], s.SlotID)
	}

	var warnings []IPConflictWarning
	for _, k := range order {
		ids := groups[k]
		if len(ids) < 2 {
			continue
		}
		severity := "WARN"
		msg := fmt.Sprintf("同一公网出口 IP (%s...) 挂载了 %d 个 %s 槽位 (%s)，建议配置一账号一独立静态住宅代理",
			shortHash(k.ipHash), len(ids), k.engine, strings.Join(ids, ", "))
		if len(ids) > 2 {
			severity = "HIGH_RISK"
			msg = fmt.Sprintf("【高危封号风险】同一公网出口 IP (%s...) 聚集了 %d 个 %s 槽位 (%s)，已超过同 IP 2 号红线！",
				shortHash(k.ipHash), len(ids), k.engine, strings.Join(ids, ", "))
		}
		warnings = append(warnings, IPConflictWarning{
			EngineType:   k.engine,
			EgressIPHash: k.ipHash,
			SlotIDs:      ids,
			Severity:     severity,
			Message:      msg,
		})
	}
	return warnings
}

func shortHash(h string) string {
	if len(h) > 12 {
		return h[:12]
	}
	return h
}

// --- 5h 滑动窗口软上限计数器 (WindowTracker) ---

type usageSample struct {
	timestamp    time.Time
	tokens       int // 可计费/非缓存读 token（用于估算占比）
	totalTokens  int // 总 token（含缓存读，用于真实用量展示）
	requests     int
	percentDelta float64
}

type slotWindowState struct {
	softCapPercent int
	tokenBudget    int
	cooling        bool
	samples        []usageSample
}

// StatusChangeCallback 当槽位到达软上限进入或退出冷却态时触发（用于推送 SLOT_STATUS_UPDATE）
type StatusChangeCallback func(slotID string, cooling bool, usagePercent float64, reason string)

// WindowTracker 维护各槽位 5 小时滑动窗口用量统计（占比、实际 Token、请求次数）
type WindowTracker struct {
	mu             sync.Mutex
	windowDuration time.Duration
	defaultBudget  int
	nowFunc        func() time.Time
	slots          map[string]*slotWindowState
	onStatusChange StatusChangeCallback
}

func NewWindowTracker(onChange StatusChangeCallback) *WindowTracker {
	return &WindowTracker{
		windowDuration: DefaultWindowDuration,
		defaultBudget:  DefaultWindow5hTokenBudget,
		nowFunc:        time.Now,
		slots:          make(map[string]*slotWindowState),
		onStatusChange: onChange,
	}
}

// SetNowFunc 仅供单元测试注入可控时钟
func (w *WindowTracker) SetNowFunc(fn func() time.Time) {
	w.mu.Lock()
	defer w.mu.Unlock()
	w.nowFunc = fn
}

// ConfigureSlot 初始化或更新槽位的软上限阈值与 5h token 预算
func (w *WindowTracker) ConfigureSlot(slotID string, softCapPercent int, tokenBudget int) {
	w.mu.Lock()
	defer w.mu.Unlock()
	st := w.ensureSlotLocked(slotID, softCapPercent)
	if softCapPercent > 0 {
		st.softCapPercent = softCapPercent
	}
	if tokenBudget > 0 {
		st.tokenBudget = tokenBudget
	}
}

func (w *WindowTracker) ensureSlotLocked(slotID string, softCapPercent int) *slotWindowState {
	st, ok := w.slots[slotID]
	if !ok {
		capPct := softCapPercent
		if capPct <= 0 {
			capPct = config.DefaultSoftCapPercent
		}
		st = &slotWindowState{
			softCapPercent: capPct,
			tokenBudget:    w.defaultBudget,
		}
		w.slots[slotID] = st
	} else if softCapPercent > 0 {
		st.softCapPercent = softCapPercent
	}
	return st
}

func (w *WindowTracker) pruneLocked(st *slotWindowState, now time.Time) (usagePercent float64, billableTokens, totalTokens, requests int64) {
	cutoff := now.Add(-w.windowDuration)
	keep := st.samples[:0]
	var totalPct float64
	budget := st.tokenBudget
	if budget <= 0 {
		budget = w.defaultBudget
	}
	for _, s := range st.samples {
		if !s.timestamp.Before(cutoff) {
			keep = append(keep, s)
			totalPct += s.percentDelta
			if s.tokens > 0 {
				totalPct += (float64(s.tokens) / float64(budget)) * 100.0
				billableTokens += int64(s.tokens)
			}
			tot := s.totalTokens
			if tot < s.tokens {
				tot = s.tokens
			}
			if tot > 0 {
				totalTokens += int64(tot)
			}
			if s.requests > 0 {
				requests += int64(s.requests)
			}
		}
	}
	st.samples = keep
	if totalPct > 100.0 {
		totalPct = 100.0
	}
	return totalPct, billableTokens, totalTokens, requests
}

// RecordTokens 记录单次推理消耗的 token 并评估是否触发 75% 软上限休眠
func (w *WindowTracker) RecordTokens(slotID string, tokens int, softCapPercent int) (usagePercent float64, cooling bool) {
	return w.recordInternal(slotID, tokens, tokens, 1, 0, softCapPercent, time.Time{}, true)
}

// RecordTokenUsage 记录单次推理的非缓存计费 token 与总 token（含缓存读）
func (w *WindowTracker) RecordTokenUsage(slotID string, billableTokens, totalTokens int, softCapPercent int) (usagePercent float64, cooling bool) {
	if totalTokens < billableTokens {
		totalTokens = billableTokens
	}
	return w.recordInternal(slotID, billableTokens, totalTokens, 1, 0, softCapPercent, time.Time{}, true)
}

// ReplayTokenSample 在 Worker 启动时从持久化日志回填近 5 小时历史消耗样本（不触发状态变更事件）
func (w *WindowTracker) ReplayTokenSample(slotID string, billableTokens, totalTokens int, softCapPercent int, ts time.Time) float64 {
	if totalTokens < billableTokens {
		totalTokens = billableTokens
	}
	pct, _ := w.recordInternal(slotID, billableTokens, totalTokens, 1, 0, softCapPercent, ts, false)
	return pct
}

// RecordUsagePercent 直接记录单次推理占 5h 窗口的百分比增量
func (w *WindowTracker) RecordUsagePercent(slotID string, deltaPercent float64, softCapPercent int) (usagePercent float64, cooling bool) {
	return w.recordInternal(slotID, 0, 0, 1, deltaPercent, softCapPercent, time.Time{}, true)
}

func (w *WindowTracker) recordInternal(slotID string, billableTokens, totalTokens, requests int, deltaPercent float64, softCapPercent int, sampleTime time.Time, emitCallback bool) (float64, bool) {
	w.mu.Lock()
	now := w.nowFunc()
	ts := sampleTime
	if ts.IsZero() {
		ts = now
	}
	st := w.ensureSlotLocked(slotID, softCapPercent)
	if !ts.Before(now.Add(-w.windowDuration)) {
		st.samples = append(st.samples, usageSample{
			timestamp:    ts,
			tokens:       billableTokens,
			totalTokens:  totalTokens,
			requests:     requests,
			percentDelta: deltaPercent,
		})
	}
	pct, _, _, _ := w.pruneLocked(st, now)
	prevCooling := st.cooling
	st.cooling = pct >= float64(st.softCapPercent)
	newCooling := st.cooling
	cb := w.onStatusChange
	w.mu.Unlock()

	if emitCallback && cb != nil && newCooling != prevCooling {
		reason := "SOFT_CAP_REACHED"
		if !newCooling {
			reason = "SOFT_CAP_RECOVERED"
		}
		cb(slotID, newCooling, pct, reason)
	}
	return pct, newCooling
}

// Snapshot 查询槽位当前 5h 窗口用量百分比与是否处于软上限冷却中
func (w *WindowTracker) Snapshot(slotID string) (usagePercent float64, cooling bool) {
	pct, cooling, _, _, _ := w.DetailedSnapshot(slotID)
	return pct, cooling
}

// DetailedSnapshot 查询槽位近 5h 窗口百分比、冷却状态与实际累计 Token / 请求次数
func (w *WindowTracker) DetailedSnapshot(slotID string) (usagePercent float64, cooling bool, billableTokens, totalTokens, requests int64) {
	w.mu.Lock()
	now := w.nowFunc()
	st, ok := w.slots[slotID]
	if !ok {
		w.mu.Unlock()
		return 0, false, 0, 0, 0
	}
	pct, billable, total, reqs := w.pruneLocked(st, now)
	prevCooling := st.cooling
	st.cooling = pct >= float64(st.softCapPercent)
	newCooling := st.cooling
	cb := w.onStatusChange
	w.mu.Unlock()

	if cb != nil && newCooling != prevCooling {
		reason := "SOFT_CAP_RECOVERED"
		if newCooling {
			reason = "SOFT_CAP_REACHED"
		}
		cb(slotID, newCooling, pct, reason)
	}
	return pct, newCooling, billable, total, reqs
}

// ResetSlot 清空指定槽位的本地 5h 用量估算记录并复位冷却标志
func (w *WindowTracker) ResetSlot(slotID string) {
	w.mu.Lock()
	defer w.mu.Unlock()
	if st, ok := w.slots[slotID]; ok && st != nil {
		st.samples = nil
		st.cooling = false
	}
}

// --- Doctor 诊断逻辑 (RunDoctor) ---

// SlotDoctorItem 单槽位诊断结果
type SlotDoctorItem struct {
	SlotID           string   `json:"slot_id"`
	EngineType       string   `json:"engine_type"`
	Enabled          bool     `json:"enabled"`
	CLIBinary        string   `json:"cli_binary"`
	CLIVersion       string   `json:"cli_version"`
	CLIOK            bool     `json:"cli_ok"`
	HomeDir          string   `json:"home_dir"`
	CredentialsFound bool     `json:"credentials_found"`
	RedactedProxy    string   `json:"redacted_proxy"`
	ProxyReachable   bool     `json:"proxy_reachable"`
	EgressIPHash     string   `json:"egress_ip_hash"`
	EgressASNType    string   `json:"egress_asn_type"`
	Warnings         []string `json:"warnings"`
}

// DoctorReport 全局诊断报告
type DoctorReport struct {
	WorkerID         string              `json:"worker_id"`
	CheckedAt        string              `json:"checked_at"`
	Healthy          bool                `json:"healthy"`
	Slots            []SlotDoctorItem    `json:"slots"`
	IPConflictAlerts []IPConflictWarning `json:"ip_conflict_alerts"`
	SummaryText      string              `json:"summary_text"`
}

// RunDoctor 执行一键诊断：检查 CLI 二进制、OAuth 目录/凭据存在性、代理连通性、同 IP 冲突、机房 ASN 风险
func RunDoctor(ctx context.Context, cfg *config.WorkerConfig, probeURL string) (*DoctorReport, error) {
	if cfg == nil {
		return nil, fmt.Errorf("egress: 配置为空")
	}
	cfg.ApplyDefaults()

	report := &DoctorReport{
		WorkerID:  cfg.WorkerID,
		CheckedAt: time.Now().Format(time.RFC3339),
		Healthy:   true,
	}

	var egressInfos []SlotEgressInfo

	for _, slot := range cfg.Slots {
		item := SlotDoctorItem{
			SlotID:        slot.SlotID,
			EngineType:    slot.EngineType,
			Enabled:       slot.Enabled,
			HomeDir:       slot.HomeDir,
			RedactedProxy: RedactProxyURL(slot.ProxyURL),
		}

		// 1. 检查 CLI 二进制或上游地址
		switch slot.EngineType {
		case config.EngineCodexAppServer:
			bin, extraPath, _, _ := tdruntime.ResolveBinary(tdruntime.VendorCodex, slot.CLIBinary)
			item.CLIBinary = bin
			ver, ok := checkCLIVersion(ctx, bin, extraPath)
			item.CLIVersion = ver
			item.CLIOK = ok
			if !ok {
				item.Warnings = append(item.Warnings, fmt.Sprintf("未找到可执行 Codex CLI (%s)", bin))
			}
			item.CredentialsFound = checkCredentialsExist(slot.HomeDir, config.EngineCodexAppServer)
			if !item.CredentialsFound {
				item.Warnings = append(item.Warnings, "未检测到 Codex 登录凭据 (auth.json / config.toml)")
			}

		case config.EngineClaudeCLI:
			bin, extraPath, _, _ := tdruntime.ResolveBinary(tdruntime.VendorClaude, slot.CLIBinary)
			item.CLIBinary = bin
			ver, ok := checkCLIVersion(ctx, bin, extraPath)
			item.CLIVersion = ver
			item.CLIOK = ok
			if !ok {
				item.Warnings = append(item.Warnings, fmt.Sprintf("未找到可执行 Claude CLI (%s)", bin))
			}
			item.CredentialsFound = checkCredentialsExist(slot.HomeDir, config.EngineClaudeCLI)
			if !item.CredentialsFound {
				item.Warnings = append(item.Warnings, "未检测到 Claude 登录凭据 (.claude/settings.json 或 .credentials.json)")
			}

		case config.EngineAntigravityCLI:
			bin, extraPath, _, _ := tdruntime.ResolveBinary(tdruntime.VendorAntigravity, slot.CLIBinary)
			item.CLIBinary = bin
			ver, ok := checkCLIVersion(ctx, bin, extraPath)
			item.CLIVersion = ver
			item.CLIOK = ok
			if !ok {
				item.Warnings = append(item.Warnings, fmt.Sprintf("未找到可执行 Antigravity CLI (%s)", bin))
			}
			item.CredentialsFound = checkCredentialsExist(slot.HomeDir, config.EngineAntigravityCLI)
			if !item.CredentialsFound {
				item.Warnings = append(item.Warnings, "未检测到 Antigravity 登录凭据 (.gemini/antigravity-cli/antigravity-oauth-token(-unified)、settings.json 或 oauth_credentials.json)")
			}

		case config.EngineHTTPPassthrough:
			item.CLIBinary = "HTTP_PASSTHROUGH"
			item.CLIVersion = slot.UpstreamProtocol
			item.CLIOK = strings.TrimSpace(slot.UpstreamBaseURL) != ""
			item.CredentialsFound = true
			if !item.CLIOK {
				item.Warnings = append(item.Warnings, "未配置 upstream_base_url")
			}
		}

		// 2. 探测代理连通性与出口 IP Hash
		probeRes, err := ProbeEgress(ctx, slot.SlotID, slot.ProxyURL, probeURL)
		if err != nil {
			item.ProxyReachable = false
			item.Warnings = append(item.Warnings, fmt.Sprintf("出口连通性探测失败: %v", err))
		} else {
			item.ProxyReachable = true
			item.EgressIPHash = probeRes.EgressIPHash
			item.EgressASNType = probeRes.EgressASNType
			if probeRes.EgressASNType == ASNDatacenter && slot.EngineType != config.EngineHTTPPassthrough {
				item.Warnings = append(item.Warnings, fmt.Sprintf("出口 ASN 疑似数据中心机房 (%s)，订阅号存在风控降权/封号风险，建议使用静态住宅 IP", probeRes.ASNOrg))
			}
			egressInfos = append(egressInfos, SlotEgressInfo{
				SlotID:       slot.SlotID,
				EngineType:   slot.EngineType,
				EgressIPHash: probeRes.EgressIPHash,
				ASNType:      probeRes.EgressASNType,
			})
		}

		if slot.Enabled && (!item.CLIOK || !item.CredentialsFound || !item.ProxyReachable) {
			report.Healthy = false
		}
		report.Slots = append(report.Slots, item)
	}

	report.IPConflictAlerts = DetectIPConflicts(egressInfos)
	for _, alert := range report.IPConflictAlerts {
		if alert.Severity == "HIGH_RISK" {
			report.Healthy = false
		}
	}

	report.SummaryText = formatDoctorSummary(report)
	return report, nil
}

func checkCLIVersion(ctx context.Context, bin, extraPathDir string) (string, bool) {
	path, err := exec.LookPath(bin)
	if err != nil {
		if info, statErr := os.Stat(bin); statErr == nil && !info.IsDir() {
			path = bin
		} else {
			return "未安装", false
		}
	}
	cctx, cancel := context.WithTimeout(ctx, 3*time.Second)
	defer cancel()
	cmd := exec.CommandContext(cctx, path, "--version")
	cmd.Env = tdruntime.InjectExtraPath(os.Environ(), extraPathDir)
	out, err := cmd.CombinedOutput()
	if err != nil {
		return "可执行但获取版本失败", true
	}
	line := strings.TrimSpace(strings.Split(string(out), "\n")[0])
	if line == "" {
		line = "已安装"
	}
	return line, true
}

func checkCredentialsExist(homeDir, engineType string) bool {
	accs, err := config.DiscoverLocalAccounts(homeDir)
	if err != nil {
		return false
	}
	for _, a := range accs {
		if a.EngineType == engineType && len(a.CredentialFiles) > 0 {
			return true
		}
	}
	return false
}

func formatDoctorSummary(r *DoctorReport) string {
	var sb strings.Builder
	statusStr := "健康 (HEALTHY)"
	if !r.Healthy {
		statusStr = "存在异常或风险 (ATTENTION REQUIRED)"
	}
	sb.WriteString(fmt.Sprintf("=== TokenDos Worker 诊断报告 [%s] ===\n", statusStr))
	sb.WriteString(fmt.Sprintf("节点 ID: %s | 检查时间: %s\n", r.WorkerID, r.CheckedAt))
	for _, s := range r.Slots {
		sb.WriteString(fmt.Sprintf("- 槽位 [%s] (%s): CLI=%v(%s) 凭据=%v 出口连通=%v IP哈希=%s ASN=%s 代理=%s\n",
			s.SlotID, s.EngineType, s.CLIOK, s.CLIVersion, s.CredentialsFound, s.ProxyReachable,
			shortHash(s.EgressIPHash), s.EgressASNType, s.RedactedProxy))
		for _, w := range s.Warnings {
			sb.WriteString(fmt.Sprintf("  ⚠ 警告: %s\n", w))
		}
	}
	for _, c := range r.IPConflictAlerts {
		sb.WriteString(fmt.Sprintf("🚨 [%s] %s\n", c.Severity, c.Message))
	}
	return sb.String()
}
