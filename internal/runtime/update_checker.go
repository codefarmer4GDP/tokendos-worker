package runtime

import (
	"context"
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"net/url"
	"os"
	"reflect"
	"runtime"
	"strconv"
	"strings"
	"sync"
	"time"
)

const (
	AntigravityManifestBaseURL    = "https://antigravity-cli-auto-updater-974169037036.us-central1.run.app"
	DefaultUpdateCheckIntervalSec = 6 * 3600
)

// UpdateEndpoints 控制 CLI 运行时上游版本检查端点（便于单元测试覆盖）
type UpdateEndpoints struct {
	NpmmirrorBaseURL           string
	NpmOfficialBaseURL         string
	AntigravityManifestBaseURL string
}

// CheckUpdatesRequest 手动或后台检查 CLI 运行时新版本参数
type CheckUpdatesRequest struct {
	Mirror   string `json:"mirror,omitempty"`
	ProxyURL string `json:"proxy_url,omitempty"`
}

// VendorVersionCheck 单个供应方 CLI 的最新版本检查缓存快照
type VendorVersionCheck struct {
	Vendor        string `json:"vendor"`
	LatestVersion string `json:"latest_version,omitempty"`
	CheckedAt     string `json:"checked_at,omitempty"`
	CheckError    string `json:"check_error,omitempty"`
	Source        string `json:"source,omitempty"`
}

// RuntimeUpdateItem 存在可用新版本的已安装 CLI 摘要项
type RuntimeUpdateItem struct {
	Vendor         string `json:"vendor"`
	DisplayName    string `json:"display_name"`
	CurrentVersion string `json:"current_version"`
	LatestVersion  string `json:"latest_version"`
	Source         string `json:"source,omitempty"`
}

// RuntimeUpdateSummary 供 /api/status 轻量返回的 CLI 运行时更新提示摘要
type RuntimeUpdateSummary struct {
	UpdateCount int                 `json:"update_count"`
	LastCheckAt string              `json:"last_check_at,omitempty"`
	CheckSeq    uint64              `json:"check_seq,omitempty"`
	Updates     []RuntimeUpdateItem `json:"updates,omitempty"`
}

// DetectAllFunc 可注入的本机运行时检测函数（默认 DetectAll）
type DetectAllFunc func(ctx context.Context, baseHome ...string) RuntimesReport

// UpdateChecker 负责定时检查 Codex / Claude Code / Antigravity CLI 最新版本并缓存提示摘要
type UpdateChecker struct {
	checkMu sync.Mutex

	mu          sync.RWMutex
	endpoints   UpdateEndpoints
	detectFn    DetectAllFunc
	defaultMir  string
	defaultPrx  string
	intervalSec int
	checks      map[string]VendorVersionCheck
	lastCheckAt string
	checkSeq    uint64
	lastSummary RuntimeUpdateSummary
}

// NewUpdateChecker 创建默认 CLI 运行时版本检查器
func NewUpdateChecker() *UpdateChecker {
	return &UpdateChecker{
		endpoints: UpdateEndpoints{
			NpmmirrorBaseURL:           NpmRegistryNpmmirror,
			NpmOfficialBaseURL:         NpmRegistryOfficial,
			AntigravityManifestBaseURL: AntigravityManifestBaseURL,
		},
		detectFn:    DetectAll,
		defaultMir:  MirrorNpmmirror,
		intervalSec: DefaultUpdateCheckIntervalSec,
		checks:      make(map[string]VendorVersionCheck),
	}
}

// SetEndpoints 覆盖上游版本检查端点（用于单测或私有镜像）
func (c *UpdateChecker) SetEndpoints(ep UpdateEndpoints) {
	c.mu.Lock()
	defer c.mu.Unlock()
	c.endpoints = ep
}

// SetDetectFunc 覆盖本机运行时探测函数（主要用于单元测试）
func (c *UpdateChecker) SetDetectFunc(fn DetectAllFunc) {
	c.mu.Lock()
	defer c.mu.Unlock()
	if fn != nil {
		c.detectFn = fn
	} else {
		c.detectFn = DetectAll
	}
}

// SetDefaults 更新默认检查镜像、代理与间隔秒数
func (c *UpdateChecker) SetDefaults(mirror, proxyURL string, intervalSec int) {
	c.mu.Lock()
	defer c.mu.Unlock()
	m := strings.ToLower(strings.TrimSpace(mirror))
	if m == MirrorOfficial {
		c.defaultMir = MirrorOfficial
	} else if m == MirrorNpmmirror {
		c.defaultMir = MirrorNpmmirror
	}
	c.defaultPrx = strings.TrimSpace(proxyURL)
	if intervalSec > 0 {
		if intervalSec < 60 {
			intervalSec = 60
		}
		c.intervalSec = intervalSec
	}
}

// CheckAll 执行一次完整的本机探测 + 上游最新版本并发检查，并返回富集后的报告
func (c *UpdateChecker) CheckAll(ctx context.Context, baseHome string, req CheckUpdatesRequest) RuntimesReport {
	c.checkMu.Lock()
	defer c.checkMu.Unlock()

	c.mu.RLock()
	ep := c.endpoints
	detectFn := c.detectFn
	mirror := c.defaultMir
	proxyURL := c.defaultPrx
	c.mu.RUnlock()

	if m := strings.ToLower(strings.TrimSpace(req.Mirror)); m == MirrorNpmmirror || m == MirrorOfficial {
		mirror = m
	}
	if p := strings.TrimSpace(req.ProxyURL); p != "" {
		proxyURL = p
	}
	if detectFn == nil {
		detectFn = DetectAll
	}

	vendors := []string{VendorCodex, VendorClaude, VendorAntigravity}
	results := make(map[string]VendorVersionCheck, len(vendors))
	var resMu sync.Mutex

	var report RuntimesReport
	var wg sync.WaitGroup

	wg.Add(1)
	go func() {
		defer wg.Done()
		report = detectFn(ctx, baseHome)
	}()

	for _, vendor := range vendors {
		v := vendor
		wg.Add(1)
		go func() {
			defer wg.Done()
			vCtx, cancel := context.WithTimeout(ctx, 8*time.Second)
			defer cancel()
			ver, src, err := fetchLatestVendorVersion(vCtx, v, mirror, proxyURL, ep)
			checkedAt := time.Now().Format(time.RFC3339)
			res := VendorVersionCheck{
				Vendor:    v,
				CheckedAt: checkedAt,
				Source:    src,
			}
			if err != nil {
				res.CheckError = err.Error()
			} else {
				res.LatestVersion = ver
			}
			resMu.Lock()
			results[v] = res
			resMu.Unlock()
		}()
	}
	wg.Wait()

	nowStr := time.Now().Format(time.RFC3339)
	c.mu.Lock()
	for v, res := range results {
		if res.CheckError != "" {
			if prev, ok := c.checks[v]; ok && prev.LatestVersion != "" {
				res.LatestVersion = prev.LatestVersion
				if res.Source == "" {
					res.Source = prev.Source
				}
			}
		}
		c.checks[v] = res
	}
	c.lastCheckAt = nowStr
	c.checkSeq++
	enriched := c.enrichReportLocked(report, true)
	c.mu.Unlock()
	return enriched
}

// RefreshLocal 仅重新探测本机已安装 CLI 版本，并结合缓存的上游版本生成报告（不触发网络请求）
func (c *UpdateChecker) RefreshLocal(ctx context.Context, baseHome string) RuntimesReport {
	c.mu.RLock()
	detectFn := c.detectFn
	c.mu.RUnlock()
	if detectFn == nil {
		detectFn = DetectAll
	}
	report := detectFn(ctx, baseHome)
	return c.EnrichReport(report)
}

// EnrichReport 将缓存的最新版本检查结果叠加到本机检测报告上，并同步更新轻量摘要
func (c *UpdateChecker) EnrichReport(report RuntimesReport) RuntimesReport {
	c.mu.Lock()
	defer c.mu.Unlock()
	return c.enrichReportLocked(report, false)
}

// CachedSummary 返回当前缓存的 CLI 更新提示摘要（供 /api/status 无开销返回）
func (c *UpdateChecker) CachedSummary() RuntimeUpdateSummary {
	c.mu.RLock()
	defer c.mu.RUnlock()
	cp := c.lastSummary
	if len(c.lastSummary.Updates) > 0 {
		cp.Updates = make([]RuntimeUpdateItem, len(c.lastSummary.Updates))
		copy(cp.Updates, c.lastSummary.Updates)
	}
	return cp
}

func (c *UpdateChecker) enrichReportLocked(report RuntimesReport, forceBumpSeq bool) RuntimesReport {
	out := report
	entries := make([]RuntimeEntry, len(report.Runtimes))
	copy(entries, report.Runtimes)

	updates := make([]RuntimeUpdateItem, 0, len(entries))
	updateCount := 0
	for i := range entries {
		v := strings.ToLower(strings.TrimSpace(entries[i].Vendor))
		if chk, ok := c.checks[v]; ok {
			entries[i].LatestVersion = chk.LatestVersion
			entries[i].CheckedAt = chk.CheckedAt
			entries[i].CheckError = chk.CheckError
			entries[i].UpdateAvailable = entries[i].Installed &&
				chk.LatestVersion != "" &&
				IsNewerVersion(entries[i].Version, chk.LatestVersion)
		} else {
			entries[i].UpdateAvailable = false
		}
		if entries[i].UpdateAvailable {
			updateCount++
			updates = append(updates, RuntimeUpdateItem{
				Vendor:         entries[i].Vendor,
				DisplayName:    entries[i].DisplayName,
				CurrentVersion: entries[i].Version,
				LatestVersion:  entries[i].LatestVersion,
				Source:         entries[i].Source,
			})
		}
	}

	out.Runtimes = entries
	out.UpdateCount = updateCount
	out.LastUpdateCheckAt = c.lastCheckAt
	out.UpdateCheckIntervalSec = c.intervalSec

	prevUpdates := c.lastSummary.Updates
	prevCount := c.lastSummary.UpdateCount
	if !forceBumpSeq && (prevCount != updateCount || !reflect.DeepEqual(prevUpdates, updates)) {
		c.checkSeq++
	}
	c.lastSummary = RuntimeUpdateSummary{
		UpdateCount: updateCount,
		LastCheckAt: c.lastCheckAt,
		CheckSeq:    c.checkSeq,
		Updates:     updates,
	}
	return out
}

func fetchLatestVendorVersion(ctx context.Context, vendor, mirror, proxyURL string, ep UpdateEndpoints) (string, string, error) {
	client, err := newVersionCheckHTTPClient(proxyURL)
	if err != nil {
		return "", "", err
	}

	switch vendor {
	case VendorCodex, VendorClaude:
		pkg := "@openai/codex"
		if vendor == VendorClaude {
			pkg = "@anthropic-ai/claude-code"
		}
		bases := npmRegistryCandidates(mirror, ep)
		if len(bases) == 0 {
			return "", "", fmt.Errorf("未配置 npm 版本检查源")
		}
		var lastErr error
		for _, base := range bases {
			targetURL := strings.TrimRight(base, "/") + "/" + pkg + "/latest"
			ver, err := fetchJSONVersionField(ctx, client, targetURL)
			if err == nil && ver != "" {
				return ver, base, nil
			}
			lastErr = err
		}
		return "", bases[0], lastErr

	case VendorAntigravity:
		base := strings.TrimRight(strings.TrimSpace(ep.AntigravityManifestBaseURL), "/")
		if base == "" {
			return "", "", fmt.Errorf("未配置 Antigravity 版本检查源")
		}
		targetURL := fmt.Sprintf("%s/manifests/%s.json", base, antigravityManifestPlatform())
		ver, err := fetchJSONVersionField(ctx, client, targetURL)
		if err != nil {
			return "", base, err
		}
		return ver, base, nil

	default:
		return "", "", fmt.Errorf("不支持的 vendor %q", vendor)
	}
}

func npmRegistryCandidates(mirror string, ep UpdateEndpoints) []string {
	npmmirror := strings.TrimRight(strings.TrimSpace(ep.NpmmirrorBaseURL), "/")
	official := strings.TrimRight(strings.TrimSpace(ep.NpmOfficialBaseURL), "/")

	var order []string
	if mirror == MirrorOfficial {
		order = []string{official, npmmirror}
	} else {
		order = []string{npmmirror, official}
	}

	out := make([]string, 0, 2)
	seen := make(map[string]bool, 2)
	for _, base := range order {
		if base == "" || seen[base] {
			continue
		}
		seen[base] = true
		out = append(out, base)
	}
	return out
}

func newVersionCheckHTTPClient(proxyURL string) (*http.Client, error) {
	transport := &http.Transport{
		Proxy: http.ProxyFromEnvironment,
	}
	if p := strings.TrimSpace(proxyURL); p != "" {
		parsed, err := url.Parse(p)
		if err != nil {
			return nil, fmt.Errorf("无效的代理 URL: %w", err)
		}
		transport.Proxy = http.ProxyURL(parsed)
	}
	return &http.Client{
		Transport: transport,
		Timeout:   8 * time.Second,
	}, nil
}

func fetchJSONVersionField(ctx context.Context, client *http.Client, targetURL string) (string, error) {
	req, err := http.NewRequestWithContext(ctx, http.MethodGet, targetURL, nil)
	if err != nil {
		return "", err
	}
	req.Header.Set("Accept", "application/json")
	req.Header.Set("User-Agent", "tokendos-worker/3.0")

	resp, err := client.Do(req)
	if err != nil {
		return "", err
	}
	defer resp.Body.Close()

	if resp.StatusCode < 200 || resp.StatusCode >= 300 {
		return "", fmt.Errorf("HTTP %d (%s)", resp.StatusCode, targetURL)
	}

	body, err := io.ReadAll(io.LimitReader(resp.Body, 1<<20))
	if err != nil {
		return "", err
	}
	var payload struct {
		Version string `json:"version"`
	}
	if err := json.Unmarshal(body, &payload); err != nil {
		return "", fmt.Errorf("解析版本 JSON 失败: %w", err)
	}
	ver := normalizeVersionText(payload.Version)
	if ver == "" {
		return "", fmt.Errorf("上游响应缺少 version 字段")
	}
	return ver, nil
}

func normalizeVersionText(raw string) string {
	s := strings.TrimSpace(raw)
	s = strings.TrimLeft(s, "vV")
	if m := versionRegex.FindString(s); m != "" {
		return m
	}
	return s
}

func antigravityManifestPlatform() string {
	osName := runtime.GOOS
	arch := runtime.GOARCH
	switch osName {
	case "darwin":
		if arch == "arm64" {
			return "darwin_arm64"
		}
		return "darwin_amd64"
	case "windows":
		if arch == "arm64" {
			return "windows_arm64"
		}
		return "windows_amd64"
	default:
		base := "linux_amd64"
		if arch == "arm64" {
			base = "linux_arm64"
		}
		if isMuslLinux() {
			return base + "_musl"
		}
		return base
	}
}

func isMuslLinux() bool {
	if runtime.GOOS != "linux" {
		return false
	}
	for _, p := range []string{"/lib/libc.musl-x86_64.so.1", "/lib/libc.musl-aarch64.so.1"} {
		if _, err := os.Stat(p); err == nil {
			return true
		}
	}
	return false
}

type parsedSemver struct {
	major int
	minor int
	patch int
	pre   []string
}

func parseSemver(raw string) (parsedSemver, bool) {
	s := strings.TrimSpace(raw)
	s = strings.TrimLeft(s, "vV")
	m := versionRegex.FindString(s)
	if m == "" {
		return parsedSemver{}, false
	}
	if plusIdx := strings.IndexByte(m, '+'); plusIdx >= 0 {
		m = m[:plusIdx]
	}
	var pre []string
	if dashIdx := strings.IndexByte(m, '-'); dashIdx >= 0 {
		prePart := m[dashIdx+1:]
		m = m[:dashIdx]
		if prePart != "" {
			pre = strings.Split(prePart, ".")
		}
	}
	parts := strings.Split(m, ".")
	if len(parts) != 3 {
		return parsedSemver{}, false
	}
	maj, err1 := strconv.Atoi(parts[0])
	minV, err2 := strconv.Atoi(parts[1])
	pat, err3 := strconv.Atoi(parts[2])
	if err1 != nil || err2 != nil || err3 != nil {
		return parsedSemver{}, false
	}
	return parsedSemver{
		major: maj,
		minor: minV,
		patch: pat,
		pre:   pre,
	}, true
}

func compareSemver(a, b parsedSemver) int {
	if a.major != b.major {
		if a.major > b.major {
			return 1
		}
		return -1
	}
	if a.minor != b.minor {
		if a.minor > b.minor {
			return 1
		}
		return -1
	}
	if a.patch != b.patch {
		if a.patch > b.patch {
			return 1
		}
		return -1
	}
	if len(a.pre) == 0 && len(b.pre) == 0 {
		return 0
	}
	if len(a.pre) == 0 {
		return 1
	}
	if len(b.pre) == 0 {
		return -1
	}
	n := len(a.pre)
	if len(b.pre) < n {
		n = len(b.pre)
	}
	for i := 0; i < n; i++ {
		pa, pb := a.pre[i], b.pre[i]
		if pa == pb {
			continue
		}
		na, erra := strconv.Atoi(pa)
		nb, errb := strconv.Atoi(pb)
		switch {
		case erra == nil && errb == nil:
			if na > nb {
				return 1
			}
			return -1
		case erra == nil:
			// SemVer 2.0: numeric identifiers have lower precedence than non-numeric
			return -1
		case errb == nil:
			return 1
		default:
			if pa > pb {
				return 1
			}
			return -1
		}
	}
	if len(a.pre) > len(b.pre) {
		return 1
	}
	if len(a.pre) < len(b.pre) {
		return -1
	}
	return 0
}

// IsNewerVersion 判断 latest 是否严格高于 current（均需可解析为语义化版本）
func IsNewerVersion(current, latest string) bool {
	c, ok1 := parseSemver(current)
	l, ok2 := parseSemver(latest)
	if !ok1 || !ok2 {
		return false
	}
	return compareSemver(l, c) > 0
}
