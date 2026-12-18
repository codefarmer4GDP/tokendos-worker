package config

import (
	"crypto/rand"
	"crypto/sha256"
	"encoding/hex"
	"errors"
	"fmt"
	"net"
	"net/url"
	"os"
	"path/filepath"
	"reflect"
	"strings"
	"time"
	"unicode/utf8"

	"gopkg.in/yaml.v3"
)

const (
	MaxSlotTags   = 10
	MaxSlotTagLen = 20
)

const (
	EngineCodexAppServer  = "CODEX_APP_SERVER"
	EngineClaudeCLI       = "CLAUDE_CLI"
	EngineAntigravityCLI  = "ANTIGRAVITY_CLI"
	EngineHTTPPassthrough = "HTTP_PASSTHROUGH"

	TierL0 = "L0"
	TierL1 = "L1"

	DefaultAdminListen           = "127.0.0.1:9528"
	DefaultInferenceListen       = "0.0.0.0:9530"
	DefaultQueueWaitMs           = 3000
	DefaultMaxBodyBytes    int64 = 8 * 1024 * 1024
	DefaultSoftCapPercent        = 75

	RoutingStrategyBalanced   = "balanced"
	RoutingStrategyQuotaFirst = "quota_first"
	RoutingStrategyRoundRobin = "round_robin"
	RoutingStrategySequential = "sequential"

	DefaultQuotaDrainThresholdPct = 98
	DefaultRateLimitCooldownSec   = 120
	DefaultQuotaSyncIntervalSec   = 180
	DefaultMaxFailoverAttempts    = 3
	DefaultUsageRetentionDays     = 90
	DefaultRuntimeCheckIntervalSec = 6 * 3600
)

// ActiveWindowConfig 槽位活跃作息时间窗配置
type ActiveWindowConfig struct {
	Enabled bool     `yaml:"enabled" json:"enabled"`
	Days    []string `yaml:"days" json:"days"`   // 例如 ["Mon","Tue","Wed","Thu","Fri","Sat","Sun"]
	Start   string   `yaml:"start" json:"start"` // 例如 "08:30"
	End     string   `yaml:"end" json:"end"`     // 例如 "23:30"
}

// SlotConfig 单个账号配置（内部保留 slot_id 字段以兼容存量配置与调度路由）
type SlotConfig struct {
	SlotID            string             `yaml:"slot_id" json:"slot_id"`
	Name              string             `yaml:"name,omitempty" json:"name,omitempty"` // 账号展示名称（邮箱或自定义名称）
	EngineType        string             `yaml:"engine_type" json:"engine_type"`       // CODEX_APP_SERVER | CLAUDE_CLI | ANTIGRAVITY_CLI | HTTP_PASSTHROUGH
	HomeDir           string             `yaml:"home_dir" json:"home_dir"`
	ProxyURL          string             `yaml:"proxy_url" json:"proxy_url"`
	Models            []string           `yaml:"models" json:"models"`
	Tags              []string           `yaml:"tags,omitempty" json:"tags,omitempty"`         // 账号自定义标签（最多 10 个，单个 <= 20 字符）
	Priority          int                `yaml:"priority,omitempty" json:"priority,omitempty"` // 路由优先级，数字越小越优先（默认 0）
	SoftCapPercent    int                `yaml:"soft_cap_percent" json:"soft_cap_percent"`
	MaxConcurrency    int                `yaml:"max_concurrency" json:"max_concurrency"`
	ActiveWindow      ActiveWindowConfig `yaml:"active_window" json:"active_window"`
	RhythmJitterMinMs int                `yaml:"rhythm_jitter_min_ms" json:"rhythm_jitter_min_ms"`
	RhythmJitterMaxMs int                `yaml:"rhythm_jitter_max_ms" json:"rhythm_jitter_max_ms"`
	Enabled           bool               `yaml:"enabled" json:"enabled"`
	DisabledReason    string             `yaml:"disabled_reason,omitempty" json:"disabled_reason,omitempty"` // 自动停用原因（如账号封禁/ToS违规）
	FastMode          bool               `yaml:"fast_mode,omitempty" json:"fast_mode,omitempty"` // Codex FAST 模式开关（开启后以 service_tier="fast" 加速推理）
	UpstreamBaseURL   string             `yaml:"upstream_base_url" json:"upstream_base_url"`
	UpstreamAPIKey    string             `yaml:"upstream_api_key" json:"upstream_api_key"`
	UpstreamProtocol  string             `yaml:"upstream_protocol" json:"upstream_protocol"` // OPENAI | ANTHROPIC
	CLIBinary         string             `yaml:"cli_binary" json:"cli_binary"`
	CLIExtraArgs      []string           `yaml:"cli_extra_args" json:"cli_extra_args"`
}

// APIKeyConfig 本地 HTTP 推理端点的 API Key 权限配置（保存明文与 SHA-256 哈希供管理面随时复制与推理端校验）
type APIKeyConfig struct {
	ID             string   `yaml:"id" json:"id"`
	Name           string   `yaml:"name" json:"name"`
	Key            string   `yaml:"key,omitempty" json:"key,omitempty"`
	KeyPrefix      string   `yaml:"key_prefix" json:"key_prefix"`
	KeyHash        string   `yaml:"key_hash" json:"key_hash"`
	Enabled        bool     `yaml:"enabled" json:"enabled"`
	AllowedSlots   []string `yaml:"allowed_slots,omitempty" json:"allowed_slots,omitempty"`
	AllowedEngines []string `yaml:"allowed_engines,omitempty" json:"allowed_engines,omitempty"`
	AllowedModels  []string `yaml:"allowed_models,omitempty" json:"allowed_models,omitempty"`
	MaxConcurrency int      `yaml:"max_concurrency,omitempty" json:"max_concurrency,omitempty"`
	RPM            int      `yaml:"rpm,omitempty" json:"rpm,omitempty"`
	IPAllowlist    []string `yaml:"ip_allowlist,omitempty" json:"ip_allowlist,omitempty"`
	ExpiresAt      string   `yaml:"expires_at,omitempty" json:"expires_at,omitempty"`
	CreatedAt      string   `yaml:"created_at,omitempty" json:"created_at,omitempty"`
}

// RoutingConfig 多账号自动路由与额度自动摘流策略配置
type RoutingConfig struct {
	Strategy                  string `yaml:"strategy,omitempty" json:"strategy,omitempty"`                                           // balanced | quota_first | round_robin | sequential
	StickySession             *bool  `yaml:"sticky_session,omitempty" json:"sticky_session,omitempty"`                               // 是否启用同会话粘滞（默认 true）
	StickyBusyFallback        *bool  `yaml:"sticky_busy_fallback,omitempty" json:"sticky_busy_fallback,omitempty"`                   // 粘滞账号忙时是否自动分流至其他空闲账号（默认 true）
	AutoDrainOnQuotaExhausted *bool  `yaml:"auto_drain_on_quota_exhausted,omitempty" json:"auto_drain_on_quota_exhausted,omitempty"` // 上游额度打满或 429 时自动摘流（默认 true）
	QuotaDrainThresholdPct    int    `yaml:"quota_drain_threshold_pct,omitempty" json:"quota_drain_threshold_pct,omitempty"`         // 触发自动摘流的已用百分比阈值（默认 98）
	RateLimitCooldownSec      int    `yaml:"rate_limit_cooldown_sec,omitempty" json:"rate_limit_cooldown_sec,omitempty"`             // 无明确 reset_at 时的 429 兜底冷却秒数（默认 120）
	QuotaSyncIntervalSec      int    `yaml:"quota_sync_interval_sec,omitempty" json:"quota_sync_interval_sec,omitempty"`             // 后台配额同步间隔秒数（默认 180）
	MaxFailoverAttempts       int    `yaml:"max_failover_attempts,omitempty" json:"max_failover_attempts,omitempty"`                 // 首包前遇限流/鉴权错误的最大无感切号重试次数（默认 3）
}

func boolValPtr(v bool) *bool { return &v }

// ApplyDefaults 填充路由策略默认值
func (r *RoutingConfig) ApplyDefaults() {
	r.Strategy = strings.ToLower(strings.TrimSpace(r.Strategy))
	if r.Strategy == "" {
		r.Strategy = RoutingStrategyBalanced
	}
	if r.StickySession == nil {
		r.StickySession = boolValPtr(true)
	}
	if r.StickyBusyFallback == nil {
		r.StickyBusyFallback = boolValPtr(true)
	}
	if r.AutoDrainOnQuotaExhausted == nil {
		r.AutoDrainOnQuotaExhausted = boolValPtr(true)
	}
	if r.QuotaDrainThresholdPct <= 0 {
		r.QuotaDrainThresholdPct = DefaultQuotaDrainThresholdPct
	} else if r.QuotaDrainThresholdPct > 100 {
		r.QuotaDrainThresholdPct = 100
	}
	if r.RateLimitCooldownSec <= 0 {
		r.RateLimitCooldownSec = DefaultRateLimitCooldownSec
	}
	if r.QuotaSyncIntervalSec <= 0 {
		r.QuotaSyncIntervalSec = DefaultQuotaSyncIntervalSec
	}
	if r.MaxFailoverAttempts <= 0 {
		r.MaxFailoverAttempts = DefaultMaxFailoverAttempts
	}
}

// EffectiveStickySession 返回是否启用同会话粘滞
func (r RoutingConfig) EffectiveStickySession() bool {
	return r.StickySession == nil || *r.StickySession
}

// EffectiveStickyBusyFallback 返回粘滞账号正忙时是否允许自动分流到其他空闲账号
func (r RoutingConfig) EffectiveStickyBusyFallback() bool {
	return r.StickyBusyFallback == nil || *r.StickyBusyFallback
}

// EffectiveAutoDrainOnQuotaExhausted 返回是否在额度耗尽或限流时自动摘流
func (r RoutingConfig) EffectiveAutoDrainOnQuotaExhausted() bool {
	return r.AutoDrainOnQuotaExhausted == nil || *r.AutoDrainOnQuotaExhausted
}

// InferenceConfig 对外 HTTP 推理服务端点配置
type InferenceConfig struct {
	Enabled       bool           `yaml:"enabled" json:"enabled"`
	Listen        string         `yaml:"listen" json:"listen"`
	PublicBaseURL string         `yaml:"public_base_url,omitempty" json:"public_base_url,omitempty"`
	QueueWaitMs   int            `yaml:"queue_wait_ms" json:"queue_wait_ms"`
	MaxBodyBytes  int64          `yaml:"max_body_bytes" json:"max_body_bytes"`
	Routing       RoutingConfig  `yaml:"routing,omitempty" json:"routing,omitempty"`
	APIKeys       []APIKeyConfig `yaml:"api_keys,omitempty" json:"api_keys,omitempty"`
}

// UsageConfig 本地调用统计与 SQLite 持久化配置
type UsageConfig struct {
	Enabled       *bool  `yaml:"enabled,omitempty" json:"enabled,omitempty"`               // 是否启用本地调用记录持久化（默认 true）
	DBPath        string `yaml:"db_path,omitempty" json:"db_path,omitempty"`               // SQLite 数据库路径（留空自动推导可写数据目录）
	RetentionDays *int   `yaml:"retention_days,omitempty" json:"retention_days,omitempty"` // 日志保留天数（默认 90，设为 0 表示永久保留）
}

// ApplyDefaults 填充本地用量库默认配置
func (u *UsageConfig) ApplyDefaults() {
	if u.Enabled == nil {
		u.Enabled = boolValPtr(true)
	}
	u.DBPath = strings.TrimSpace(u.DBPath)
	if u.DBPath != "" && strings.HasPrefix(u.DBPath, "~/") {
		if home, err := os.UserHomeDir(); err == nil {
			u.DBPath = filepath.Join(home, u.DBPath[2:])
		}
	}
	if u.RetentionDays == nil {
		def := DefaultUsageRetentionDays
		u.RetentionDays = &def
	}
}

// EffectiveEnabled 返回是否启用 SQLite 调用日志持久化
func (u UsageConfig) EffectiveEnabled() bool {
	return u.Enabled == nil || *u.Enabled
}

// EffectiveRetentionDays 返回实际生效的日志保留天数（0 表示不自动清理）
func (u UsageConfig) EffectiveRetentionDays() int {
	if u.RetentionDays == nil {
		return DefaultUsageRetentionDays
	}
	if *u.RetentionDays < 0 {
		return 0
	}
	return *u.RetentionDays
}

// RuntimeCheckConfig CLI 运行时新版本定时检查配置
type RuntimeCheckConfig struct {
	Enabled          *bool  `yaml:"enabled,omitempty" json:"enabled,omitempty"`
	CheckIntervalSec int    `yaml:"check_interval_sec,omitempty" json:"check_interval_sec,omitempty"`
	Mirror           string `yaml:"mirror,omitempty" json:"mirror,omitempty"`
	ProxyURL         string `yaml:"proxy_url,omitempty" json:"proxy_url,omitempty"`
}

// ApplyDefaults 填充 CLI 运行时新版本定时检查默认值
func (r *RuntimeCheckConfig) ApplyDefaults() {
	if r.Enabled == nil {
		r.Enabled = boolValPtr(true)
	}
	if r.CheckIntervalSec <= 0 {
		r.CheckIntervalSec = DefaultRuntimeCheckIntervalSec
	} else if r.CheckIntervalSec < 60 {
		r.CheckIntervalSec = 60
	}
	r.Mirror = strings.ToLower(strings.TrimSpace(r.Mirror))
	if r.Mirror == "" {
		r.Mirror = "npmmirror"
	}
	r.ProxyURL = strings.TrimSpace(r.ProxyURL)
}

// EffectiveEnabled 返回是否启用后台定时检查 CLI 运行时新版本
func (r RuntimeCheckConfig) EffectiveEnabled() bool {
	return r.Enabled == nil || *r.Enabled
}

// EffectiveIntervalSec 返回实际生效的定时检查间隔秒数（默认 21600 秒 / 6 小时）
func (r RuntimeCheckConfig) EffectiveIntervalSec() int {
	if r.CheckIntervalSec <= 0 {
		return DefaultRuntimeCheckIntervalSec
	}
	if r.CheckIntervalSec < 60 {
		return 60
	}
	return r.CheckIntervalSec
}

// EffectiveMirror 返回实际生效的版本检查镜像源
func (r RuntimeCheckConfig) EffectiveMirror() string {
	m := strings.ToLower(strings.TrimSpace(r.Mirror))
	if m == "official" {
		return "official"
	}
	return "npmmirror"
}

// WorkerConfig tokendos-worker 顶层配置
type WorkerConfig struct {
	WorkerID     string             `yaml:"worker_id" json:"worker_id"`
	AdminListen  string             `yaml:"admin_listen" json:"admin_listen"`
	Inference    InferenceConfig    `yaml:"inference" json:"inference"`
	Usage        UsageConfig        `yaml:"usage,omitempty" json:"usage,omitempty"`
	RuntimeCheck RuntimeCheckConfig `yaml:"runtime_check,omitempty" json:"runtime_check,omitempty"`
	Slots        []SlotConfig       `yaml:"slots" json:"slots"`
}

// ApplyDefaults 填充缺省值并规范化字段
func (c *WorkerConfig) ApplyDefaults() {
	if strings.TrimSpace(c.AdminListen) == "" {
		c.AdminListen = DefaultAdminListen
	}
	if strings.TrimSpace(c.WorkerID) == "" {
		host, err := os.Hostname()
		if err != nil || host == "" {
			host = "worker-local"
		}
		c.WorkerID = "tdw-" + host
	}
	c.Inference.ApplyDefaults()
	c.Usage.ApplyDefaults()
	c.RuntimeCheck.ApplyDefaults()
	for i := range c.Slots {
		c.Slots[i].ApplyDefaults()
	}
}

// ApplyDefaults 补齐推理配置默认值与格式规范
func (inf *InferenceConfig) ApplyDefaults() {
	if strings.TrimSpace(inf.Listen) == "" {
		inf.Listen = DefaultInferenceListen
	} else {
		inf.Listen = strings.TrimSpace(inf.Listen)
	}
	inf.PublicBaseURL = strings.TrimRight(strings.TrimSpace(inf.PublicBaseURL), "/")
	if inf.QueueWaitMs <= 0 {
		inf.QueueWaitMs = DefaultQueueWaitMs
	}
	if inf.MaxBodyBytes <= 0 {
		inf.MaxBodyBytes = DefaultMaxBodyBytes
	}
	inf.Routing.ApplyDefaults()
	for i := range inf.APIKeys {
		inf.APIKeys[i].ID = strings.TrimSpace(inf.APIKeys[i].ID)
		inf.APIKeys[i].Name = strings.TrimSpace(inf.APIKeys[i].Name)
		inf.APIKeys[i].Key = strings.TrimSpace(inf.APIKeys[i].Key)
		inf.APIKeys[i].KeyPrefix = strings.TrimSpace(inf.APIKeys[i].KeyPrefix)
		inf.APIKeys[i].KeyHash = strings.ToLower(strings.TrimSpace(inf.APIKeys[i].KeyHash))
		if inf.APIKeys[i].Key != "" {
			if inf.APIKeys[i].KeyHash == "" {
				inf.APIKeys[i].KeyHash = HashAPIKey(inf.APIKeys[i].Key)
			}
			if inf.APIKeys[i].KeyPrefix == "" {
				if len(inf.APIKeys[i].Key) > 16 {
					inf.APIKeys[i].KeyPrefix = inf.APIKeys[i].Key[:16]
				} else {
					inf.APIKeys[i].KeyPrefix = inf.APIKeys[i].Key
				}
			}
		}
		inf.APIKeys[i].ExpiresAt = strings.TrimSpace(inf.APIKeys[i].ExpiresAt)
		for j := range inf.APIKeys[i].AllowedEngines {
			inf.APIKeys[i].AllowedEngines[j] = strings.ToUpper(strings.TrimSpace(inf.APIKeys[i].AllowedEngines[j]))
		}
		for j := range inf.APIKeys[i].AllowedSlots {
			inf.APIKeys[i].AllowedSlots[j] = strings.TrimSpace(inf.APIKeys[i].AllowedSlots[j])
		}
		for j := range inf.APIKeys[i].AllowedModels {
			inf.APIKeys[i].AllowedModels[j] = strings.TrimSpace(inf.APIKeys[i].AllowedModels[j])
		}
		for j := range inf.APIKeys[i].IPAllowlist {
			inf.APIKeys[i].IPAllowlist[j] = strings.TrimSpace(inf.APIKeys[i].IPAllowlist[j])
		}
	}
}

// HashAPIKey 计算明文 API Key 的 SHA-256 十六进制摘要
func HashAPIKey(raw string) string {
	sum := sha256.Sum256([]byte(strings.TrimSpace(raw)))
	return hex.EncodeToString(sum[:])
}

// GenerateAPIKey 生成带 tdw_sk_ 前缀的高熵本地 API Key 及其展示前缀与 SHA-256 哈希
func GenerateAPIKey() (raw, prefix, hash string, err error) {
	buf := make([]byte, 24)
	if _, err = rand.Read(buf); err != nil {
		return "", "", "", fmt.Errorf("config: 生成随机密钥失败: %w", err)
	}
	raw = "tdw_sk_" + hex.EncodeToString(buf)
	prefix = raw[:15]
	hash = HashAPIKey(raw)
	return raw, prefix, hash, nil
}

// NormalizeSlotTags 清洗并校验账号标签：去首尾空白、去重、最多 10 个、单个不超过 20 个字符
func NormalizeSlotTags(tags []string) ([]string, error) {
	if len(tags) == 0 {
		return nil, nil
	}
	seen := make(map[string]bool, len(tags))
	out := make([]string, 0, len(tags))
	for _, raw := range tags {
		tag := strings.TrimSpace(raw)
		if tag == "" {
			continue
		}
		if utf8.RuneCountInString(tag) > MaxSlotTagLen {
			return nil, fmt.Errorf("config: 标签 %q 长度不能超过 %d 个字符", tag, MaxSlotTagLen)
		}
		key := strings.ToLower(tag)
		if seen[key] {
			continue
		}
		seen[key] = true
		out = append(out, tag)
		if len(out) > MaxSlotTags {
			return nil, fmt.Errorf("config: 最多支持 %d 个标签", MaxSlotTags)
		}
	}
	if len(out) == 0 {
		return nil, nil
	}
	return out, nil
}

// ApplyDefaults 为单个账号补齐默认参数
func (s *SlotConfig) ApplyDefaults() {
	s.Name = strings.TrimSpace(s.Name)
	s.EngineType = strings.ToUpper(strings.TrimSpace(s.EngineType))
	if normalizedTags, err := NormalizeSlotTags(s.Tags); err == nil {
		s.Tags = normalizedTags
	}
	if s.SoftCapPercent <= 0 || s.SoftCapPercent > 100 {
		s.SoftCapPercent = DefaultSoftCapPercent
	}
	if s.MaxConcurrency <= 0 {
		if s.EngineType == EngineHTTPPassthrough {
			s.MaxConcurrency = 8
		} else {
			s.MaxConcurrency = 1
		}
	}
	if s.UpstreamProtocol != "" {
		s.UpstreamProtocol = strings.ToUpper(strings.TrimSpace(s.UpstreamProtocol))
	} else if s.EngineType == EngineHTTPPassthrough {
		s.UpstreamProtocol = "OPENAI"
	}
	if s.EngineType != EngineCodexAppServer {
		s.FastMode = false
	}
	if s.HomeDir != "" && strings.HasPrefix(s.HomeDir, "~/") {
		if home, err := os.UserHomeDir(); err == nil {
			s.HomeDir = filepath.Join(home, s.HomeDir[2:])
		}
	}
}

// CapabilityTier 返回槽位能力层级：HTTP_PASSTHROUGH 为 L0，订阅 CLI 为 L1
func (s *SlotConfig) CapabilityTier() string {
	if strings.ToUpper(s.EngineType) == EngineHTTPPassthrough {
		return TierL0
	}
	return TierL1
}

// IsWithinActiveWindow 判断给定时间是否处于该槽位配置的活跃共享时间段内
func (s *SlotConfig) IsWithinActiveWindow(now time.Time) bool {
	if !s.ActiveWindow.Enabled {
		return true
	}
	if len(s.ActiveWindow.Days) > 0 {
		dayMatched := false
		wd := strings.ToLower(now.Weekday().String())
		wdShort := wd
		if len(wdShort) > 3 {
			wdShort = wdShort[:3]
		}
		for _, d := range s.ActiveWindow.Days {
			dl := strings.ToLower(strings.TrimSpace(d))
			if dl == wd || dl == wdShort {
				dayMatched = true
				break
			}
		}
		if !dayMatched {
			return false
		}
	}
	startMin, ok1 := parseHHMM(s.ActiveWindow.Start)
	endMin, ok2 := parseHHMM(s.ActiveWindow.End)
	if !ok1 || !ok2 {
		return true
	}
	curMin := now.Hour()*60 + now.Minute()
	if startMin <= endMin {
		return curMin >= startMin && curMin <= endMin
	}
	// 跨午夜时段（如 22:00 ~ 06:00）
	return curMin >= startMin || curMin <= endMin
}

func parseHHMM(v string) (int, bool) {
	parts := strings.Split(strings.TrimSpace(v), ":")
	if len(parts) != 2 {
		return 0, false
	}
	var h, m int
	if _, err := fmt.Sscanf(v, "%d:%d", &h, &m); err != nil {
		return 0, false
	}
	if h < 0 || h > 23 || m < 0 || m > 59 {
		return 0, false
	}
	return h*60 + m, true
}

// Validate 校验配置合法性
func (c *WorkerConfig) Validate() error {
	if c == nil {
		return errors.New("config: 配置为空")
	}
	seen := make(map[string]bool, len(c.Slots))
	for _, s := range c.Slots {
		if strings.TrimSpace(s.SlotID) == "" {
			return errors.New("config: 存在未配置 slot_id 的槽位")
		}
		if seen[s.SlotID] {
			return fmt.Errorf("config: 重复的 slot_id %q", s.SlotID)
		}
		seen[s.SlotID] = true
		switch s.EngineType {
		case EngineCodexAppServer, EngineClaudeCLI, EngineAntigravityCLI, EngineHTTPPassthrough:
		default:
			return fmt.Errorf("config: 槽位 %q 的 engine_type %q 不受支持", s.SlotID, s.EngineType)
		}
		if _, err := NormalizeSlotTags(s.Tags); err != nil {
			return fmt.Errorf("槽位 %q %w", s.SlotID, err)
		}
	}
	if pub := strings.TrimSpace(c.Inference.PublicBaseURL); pub != "" {
		u, err := url.Parse(pub)
		if err != nil || (u.Scheme != "http" && u.Scheme != "https") || u.Host == "" {
			return fmt.Errorf("config: public_base_url %q 必须是合法的 http/https 地址", pub)
		}
	}
	if st := strings.ToLower(strings.TrimSpace(c.Inference.Routing.Strategy)); st != "" {
		switch st {
		case RoutingStrategyBalanced, RoutingStrategyQuotaFirst, RoutingStrategyRoundRobin, RoutingStrategySequential:
		default:
			return fmt.Errorf("config: routing.strategy %q 不受支持（仅支持 balanced / quota_first / round_robin / sequential）", st)
		}
	}
	if thr := c.Inference.Routing.QuotaDrainThresholdPct; thr < 0 || thr > 100 {
		return fmt.Errorf("config: routing.quota_drain_threshold_pct %d 必须在 1~100 之间", thr)
	}
	if c.Usage.RetentionDays != nil && *c.Usage.RetentionDays < 0 {
		return fmt.Errorf("config: usage.retention_days %d 不能为负数", *c.Usage.RetentionDays)
	}
	if m := strings.ToLower(strings.TrimSpace(c.RuntimeCheck.Mirror)); m != "" && m != "npmmirror" && m != "official" {
		return fmt.Errorf("config: runtime_check.mirror %q 不受支持（仅支持 npmmirror / official）", m)
	}
	if p := strings.TrimSpace(c.RuntimeCheck.ProxyURL); p != "" {
		u, err := url.Parse(p)
		if err != nil || u.Scheme == "" || u.Host == "" {
			return fmt.Errorf("config: runtime_check.proxy_url %q 不是合法的代理 URL", p)
		}
	}
	seenKeys := make(map[string]bool, len(c.Inference.APIKeys))
	for _, k := range c.Inference.APIKeys {
		if strings.TrimSpace(k.ID) == "" {
			return errors.New("config: 存在未配置 id 的 api_key")
		}
		if seenKeys[k.ID] {
			return fmt.Errorf("config: 重复的 api_key id %q", k.ID)
		}
		seenKeys[k.ID] = true
		if strings.TrimSpace(k.KeyHash) == "" {
			return fmt.Errorf("config: api_key %q 缺少 key_hash", k.ID)
		}
		if k.ExpiresAt != "" {
			if _, err := time.Parse(time.RFC3339, k.ExpiresAt); err != nil {
				return fmt.Errorf("config: api_key %q 的 expires_at 格式无效（需 RFC3339）: %w", k.ID, err)
			}
		}
		for _, cidr := range k.IPAllowlist {
			cStr := strings.TrimSpace(cidr)
			if cStr == "" {
				continue
			}
			if _, _, err := net.ParseCIDR(cStr); err != nil && net.ParseIP(cStr) == nil {
				return fmt.Errorf("config: api_key %q 的 ip_allowlist 项 %q 无效", k.ID, cidr)
			}
		}
	}
	return nil
}

// IsExpired 判断 API Key 是否已过期
func (k APIKeyConfig) IsExpired(now time.Time) bool {
	if strings.TrimSpace(k.ExpiresAt) == "" {
		return false
	}
	exp, err := time.Parse(time.RFC3339, strings.TrimSpace(k.ExpiresAt))
	if err != nil {
		return true
	}
	return now.After(exp)
}

// ParseYAML 从 YAML 字节流解析配置
func ParseYAML(data []byte) (*WorkerConfig, error) {
	cfg := &WorkerConfig{}
	if err := yaml.Unmarshal(data, cfg); err != nil {
		return nil, fmt.Errorf("config: 解析 YAML 失败: %w", err)
	}
	cfg.ApplyDefaults()
	if err := cfg.Validate(); err != nil {
		return nil, err
	}
	return cfg, nil
}

// Load 从磁盘读取并解析 YAML 配置文件
func Load(path string) (*WorkerConfig, error) {
	data, err := os.ReadFile(path)
	if err != nil {
		return nil, fmt.Errorf("config: 读取配置文件失败: %w", err)
	}
	return ParseYAML(data)
}

// Save 将配置序列化为 YAML 并原子写入磁盘
func Save(path string, cfg *WorkerConfig) error {
	if cfg == nil {
		return errors.New("config: cfg is nil")
	}
	cfg.ApplyDefaults()
	if err := cfg.Validate(); err != nil {
		return err
	}
	data, err := yaml.Marshal(cfg)
	if err != nil {
		return fmt.Errorf("config: 序列化 YAML 失败: %w", err)
	}
	if err := os.MkdirAll(filepath.Dir(path), 0o755); err != nil {
		return err
	}
	tmpPath := path + ".tmp"
	if err := os.WriteFile(tmpPath, data, 0o600); err != nil {
		return err
	}
	return os.Rename(tmpPath, path)
}

// SlotDiff 描述热重载前后的槽位差异
type SlotDiff struct {
	Added     []SlotConfig `json:"added"`
	Removed   []string     `json:"removed"`
	Updated   []SlotConfig `json:"updated"`
	Unchanged []string     `json:"unchanged"`
}

// DiffSlots 计算新旧槽位列表差异，确保未变更的槽位不重启、不中断在途推理
func DiffSlots(oldSlots, newSlots []SlotConfig) SlotDiff {
	oldMap := make(map[string]SlotConfig, len(oldSlots))
	for _, s := range oldSlots {
		cp := s
		cp.ApplyDefaults()
		oldMap[cp.SlotID] = cp
	}

	newMap := make(map[string]SlotConfig, len(newSlots))
	diff := SlotDiff{}

	for _, s := range newSlots {
		cp := s
		cp.ApplyDefaults()
		newMap[cp.SlotID] = cp

		prev, exists := oldMap[cp.SlotID]
		if !exists {
			diff.Added = append(diff.Added, cp)
			continue
		}
		if reflect.DeepEqual(prev, cp) {
			diff.Unchanged = append(diff.Unchanged, cp.SlotID)
		} else {
			diff.Updated = append(diff.Updated, cp)
		}
	}

	for _, s := range oldSlots {
		if _, exists := newMap[s.SlotID]; !exists {
			diff.Removed = append(diff.Removed, s.SlotID)
		}
	}
	return diff
}

// DiscoveredAccount 本机自动探测到的已登录 CLI 账号信息
type DiscoveredAccount struct {
	EngineType      string   `json:"engine_type"`
	HomeDir         string   `json:"home_dir"`
	ConfigDir       string   `json:"config_dir"`
	CredentialFiles []string `json:"credential_files"`
	SuggestedModels []string `json:"suggested_models"`
	SuggestedSlotID string   `json:"suggested_slot_id"`
}

// DiscoverLocalAccounts 探测指定主目录（为空时取当前用户 HOME）下的 ~/.claude 与 ~/.codex 凭据存在性
func DiscoverLocalAccounts(baseHome ...string) ([]DiscoveredAccount, error) {
	var home string
	if len(baseHome) > 0 && strings.TrimSpace(baseHome[0]) != "" {
		home = baseHome[0]
	} else {
		var err error
		home, err = os.UserHomeDir()
		if err != nil {
			return nil, err
		}
	}

	var discovered []DiscoveredAccount

	// 1. 探测 Claude CLI (~/.claude 及 ~/.claude.json)
	claudeDir := filepath.Join(home, ".claude")
	var claudeFiles []string
	for _, rel := range []string{
		filepath.Join(claudeDir, ".credentials.json"),
		filepath.Join(claudeDir, "credentials.json"),
		filepath.Join(claudeDir, "settings.json"),
		filepath.Join(home, ".claude.json"),
	} {
		if info, err := os.Stat(rel); err == nil && !info.IsDir() && info.Size() > 0 {
			claudeFiles = append(claudeFiles, rel)
		}
	}
	if len(claudeFiles) > 0 {
		discovered = append(discovered, DiscoveredAccount{
			EngineType:      EngineClaudeCLI,
			HomeDir:         home,
			ConfigDir:       claudeDir,
			CredentialFiles: claudeFiles,
			SuggestedModels: []string{"claude-sonnet-4-5", "claude-opus-4-5", "claude-sonnet-5-5"},
			SuggestedSlotID: "local-claude-default",
		})
	}

	// 2. 探测 Codex CLI (~/.codex)
	codexDir := filepath.Join(home, ".codex")
	var codexFiles []string
	for _, rel := range []string{
		filepath.Join(codexDir, "auth.json"),
		filepath.Join(codexDir, "config.toml"),
	} {
		if info, err := os.Stat(rel); err == nil && !info.IsDir() && info.Size() > 0 {
			codexFiles = append(codexFiles, rel)
		}
	}
	if len(codexFiles) > 0 {
		discovered = append(discovered, DiscoveredAccount{
			EngineType:      EngineCodexAppServer,
			HomeDir:         home,
			ConfigDir:       codexDir,
			CredentialFiles: codexFiles,
			SuggestedModels: []string{"gpt-5.3-codex", "gpt-6.2-sol", "o4-mini"},
			SuggestedSlotID: "local-codex-default",
		})
	}

	// 3. 探测 Antigravity CLI (~/.gemini/antigravity-cli 及 ~/.gemini/antigravity)
	agyCliDir := filepath.Join(home, ".gemini", "antigravity-cli")
	agyDataDir := filepath.Join(home, ".gemini", "antigravity")
	var agyFiles []string
	for _, rel := range []string{
		filepath.Join(agyCliDir, "antigravity-oauth-token-unified"),
		filepath.Join(agyCliDir, "antigravity-oauth-token"),
		filepath.Join(agyCliDir, "settings.json"),
		filepath.Join(agyCliDir, "oauth_credentials.json"),
		filepath.Join(agyDataDir, "settings.json"),
		filepath.Join(agyDataDir, "mcp_config.json"),
	} {
		if info, err := os.Stat(rel); err == nil && !info.IsDir() && info.Size() > 0 {
			agyFiles = append(agyFiles, rel)
		}
	}
	if len(agyFiles) == 0 {
		if entries, err := os.ReadDir(agyDataDir); err == nil && len(entries) > 0 {
			agyFiles = append(agyFiles, agyDataDir)
		}
	}
	if len(agyFiles) > 0 {
		discovered = append(discovered, DiscoveredAccount{
			EngineType:      EngineAntigravityCLI,
			HomeDir:         home,
			ConfigDir:       agyCliDir,
			CredentialFiles: agyFiles,
			SuggestedModels: []string{
				"gemini-4-neon-high",
				"gemini-4-argon-high",
				"gemini-3.8-flash-high",
				"claude-opus-5-5-high",
				"claude-sonnet-5-5-high",
			},
			SuggestedSlotID: "local-antigravity-default",
		})
	}

	return discovered, nil
}

// ResolveUsageDBPath 根据配置、accounts.yaml 路径与可写性推导本地 SQLite 用量库路径
func ResolveUsageDBPath(cfg *WorkerConfig, cfgPath string) string {
	if cfg != nil && !cfg.Usage.EffectiveEnabled() {
		return ""
	}
	if cfg != nil {
		if explicit := strings.TrimSpace(cfg.Usage.DBPath); explicit != "" {
			if strings.HasPrefix(explicit, "~/") {
				if home, err := os.UserHomeDir(); err == nil {
					return filepath.Join(home, explicit[2:])
				}
			}
			return explicit
		}
	}

	const dbFileName = "tokendos-worker-usage.db"
	cleanCfg := strings.TrimSpace(cfgPath)
	if cleanCfg != "" {
		cfgDir := filepath.Dir(cleanCfg)
		// Docker 示例常把 ./accounts.yaml 挂载到 /etc/tokendos/accounts.yaml:ro，而 /data 挂载了可写卷
		if filepath.Clean(cfgDir) == "/etc/tokendos" && isDirWritable("/data") {
			return filepath.Join("/data", dbFileName)
		}
		if isDirWritableOrCreatable(cfgDir) {
			return filepath.Join(cfgDir, dbFileName)
		}
	}
	if isDirWritable("/data") {
		return filepath.Join("/data", dbFileName)
	}
	if home, err := os.UserHomeDir(); err == nil && strings.TrimSpace(home) != "" {
		return filepath.Join(home, ".tokendos", dbFileName)
	}
	return filepath.Join(os.TempDir(), dbFileName)
}

func isDirWritable(dir string) bool {
	info, err := os.Stat(dir)
	if err != nil || !info.IsDir() {
		return false
	}
	f, err := os.CreateTemp(dir, ".td-write-probe-*")
	if err != nil {
		return false
	}
	name := f.Name()
	_ = f.Close()
	_ = os.Remove(name)
	return true
}

func isDirWritableOrCreatable(dir string) bool {
	if isDirWritable(dir) {
		return true
	}
	if _, err := os.Stat(dir); err == nil {
		// 目录已存在但不可写
		return false
	}
	parent := filepath.Dir(dir)
	if parent == dir {
		return false
	}
	return isDirWritableOrCreatable(parent)
}
