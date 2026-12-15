package config

import (
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"
)

func TestLoadSaveAndDiffSlots(t *testing.T) {
	tmpDir := t.TempDir()
	cfgPath := filepath.Join(tmpDir, "accounts.yaml")

	rawKey, prefix, hash, err := GenerateAPIKey()
	if err != nil {
		t.Fatalf("GenerateAPIKey failed: %v", err)
	}
	if !strings.HasPrefix(rawKey, "tdw_sk_") || prefix == "" || hash != HashAPIKey(rawKey) {
		t.Fatalf("unexpected generated key metadata")
	}

	orig := &WorkerConfig{
		WorkerID: "worker-01",
		Inference: InferenceConfig{
			Enabled:       true,
			PublicBaseURL: "http://203.0.113.10:9530/",
			APIKeys: []APIKeyConfig{
				{
					ID:             "key-1",
					Name:           "Example Client",
					KeyPrefix:      prefix,
					KeyHash:        hash,
					Enabled:        true,
					AllowedEngines: []string{"claude_cli"},
					IPAllowlist:    []string{"1.2.3.4", "10.0.0.0/8"},
					MaxConcurrency: 2,
					RPM:            60,
				},
			},
		},
		Slots: []SlotConfig{
			{
				SlotID:     "codex-01",
				EngineType: EngineCodexAppServer,
				HomeDir:    "/data/accounts/codex-01",
				ProxyURL:   "http://user:pass@10.0.0.1:8080",
				Models:     []string{"gpt-6.2-sol"},
				Enabled:    true,
			},
			{
				SlotID:     "claude-01",
				EngineType: EngineClaudeCLI,
				HomeDir:    "/data/accounts/claude-01",
				Models:     []string{"claude-sonnet-5-5"},
				Enabled:    true,
				ActiveWindow: ActiveWindowConfig{
					Enabled: true,
					Days:    []string{"Mon", "Tue", "Wed", "Thu", "Fri"},
					Start:   "09:00",
					End:     "22:00",
				},
			},
		},
	}

	if err := Save(cfgPath, orig); err != nil {
		t.Fatalf("Save failed: %v", err)
	}

	loaded, err := Load(cfgPath)
	if err != nil {
		t.Fatalf("Load failed: %v", err)
	}
	if loaded.AdminListen != DefaultAdminListen {
		t.Fatalf("expected default admin_listen %s, got %s", DefaultAdminListen, loaded.AdminListen)
	}
	if loaded.Inference.Listen != DefaultInferenceListen || loaded.Inference.PublicBaseURL != "http://203.0.113.10:9530" {
		t.Fatalf("unexpected inference defaults: %+v", loaded.Inference)
	}
	if len(loaded.Inference.APIKeys) != 1 || loaded.Inference.APIKeys[0].AllowedEngines[0] != "CLAUDE_CLI" {
		t.Fatalf("unexpected normalized api keys: %+v", loaded.Inference.APIKeys)
	}
	if loaded.Slots[0].SoftCapPercent != DefaultSoftCapPercent || loaded.Slots[0].MaxConcurrency != 1 {
		t.Fatalf("unexpected slot defaults: %+v", loaded.Slots[0])
	}
	if loaded.Slots[0].CapabilityTier() != TierL1 {
		t.Fatalf("expected L1 tier, got %s", loaded.Slots[0].CapabilityTier())
	}

	// 测试热重载 DiffSlots
	nextSlots := []SlotConfig{
		loaded.Slots[0],
		func() SlotConfig {
			s := loaded.Slots[1]
			s.ProxyURL = "socks5://127.0.0.1:1080"
			return s
		}(),
		{
			SlotID:          "http-01",
			EngineType:      EngineHTTPPassthrough,
			UpstreamBaseURL: "http://127.0.0.1:11434/v1",
			Models:          []string{"qwen3-coder"},
			Enabled:         true,
		},
	}

	diff := DiffSlots(loaded.Slots, nextSlots)
	if len(diff.Unchanged) != 1 || diff.Unchanged[0] != "codex-01" {
		t.Fatalf("expected codex-01 unchanged, got %+v", diff.Unchanged)
	}
	if len(diff.Updated) != 1 || diff.Updated[0].SlotID != "claude-01" {
		t.Fatalf("expected claude-01 updated, got %+v", diff.Updated)
	}
	if len(diff.Added) != 1 || diff.Added[0].SlotID != "http-01" {
		t.Fatalf("expected http-01 added, got %+v", diff.Added)
	}
	if diff.Added[0].CapabilityTier() != TierL0 {
		t.Fatalf("expected HTTP_PASSTHROUGH to be L0")
	}
}

func TestValidateRejectsInvalidInferenceConfig(t *testing.T) {
	badIP := &WorkerConfig{
		Inference: InferenceConfig{
			Enabled: true,
			APIKeys: []APIKeyConfig{
				{ID: "k1", KeyHash: "abc", IPAllowlist: []string{"not-an-ip"}},
			},
		},
	}
	badIP.ApplyDefaults()
	if err := badIP.Validate(); err == nil {
		t.Fatalf("expected invalid ip_allowlist error")
	}

	badPub := &WorkerConfig{
		Inference: InferenceConfig{
			PublicBaseURL: "ftp://example.com",
		},
	}
	badPub.ApplyDefaults()
	if err := badPub.Validate(); err == nil {
		t.Fatalf("expected invalid public_base_url error")
	}
}

func TestDiscoverLocalAccountsAndActiveWindow(t *testing.T) {
	fakeHome := t.TempDir()
	claudeDir := filepath.Join(fakeHome, ".claude")
	codexDir := filepath.Join(fakeHome, ".codex")
	agyDir := filepath.Join(fakeHome, ".gemini", "antigravity-cli")
	_ = os.MkdirAll(claudeDir, 0o755)
	_ = os.MkdirAll(codexDir, 0o755)
	_ = os.MkdirAll(agyDir, 0o755)
	_ = os.WriteFile(filepath.Join(claudeDir, "settings.json"), []byte(`{"model":"claude-sonnet-5-5"}`), 0o600)
	_ = os.WriteFile(filepath.Join(codexDir, "auth.json"), []byte(`{"access_token":"tok"}`), 0o600)
	_ = os.WriteFile(filepath.Join(agyDir, "oauth_credentials.json"), []byte(`{"access_token":"agy_tok"}`), 0o600)

	accs, err := DiscoverLocalAccounts(fakeHome)
	if err != nil {
		t.Fatalf("DiscoverLocalAccounts failed: %v", err)
	}
	if len(accs) != 3 {
		t.Fatalf("expected 3 discovered accounts, got %d", len(accs))
	}
	if accs[2].EngineType != EngineAntigravityCLI || accs[2].SuggestedSlotID != "local-antigravity-default" {
		t.Fatalf("unexpected antigravity discovered account: %+v", accs[2])
	}

	agySlot := SlotConfig{
		SlotID:     "agy-01",
		EngineType: EngineAntigravityCLI,
	}
	agySlot.ApplyDefaults()
	if agySlot.CapabilityTier() != TierL1 || agySlot.MaxConcurrency != 1 {
		t.Fatalf("expected ANTIGRAVITY_CLI to be L1 with default concurrency=1, got tier=%s conc=%d", agySlot.CapabilityTier(), agySlot.MaxConcurrency)
	}
	customCodex := SlotConfig{
		SlotID:         "codex-custom-conc",
		EngineType:     EngineCodexAppServer,
		MaxConcurrency: 4,
	}
	customCodex.ApplyDefaults()
	if customCodex.MaxConcurrency != 4 {
		t.Fatalf("expected custom MaxConcurrency=4 to be preserved, got %d", customCodex.MaxConcurrency)
	}

	slot := SlotConfig{
		SlotID:     "s1",
		EngineType: EngineClaudeCLI,
		ActiveWindow: ActiveWindowConfig{
			Enabled: true,
			Days:    []string{"Mon"},
			Start:   "09:00",
			End:     "18:00",
		},
	}
	monInside := time.Date(2026, 11, 23, 14, 30, 0, 0, time.UTC)
	monOutside := time.Date(2026, 11, 23, 21, 0, 0, 0, time.UTC)
	tueInside := time.Date(2026, 11, 24, 14, 30, 0, 0, time.UTC)

	if !slot.IsWithinActiveWindow(monInside) {
		t.Fatalf("expected monInside to be within active window")
	}
	if slot.IsWithinActiveWindow(monOutside) {
		t.Fatalf("expected monOutside to be outside active window")
	}
	if slot.IsWithinActiveWindow(tueInside) {
		t.Fatalf("expected tueInside to be outside active window")
	}
}

func TestSlotTagsNormalizationAndValidation(t *testing.T) {
	tags, err := NormalizeSlotTags([]string{" 主力 ", "Plus", "plus", "", "中文标签长度刚好二十个字符一二三四五六七"})
	if err != nil {
		t.Fatalf("NormalizeSlotTags unexpected error: %v", err)
	}
	if len(tags) != 3 || tags[0] != "主力" || tags[1] != "Plus" || tags[2] != "中文标签长度刚好二十个字符一二三四五六七" {
		t.Fatalf("unexpected normalized tags: %+v", tags)
	}

	if _, err := NormalizeSlotTags([]string{"超过二十个字符的标签长度肯定是不允许保存的喔"}); err == nil {
		t.Fatalf("expected >20 rune tag to fail")
	}

	eleven := []string{"1", "2", "3", "4", "5", "6", "7", "8", "9", "10", "11"}
	if _, err := NormalizeSlotTags(eleven); err == nil {
		t.Fatalf("expected >10 tags to fail")
	}

	tmpDir := t.TempDir()
	cfgPath := filepath.Join(tmpDir, "accounts.yaml")
	cfg := &WorkerConfig{
		WorkerID: "w-tags",
		Slots: []SlotConfig{
			{
				SlotID:     "slot-1",
				EngineType: EngineClaudeCLI,
				Tags:       []string{"主力", "高频"},
				Enabled:    true,
			},
		},
	}
	if err := Save(cfgPath, cfg); err != nil {
		t.Fatalf("Save with tags failed: %v", err)
	}
	loaded, err := Load(cfgPath)
	if err != nil {
		t.Fatalf("Load with tags failed: %v", err)
	}
	if len(loaded.Slots) != 1 || len(loaded.Slots[0].Tags) != 2 || loaded.Slots[0].Tags[0] != "主力" || loaded.Slots[0].Tags[1] != "高频" {
		t.Fatalf("expected loaded tags [主力 高频], got %+v", loaded.Slots)
	}
}

func TestSlotFastModePersistenceAndDefaults(t *testing.T) {
	tmpDir := t.TempDir()
	cfgPath := filepath.Join(tmpDir, "accounts.yaml")
	cfg := &WorkerConfig{
		WorkerID: "w-fast",
		Slots: []SlotConfig{
			{
				SlotID:     "codex-fast",
				EngineType: EngineCodexAppServer,
				FastMode:   true,
				Enabled:    true,
			},
			{
				SlotID:     "claude-non-fast",
				EngineType: EngineClaudeCLI,
				FastMode:   true, // 非 Codex 引擎应自动归一化为 false
				Enabled:    true,
			},
		},
	}
	if err := Save(cfgPath, cfg); err != nil {
		t.Fatalf("Save failed: %v", err)
	}
	loaded, err := Load(cfgPath)
	if err != nil {
		t.Fatalf("Load failed: %v", err)
	}
	if !loaded.Slots[0].FastMode {
		t.Fatalf("expected codex-fast FastMode=true after reload")
	}
	if loaded.Slots[1].FastMode {
		t.Fatalf("expected non-codex slot FastMode normalized to false")
	}

	nextSlots := append([]SlotConfig(nil), loaded.Slots...)
	nextSlots[0].FastMode = false
	diff := DiffSlots(loaded.Slots, nextSlots)
	if len(diff.Updated) != 1 || diff.Updated[0].SlotID != "codex-fast" {
		t.Fatalf("expected DiffSlots to detect FastMode change, got %+v", diff)
	}
}

func TestRoutingStrategySequentialValidation(t *testing.T) {
	cfg := &WorkerConfig{
		WorkerID: "w-seq",
		Inference: InferenceConfig{
			Routing: RoutingConfig{
				Strategy: RoutingStrategySequential,
			},
		},
	}
	cfg.ApplyDefaults()
	if err := cfg.Validate(); err != nil {
		t.Fatalf("expected sequential strategy to validate, got: %v", err)
	}

	cfg.Inference.Routing.Strategy = "unknown_strategy"
	if err := cfg.Validate(); err == nil {
		t.Fatalf("expected invalid routing strategy to fail validation")
	}
}

func TestUsageConfigDefaultsAndResolvePath(t *testing.T) {
	tmpDir := t.TempDir()
	cfgPath := filepath.Join(tmpDir, "accounts.yaml")

	cfg := &WorkerConfig{WorkerID: "w-usage"}
	cfg.ApplyDefaults()
	if !cfg.Usage.EffectiveEnabled() {
		t.Fatalf("expected usage.enabled default true")
	}
	if cfg.Usage.EffectiveRetentionDays() != DefaultUsageRetentionDays {
		t.Fatalf("expected default retention_days=%d, got %d", DefaultUsageRetentionDays, cfg.Usage.EffectiveRetentionDays())
	}

	resolved := ResolveUsageDBPath(cfg, cfgPath)
	expected := filepath.Join(tmpDir, "tokendos-worker-usage.db")
	if resolved != expected {
		t.Fatalf("expected resolved db path %q, got %q", expected, resolved)
	}

	custom := filepath.Join(tmpDir, "custom", "usage.sqlite")
	cfg.Usage.DBPath = custom
	if got := ResolveUsageDBPath(cfg, cfgPath); got != custom {
		t.Fatalf("expected explicit db path %q, got %q", custom, got)
	}

	disabled := false
	cfg.Usage.Enabled = &disabled
	if got := ResolveUsageDBPath(cfg, cfgPath); got != "" {
		t.Fatalf("expected empty db path when disabled, got %q", got)
	}

	neg := -1
	cfg.Usage.RetentionDays = &neg
	if err := cfg.Validate(); err == nil {
		t.Fatalf("expected negative retention_days validation error")
	}
}

func TestRuntimeCheckConfigDefaultsAndValidation(t *testing.T) {
	tmpDir := t.TempDir()
	cfgPath := filepath.Join(tmpDir, "accounts.yaml")

	cfg := &WorkerConfig{WorkerID: "w-rtcheck"}
	if err := Save(cfgPath, cfg); err != nil {
		t.Fatalf("Save failed: %v", err)
	}
	loaded, err := Load(cfgPath)
	if err != nil {
		t.Fatalf("Load failed: %v", err)
	}
	if !loaded.RuntimeCheck.EffectiveEnabled() {
		t.Fatalf("expected runtime_check.enabled default true")
	}
	if loaded.RuntimeCheck.EffectiveIntervalSec() != DefaultRuntimeCheckIntervalSec {
		t.Fatalf("expected default check_interval_sec=%d, got %d", DefaultRuntimeCheckIntervalSec, loaded.RuntimeCheck.EffectiveIntervalSec())
	}
	if loaded.RuntimeCheck.EffectiveMirror() != "npmmirror" {
		t.Fatalf("expected default mirror npmmirror, got %q", loaded.RuntimeCheck.EffectiveMirror())
	}

	badMirror := &WorkerConfig{
		WorkerID: "w-bad-mirror",
		RuntimeCheck: RuntimeCheckConfig{
			Mirror: "invalid-mirror",
		},
	}
	if err := badMirror.Validate(); err == nil {
		t.Fatalf("expected invalid runtime_check.mirror to fail validation")
	}

	badProxy := &WorkerConfig{
		WorkerID: "w-bad-proxy",
		RuntimeCheck: RuntimeCheckConfig{
			ProxyURL: "not a proxy url",
		},
	}
	if err := badProxy.Validate(); err == nil {
		t.Fatalf("expected invalid runtime_check.proxy_url to fail validation")
	}
}
