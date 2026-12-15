package runtime

import (
	"context"
	"strings"
	"sync/atomic"
	"testing"
	"time"
)

func TestBuildSlotEnvIsolationAndNoDuplicates(t *testing.T) {
	slotHome := t.TempDir()
	t.Setenv("HTTPS_PROXY", "http://host-leak:8080")
	t.Setenv("https_proxy", "http://host-leak:8080")
	t.Setenv("HTTP_PROXY", "http://host-leak:8080")
	t.Setenv("ALL_PROXY", "socks5://host-leak:1080")
	t.Setenv("XDG_CONFIG_HOME", "/tmp/host-xdg-config")
	t.Setenv("XDG_DATA_HOME", "/tmp/host-xdg-data")
	t.Setenv("DBUS_SESSION_BUS_ADDRESS", "unix:path=/tmp/host-dbus")
	t.Setenv("GNOME_KEYRING_CONTROL", "/tmp/host-keyring")
	t.Setenv("OPENAI_API_KEY", "sk-host-leak")
	t.Setenv("ANTHROPIC_API_KEY", "sk-ant-host-leak")
	t.Setenv("GEMINI_API_KEY", "AIzaHostLeak")

	// 1. direct 槽位绝不继承宿主机代理、XDG、D-Bus 或 API Key
	directEnv := BuildSlotEnv(SlotEnvOptions{
		SlotHome: slotHome,
		ProxyURL: "direct",
		Provider: "codex",
		Overrides: []string{
			"CODEX_HOME=/tmp/sandbox-codex",
			"NO_COLOR=1",
		},
	})
	envMap := envListToMap(directEnv)
	for _, banned := range []string{
		"HTTPS_PROXY", "https_proxy", "HTTP_PROXY", "ALL_PROXY",
		"XDG_CONFIG_HOME", "XDG_DATA_HOME", "DBUS_SESSION_BUS_ADDRESS", "GNOME_KEYRING_CONTROL",
		"OPENAI_API_KEY",
	} {
		if v, ok := envMap[banned]; ok {
			t.Fatalf("expected %s stripped in direct isolated env, got %q", banned, v)
		}
	}
	if envMap["HOME"] != slotHome {
		t.Fatalf("expected HOME=%s, got %q", slotHome, envMap["HOME"])
	}
	if envMap["CODEX_HOME"] != "/tmp/sandbox-codex" {
		t.Fatalf("expected CODEX_HOME override, got %q", envMap["CODEX_HOME"])
	}

	// 2. 指定代理且含重复键校验：不应保留宿主机代理，且每个键仅出现一次
	proxyEnv := BuildSlotEnv(SlotEnvOptions{
		SlotHome: slotHome,
		ProxyURL: "http://127.0.0.1:18888",
		Provider: "antigravity",
		Overrides: []string{
			"GEMINI_API_KEY=AIzaSlotKey",
		},
	})
	seenCounts := make(map[string]int)
	for _, kv := range proxyEnv {
		if idx := strings.IndexByte(kv, '='); idx > 0 {
			seenCounts[kv[:idx]]++
		}
	}
	for _, k := range []string{"HOME", "HTTPS_PROXY", "https_proxy", "GEMINI_API_KEY"} {
		if seenCounts[k] != 1 {
			t.Fatalf("expected %s to appear once, got %d", k, seenCounts[k])
		}
	}
	proxyMap := envListToMap(proxyEnv)
	if proxyMap["HTTPS_PROXY"] != "http://127.0.0.1:18888" || proxyMap["GEMINI_API_KEY"] != "AIzaSlotKey" {
		t.Fatalf("unexpected proxyEnv values: HTTPS_PROXY=%q GEMINI_API_KEY=%q", proxyMap["HTTPS_PROXY"], proxyMap["GEMINI_API_KEY"])
	}
	if proxyMap["AGY_CLI_FORCE_FILE_TOKEN_STORAGE"] != "true" {
		t.Fatalf("expected AGY_CLI_FORCE_FILE_TOKEN_STORAGE=true for isolated antigravity slot, got %q", proxyMap["AGY_CLI_FORCE_FILE_TOKEN_STORAGE"])
	}
}

func envListToMap(env []string) map[string]string {
	out := make(map[string]string, len(env))
	for _, kv := range env {
		if idx := strings.IndexByte(kv, '='); idx > 0 {
			out[kv[:idx]] = kv[idx+1:]
		}
	}
	return out
}

func TestAcquireSlotHomeLockMutualExclusionAndCancel(t *testing.T) {
	home := t.TempDir()
	unlock1, err := AcquireSlotHomeLock(context.Background(), home)
	if err != nil {
		t.Fatalf("AcquireSlotHomeLock #1 failed: %v", err)
	}

	var acquired2 atomic.Bool
	done2 := make(chan struct{})
	go func() {
		defer close(done2)
		u2, err := AcquireSlotHomeLock(context.Background(), home)
		if err == nil {
			acquired2.Store(true)
			u2()
		}
	}()

	time.Sleep(40 * time.Millisecond)
	if acquired2.Load() {
		t.Fatalf("expected #2 blocked while #1 holds slot lock")
	}

	// 超时取消应立刻返回错误且不泄露
	cctx, cancel := context.WithTimeout(context.Background(), 30*time.Millisecond)
	defer cancel()
	if _, err := AcquireSlotHomeLock(cctx, home); err == nil {
		t.Fatalf("expected context deadline exceeded when lock held")
	}

	unlock1()
	select {
	case <-done2:
	case <-time.After(2 * time.Second):
		t.Fatalf("timed out waiting for #2 to acquire lock after unlock")
	}
	if !acquired2.Load() {
		t.Fatalf("expected #2 to acquire lock after #1 unlocked")
	}
}

func TestMarkSlotLoginActiveRefCounting(t *testing.T) {
	home := t.TempDir()
	if IsSlotLoginActive(home) {
		t.Fatalf("expected inactive initially")
	}
	done1 := MarkSlotLoginActive(home)
	done2 := MarkSlotLoginActive(home)
	if !IsSlotLoginActive(home) {
		t.Fatalf("expected active with 2 refs")
	}
	done1()
	done1() // idempotent
	if !IsSlotLoginActive(home) {
		t.Fatalf("expected still active with 1 ref remaining")
	}
	done2()
	if IsSlotLoginActive(home) {
		t.Fatalf("expected inactive after all refs released")
	}
}
