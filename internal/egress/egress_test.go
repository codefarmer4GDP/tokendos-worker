package egress

import (
	"context"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/codefarmer4GDP/tokendos-worker/internal/config"
)

func TestHashIPRedactAndASNClassify(t *testing.T) {
	h1 := HashIP("203.0.113.10")
	h2 := HashIP(" 203.0.113.10 ")
	if h1 == "" || h1 != h2 || strings.Contains(h1, "203.0.113.10") {
		t.Fatalf("unexpected HashIP: %s", h1)
	}

	redacted := RedactProxyURL("http://myuser:supersecret123@192.168.1.5:8888")
	if strings.Contains(redacted, "supersecret123") || strings.Contains(redacted, "myuser") {
		t.Fatalf("proxy password leaked in RedactProxyURL: %s", redacted)
	}

	if got := ClassifyASN("AS16509 Amazon.com, Inc. (AWS)"); got != ASNDatacenter {
		t.Fatalf("expected DATACENTER for AWS, got %s", got)
	}
	if got := ClassifyASN("AS4134 China Telecom Backbone"); got != ASNResidential {
		t.Fatalf("expected RESIDENTIAL for China Telecom, got %s", got)
	}
}

func TestWindowTrackerSoftCapAndRecovery(t *testing.T) {
	now := time.Date(2026, 11, 23, 10, 0, 0, 0, time.UTC)
	var notifications []struct {
		slotID  string
		cooling bool
		reason  string
	}

	tracker := NewWindowTracker(func(slotID string, cooling bool, usagePercent float64, reason string) {
		notifications = append(notifications, struct {
			slotID  string
			cooling bool
			reason  string
		}{slotID: slotID, cooling: cooling, reason: reason})
	})
	tracker.SetNowFunc(func() time.Time { return now })
	tracker.ConfigureSlot("slot-1", 75, 100000)

	// 第一次记录 50,000 tokens -> 50% (< 75%)
	pct, cooling := tracker.RecordTokens("slot-1", 50000, 75)
	if cooling || pct != 50.0 {
		t.Fatalf("expected 50%% not cooling, got %.1f%% cooling=%v", pct, cooling)
	}

	// 第二次记录 30,000 tokens -> 80% (>= 75%)，触发 SOFT_CAP_REACHED
	now = now.Add(1 * time.Hour)
	pct, cooling = tracker.RecordTokens("slot-1", 30000, 75)
	if !cooling || pct != 80.0 {
		t.Fatalf("expected 80%% cooling=true, got %.1f%% cooling=%v", pct, cooling)
	}
	if len(notifications) != 1 || !notifications[0].cooling || notifications[0].reason != "SOFT_CAP_REACHED" {
		t.Fatalf("expected SOFT_CAP_REACHED callback, got %+v", notifications)
	}

	// 推进时间超过 5h 使第一次 50,000 过期 -> 剩 30% (< 75%)，触发恢复
	now = now.Add(4*time.Hour + 10*time.Minute)
	pct, cooling = tracker.Snapshot("slot-1")
	if cooling || pct != 30.0 {
		t.Fatalf("expected 30%% cooling=false after window slide, got %.1f%% cooling=%v", pct, cooling)
	}
	if len(notifications) != 2 || notifications[1].cooling || notifications[1].reason != "SOFT_CAP_RECOVERED" {
		t.Fatalf("expected SOFT_CAP_RECOVERED callback, got %+v", notifications)
	}

	// 验证 RecordTokenUsage / ReplayTokenSample / DetailedSnapshot 区分计费与总 Token，且过期样本被忽略
	tracker.ReplayTokenSample("slot-2", 4000, 24000, 75, now.Add(-6*time.Hour)) // 超 5h 应忽略
	tracker.ReplayTokenSample("slot-2", 10000, 110000, 75, now.Add(-1*time.Hour))
	tracker.RecordTokenUsage("slot-2", 5000, 55000, 75)
	pct2, _, billable2, total2, reqs2 := tracker.DetailedSnapshot("slot-2")
	if pct2 != 3.0 || billable2 != 15000 || total2 != 165000 || reqs2 != 2 {
		t.Fatalf("unexpected DetailedSnapshot for slot-2: pct=%.1f billable=%d total=%d reqs=%d", pct2, billable2, total2, reqs2)
	}
}

func TestProbeEgressConflictAndRunDoctor(t *testing.T) {
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "application/json")
		_, _ = w.Write([]byte(`{"ip":"198.51.100.77","org":"AS7922 Comcast Cable Communications"}`))
	}))
	defer srv.Close()

	fakeHome := t.TempDir()
	_ = os.MkdirAll(filepath.Join(fakeHome, ".codex"), 0o755)
	_ = os.WriteFile(filepath.Join(fakeHome, ".codex", "auth.json"), []byte(`{"token":"ok"}`), 0o600)

	fakeBin := filepath.Join(fakeHome, "fake-codex")
	_ = os.WriteFile(fakeBin, []byte("#!/bin/sh\necho 'codex-cli 0.161.0'\n"), 0o755)

	cfg := &config.WorkerConfig{
		WorkerID: "worker-doc-test",
		Slots: []config.SlotConfig{
			{
				SlotID:     "codex-a",
				EngineType: config.EngineCodexAppServer,
				HomeDir:    fakeHome,
				CLIBinary:  fakeBin,
				Enabled:    true,
			},
			{
				SlotID:     "codex-b",
				EngineType: config.EngineCodexAppServer,
				HomeDir:    fakeHome,
				CLIBinary:  fakeBin,
				Enabled:    true,
			},
			{
				SlotID:     "codex-c",
				EngineType: config.EngineCodexAppServer,
				HomeDir:    fakeHome,
				CLIBinary:  fakeBin,
				Enabled:    true,
			},
		},
	}

	report, err := RunDoctor(context.Background(), cfg, srv.URL)
	if err != nil {
		t.Fatalf("RunDoctor failed: %v", err)
	}
	if len(report.Slots) != 3 {
		t.Fatalf("expected 3 slots in report, got %d", len(report.Slots))
	}
	if !report.Slots[0].CLIOK || !report.Slots[0].CredentialsFound || !report.Slots[0].ProxyReachable {
		t.Fatalf("expected slot[0] checks ok: %+v", report.Slots[0])
	}
	// 3 个同平台槽位共用同一出口 IP，必须触发 HIGH_RISK 冲突警告
	if len(report.IPConflictAlerts) != 1 || report.IPConflictAlerts[0].Severity != "HIGH_RISK" {
		t.Fatalf("expected HIGH_RISK IP conflict alert, got %+v", report.IPConflictAlerts)
	}
	if report.Healthy {
		t.Fatalf("expected report.Healthy=false when >2 same-engine slots share one IP")
	}
}
