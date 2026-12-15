package runtime

import (
	"context"
	"fmt"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync/atomic"
	"testing"
)

func TestIsNewerVersion(t *testing.T) {
	cases := []struct {
		current string
		latest  string
		want    bool
	}{
		{"0.114.0", "0.177.4", true},
		{"v1.5.20", "1.5.31", true},
		{"2.1.347", "2.1.347", false},
		{"2.2.0", "2.1.347", false},
		{"1.0.0-beta.1", "1.0.0", true},
		{"1.0.0", "1.0.0-beta.1", false},
		{"1.0.0-alpha.1", "1.0.0-alpha.2", true},
		{"installed", "1.0.0", false},
		{"", "1.0.0", false},
		{"1.0.0", "", false},
	}
	for _, tc := range cases {
		if got := IsNewerVersion(tc.current, tc.latest); got != tc.want {
			t.Errorf("IsNewerVersion(%q, %q) = %v, want %v", tc.current, tc.latest, got, tc.want)
		}
	}
}

func TestUpdateCheckerCheckAllFallbackAndRefreshLocal(t *testing.T) {
	var codexInstalledVer atomic.Value
	codexInstalledVer.Store("0.114.0")

	primarySrv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		switch r.URL.Path {
		case "/@openai/codex/latest":
			// 模拟国内镜像暂时 503，验证回退到 official 源
			w.WriteHeader(http.StatusServiceUnavailable)
		case "/@anthropic-ai/claude-code/latest":
			w.Header().Set("Content-Type", "application/json")
			_, _ = w.Write([]byte(`{"name":"@anthropic-ai/claude-code","version":"2.1.347"}`))
		default:
			w.WriteHeader(http.StatusNotFound)
		}
	}))
	defer primarySrv.Close()

	officialSrv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path == "/@openai/codex/latest" {
			w.Header().Set("Content-Type", "application/json")
			_, _ = w.Write([]byte(`{"name":"@openai/codex","version":"0.177.4"}`))
			return
		}
		w.WriteHeader(http.StatusNotFound)
	}))
	defer officialSrv.Close()

	agySrv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		expectedPath := fmt.Sprintf("/manifests/%s.json", antigravityManifestPlatform())
		if r.URL.Path == expectedPath {
			w.Header().Set("Content-Type", "application/json")
			_, _ = w.Write([]byte(`{"version":"1.5.31","url":"https://example.com/agy.tar.gz","sha512":"abc"}`))
			return
		}
		w.WriteHeader(http.StatusNotFound)
	}))
	defer agySrv.Close()

	checker := NewUpdateChecker()
	checker.SetEndpoints(UpdateEndpoints{
		NpmmirrorBaseURL:           primarySrv.URL,
		NpmOfficialBaseURL:         officialSrv.URL,
		AntigravityManifestBaseURL: agySrv.URL,
	})
	checker.SetDetectFunc(func(ctx context.Context, baseHome ...string) RuntimesReport {
		return RuntimesReport{
			Runtimes: []RuntimeEntry{
				{
					Vendor:      VendorCodex,
					DisplayName: "OpenAI Codex CLI",
					Installed:   true,
					Version:     codexInstalledVer.Load().(string),
					Source:      SourceManaged,
				},
				{
					Vendor:      VendorClaude,
					DisplayName: "Claude Code CLI",
					Installed:   true,
					Version:     "2.1.347",
					Source:      SourceManaged,
				},
				{
					Vendor:      VendorAntigravity,
					DisplayName: "Google Antigravity CLI (agy)",
					Installed:   false,
					Version:     "",
				},
			},
		}
	})

	report := checker.CheckAll(context.Background(), "", CheckUpdatesRequest{Mirror: MirrorNpmmirror})
	if report.UpdateCount != 1 || report.LastUpdateCheckAt == "" {
		t.Fatalf("expected 1 update available with check timestamp, got %+v", report)
	}
	byVendor := map[string]RuntimeEntry{}
	for _, rt := range report.Runtimes {
		byVendor[rt.Vendor] = rt
	}
	if !byVendor[VendorCodex].UpdateAvailable || byVendor[VendorCodex].LatestVersion != "0.177.4" {
		t.Fatalf("expected codex update 0.177.4 via fallback, got %+v", byVendor[VendorCodex])
	}
	if byVendor[VendorClaude].UpdateAvailable || byVendor[VendorClaude].LatestVersion != "2.1.347" {
		t.Fatalf("expected claude up to date at 2.1.347, got %+v", byVendor[VendorClaude])
	}
	// 未安装的 antigravity 应保留 latest_version 展示，但不能计入 update_available
	if byVendor[VendorAntigravity].UpdateAvailable || byVendor[VendorAntigravity].LatestVersion != "1.5.31" {
		t.Fatalf("expected uninstalled agy not flagged update_available, got %+v", byVendor[VendorAntigravity])
	}

	summary := checker.CachedSummary()
	if summary.UpdateCount != 1 || len(summary.Updates) != 1 || summary.Updates[0].Vendor != VendorCodex {
		t.Fatalf("unexpected cached summary: %+v", summary)
	}

	// 模拟用户完成 Codex CLI 升级后 RefreshLocal，无需网络请求即可消除提示
	codexInstalledVer.Store("0.177.4")
	after := checker.RefreshLocal(context.Background(), "")
	if after.UpdateCount != 0 {
		t.Fatalf("expected UpdateCount=0 after upgrade, got %+v", after)
	}
	if s2 := checker.CachedSummary(); s2.UpdateCount != 0 || len(s2.Updates) != 0 {
		t.Fatalf("expected cached summary cleared after upgrade, got %+v", s2)
	}

	// 验证瞬时检查失败时保留上次已知 latest_version 并记录 check_error
	checker.SetEndpoints(UpdateEndpoints{
		NpmmirrorBaseURL:           "http://127.0.0.1:1",
		NpmOfficialBaseURL:         "",
		AntigravityManifestBaseURL: "http://127.0.0.1:1",
	})
	errReport := checker.CheckAll(context.Background(), "", CheckUpdatesRequest{Mirror: MirrorNpmmirror})
	for _, rt := range errReport.Runtimes {
		if rt.CheckError == "" || !strings.Contains(rt.CheckError, "connect") && rt.CheckError == "" {
			t.Fatalf("expected check_error recorded for %s, got %+v", rt.Vendor, rt)
		}
		if rt.LatestVersion == "" {
			t.Fatalf("expected previous latest_version preserved on transient failure for %s", rt.Vendor)
		}
	}
}
