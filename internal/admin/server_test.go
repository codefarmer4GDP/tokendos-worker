package admin

import (
	"bytes"
	"context"
	"encoding/base64"
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strconv"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/codefarmer4GDP/tokendos-worker/internal/auth"
	"github.com/codefarmer4GDP/tokendos-worker/internal/config"
	"github.com/codefarmer4GDP/tokendos-worker/internal/discovery"
	"github.com/codefarmer4GDP/tokendos-worker/internal/dispatch"
	"github.com/codefarmer4GDP/tokendos-worker/internal/engine"
	"github.com/codefarmer4GDP/tokendos-worker/internal/engine/antigravity"
	"github.com/codefarmer4GDP/tokendos-worker/internal/httpapi"
	edgepb "github.com/codefarmer4GDP/tokendos-worker/internal/proto"
	tdruntime "github.com/codefarmer4GDP/tokendos-worker/internal/runtime"
	"github.com/codefarmer4GDP/tokendos-worker/internal/usage"
)

type dummyEngine struct {
	slot config.SlotConfig
}

func (d *dummyEngine) Start(ctx context.Context) error { return nil }
func (d *dummyEngine) Close() error                    { return nil }
func (d *dummyEngine) Health() engine.HealthStatus {
	return engine.HealthStatus{Healthy: true, Status: "ONLINE", UpdatedAt: time.Now()}
}
func (d *dummyEngine) SlotState() engine.SlotRuntimeState {
	return engine.SlotRuntimeState{
		SlotID:          d.slot.SlotID,
		EngineType:      d.slot.EngineType,
		CapabilityTier:  d.slot.CapabilityTier(),
		Status:          "ONLINE",
		MaxConcurrency:  1,
		SoftCapPercent:  int32(d.slot.SoftCapPercent),
		BuiltinAttempts: 0,
		RewrittenPaths:  3,
	}
}
func (d *dummyEngine) Infer(ctx context.Context, req *edgepb.CanonicalRequest, emit engine.EventEmitter) error {
	return nil
}

func TestAdminServerEndpoints(t *testing.T) {
	probeSrv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		switch {
		case r.URL.Path == "/v1/models":
			if r.Header.Get("Authorization") != "Bearer sk-slot-a-secret" {
				w.WriteHeader(http.StatusUnauthorized)
				return
			}
			w.Header().Set("Content-Type", "application/json")
			_, _ = w.Write([]byte(`{"data":[{"id":"gpt-6.2-sol"},{"id":"o4-mini"}]}`))
		case strings.HasPrefix(r.URL.Path, "/v1beta/models"):
			if r.Header.Get("x-goog-api-key") != "AIzaSyTest999" {
				w.WriteHeader(http.StatusForbidden)
				return
			}
			w.Header().Set("Content-Type", "application/json")
			_, _ = w.Write([]byte(`{"models":[{"name":"models/gemini-2.5-pro","displayName":"Gemini 2.5 Pro","supportedGenerationMethods":["generateContent"]}]}`))
		default:
			_, _ = w.Write([]byte(`{"ip":"198.51.100.88","org":"AS4134 China Telecom"}`))
		}
	}))
	defer probeSrv.Close()

	tmpDir := t.TempDir()
	_ = os.MkdirAll(filepath.Join(tmpDir, ".claude"), 0o755)
	_ = os.WriteFile(filepath.Join(tmpDir, ".claude", "settings.json"), []byte(`{}`), 0o600)

	cfgPath := filepath.Join(tmpDir, "accounts.yaml")
	cfg := &config.WorkerConfig{
		WorkerID: "worker-admin-01",
		Inference: config.InferenceConfig{
			Enabled: true,
			Listen:  "127.0.0.1:0",
		},
		Slots: []config.SlotConfig{
			{
				SlotID:          "slot-a",
				EngineType:      config.EngineHTTPPassthrough,
				UpstreamBaseURL: probeSrv.URL,
				UpstreamAPIKey:  "sk-slot-a-secret",
				Models:          []string{"gpt-6.2-sol"},
				SoftCapPercent:  75,
				Enabled:         true,
			},
		},
	}
	_ = config.Save(cfgPath, cfg)

	pool := dispatch.New(cfg, cfgPath, func(slot config.SlotConfig) engine.Engine {
		return &dummyEngine{slot: slot}
	})
	infSrv := httpapi.NewServer(pool)
	defer infSrv.Close()
	pool.SetOnInferenceChanged(func(ic config.InferenceConfig) {
		_ = infSrv.Reconcile(ic)
	})
	_ = infSrv.Reconcile(pool.GetInferenceConfig())

	adm := NewServer("127.0.0.1:0", pool, infSrv)
	adm.SetProbeAndDiscoverOverrides(probeSrv.URL, tmpDir)

	ts := httptest.NewServer(adm.Handler())
	defer ts.Close()

	// 1. GET / (UI HTML)
	resp, err := http.Get(ts.URL + "/")
	if err != nil {
		t.Fatalf("GET / failed: %v", err)
	}
	htmlBytes, _ := io.ReadAll(resp.Body)
	resp.Body.Close()
	if !strings.Contains(string(htmlBytes), "TokenDos") {
		t.Fatalf("expected Admin UI HTML")
	}

	// 2. GET /api/status & GET /api/slots
	resp, err = http.Get(ts.URL + "/api/status")
	if err != nil || resp.StatusCode != 200 {
		t.Fatalf("GET /api/status failed: %v", err)
	}
	resp.Body.Close()

	resp, err = http.Get(ts.URL + "/api/slots")
	if err != nil || resp.StatusCode != 200 {
		t.Fatalf("GET /api/slots failed: %v", err)
	}
	resp.Body.Close()

	// 3. POST /api/slots/slot-a/toggle & PUT /api/slots/slot-a/config
	resp, err = http.Post(ts.URL+"/api/slots/slot-a/toggle", "application/json", bytes.NewReader([]byte(`{}`)))
	if err != nil || resp.StatusCode != 200 {
		t.Fatalf("POST toggle failed: %v", err)
	}
	var toggled dispatch.SlotView
	_ = json.NewDecoder(resp.Body).Decode(&toggled)
	resp.Body.Close()
	if toggled.Config.Enabled {
		t.Fatalf("expected slot-a to be toggled to disabled")
	}

	putReq, _ := http.NewRequest(http.MethodPut, ts.URL+"/api/slots/slot-a/config", bytes.NewReader([]byte(`{"soft_cap_percent":70}`)))
	resp, err = http.DefaultClient.Do(putReq)
	if err != nil || resp.StatusCode != 200 {
		t.Fatalf("PUT config failed: %v", err)
	}
	var updated dispatch.SlotView
	_ = json.NewDecoder(resp.Body).Decode(&updated)
	resp.Body.Close()
	if updated.Config.SoftCapPercent != 70 {
		t.Fatalf("expected soft_cap_percent updated to 70, got %d", updated.Config.SoftCapPercent)
	}

	// 4. GET /api/inference & PUT /api/inference & POST /api/keys -> 验证自动启动推理监听
	resp, err = http.Get(ts.URL + "/api/inference")
	if err != nil || resp.StatusCode != 200 {
		t.Fatalf("GET /api/inference failed: %v", err)
	}
	resp.Body.Close()

	putInfReq, _ := http.NewRequest(http.MethodPut, ts.URL+"/api/inference", bytes.NewReader([]byte(`{"public_base_url":"http://203.0.113.10:9530","queue_wait_ms":2500}`)))
	resp, err = http.DefaultClient.Do(putInfReq)
	if err != nil || resp.StatusCode != 200 {
		t.Fatalf("PUT /api/inference failed: %v", err)
	}
	resp.Body.Close()

	resp, err = http.Post(ts.URL+"/api/keys", "application/json", bytes.NewReader([]byte(`{"name":"example-client-main","rpm":120,"max_concurrency":2}`)))
	if err != nil || resp.StatusCode != 200 {
		t.Fatalf("POST /api/keys failed: %v", err)
	}
	var createdKeyResp struct {
		OK      bool                             `json:"ok"`
		APIKey  string                           `json:"api_key"`
		Key     dispatch.APIKeyView              `json:"key"`
		Runtime dispatch.InferenceStatusSnapshot `json:"runtime"`
	}
	_ = json.NewDecoder(resp.Body).Decode(&createdKeyResp)
	resp.Body.Close()
	if !createdKeyResp.OK || !strings.HasPrefix(createdKeyResp.APIKey, "tdw_sk_") || !createdKeyResp.Runtime.Listening {
		t.Fatalf("expected listening=true after creating key, got %+v", createdKeyResp)
	}
	if createdKeyResp.Key.Key != createdKeyResp.APIKey {
		t.Fatalf("expected created key view to include plaintext key %q, got %q", createdKeyResp.APIKey, createdKeyResp.Key.Key)
	}

	// GET /api/keys 返回列表也应包含完整 key 供随时复制
	resp, err = http.Get(ts.URL + "/api/keys")
	if err != nil || resp.StatusCode != 200 {
		t.Fatalf("GET /api/keys failed: %v", err)
	}
	var listKeysResp struct {
		Keys []dispatch.APIKeyView `json:"keys"`
	}
	_ = json.NewDecoder(resp.Body).Decode(&listKeysResp)
	resp.Body.Close()
	if len(listKeysResp.Keys) != 1 || listKeysResp.Keys[0].Key != createdKeyResp.APIKey {
		t.Fatalf("expected GET /api/keys to include plaintext key, got %+v", listKeysResp.Keys)
	}

	// GET /api/connect-info
	resp, err = http.Get(ts.URL + "/api/connect-info")
	if err != nil || resp.StatusCode != 200 {
		t.Fatalf("GET /api/connect-info failed: %v", err)
	}
	ciBytes, _ := io.ReadAll(resp.Body)
	resp.Body.Close()
	if !strings.Contains(string(ciBytes), "http://203.0.113.10:9530/v1/messages") {
		t.Fatalf("unexpected connect-info: %s", string(ciBytes))
	}

	// PATCH /api/keys/{id} 停用后监听自动关闭 & DELETE /api/keys/{id}
	patchKeyReq, _ := http.NewRequest(http.MethodPatch, ts.URL+"/api/keys/"+createdKeyResp.Key.ID, bytes.NewReader([]byte(`{"enabled":false}`)))
	resp, err = http.DefaultClient.Do(patchKeyReq)
	if err != nil || resp.StatusCode != 200 {
		t.Fatalf("PATCH /api/keys/{id} failed: %v", err)
	}
	resp.Body.Close()
	if infSrv.RuntimeStatus().Listening {
		t.Fatalf("expected listener stopped when all keys disabled")
	}

	delKeyReq, _ := http.NewRequest(http.MethodDelete, ts.URL+"/api/keys/"+createdKeyResp.Key.ID, nil)
	resp, err = http.DefaultClient.Do(delKeyReq)
	if err != nil || resp.StatusCode != 200 {
		t.Fatalf("DELETE /api/keys/{id} failed: %v", err)
	}
	resp.Body.Close()

	// 5. POST /api/reload & /api/discover & /api/doctor & /metrics
	resp, err = http.Post(ts.URL+"/api/reload", "application/json", nil)
	if err != nil || resp.StatusCode != 200 {
		t.Fatalf("POST /api/reload failed: %v", err)
	}
	resp.Body.Close()

	resp, _ = http.Get(ts.URL + "/api/discover")
	resp.Body.Close()
	resp, _ = http.Get(ts.URL + "/api/doctor")
	resp.Body.Close()

	resp, err = http.Get(ts.URL + "/metrics")
	if err != nil || resp.StatusCode != 200 {
		t.Fatalf("GET /metrics failed: %v", err)
	}
	metricsBytes, _ := io.ReadAll(resp.Body)
	resp.Body.Close()
	if !strings.Contains(string(metricsBytes), "tokendos_worker_inference_listening") || !strings.Contains(string(metricsBytes), "tokendos_slot_rewritten_paths_total") {
		t.Fatalf("unexpected prometheus metrics output: %s", string(metricsBytes))
	}

	// 6. GET /api/config & PUT /api/config
	putCfgReq, _ := http.NewRequest(http.MethodPut, ts.URL+"/api/config", bytes.NewReader([]byte(`{"worker_id":"worker-admin-02"}`)))
	resp, err = http.DefaultClient.Do(putCfgReq)
	if err != nil || resp.StatusCode != 200 {
		t.Fatalf("PUT /api/config failed: %v", err)
	}
	var putCfgResp struct {
		OK     bool                `json:"ok"`
		Config dispatch.ConfigView `json:"config"`
	}
	_ = json.NewDecoder(resp.Body).Decode(&putCfgResp)
	resp.Body.Close()
	if !putCfgResp.OK || putCfgResp.Config.WorkerID != "worker-admin-02" {
		t.Fatalf("unexpected PUT /api/config response: %+v", putCfgResp)
	}

	// 7. POST /api/slots (ANTIGRAVITY_CLI) -> drain -> delete
	resp, err = http.Post(ts.URL+"/api/slots", "application/json", bytes.NewReader([]byte(`{"slot_id":"slot-agy","engine_type":"ANTIGRAVITY_CLI","models":["gemini-4-argon-high"],"soft_cap_percent":75,"enabled":true}`)))
	if err != nil || resp.StatusCode != 200 {
		t.Fatalf("POST /api/slots ANTIGRAVITY_CLI failed: %v", err)
	}
	resp.Body.Close()

	resp, _ = http.Post(ts.URL+"/api/slots/slot-agy/drain", "application/json", bytes.NewReader([]byte(`{"draining":true}`)))
	resp.Body.Close()
	delSlotReq, _ := http.NewRequest(http.MethodDelete, ts.URL+"/api/slots/slot-agy", nil)
	resp, _ = http.DefaultClient.Do(delSlotReq)
	resp.Body.Close()

	// 8. POST /api/login/start & /api/runtimes & /api/auth/*
	mockScript := filepath.Join(tmpDir, "mock-agy-login.sh")
	scriptBody := "#!/bin/sh\necho \"Open https://accounts.google.com/o/oauth2/v2/auth?client_id=agy_test&state=s1\"\nIFS= read -r auth_code\necho \"Received code: $auth_code\"\nexit 0\n"
	_ = os.WriteFile(mockScript, []byte(scriptBody), 0o755)
	adm.LoginManager().SetCommandOverride("/bin/sh", mockScript)

	loginReqBody, _ := json.Marshal(map[string]any{
		"provider": "antigravity",
		"slot_id":  "slot-agy-01",
		"home_dir": filepath.Join(tmpDir, "slot-agy-login-home"),
	})
	resp, _ = http.Post(ts.URL+"/api/login/start", "application/json", bytes.NewReader(loginReqBody))
	var loginSnap LoginSessionSnapshot
	_ = json.NewDecoder(resp.Body).Decode(&loginSnap)
	resp.Body.Close()
	for i := 0; i < 40; i++ {
		resp, _ = http.Get(ts.URL + "/api/login/status/" + loginSnap.SessionID)
		var st LoginSessionSnapshot
		_ = json.NewDecoder(resp.Body).Decode(&st)
		resp.Body.Close()
		if st.OAuthURL != "" {
			break
		}
		time.Sleep(15 * time.Millisecond)
	}
	_, _ = http.Post(ts.URL+"/api/login/"+loginSnap.SessionID+"/input", "application/json", bytes.NewReader([]byte(`{"input":"4/0MockAuthCode"}`)))

	adm.InstallManager().SetInstallRunner(func(ctx context.Context, req tdruntime.InstallRequest, logFn func(string)) (*tdruntime.RuntimeEntry, error) {
		return &tdruntime.RuntimeEntry{Vendor: req.Vendor, Installed: true, Version: "1.5.7"}, nil
	})
	resp, _ = http.Get(ts.URL + "/api/runtimes")
	resp.Body.Close()

	resp, _ = http.Post(ts.URL+"/api/auth/import", "application/json", bytes.NewReader([]byte(`{"provider":"antigravity","method":"gemini_api_key","slot_id":"agy-key-01","api_key":"AIzaSyTest999"}`)))
	var impRes auth.AuthCredentialResult
	_ = json.NewDecoder(resp.Body).Decode(&impRes)
	resp.Body.Close()
	if !impRes.OK {
		t.Fatalf("expected /api/auth/import ok")
	}

	// 8.5 POST /api/slots/slot-a/discover-models & POST /api/models/discover
	adm.ModelDiscoverer().SetEndpoints(discovery.Endpoints{
		GeminiBaseURL: probeSrv.URL,
	})
	resp, err = http.Post(ts.URL+"/api/slots/slot-a/discover-models", "application/json", bytes.NewReader([]byte(`{}`)))
	if err != nil || resp.StatusCode != 200 {
		t.Fatalf("POST /api/slots/slot-a/discover-models failed: err=%v status=%v", err, resp)
	}
	var slotDisc discovery.DiscoverModelsResponse
	_ = json.NewDecoder(resp.Body).Decode(&slotDisc)
	resp.Body.Close()
	if slotDisc.Source != "live" || len(slotDisc.Models) != 2 {
		t.Fatalf("unexpected slot-a discover-models result: %+v", slotDisc)
	}

	discBody, _ := json.Marshal(map[string]any{
		"slot_id":     "agy-key-01",
		"engine_type": config.EngineAntigravityCLI,
		"home_dir":    impRes.HomeDir,
	})
	resp, err = http.Post(ts.URL+"/api/models/discover", "application/json", bytes.NewReader(discBody))
	if err != nil || resp.StatusCode != 200 {
		t.Fatalf("POST /api/models/discover failed: err=%v status=%v", err, resp)
	}
	var agyDisc discovery.DiscoverModelsResponse
	_ = json.NewDecoder(resp.Body).Decode(&agyDisc)
	resp.Body.Close()
	if agyDisc.Source != "live" || len(agyDisc.Models) != 1 || agyDisc.Models[0].ID != "gemini-2.5-pro" {
		t.Fatalf("unexpected agy discover-models result: %+v", agyDisc)
	}

	// 9. POST /api/drain
	resp, err = http.Post(ts.URL+"/api/drain", "application/json", bytes.NewReader([]byte(`{"reason":"MAINTENANCE","grace_seconds":1}`)))
	if err != nil || resp.StatusCode != 200 {
		t.Fatalf("POST /api/drain failed: %v", err)
	}
	resp.Body.Close()
	if !pool.IsDraining() {
		t.Fatalf("expected pool draining=true after POST /api/drain")
	}
}

func TestAdminPublicIPDiscovery(t *testing.T) {
	ipSrv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		_, _ = w.Write([]byte("203.0.113.10\n"))
	}))
	defer ipSrv.Close()

	cfg := &config.WorkerConfig{
		WorkerID: "test-worker-ip",
		Inference: config.InferenceConfig{
			Enabled: true,
			Listen:  "0.0.0.0:9530",
		},
	}
	pool := dispatch.New(cfg, "", nil)
	srv := NewServer("127.0.0.1:0", pool, nil)
	srv.PublicIPDiscoverer().SetEndpoints([]string{ipSrv.URL})

	ts := httptest.NewServer(srv.Handler())
	defer ts.Close()

	resp, err := http.Get(ts.URL + "/api/system/public-ip")
	if err != nil {
		t.Fatalf("GET /api/system/public-ip failed: %v", err)
	}
	defer resp.Body.Close()
	if resp.StatusCode != http.StatusOK {
		t.Fatalf("expected 200, got %d", resp.StatusCode)
	}
	var body struct {
		OK               bool   `json:"ok"`
		IP               string `json:"ip"`
		SuggestedBaseURL string `json:"suggested_base_url"`
	}
	if err := json.NewDecoder(resp.Body).Decode(&body); err != nil {
		t.Fatalf("decode failed: %v", err)
	}
	if !body.OK || body.IP != "203.0.113.10" || body.SuggestedBaseURL != "http://203.0.113.10:9530" {
		t.Fatalf("unexpected public ip payload: %+v", body)
	}
}

func TestAdminAccountNameQuotaAndExport(t *testing.T) {
	tmpDir := t.TempDir()
	agyHome := filepath.Join(tmpDir, "agy-acc-home")
	if err := os.MkdirAll(filepath.Join(agyHome, ".gemini", "antigravity-cli"), 0o700); err != nil {
		t.Fatal(err)
	}
	_ = os.WriteFile(filepath.Join(agyHome, ".gemini", "antigravity-cli", "oauth_credentials.json"), []byte(`{
		"email": "tester@gmail.com"
	}`), 0o600)
	_ = os.WriteFile(auth.AgyTokenFilePath(agyHome), []byte(`{
		"token": {"access_token": "ya29.mock", "refresh_token": "1//0gMockRT"},
		"auth_method": "consumer"
	}`), 0o600)

	cfgPath := filepath.Join(tmpDir, "accounts.yaml")
	cfg := &config.WorkerConfig{WorkerID: "test-w-export"}
	pool := dispatch.New(cfg, cfgPath, nil)
	adm := NewServer("127.0.0.1:0", pool, nil)
	ts := httptest.NewServer(adm.Handler())
	defer ts.Close()

	mockAgy := filepath.Join(tmpDir, "mock-agy.sh")
	_ = os.WriteFile(mockAgy, []byte(`#!/bin/sh
if [ "$1" = "usage" ] && [ "$2" = "--json" ]; then
  cat <<'EOF'
{
  "status": "SUCCESS",
  "command": {
    "name": "usage",
    "data": {
      "groups": [
        {
          "name": "Gemini Models",
          "buckets": [
            {"id": "gemini-5h", "name": "Five Hour Limit Remaining", "window": "5h", "remaining_fraction": 0.72, "reset_time": "2029-12-03T08:22:25Z"},
            {"id": "gemini-weekly", "name": "Weekly Limit Remaining", "window": "weekly", "remaining_fraction": 0.45, "reset_time": "2029-12-08T07:33:50Z"}
          ]
        }
      ]
    }
  }
}
EOF
  exit 0
fi
exit 1
`), 0o755)

	// 1. 仅传 name 不传 slot_id 创建账号，自动生成内部 ID 并保留展示名称
	createBytes, _ := json.Marshal(map[string]any{
		"name":        "主用 Google 账号",
		"engine_type": "ANTIGRAVITY_CLI",
		"home_dir":    agyHome,
		"cli_binary":  mockAgy,
		"models":      []string{"gemini-4-neon"},
		"enabled":     true,
	})
	resp, err := http.Post(ts.URL+"/api/slots", "application/json", bytes.NewReader(createBytes))
	if err != nil || resp.StatusCode != 200 {
		t.Fatalf("POST /api/slots with name only failed: err=%v resp=%+v", err, resp)
	}
	var created struct {
		DisplayName string            `json:"display_name"`
		Email       string            `json:"email"`
		Config      config.SlotConfig `json:"config"`
	}
	_ = json.NewDecoder(resp.Body).Decode(&created)
	resp.Body.Close()
	if created.Config.SlotID == "" || created.DisplayName != "主用 Google 账号" || created.Email != "tester@gmail.com" {
		t.Fatalf("unexpected created slot view: %+v", created)
	}

	// 2. 更新账号名称
	putReq, _ := http.NewRequest(http.MethodPut, ts.URL+"/api/slots/"+created.Config.SlotID+"/config", bytes.NewReader([]byte(`{"name":"tester-renamed@gmail.com"}`)))
	resp, err = http.DefaultClient.Do(putReq)
	if err != nil || resp.StatusCode != 200 {
		t.Fatalf("PUT config rename failed: %v", err)
	}
	var renamed struct {
		DisplayName string `json:"display_name"`
	}
	_ = json.NewDecoder(resp.Body).Decode(&renamed)
	resp.Body.Close()
	if renamed.DisplayName != "tester-renamed@gmail.com" {
		t.Fatalf("expected renamed display_name, got %q", renamed.DisplayName)
	}

	// 3. Antigravity 配额查询通过官方 agy usage --json 返回真实窗口（绝不直连 v1internal）
	resp, err = http.Post(ts.URL+"/api/slots/"+created.Config.SlotID+"/quota?refresh=1", "application/json", nil)
	if err != nil || resp.StatusCode != 200 {
		t.Fatalf("POST quota failed: %v", err)
	}
	var qSnap discovery.AccountQuotaSnapshot
	_ = json.NewDecoder(resp.Body).Decode(&qSnap)
	resp.Body.Close()
	if qSnap.Source != "live" || qSnap.Email != "tester@gmail.com" || len(qSnap.Windows) != 2 || qSnap.Windows[0].RemainingPercent != 72 || qSnap.Error != "" {
		t.Fatalf("unexpected single quota snapshot: %+v", qSnap)
	}

	resp, err = http.Get(ts.URL + "/api/slots/quotas")
	if err != nil || resp.StatusCode != 200 {
		t.Fatalf("GET /api/slots/quotas failed: %v", err)
	}
	resp.Body.Close()

	// 3.1 若后续刷新失败（非鉴权失败），应返回 error 但保留上次有效配额窗口
	_ = os.WriteFile(mockAgy, []byte("#!/bin/sh\necho 'temporary upstream timeout' >&2\nexit 1\n"), 0o755)
	resp, err = http.Post(ts.URL+"/api/slots/"+created.Config.SlotID+"/quota?refresh=1", "application/json", nil)
	if err != nil || resp.StatusCode != 200 {
		t.Fatalf("POST quota retry failed: %v", err)
	}
	var errQuotaSnap discovery.AccountQuotaSnapshot
	_ = json.NewDecoder(resp.Body).Decode(&errQuotaSnap)
	resp.Body.Close()
	if errQuotaSnap.Source != "error" || !strings.Contains(errQuotaSnap.Error, "temporary upstream timeout") {
		t.Fatalf("expected error quota snapshot, got %+v", errQuotaSnap)
	}
	if len(errQuotaSnap.Windows) != 2 || errQuotaSnap.Windows[0].RemainingPercent != 72 {
		t.Fatalf("expected prior live windows preserved on transient refresh error, got %+v", errQuotaSnap)
	}

	// 4. 单账号导出为 sub2api-data JSON（Antigravity cli_login 严禁导出 OAuth refresh_token）
	resp, err = http.Get(ts.URL + "/api/slots/" + created.Config.SlotID + "/export")
	if err != nil || resp.StatusCode != 200 {
		t.Fatalf("GET single export failed: %v", err)
	}
	var exp discovery.Sub2APIDataPayload
	_ = json.NewDecoder(resp.Body).Decode(&exp)
	resp.Body.Close()
	if exp.Type != "sub2api-data" || exp.Version != 1 || len(exp.Accounts) != 1 {
		t.Fatalf("unexpected single export payload: %+v", exp)
	}
	if exp.Accounts[0].Name != "tester-renamed@gmail.com" || exp.Accounts[0].Type != "cli_login" {
		t.Fatalf("unexpected exported account details: %+v", exp.Accounts[0])
	}
	if _, leaked := exp.Accounts[0].Credentials["refresh_token"]; leaked {
		t.Fatalf("antigravity cli_login export must not leak refresh_token: %+v", exp.Accounts[0].Credentials)
	}

	// 5. 批量导出
	resp, err = http.Get(ts.URL + "/api/slots/export?ids=" + created.Config.SlotID)
	if err != nil || resp.StatusCode != 200 {
		t.Fatalf("GET batch export failed: %v", err)
	}
	var batchExp discovery.Sub2APIDataPayload
	_ = json.NewDecoder(resp.Body).Decode(&batchExp)
	resp.Body.Close()
	if len(batchExp.Accounts) != 1 {
		t.Fatalf("expected 1 batch exported account, got %d", len(batchExp.Accounts))
	}
}

func TestAdminMultiKeyScopesRoutingUpdateAndAutoDrain(t *testing.T) {
	homeRoot := t.TempDir()
	agHome := filepath.Join(homeRoot, "agy-1")
	if err := os.MkdirAll(filepath.Join(agHome, ".gemini", "antigravity-cli"), 0o700); err != nil {
		t.Fatalf("mkdir agy failed: %v", err)
	}
	if err := os.WriteFile(filepath.Join(agHome, ".gemini", "antigravity-cli", "oauth_credentials.json"), []byte(`{
		"email": "drain-test@gmail.com"
	}`), 0o600); err != nil {
		t.Fatalf("write oauth_credentials.json failed: %v", err)
	}

	cfg := &config.WorkerConfig{
		WorkerID: "w-admin-route",
		Inference: config.InferenceConfig{
			Enabled: true,
			Listen:  "127.0.0.1:0",
		},
		Slots: []config.SlotConfig{
			{
				SlotID:     "agy-1",
				Name:       "drain-test@gmail.com",
				EngineType: config.EngineAntigravityCLI,
				HomeDir:    agHome,
				Models:     []string{"claude-opus-5-5", "gemini-4-neon"},
				Enabled:    true,
			},
			{
				SlotID:     "claude-1",
				Name:       "claude@example.com",
				EngineType: config.EngineClaudeCLI,
				Models:     []string{"claude-sonnet-4-5"},
				Enabled:    true,
			},
		},
	}

	pool := dispatch.New(cfg, filepath.Join(t.TempDir(), "accounts.yaml"), nil)
	adm := NewServer("127.0.0.1:0", pool, nil)
	adm.SetProbeAndDiscoverOverrides("", homeRoot)

	ts := httptest.NewServer(adm.Handler())
	defer ts.Close()

	// 1. 创建允许多个引擎 + 多个账号的 API Key
	createBody := `{
		"name": "multi-scope-key",
		"allowed_engines": ["CLAUDE_CLI", "ANTIGRAVITY_CLI"],
		"allowed_slots": ["agy-1", "claude-1"],
		"allowed_models": ["claude-opus-5-5", "claude-sonnet-4-5"]
	}`
	resp, err := http.Post(ts.URL+"/api/keys", "application/json", strings.NewReader(createBody))
	if err != nil || resp.StatusCode != 200 {
		t.Fatalf("POST /api/keys multi failed: err=%v resp=%v", err, resp)
	}
	var keyRes struct {
		OK  bool                `json:"ok"`
		Key dispatch.APIKeyView `json:"key"`
	}
	_ = json.NewDecoder(resp.Body).Decode(&keyRes)
	resp.Body.Close()
	if !keyRes.OK || len(keyRes.Key.AllowedEngines) != 2 || len(keyRes.Key.AllowedSlots) != 2 {
		t.Fatalf("expected 2 engines & 2 slots saved, got %+v", keyRes.Key)
	}

	// 2. PATCH 更新允许引擎与允许账号
	patchReq, _ := http.NewRequest(http.MethodPatch, ts.URL+"/api/keys/"+keyRes.Key.ID, strings.NewReader(`{
		"allowed_engines": ["ANTIGRAVITY_CLI"],
		"allowed_slots": ["agy-1"]
	}`))
	resp, err = http.DefaultClient.Do(patchReq)
	if err != nil || resp.StatusCode != 200 {
		t.Fatalf("PATCH /api/keys failed: %v", err)
	}
	var patchRes struct {
		Key dispatch.APIKeyView `json:"key"`
	}
	_ = json.NewDecoder(resp.Body).Decode(&patchRes)
	resp.Body.Close()
	if len(patchRes.Key.AllowedEngines) != 1 || patchRes.Key.AllowedEngines[0] != "ANTIGRAVITY_CLI" ||
		len(patchRes.Key.AllowedSlots) != 1 || patchRes.Key.AllowedSlots[0] != "agy-1" {
		t.Fatalf("unexpected patched API key: %+v", patchRes.Key)
	}

	// 3. 更新路由策略热生效
	infPut, _ := http.NewRequest(http.MethodPut, ts.URL+"/api/inference", strings.NewReader(`{
		"routing": {
			"strategy": "quota_first",
			"sticky_session": false,
			"sticky_busy_fallback": true,
			"auto_drain_on_quota_exhausted": true,
			"quota_drain_threshold_pct": 95,
			"rate_limit_cooldown_sec": 90,
			"max_failover_attempts": 4
		}
	}`))
	resp, err = http.DefaultClient.Do(infPut)
	if err != nil || resp.StatusCode != 200 {
		t.Fatalf("PUT /api/inference routing failed: %v", err)
	}
	var infRes struct {
		Config config.InferenceConfig `json:"config"`
	}
	_ = json.NewDecoder(resp.Body).Decode(&infRes)
	resp.Body.Close()
	if infRes.Config.Routing.Strategy != "quota_first" || infRes.Config.Routing.QuotaDrainThresholdPct != 95 || infRes.Config.Routing.EffectiveStickySession() {
		t.Fatalf("unexpected routing config updated: %+v", infRes.Config.Routing)
	}

	// 3b. 验证 sequential 策略也可通过 PUT /api/inference 热切换
	seqPut, _ := http.NewRequest(http.MethodPut, ts.URL+"/api/inference", strings.NewReader(`{"routing":{"strategy":"sequential"}}`))
	seqResp, err := http.DefaultClient.Do(seqPut)
	if err != nil || seqResp.StatusCode != 200 {
		t.Fatalf("PUT /api/inference sequential failed: %v", err)
	}
	var seqRes struct {
		Config config.InferenceConfig `json:"config"`
	}
	_ = json.NewDecoder(seqResp.Body).Decode(&seqRes)
	seqResp.Body.Close()
	if seqRes.Config.Routing.Strategy != "sequential" {
		t.Fatalf("expected routing strategy sequential, got %q", seqRes.Config.Routing.Strategy)
	}

	// 4. Antigravity 运行时 429 被动触发局部自动摘流后，GET /api/slots 返回 partial_drained 与 auto_drains
	pool.MarkSlotAutoDrain("agy-1", "claude", "rate_limited", "429 RESOURCE_EXHAUSTED", time.Now().Add(2*time.Hour).UTC())

	resp, err = http.Get(ts.URL + "/api/slots")
	if err != nil || resp.StatusCode != 200 {
		t.Fatalf("GET /api/slots failed: %v", err)
	}
	var slotsRes struct {
		Slots []struct {
			Config  config.SlotConfig       `json:"config"`
			Runtime engine.SlotRuntimeState `json:"runtime"`
		} `json:"slots"`
	}
	_ = json.NewDecoder(resp.Body).Decode(&slotsRes)
	resp.Body.Close()
	var agyFound bool
	for _, s := range slotsRes.Slots {
		if s.Config.SlotID == "agy-1" {
			agyFound = true
			if !s.Runtime.PartialDrained || len(s.Runtime.AutoDrains) != 1 || s.Runtime.AutoDrains[0].Scope != "claude" {
				t.Fatalf("expected agy-1 partial_drained on claude scope, got %+v", s.Runtime)
			}
		}
	}
	if !agyFound {
		t.Fatalf("agy-1 not found in /api/slots response")
	}
}

type mockCodexResetEngine struct {
	slot             config.SlotConfig
	remainingCredits int
	weeklyUsed       float64
}

func (m *mockCodexResetEngine) Start(ctx context.Context) error { return nil }
func (m *mockCodexResetEngine) Close() error                    { return nil }
func (m *mockCodexResetEngine) Infer(ctx context.Context, req *edgepb.CanonicalRequest, emit engine.EventEmitter) error {
	return nil
}
func (m *mockCodexResetEngine) Health() engine.HealthStatus {
	return engine.HealthStatus{Healthy: true, Status: "ONLINE", UpdatedAt: time.Now()}
}
func (m *mockCodexResetEngine) SlotState() engine.SlotRuntimeState {
	return engine.SlotRuntimeState{
		SlotID:         m.slot.SlotID,
		EngineType:     m.slot.EngineType,
		CapabilityTier: m.slot.CapabilityTier(),
		Models:         m.slot.Models,
		Status:         "ONLINE",
		MaxConcurrency: 1,
		SoftCapPercent: 75,
	}
}
func (m *mockCodexResetEngine) CallRPC(ctx context.Context, method string, params any) (json.RawMessage, error) {
	switch method {
	case "account/read":
		return json.RawMessage(`{"account":{"type":"chatgpt","email":"admin-codex@example.com","planType":"plus"},"requiresOpenaiAuth":true}`), nil
	case "account/rateLimits/read":
		credits := []map[string]any{}
		if m.remainingCredits > 0 {
			credits = append(credits, map[string]any{
				"id":        "rc-1",
				"resetType": "codexRateLimits",
				"status":    "available",
				"expiresAt": int64(1798290480),
			})
		}
		b, _ := json.Marshal(map[string]any{
			"rateLimits": map[string]any{
				"limitId":   "codex",
				"planType":  "plus",
				"primary":   map[string]any{"usedPercent": 15, "windowDurationMins": 300, "resetsAt": 1795790000},
				"secondary": map[string]any{"usedPercent": m.weeklyUsed, "windowDurationMins": 10080, "resetsAt": 1796300000},
			},
			"rateLimitResetCredits": map[string]any{
				"availableCount": m.remainingCredits,
				"credits":        credits,
			},
		})
		return b, nil
	case "account/rateLimitResetCredit/consume":
		m.remainingCredits = 0
		m.weeklyUsed = 0
		return json.RawMessage(`{"outcome":"reset"}`), nil
	default:
		return nil, fmt.Errorf("unexpected rpc method: %s", method)
	}
}

func TestAdminSlotTagsAndCodexResetEndpoints(t *testing.T) {
	homeRoot := t.TempDir()
	codexHome := filepath.Join(homeRoot, "codex-slot")
	if err := os.MkdirAll(filepath.Join(codexHome, ".codex"), 0o700); err != nil {
		t.Fatal(err)
	}
	_ = os.WriteFile(filepath.Join(codexHome, ".codex", "auth.json"), []byte(`{
		"auth_mode": "chatgpt",
		"tokens": {
			"access_token": "at-codex-admin",
			"refresh_token": "rt-codex-admin",
			"account_id": "acc_admin"
		},
		"email": "admin-codex@example.com",
		"plan_type": "plus"
	}`), 0o600)

	cfg := &config.WorkerConfig{
		WorkerID: "w-tags-reset",
		Slots: []config.SlotConfig{
			{
				SlotID:     "codex-1",
				EngineType: config.EngineCodexAppServer,
				HomeDir:    codexHome,
				Models:     []string{"gpt-5.3-codex"},
				Enabled:    true,
			},
			{
				SlotID:     "claude-1",
				EngineType: config.EngineClaudeCLI,
				Models:     []string{"claude-sonnet-4-5"},
				Enabled:    true,
			},
		},
	}

	codexEng := &mockCodexResetEngine{
		slot:             cfg.Slots[0],
		remainingCredits: 1,
		weeklyUsed:       100.0,
	}
	pool := dispatch.New(cfg, filepath.Join(t.TempDir(), "accounts.yaml"), func(slot config.SlotConfig) engine.Engine {
		if slot.SlotID == "codex-1" {
			return codexEng
		}
		return &usageTestEngine{slot: slot}
	})
	adm := NewServer("127.0.0.1:0", pool, nil)
	adm.SetProbeAndDiscoverOverrides("", homeRoot)

	ts := httptest.NewServer(adm.Handler())
	defer ts.Close()

	// 0. 校验 /api/auth/methods 与 /api/auth/url 合规收口（Codex / Claude 均拒绝第三方 PKCE）
	for provider, want := range map[string]string{
		"codex":       "device_auth,cli_login,codex_session,api_key",
		"claude":      "cli_login,api_key",
		"antigravity": "cli_login,refresh_token,gemini_api_key,adc",
	} {
		mResp, err := http.Get(ts.URL + "/api/auth/methods?provider=" + provider)
		if err != nil || mResp.StatusCode != 200 {
			t.Fatalf("GET /api/auth/methods?provider=%s failed: err=%v resp=%v", provider, err, mResp)
		}
		var body struct {
			Methods []auth.AuthMethodOption `json:"methods"`
		}
		_ = json.NewDecoder(mResp.Body).Decode(&body)
		mResp.Body.Close()
		ids := make([]string, 0, len(body.Methods))
		for _, m := range body.Methods {
			ids = append(ids, m.ID)
		}
		if strings.Join(ids, ",") != want {
			t.Fatalf("provider=%s auth methods = %v, want %s", provider, ids, want)
		}
		uResp, err := http.Post(ts.URL+"/api/auth/url", "application/json", strings.NewReader(`{"provider":"`+provider+`","slot_id":"s1"}`))
		if err != nil {
			t.Fatalf("POST /api/auth/url failed: %v", err)
		}
		uResp.Body.Close()
		if uResp.StatusCode == http.StatusOK {
			t.Fatalf("expected /api/auth/url rejected for %s, got 200", provider)
		}
	}

	// 1. 验证前端 UI 含账户标签、订阅有效期、Key 按标签筛选与 Codex 重置逻辑
	uiResp, err := http.Get(ts.URL + "/")
	if err != nil || uiResp.StatusCode != 200 {
		t.Fatalf("GET / failed: %v", err)
	}
	uiBytes, _ := io.ReadAll(uiResp.Body)
	uiResp.Body.Close()
	uiStr := string(uiBytes)
	for _, needle := range []string{"账户标签", "订阅有效期", "key-slots-tag-filter", "resetCodexSlotQuota", "slot-tags-modal", "edit-codex-fast-mode", "add-codex-fast-mode", "edit-agy-rt-input", "importEditAgyRT", "导入 Refresh Token (离线写入)"} {
		if !strings.Contains(uiStr, needle) {
			t.Fatalf("expected embedded UI HTML to contain %q", needle)
		}
	}

	// 2. PUT /api/slots/{id}/tags 保存与校验
	putTags := func(slotID string, tags any) *http.Response {
		raw, _ := json.Marshal(map[string]any{"tags": tags})
		req, _ := http.NewRequest(http.MethodPut, ts.URL+"/api/slots/"+slotID+"/tags", bytes.NewReader(raw))
		r, e := http.DefaultClient.Do(req)
		if e != nil {
			t.Fatalf("PUT tags failed: %v", e)
		}
		return r
	}
	resp := putTags("codex-1", []string{" 主力 ", "plus", "Plus", "长期"})
	if resp.StatusCode != 200 {
		t.Fatalf("expected 200 for valid tags, got %d", resp.StatusCode)
	}
	var tagView dispatch.SlotView
	_ = json.NewDecoder(resp.Body).Decode(&tagView)
	resp.Body.Close()
	if len(tagView.Config.Tags) != 3 || tagView.Config.Tags[0] != "主力" || tagView.Config.Tags[1] != "plus" || tagView.Config.Tags[2] != "长期" {
		t.Fatalf("unexpected saved tags: %+v", tagView.Config.Tags)
	}

	// 2b. PUT /api/slots/{id}/config 不传 tags 时不清空已有标签，且支持调整 max_concurrency、priority 与 Codex fast_mode
	cfgReq, _ := http.NewRequest(http.MethodPut, ts.URL+"/api/slots/codex-1/config", strings.NewReader(`{"soft_cap_percent":80,"max_concurrency":3,"priority":2,"fast_mode":true}`))
	cfgResp, err := http.DefaultClient.Do(cfgReq)
	if err != nil || cfgResp.StatusCode != 200 {
		t.Fatalf("PUT config failed: %v", err)
	}
	var cfgView dispatch.SlotView
	_ = json.NewDecoder(cfgResp.Body).Decode(&cfgView)
	cfgResp.Body.Close()
	if len(cfgView.Config.Tags) != 3 {
		t.Fatalf("expected tags preserved on config patch without tags field, got %+v", cfgView.Config.Tags)
	}
	if cfgView.Config.MaxConcurrency != 3 {
		t.Fatalf("expected max_concurrency updated to 3, got %d", cfgView.Config.MaxConcurrency)
	}
	if cfgView.Config.Priority != 2 {
		t.Fatalf("expected priority updated to 2, got %d", cfgView.Config.Priority)
	}
	if !cfgView.Config.FastMode {
		t.Fatalf("expected codex-1 fast_mode updated to true")
	}
	// 不传 max_concurrency、priority 与 fast_mode 时保持原值不被重置
	cfgReq2, _ := http.NewRequest(http.MethodPut, ts.URL+"/api/slots/codex-1/config", strings.NewReader(`{"soft_cap_percent":85}`))
	cfgResp2, err := http.DefaultClient.Do(cfgReq2)
	if err != nil || cfgResp2.StatusCode != 200 {
		t.Fatalf("PUT config 2 failed: %v", err)
	}
	var cfgView2 dispatch.SlotView
	_ = json.NewDecoder(cfgResp2.Body).Decode(&cfgView2)
	cfgResp2.Body.Close()
	if cfgView2.Config.MaxConcurrency != 3 {
		t.Fatalf("expected max_concurrency preserved as 3, got %d", cfgView2.Config.MaxConcurrency)
	}
	if cfgView2.Config.Priority != 2 {
		t.Fatalf("expected priority preserved as 2, got %d", cfgView2.Config.Priority)
	}
	if !cfgView2.Config.FastMode {
		t.Fatalf("expected codex-1 fast_mode preserved as true on partial patch")
	}
	// 显式关闭 fast_mode 并将 priority 重置为 0
	cfgReq3, _ := http.NewRequest(http.MethodPut, ts.URL+"/api/slots/codex-1/config", strings.NewReader(`{"priority":0,"fast_mode":false}`))
	cfgResp3, err := http.DefaultClient.Do(cfgReq3)
	if err != nil || cfgResp3.StatusCode != 200 {
		t.Fatalf("PUT config 3 failed: %v", err)
	}
	var cfgView3 dispatch.SlotView
	_ = json.NewDecoder(cfgResp3.Body).Decode(&cfgView3)
	cfgResp3.Body.Close()
	if cfgView3.Config.Priority != 0 {
		t.Fatalf("expected priority updated to 0, got %d", cfgView3.Config.Priority)
	}
	if cfgView3.Config.FastMode {
		t.Fatalf("expected codex-1 fast_mode updated to false")
	}
	// 非 Codex 账号传 fast_mode:true 不会生效
	cfgClaudeReq, _ := http.NewRequest(http.MethodPut, ts.URL+"/api/slots/claude-1/config", strings.NewReader(`{"fast_mode":true}`))
	cfgClaudeResp, err := http.DefaultClient.Do(cfgClaudeReq)
	if err != nil || cfgClaudeResp.StatusCode != 200 {
		t.Fatalf("PUT claude config failed: %v", err)
	}
	var cfgClaudeView dispatch.SlotView
	_ = json.NewDecoder(cfgClaudeResp.Body).Decode(&cfgClaudeView)
	cfgClaudeResp.Body.Close()
	if cfgClaudeView.Config.FastMode {
		t.Fatalf("expected non-codex claude-1 fast_mode to remain false")
	}

	// 2c. 校验超长 (>20 字符) 与超量 (>10 个) 返回 400
	badLenResp := putTags("claude-1", []string{"123456789012345678901"})
	badLenResp.Body.Close()
	if badLenResp.StatusCode != http.StatusBadRequest {
		t.Fatalf("expected 400 for tag >20 chars, got %d", badLenResp.StatusCode)
	}
	badCountResp := putTags("claude-1", []string{"t1", "t2", "t3", "t4", "t5", "t6", "t7", "t8", "t9", "t10", "t11"})
	badCountResp.Body.Close()
	if badCountResp.StatusCode != http.StatusBadRequest {
		t.Fatalf("expected 400 for >10 tags, got %d", badCountResp.StatusCode)
	}

	// 3. 查询配额触发满额摘流，再调 POST /api/slots/codex-1/reset-quota 自动恢复
	qResp, err := http.Post(ts.URL+"/api/slots/codex-1/quota?refresh=1", "application/json", nil)
	if err != nil || qResp.StatusCode != 200 {
		t.Fatalf("POST quota failed: %v", err)
	}
	qResp.Body.Close()

	// 验证已被自动摘流
	slBefore, _ := http.Get(ts.URL + "/api/slots")
	var slotsBefore struct {
		Slots []slotViewResponse `json:"slots"`
	}
	_ = json.NewDecoder(slBefore.Body).Decode(&slotsBefore)
	slBefore.Body.Close()
	if !slotsBefore.Slots[0].Runtime.AutoDrained {
		t.Fatalf("expected codex-1 to be auto_drained at 100%% weekly usage")
	}

	resetResp, err := http.Post(ts.URL+"/api/slots/codex-1/reset-quota", "application/json", nil)
	if err != nil || resetResp.StatusCode != 200 {
		t.Fatalf("POST reset-quota failed: err=%v resp=%v", err, resetResp)
	}
	var resetBody discovery.CodexResetResult
	_ = json.NewDecoder(resetResp.Body).Decode(&resetBody)
	resetResp.Body.Close()
	if resetBody.WindowsReset != 1 || resetBody.Quota == nil || resetBody.Quota.ResetCredits == nil || *resetBody.Quota.ResetCredits.AvailableCount != 0 {
		t.Fatalf("unexpected reset-quota response: %+v", resetBody)
	}

	// 验证解除自动摘流 & 订阅有效期透传
	slAfter, _ := http.Get(ts.URL + "/api/slots")
	var slotsAfter struct {
		Slots []slotViewResponse `json:"slots"`
	}
	_ = json.NewDecoder(slAfter.Body).Decode(&slotsAfter)
	slAfter.Body.Close()
	if slotsAfter.Slots[0].Runtime.AutoDrained {
		t.Fatalf("expected codex-1 auto_drained cleared after reset-quota")
	}
}

type usageTestEngine struct {
	slot config.SlotConfig
}

func (u *usageTestEngine) Start(ctx context.Context) error { return nil }
func (u *usageTestEngine) Close() error                    { return nil }
func (u *usageTestEngine) Health() engine.HealthStatus {
	return engine.HealthStatus{Healthy: true, Status: "ONLINE", UpdatedAt: time.Now()}
}
func (u *usageTestEngine) SlotState() engine.SlotRuntimeState {
	return engine.SlotRuntimeState{
		SlotID:         u.slot.SlotID,
		EngineType:     u.slot.EngineType,
		CapabilityTier: u.slot.CapabilityTier(),
		Models:         u.slot.Models,
		Status:         "ONLINE",
		MaxConcurrency: 2,
		SoftCapPercent: 75,
	}
}
func (u *usageTestEngine) Infer(ctx context.Context, req *edgepb.CanonicalRequest, emit engine.EventEmitter) error {
	if strings.Contains(req.Model, "fail") {
		return emit(&edgepb.CanonicalEvent{
			EventType: edgepb.EventError,
			Error: &edgepb.ErrorDetail{
				Code:       "upstream_502",
				HTTPStatus: http.StatusBadGateway,
				Message:    "mock upstream error",
			},
		})
	}
	_ = emit(&edgepb.CanonicalEvent{EventType: edgepb.EventTextDelta, Text: "ok"})
	return emit(&edgepb.CanonicalEvent{
		EventType:  edgepb.EventFinish,
		StopReason: "end_turn",
		Usage: &edgepb.UsageReceipt{
			UncachedInputTokens: 120,
			CacheReadTokens:     80,
			CacheWrite5mTokens:  40,
			OutputTokens:        60,
			ReasoningTokens:     15,
			EngineType:          u.slot.EngineType,
			UpstreamModel:       req.Model,
			UsageAvailable:      true,
		},
	})
}

func TestAdminUsageDashboardSnapshotLogsAndMetrics(t *testing.T) {
	tmpDir := t.TempDir()
	cfgPath := filepath.Join(tmpDir, "accounts.yaml")
	dbPath := filepath.Join(tmpDir, "tokendos-worker-usage.db")

	cfg := &config.WorkerConfig{
		WorkerID: "worker-usage-01",
		Inference: config.InferenceConfig{
			Enabled: true,
			Listen:  "127.0.0.1:0",
		},
		Slots: []config.SlotConfig{
			{
				SlotID:     "claude-usage-1",
				Name:       "主账号A",
				EngineType: config.EngineClaudeCLI,
				Models:     []string{"claude-sonnet-4-5", "claude-fail-test"},
				Enabled:    true,
			},
		},
	}
	if err := config.Save(cfgPath, cfg); err != nil {
		t.Fatal(err)
	}

	pool := dispatch.New(cfg, cfgPath, func(slot config.SlotConfig) engine.Engine {
		return &usageTestEngine{slot: slot}
	})
	defer pool.CloseAll()

	// 1. 未挂载 SQLite 时，/api/dashboard/snapshot 与 /api/usage/logs 应优雅返回 enabled=false
	admNoDB := NewServer("127.0.0.1:0", pool, nil)
	tsNoDB := httptest.NewServer(admNoDB.Handler())
	resp, err := http.Get(tsNoDB.URL + "/api/dashboard/snapshot?range=24h")
	if err != nil || resp.StatusCode != 200 {
		t.Fatalf("GET snapshot without DB failed: err=%v resp=%v", err, resp)
	}
	var noDBSnap usage.DashboardSnapshot
	_ = json.NewDecoder(resp.Body).Decode(&noDBSnap)
	resp.Body.Close()
	tsNoDB.Close()
	if noDBSnap.Persistence.Enabled {
		t.Fatalf("expected persistence.enabled=false without SQLite store")
	}

	// 2. 挂载真实 SQLite 并通过 httpapi 发送成功、失败与无匹配模型请求
	store, err := usage.Open(dbPath, 90)
	if err != nil {
		t.Fatalf("usage.Open failed: %v", err)
	}
	defer store.Close()
	pool.SetUsageStore(store)

	keyRes, err := pool.CreateAPIKey(dispatch.CreateAPIKeyRequest{Name: "报表测试Key"})
	if err != nil {
		t.Fatalf("CreateAPIKey failed: %v", err)
	}

	infSrv := httpapi.NewServer(pool)
	defer infSrv.Close()
	_ = infSrv.Reconcile(pool.GetInferenceConfig())

	infTS := httptest.NewServer(infSrv.Handler())
	defer infTS.Close()

	adm := NewServer("127.0.0.1:0", pool, infSrv)
	admTS := httptest.NewServer(adm.Handler())
	defer admTS.Close()

	// 2a. 成功流式 /v1/messages (300 tokens: 120 in + 60 out + 40 cw + 80 cr)
	r1, _ := http.NewRequest(http.MethodPost, infTS.URL+"/v1/messages", strings.NewReader(`{
		"model":"claude-sonnet-4-5","stream":true,"messages":[{"role":"user","content":"hello"}]
	}`))
	r1.Header.Set("x-api-key", keyRes.APIKey)
	resp1, err := http.DefaultClient.Do(r1)
	if err != nil || resp1.StatusCode != 200 {
		t.Fatalf("stream infer failed: err=%v resp=%v", err, resp1)
	}
	_, _ = io.ReadAll(resp1.Body)
	resp1.Body.Close()

	// 2b. 上游 502 错误请求
	r2, _ := http.NewRequest(http.MethodPost, infTS.URL+"/v1/chat/completions", strings.NewReader(`{
		"model":"claude-fail-test","stream":false,"messages":[{"role":"user","content":"fail"}]
	}`))
	r2.Header.Set("Authorization", "Bearer "+keyRes.APIKey)
	resp2, err := http.DefaultClient.Do(r2)
	if err != nil || resp2.StatusCode != http.StatusBadGateway {
		t.Fatalf("expected 502 for fail model, got err=%v resp=%v", err, resp2)
	}
	resp2.Body.Close()

	// 2c. 无匹配模型 404 错误请求
	r3, _ := http.NewRequest(http.MethodPost, infTS.URL+"/v1/chat/completions", strings.NewReader(`{
		"model":"nonexistent-model","stream":false,"messages":[{"role":"user","content":"404"}]
	}`))
	r3.Header.Set("Authorization", "Bearer "+keyRes.APIKey)
	resp3, err := http.DefaultClient.Do(r3)
	if err != nil || resp3.StatusCode != http.StatusNotFound {
		t.Fatalf("expected 404 for unknown model, got err=%v resp=%v", err, resp3)
	}
	resp3.Body.Close()

	// 3. 验证 /api/dashboard/snapshot 汇总、趋势、模型与账号排行
	snapResp, err := http.Get(admTS.URL + "/api/dashboard/snapshot?range=24h")
	if err != nil || snapResp.StatusCode != 200 {
		t.Fatalf("GET /api/dashboard/snapshot failed: err=%v resp=%v", err, snapResp)
	}
	var snap usage.DashboardSnapshot
	_ = json.NewDecoder(snapResp.Body).Decode(&snap)
	snapResp.Body.Close()

	if !snap.Persistence.Enabled || snap.Persistence.DBPath != dbPath || snap.Persistence.TotalRecords != 3 {
		t.Fatalf("unexpected persistence info: %+v", snap.Persistence)
	}
	if snap.Stats.TotalRequests != 3 || snap.Stats.SuccessRequests != 1 || snap.Stats.ErrorRequests != 2 {
		t.Fatalf("unexpected dashboard request counts: %+v", snap.Stats)
	}
	if snap.Stats.TotalTokens != 300 || snap.Stats.TodayTokens != 300 || snap.Stats.TotalInputTokens != 120 || snap.Stats.TotalOutputTokens != 60 {
		t.Fatalf("unexpected dashboard token stats: %+v", snap.Stats)
	}
	if len(snap.Trend) == 0 {
		t.Fatalf("expected non-empty hourly trend buckets")
	}
	if len(snap.Models) != 3 || snap.Models[0].Model != "claude-sonnet-4-5" || snap.Models[0].TotalTokens != 300 {
		t.Fatalf("unexpected model distribution: %+v", snap.Models)
	}
	if len(snap.Slots) < 1 || snap.Slots[0].SlotName != "主账号A" {
		t.Fatalf("unexpected slot stats: %+v", snap.Slots)
	}
	if len(snap.APIKeys) != 1 || snap.APIKeys[0].APIKeyName != "报表测试Key" || snap.APIKeys[0].Requests != 3 {
		t.Fatalf("unexpected api key stats: %+v", snap.APIKeys)
	}

	// 4. 验证 /api/usage/logs 明细检索与分页
	logsResp, err := http.Get(admTS.URL + "/api/usage/logs?status=error&page=1&page_size=10")
	if err != nil || logsResp.StatusCode != 200 {
		t.Fatalf("GET /api/usage/logs failed: err=%v resp=%v", err, logsResp)
	}
	var logsBody usage.LogsResult
	_ = json.NewDecoder(logsResp.Body).Decode(&logsBody)
	logsResp.Body.Close()
	if logsBody.Total != 2 || len(logsBody.Items) != 2 {
		t.Fatalf("expected 2 error log items, got %+v", logsBody)
	}

	// 5. 验证 /metrics 暴露持久化调用计数与 Token 指标
	mResp, err := http.Get(admTS.URL + "/metrics")
	if err != nil || mResp.StatusCode != 200 {
		t.Fatalf("GET /metrics failed: %v", err)
	}
	mBytes, _ := io.ReadAll(mResp.Body)
	mResp.Body.Close()
	mText := string(mBytes)
	if !strings.Contains(mText, `tokendos_worker_usage_requests_total{worker_id="worker-usage-01",status="success"} 1`) ||
		!strings.Contains(mText, `tokendos_worker_usage_tokens_total{worker_id="worker-usage-01",type="input"} 120`) {
		t.Fatalf("unexpected prometheus usage metrics:\n%s", mText)
	}

	// 6. 验证 POST /api/usage/prune
	pruneResp, err := http.Post(admTS.URL+"/api/usage/prune", "application/json", strings.NewReader(`{"retention_days":90}`))
	if err != nil || pruneResp.StatusCode != 200 {
		t.Fatalf("POST /api/usage/prune failed: err=%v resp=%v", err, pruneResp)
	}
	pruneResp.Body.Close()

	// 7. 验证内嵌 UI 包含新版仪表盘组件与 API
	uiResp, _ := http.Get(admTS.URL + "/")
	uiBytes, _ := io.ReadAll(uiResp.Body)
	uiResp.Body.Close()
	uiText := string(uiBytes)
	for _, needle := range []string{"/api/dashboard/snapshot", "/api/usage/logs", "dash-trend-body", "dash-dist-body", "dash-logs-tbody"} {
		if !strings.Contains(uiText, needle) {
			t.Fatalf("expected Admin UI HTML to contain %q", needle)
		}
	}

	// 8. 模拟 Worker 持久化快照与重启恢复：
	//    写入一条 Claude 真实 rate_limit_info 事件 -> 持久化至 SQLite -> 重建 Pool/Admin 恢复
	_ = store.Flush(context.Background())
	if snapQ, ok := adm.QuotaService().IngestClaudeRateLimitsEvent("claude-usage-1", cfg.Slots[0], json.RawMessage(`{
		"status":"allowed","rateLimitType":"five_hour","utilization":0.18,"resetsAt":1893456000,
		"unifiedWindows":{"five_hour":{"utilization":0.18,"resetsAt":1893456000},"seven_day":{"utilization":0.06,"resetsAt":1894060800}}
	}`)); !ok {
		t.Fatalf("expected IngestClaudeRateLimitsEvent to succeed")
	} else {
		adm.syncQuotaSnapshotToPool(snapQ)
	}

	restartedPool := dispatch.New(cfg, cfgPath, func(slot config.SlotConfig) engine.Engine {
		return &usageTestEngine{slot: slot}
	})
	defer restartedPool.CloseAll()
	restartedPool.SetUsageStore(store)
	restartedPool.RestoreWindowUsageFromStore(context.Background())

	restartedAdm := NewServer("127.0.0.1:0", restartedPool, nil)
	restartedAdm.RestorePersistedQuotas(context.Background())

	viewsAfterRestart := restartedPool.ListSlotViews()
	if len(viewsAfterRestart) != 1 || viewsAfterRestart[0].Runtime.Window5hTokens != 300 ||
		viewsAfterRestart[0].Runtime.Window5hBillableTokens != 220 || viewsAfterRestart[0].Runtime.Window5hRequests < 1 {
		t.Fatalf("expected 5h window tokens/requests restored after restart, got %+v", viewsAfterRestart)
	}
	restoredQ, hasQ := restartedAdm.QuotaService().GetCached("claude-usage-1")
	if !hasQ || restoredQ.Source != "live" || len(restoredQ.Windows) != 2 || restoredQ.Windows[0].RemainingPercent != 82 {
		t.Fatalf("expected persisted claude quota restored after restart, got ok=%v snap=%+v", hasQ, restoredQ)
	}
}

type mockReloadableEngine struct {
	slot        config.SlotConfig
	reloadCalls int
	lastForce   bool
}

func (m *mockReloadableEngine) Start(ctx context.Context) error { return nil }
func (m *mockReloadableEngine) Close() error                    { return nil }
func (m *mockReloadableEngine) Infer(ctx context.Context, req *edgepb.CanonicalRequest, emit engine.EventEmitter) error {
	return nil
}
func (m *mockReloadableEngine) Health() engine.HealthStatus {
	return engine.HealthStatus{Healthy: true, Status: "ONLINE", UpdatedAt: time.Now()}
}
func (m *mockReloadableEngine) SlotState() engine.SlotRuntimeState {
	return engine.SlotRuntimeState{
		SlotID:         m.slot.SlotID,
		EngineType:     m.slot.EngineType,
		CapabilityTier: m.slot.CapabilityTier(),
		Models:         m.slot.Models,
		Status:         "ONLINE",
		MaxConcurrency: 1,
		SoftCapPercent: 75,
	}
}
func (m *mockReloadableEngine) UpdateSlotConfig(slot config.SlotConfig) {
	m.slot = slot
}
func (m *mockReloadableEngine) ReloadCredentials(ctx context.Context, force bool) (bool, error) {
	m.reloadCalls++
	m.lastForce = force
	return true, nil
}

func TestAdminLoginSucceededAndImportAutoReloadSlotCredentials(t *testing.T) {
	slotHome := t.TempDir()
	fakeBin := filepath.Join(t.TempDir(), "fake-codex.sh")
	script := "#!/bin/sh\necho \"PROXY=$HTTPS_PROXY HOME=$HOME\"\nmkdir -p \"$HOME/.codex\"\necho '{\"auth_mode\":\"chatgpt\",\"tokens\":{\"access_token\":\"at-new\",\"refresh_token\":\"rt-new\"}}' > \"$HOME/.codex/auth.json\"\necho \"Successfully logged in\"\nexit 0\n"
	if err := os.WriteFile(fakeBin, []byte(script), 0o755); err != nil {
		t.Fatal(err)
	}

	cfg := &config.WorkerConfig{
		WorkerID: "w-relogin-reload",
		Slots: []config.SlotConfig{
			{
				SlotID:     "codex-slot-1",
				Name:       "codex-us",
				EngineType: config.EngineCodexAppServer,
				HomeDir:    slotHome,
				CLIBinary:  fakeBin,
				ProxyURL:   "http://user:secret@127.0.0.1:18080",
				Models:     []string{"gpt-5.3-codex"},
				Enabled:    true,
			},
		},
	}

	eng := &mockReloadableEngine{slot: cfg.Slots[0]}
	pool := dispatch.New(cfg, filepath.Join(t.TempDir(), "accounts.yaml"), func(slot config.SlotConfig) engine.Engine {
		return eng
	})
	defer pool.CloseAll()

	adm := NewServer("127.0.0.1:0", pool, nil)
	ts := httptest.NewServer(adm.Handler())
	defer ts.Close()

	// 1. 触发 CLI 登录（前端仅传脱敏 proxy_url，服务端自动补齐真实代理与槽位 HomeDir）
	startResp, err := http.Post(ts.URL+"/api/login/start", "application/json", strings.NewReader(`{
		"provider":"codex",
		"slot_id":"codex-slot-1",
		"proxy_url":"http://user:***@127.0.0.1:18080",
		"device_auth":true
	}`))
	if err != nil || startResp.StatusCode != http.StatusOK {
		t.Fatalf("POST /api/login/start failed: err=%v resp=%v", err, startResp)
	}
	var snap LoginSessionSnapshot
	_ = json.NewDecoder(startResp.Body).Decode(&snap)
	startResp.Body.Close()

	deadline := time.Now().Add(3 * time.Second)
	for snap.Status == "RUNNING" && time.Now().Before(deadline) {
		time.Sleep(30 * time.Millisecond)
		stResp, err := http.Get(ts.URL + "/api/login/status/" + snap.SessionID)
		if err != nil || stResp.StatusCode != http.StatusOK {
			t.Fatalf("GET /api/login/status failed: err=%v resp=%v", err, stResp)
		}
		_ = json.NewDecoder(stResp.Body).Decode(&snap)
		stResp.Body.Close()
	}
	if snap.Status != "SUCCEEDED" {
		t.Fatalf("expected login SUCCEEDED, got %+v", snap)
	}
	if !strings.Contains(snap.Output, "PROXY=http://user:secret@127.0.0.1:18080") {
		t.Fatalf("expected unmasked slot proxy inherited by login subprocess, got output: %q", snap.Output)
	}
	if eng.reloadCalls != 1 || !eng.lastForce {
		t.Fatalf("expected ReloadCredentials(force=true) invoked once on login SUCCEEDED, got calls=%d force=%v", eng.reloadCalls, eng.lastForce)
	}

	// 2. 通过 /api/auth/import 导入新凭据（省略 home_dir 时应自动沿用槽位 HomeDir 并触发热重载）
	impResp, err := http.Post(ts.URL+"/api/auth/import", "application/json", strings.NewReader(`{
		"provider":"codex",
		"slot_id":"codex-slot-1",
		"method":"codex_session",
		"content":"{\"auth_mode\":\"chatgpt\",\"tokens\":{\"access_token\":\"at-imp\",\"refresh_token\":\"rt-imp\"}}"
	}`))
	if err != nil || impResp.StatusCode != http.StatusOK {
		t.Fatalf("POST /api/auth/import failed: err=%v resp=%v", err, impResp)
	}
	impResp.Body.Close()
	if eng.reloadCalls != 2 || !eng.lastForce {
		t.Fatalf("expected ReloadCredentials(force=true) invoked on auth import, got calls=%d force=%v", eng.reloadCalls, eng.lastForce)
	}
	if b, err := os.ReadFile(filepath.Join(slotHome, ".codex", "auth.json")); err != nil || !strings.Contains(string(b), "rt-imp") {
		t.Fatalf("expected imported auth.json written to slotHome, got err=%v body=%s", err, string(b))
	}

	// 3. 点击「保存并热生效」(PUT /api/slots/{id}/config) 修改代理应触发热重载
	putReq, _ := http.NewRequest(http.MethodPut, ts.URL+"/api/slots/codex-slot-1/config", strings.NewReader(`{
		"proxy_url":"http://user:newsecret@127.0.0.1:18081"
	}`))
	putReq.Header.Set("Content-Type", "application/json")
	putResp, err := http.DefaultClient.Do(putReq)
	if err != nil || putResp.StatusCode != http.StatusOK {
		t.Fatalf("PUT /api/slots/codex-slot-1/config failed: err=%v resp=%v", err, putResp)
	}
	putResp.Body.Close()
	if eng.reloadCalls != 3 || !eng.lastForce {
		t.Fatalf("expected ReloadCredentials(force=true) on proxy change, got calls=%d force=%v", eng.reloadCalls, eng.lastForce)
	}
}

func TestAdminAntigravityOfflineRTImportReloadAndNoExportLeak(t *testing.T) {
	agyHome := t.TempDir()
	cfg := &config.WorkerConfig{
		WorkerID: "w-agy-rt",
		Slots: []config.SlotConfig{
			{
				SlotID:     "agy-rt-1",
				Name:       "agy-us",
				EngineType: config.EngineAntigravityCLI,
				HomeDir:    agyHome,
				Models:     []string{"gemini-4-neon"},
				Enabled:    true,
			},
		},
	}

	eng := &mockReloadableEngine{slot: cfg.Slots[0]}
	pool := dispatch.New(cfg, filepath.Join(t.TempDir(), "accounts.yaml"), func(slot config.SlotConfig) engine.Engine {
		return eng
	})
	defer pool.CloseAll()

	adm := NewServer("127.0.0.1:0", pool, nil)
	ts := httptest.NewServer(adm.Handler())
	defer ts.Close()

	impResp, err := http.Post(ts.URL+"/api/auth/import", "application/json", strings.NewReader(`{
		"provider":"antigravity",
		"slot_id":"agy-rt-1",
		"method":"refresh_token",
		"content":"1//0admin_offline_rt"
	}`))
	if err != nil || impResp.StatusCode != http.StatusOK {
		t.Fatalf("POST /api/auth/import antigravity RT failed: err=%v resp=%v", err, impResp)
	}
	var impRes auth.AuthCredentialResult
	_ = json.NewDecoder(impResp.Body).Decode(&impRes)
	impResp.Body.Close()
	if !impRes.OK || impRes.Method != "refresh_token" || impRes.PlanType != "consumer_rt" {
		t.Fatalf("unexpected antigravity RT import result: %+v", impRes)
	}
	if eng.reloadCalls != 1 || !eng.lastForce {
		t.Fatalf("expected ReloadCredentials(force=true) on antigravity RT import, got calls=%d force=%v", eng.reloadCalls, eng.lastForce)
	}

	tokPath := auth.AgyTokenFilePath(agyHome)
	info, err := os.Stat(tokPath)
	if err != nil || info.Mode().Perm() != 0o600 {
		t.Fatalf("expected 0600 antigravity-oauth-token in slot home, err=%v info=%v", err, info)
	}
	if raw, err := os.ReadFile(tokPath); err != nil || !strings.Contains(string(raw), `"refresh_token": "1//0admin_offline_rt"`) {
		t.Fatalf("unexpected antigravity-oauth-token content: err=%v body=%s", err, string(raw))
	}

	// 验证导出接口仍然绝不泄露 refresh_token
	expResp, err := http.Get(ts.URL + "/api/slots/agy-rt-1/export")
	if err != nil || expResp.StatusCode != http.StatusOK {
		t.Fatalf("GET /api/slots/agy-rt-1/export failed: err=%v resp=%v", err, expResp)
	}
	var exp discovery.Sub2APIDataPayload
	_ = json.NewDecoder(expResp.Body).Decode(&exp)
	expResp.Body.Close()
	if len(exp.Accounts) != 1 {
		t.Fatalf("expected 1 exported account, got %+v", exp)
	}
	if _, leaked := exp.Accounts[0].Credentials["refresh_token"]; leaked {
		t.Fatalf("antigravity RT slot export must not leak refresh_token: %+v", exp.Accounts[0].Credentials)
	}
}

type mockCodexRevokedEngine struct {
	slot config.SlotConfig
}

func (m *mockCodexRevokedEngine) Start(ctx context.Context) error { return nil }
func (m *mockCodexRevokedEngine) Close() error                    { return nil }
func (m *mockCodexRevokedEngine) Infer(ctx context.Context, req *edgepb.CanonicalRequest, emit engine.EventEmitter) error {
	return nil
}
func (m *mockCodexRevokedEngine) Health() engine.HealthStatus {
	return engine.HealthStatus{Healthy: true, Status: "ONLINE", UpdatedAt: time.Now()}
}
func (m *mockCodexRevokedEngine) SlotState() engine.SlotRuntimeState {
	return engine.SlotRuntimeState{
		SlotID:         m.slot.SlotID,
		EngineType:     m.slot.EngineType,
		CapabilityTier: m.slot.CapabilityTier(),
		Models:         m.slot.Models,
		Status:         "ONLINE",
		MaxConcurrency: 1,
		SoftCapPercent: 75,
	}
}
func (m *mockCodexRevokedEngine) CallRPC(ctx context.Context, method string, params any) (json.RawMessage, error) {
	switch method {
	case "account/read":
		return json.RawMessage(`{"account":{"type":"chatgpt","email":"revoked@example.com","planType":"plus"},"requiresOpenaiAuth":true}`), nil
	case "account/rateLimits/read":
		return nil, fmt.Errorf(`failed to fetch codex rate limits: GET https://chatgpt.com/backend-api/wham/usage failed: 401 Unauthorized; content-type=text/plain; body={ "error": { "message": "Encountered invalidated oauth token for user, failing request", "type": null, "code": "token_revoked", "param": null }, "status": 401 }`)
	default:
		return nil, fmt.Errorf("unexpected method: %s", method)
	}
}

func TestAdminQuotaRefreshAuthFailureAutoDrainsSlotAndRecovers(t *testing.T) {
	homeRoot := t.TempDir()

	agyHome := filepath.Join(homeRoot, "agy-bad")
	_ = os.MkdirAll(filepath.Join(agyHome, ".gemini", "antigravity-cli"), 0o700)
	_ = os.WriteFile(auth.AgyTokenFilePath(agyHome), []byte(`{"token":{"access_token":"at","refresh_token":"rt"},"auth_method":"consumer"}`), 0o600)
	_ = os.WriteFile(filepath.Join(agyHome, ".gemini", "antigravity-cli", "oauth_credentials.json"), []byte(`{"email":"agy-bad@gmail.com"}`), 0o600)

	agyModeFile := filepath.Join(t.TempDir(), "agy-mode.txt")
	_ = os.WriteFile(agyModeFile, []byte("ok"), 0o600)
	mockAgy := filepath.Join(t.TempDir(), "mock-agy-admin.sh")
	agyScript := fmt.Sprintf(`#!/bin/sh
MODE=$(cat %q)
if [ "$MODE" = "ok" ]; then
  cat <<'EOF'
{"status":"SUCCESS","command":{"name":"usage","data":{"groups":[{"name":"Gemini Models","buckets":[{"id":"gemini-5h","window":"5h","remaining_fraction":0.7,"reset_time":"2029-12-03T08:22:25Z"}]}]}}}
EOF
  exit 0
fi
if [ "$MODE" = "signin_url" ]; then
  echo 'https://accounts.google.com/v3/signin/continue?plt=AKgnsbtADMIN&continue=https://developers.google.com/gemini-code-assist/auth/auth_success_gemini&sarp=1&scc=1&flowName=GlifWebSignIn&authuser' >&2
  exit 1
fi
echo 'Error: Please sign in to view account usage. Launch the CLI without arguments to sign in.' >&2
exit 1
`, agyModeFile)
	if err := os.WriteFile(mockAgy, []byte(agyScript), 0o755); err != nil {
		t.Fatal(err)
	}

	codexHome := filepath.Join(homeRoot, "codex-revoked")
	_ = os.MkdirAll(filepath.Join(codexHome, ".codex"), 0o700)
	_ = os.WriteFile(filepath.Join(codexHome, ".codex", "auth.json"), []byte(`{"auth_mode":"chatgpt","tokens":{"access_token":"at","refresh_token":"rt"}}`), 0o600)

	cfg := &config.WorkerConfig{
		WorkerID: "w-admin-auth-drain",
		Inference: config.InferenceConfig{
			Enabled:     true,
			QueueWaitMs: 100,
		},
		Slots: []config.SlotConfig{
			{
				SlotID:     "agy-bad",
				EngineType: config.EngineAntigravityCLI,
				HomeDir:    agyHome,
				CLIBinary:  mockAgy,
				Models:     []string{"gemini-4-neon"},
				Enabled:    true,
			},
			{
				SlotID:     "codex-revoked",
				EngineType: config.EngineCodexAppServer,
				HomeDir:    codexHome,
				Models:     []string{"gpt-5.3-codex"},
				Enabled:    true,
			},
		},
	}

	store, err := usage.Open(":memory:", 90)
	if err != nil {
		t.Fatalf("open memory usage store failed: %v", err)
	}
	defer store.Close()

	pool := dispatch.New(cfg, filepath.Join(t.TempDir(), "accounts.yaml"), func(slot config.SlotConfig) engine.Engine {
		if slot.SlotID == "codex-revoked" {
			return &mockCodexRevokedEngine{slot: slot}
		}
		return &dummyEngine{slot: slot}
	})
	defer pool.CloseAll()
	pool.SetUsageStore(store)

	adm := NewServer("127.0.0.1:0", pool, nil)
	adm.SetProbeAndDiscoverOverrides("", homeRoot)
	ts := httptest.NewServer(adm.Handler())
	defer ts.Close()

	// 1. 先成功刷新一次 agy-bad，确认 SQLite 保存了配额快照
	resp, err := http.Post(ts.URL+"/api/slots/agy-bad/quota?refresh=1", "application/json", nil)
	if err != nil || resp.StatusCode != 200 {
		t.Fatalf("POST agy-bad initial quota failed: err=%v resp=%v", err, resp)
	}
	resp.Body.Close()
	if persisted, _ := store.LoadQuotaSnapshots(context.Background()); len(persisted["agy-bad"]) == 0 {
		t.Fatalf("expected persisted quota snapshot for agy-bad before auth failure")
	}

	// 2. agy-bad 变成 Google signin URL 失败 + 批量刷新触发 codex-revoked 的 token_revoked
	_ = os.WriteFile(agyModeFile, []byte("signin_url"), 0o600)
	qAllResp, err := http.Get(ts.URL + "/api/slots/quotas?refresh=1")
	if err != nil || qAllResp.StatusCode != 200 {
		t.Fatalf("GET /api/slots/quotas?refresh=1 failed: err=%v resp=%v", err, qAllResp)
	}
	var allBody struct {
		OK     bool                                      `json:"ok"`
		Quotas map[string]discovery.AccountQuotaSnapshot `json:"quotas"`
	}
	_ = json.NewDecoder(qAllResp.Body).Decode(&allBody)
	qAllResp.Body.Close()
	if !allBody.Quotas["agy-bad"].AuthInvalid || !allBody.Quotas["codex-revoked"].AuthInvalid {
		t.Fatalf("expected both slots marked auth_invalid=true, got %+v", allBody.Quotas)
	}

	// 持久化旧快照应已被清理，防止重启恢复出已失效余量
	if persisted, _ := store.LoadQuotaSnapshots(context.Background()); len(persisted["agy-bad"]) != 0 {
		t.Fatalf("expected stale persisted quota snapshot deleted for agy-bad on auth failure")
	}

	// 3. agy-bad 切换为 Please sign in 错误并单点刷新 -> 同样保持 auth_error 自动摘流
	_ = os.WriteFile(agyModeFile, []byte("please_signin"), 0o600)
	singleResp, err := http.Post(ts.URL+"/api/slots/agy-bad/quota?refresh=1", "application/json", nil)
	if err != nil || singleResp.StatusCode != 200 {
		t.Fatalf("POST agy-bad please_signin quota failed: err=%v resp=%v", err, singleResp)
	}
	var singleSnap discovery.AccountQuotaSnapshot
	_ = json.NewDecoder(singleResp.Body).Decode(&singleSnap)
	singleResp.Body.Close()
	if !singleSnap.AuthInvalid || !strings.Contains(singleSnap.Error, "Please sign in") {
		t.Fatalf("expected auth_invalid Please sign in snapshot, got %+v", singleSnap)
	}

	// 4. GET /api/slots 验证两账号均进入 auto_drained (reason=auth_error, scope=all, until="")
	slotsResp, err := http.Get(ts.URL + "/api/slots")
	if err != nil || slotsResp.StatusCode != 200 {
		t.Fatalf("GET /api/slots failed: %v", err)
	}
	var slotsBody struct {
		Slots []struct {
			Config  config.SlotConfig       `json:"config"`
			Runtime engine.SlotRuntimeState `json:"runtime"`
		} `json:"slots"`
	}
	_ = json.NewDecoder(slotsResp.Body).Decode(&slotsBody)
	slotsResp.Body.Close()
	for _, s := range slotsBody.Slots {
		if !s.Runtime.AutoDrained || len(s.Runtime.AutoDrains) == 0 ||
			s.Runtime.AutoDrains[0].Reason != "auth_error" || s.Runtime.AutoDrains[0].Scope != "all" || s.Runtime.AutoDrains[0].Until != "" {
			t.Fatalf("expected slot %s auto-drained with persistent auth_error, got %+v", s.Config.SlotID, s.Runtime)
		}
	}

	// 5. 调度池不再把请求打到已摘流的 agy-bad
	inferErr := pool.Infer(context.Background(), &edgepb.CanonicalRequest{
		RequestID: "req-after-auth-drain",
		Model:     "gemini-4-neon",
	}, dispatch.SelectionFilter{}, nil)
	if inferErr == nil || !strings.Contains(inferErr.Error(), "auth_error") {
		t.Fatalf("expected ErrWorkerUnavailable with auth_error detail, got %v", inferErr)
	}

	// 6. agy-bad 重新登录恢复正常后，单点刷新余量应自动解除摘流
	_ = os.WriteFile(agyModeFile, []byte("ok"), 0o600)
	recResp, err := http.Post(ts.URL+"/api/slots/agy-bad/quota?refresh=1", "application/json", nil)
	if err != nil || recResp.StatusCode != 200 {
		t.Fatalf("POST agy-bad recovery quota failed: %v", err)
	}
	var recSnap discovery.AccountQuotaSnapshot
	_ = json.NewDecoder(recResp.Body).Decode(&recSnap)
	recResp.Body.Close()
	if recSnap.Source != "live" || recSnap.AuthInvalid {
		t.Fatalf("expected live recovery snapshot, got %+v", recSnap)
	}

	slotsAfterResp, err := http.Get(ts.URL + "/api/slots")
	if err != nil || slotsAfterResp.StatusCode != 200 {
		t.Fatalf("GET /api/slots after recovery failed: %v", err)
	}
	var afterBody struct {
		Slots []struct {
			Config  config.SlotConfig       `json:"config"`
			Runtime engine.SlotRuntimeState `json:"runtime"`
		} `json:"slots"`
	}
	_ = json.NewDecoder(slotsAfterResp.Body).Decode(&afterBody)
	slotsAfterResp.Body.Close()
	for _, s := range afterBody.Slots {
		if s.Config.SlotID == "agy-bad" && (s.Runtime.AutoDrained || s.Runtime.Status != "ONLINE") {
			t.Fatalf("expected agy-bad recovered to ONLINE after live quota refresh, got %+v", s.Runtime)
		}
		if s.Config.SlotID == "codex-revoked" && !s.Runtime.AutoDrained {
			t.Fatalf("expected codex-revoked to stay auto_drained, got %+v", s.Runtime)
		}
	}

	// 7. 验证 UI 包含登录失效展示与同步方法
	uiResp, _ := http.Get(ts.URL + "/")
	uiBytes, _ := io.ReadAll(uiResp.Body)
	uiResp.Body.Close()
	uiStr := string(uiBytes)
	for _, needle := range []string{"syncSlotsFromServer", "auth_invalid", "账号登录态已失效"} {
		if !strings.Contains(uiStr, needle) {
			t.Fatalf("expected UI HTML to contain %q", needle)
		}
	}
}

func TestBackgroundQuotaSyncSkipsActiveLoginAndThrottlesAuthError(t *testing.T) {
	homeHealthy := t.TempDir()
	homeLoggingIn := t.TempDir()
	homeAuthErr := t.TempDir()

	cfg := &config.WorkerConfig{
		WorkerID: "w-bg-sync-filter",
		Slots: []config.SlotConfig{
			{SlotID: "agy-ok", EngineType: config.EngineAntigravityCLI, HomeDir: homeHealthy, Models: []string{"gemini-4-neon"}, Enabled: true},
			{SlotID: "agy-login", EngineType: config.EngineAntigravityCLI, HomeDir: homeLoggingIn, Models: []string{"gemini-4-neon"}, Enabled: true},
			{SlotID: "agy-autherr", EngineType: config.EngineAntigravityCLI, HomeDir: homeAuthErr, Models: []string{"gemini-4-neon"}, Enabled: true},
		},
	}
	pool := dispatch.New(cfg, filepath.Join(t.TempDir(), "accounts.yaml"), func(slot config.SlotConfig) engine.Engine {
		return &dummyEngine{slot: slot}
	})
	adm := NewServer("127.0.0.1:0", pool, nil)

	invokeSlot := func(slotID string) {
		t.Helper()
		err := pool.Infer(context.Background(), &edgepb.CanonicalRequest{
			RequestID: "req-" + slotID + "-" + fmt.Sprint(time.Now().UnixNano()),
			Model:     "gemini-4-neon",
		}, dispatch.SelectionFilter{AllowedSlots: []string{slotID}}, nil)
		if err != nil {
			t.Fatalf("Infer(%s) failed: %v", slotID, err)
		}
	}

	syncState := newBackgroundQuotaSyncState()
	t0 := time.Now()

	// 0. 尚未发生任何调用时，所有账号均不触发后台额度刷新
	round0 := adm.selectBackgroundQuotaSyncConfigs(t0, syncState)
	if len(round0) != 0 {
		t.Fatalf("expected no slots selected before any invocation, got %+v", round0)
	}

	// 1. 三个账号在第 1 个区间内各被调用一次；随后 agy-autherr 进入 auth_error 摘流，agy-login 进入登录态
	invokeSlot("agy-ok")
	invokeSlot("agy-login")
	invokeSlot("agy-autherr")

	pool.ApplyQuotaSnapshot("agy-autherr", dispatch.SlotQuotaSnapshot{
		SlotID:      "agy-autherr",
		Source:      "error",
		Error:       "agy usage 查询失败: Please sign in",
		AuthInvalid: true,
	})
	doneLogin := tdruntime.MarkSlotLoginActive(homeLoggingIn)
	defer doneLogin()

	round1 := adm.selectBackgroundQuotaSyncConfigs(t0, syncState)
	got1 := make(map[string]bool)
	for _, c := range round1 {
		got1[c.SlotID] = true
	}
	if !got1["agy-ok"] || got1["agy-login"] || !got1["agy-autherr"] {
		t.Fatalf("unexpected round1 background sync slots: %+v", got1)
	}

	// 2. 第 2 轮（3 分钟后）：
	//    - 未新调用的 agy-ok 应跳过；
	//    - 若期间模拟恢复再调用一次 agy-autherr 后再标记 auth_error，仍在 15 分钟冷却窗内也应跳过
	round2Idle := adm.selectBackgroundQuotaSyncConfigs(t0.Add(2*time.Minute), syncState)
	if len(round2Idle) != 0 {
		t.Fatalf("expected idle slots skipped when no new invocation occurred, got %+v", round2Idle)
	}

	invokeSlot("agy-ok")
	_, _ = pool.ReloadSlotCredentials(context.Background(), "agy-autherr")
	invokeSlot("agy-autherr")
	pool.ApplyQuotaSnapshot("agy-autherr", dispatch.SlotQuotaSnapshot{
		SlotID:      "agy-autherr",
		Source:      "error",
		Error:       "agy usage 查询失败: Please sign in",
		AuthInvalid: true,
	})

	round2 := adm.selectBackgroundQuotaSyncConfigs(t0.Add(3*time.Minute), syncState)
	got2 := make(map[string]bool)
	for _, c := range round2 {
		got2[c.SlotID] = true
	}
	if !got2["agy-ok"] || got2["agy-login"] || got2["agy-autherr"] {
		t.Fatalf("expected agy-ok selected, agy-autherr throttled and agy-login skipped in round2, got %+v", got2)
	}

	// 3. 登录结束 & 超过 15 分钟冷却后，未再次调用的 agy-ok 不应刷新；此前被跳过的 agy-login 与被限频的 agy-autherr 纳入一次
	doneLogin()
	round3 := adm.selectBackgroundQuotaSyncConfigs(t0.Add(authErrorBackgroundSyncCooldown+time.Second), syncState)
	got3 := make(map[string]bool)
	for _, c := range round3 {
		got3[c.SlotID] = true
	}
	if got3["agy-ok"] || !got3["agy-login"] || !got3["agy-autherr"] {
		t.Fatalf("expected idle agy-ok skipped and agy-login/agy-autherr eligible after cooldown, got %+v", got3)
	}

	// 4. 再下一轮若均无新调用，全部跳过
	round4 := adm.selectBackgroundQuotaSyncConfigs(t0.Add(authErrorBackgroundSyncCooldown+3*time.Minute), syncState)
	if len(round4) != 0 {
		t.Fatalf("expected no slots selected when all slots idle in round4, got %+v", round4)
	}
}

func TestBackgroundQuotaSyncRefreshesQuotaExhaustedSlotsAtLowFrequency(t *testing.T) {
	cfg := &config.WorkerConfig{
		WorkerID: "w-bg-sync-exhausted",
		Slots: []config.SlotConfig{
			{SlotID: "agy-exh", EngineType: config.EngineAntigravityCLI, HomeDir: t.TempDir(), Models: []string{"gemini-4-neon"}, Enabled: true},
			{SlotID: "agy-idle", EngineType: config.EngineAntigravityCLI, HomeDir: t.TempDir(), Models: []string{"gemini-4-neon"}, Enabled: true},
		},
	}
	pool := dispatch.New(cfg, filepath.Join(t.TempDir(), "accounts.yaml"), func(slot config.SlotConfig) engine.Engine {
		return &dummyEngine{slot: slot}
	})
	adm := NewServer("127.0.0.1:0", pool, nil)
	syncState := newBackgroundQuotaSyncState()
	t0 := time.Now()

	ids := func(cs []config.SlotConfig) map[string]bool {
		m := make(map[string]bool)
		for _, c := range cs {
			m[c.SlotID] = true
		}
		return m
	}

	// 模拟额度耗尽自动摘流（重置时间晚于 6 小时后）
	pool.MarkSlotAutoDrain("agy-exh", "all", "quota_exhausted", "5h 余量不足", time.Now().Add(48*time.Hour))

	// 首次发现耗尽只起算计时，不额外刷新
	if got := ids(adm.selectBackgroundQuotaSyncConfigs(t0, syncState)); len(got) != 0 {
		t.Fatalf("expected no refresh on first sighting, got %+v", got)
	}
	// 6 小时内不刷新
	if got := ids(adm.selectBackgroundQuotaSyncConfigs(t0.Add(quotaExhaustedBackgroundSyncInterval-time.Minute), syncState)); len(got) != 0 {
		t.Fatalf("expected no refresh before interval, got %+v", got)
	}
	// 超过 6 小时仅刷新耗尽账号，不刷空闲正常账号
	t1 := t0.Add(quotaExhaustedBackgroundSyncInterval + time.Second)
	got := ids(adm.selectBackgroundQuotaSyncConfigs(t1, syncState))
	if !got["agy-exh"] || got["agy-idle"] {
		t.Fatalf("expected only exhausted slot refreshed after interval, got %+v", got)
	}
	// 刷新后计时重置
	if got := ids(adm.selectBackgroundQuotaSyncConfigs(t1.Add(time.Hour), syncState)); len(got) != 0 {
		t.Fatalf("expected timer reset after refresh, got %+v", got)
	}
}

func TestBackgroundQuotaSyncOnlyRefreshesCalledSlotsInTimerInterval(t *testing.T) {
	homeRoot := t.TempDir()
	homeA := filepath.Join(homeRoot, "slot-a")
	homeB := filepath.Join(homeRoot, "slot-b")
	for _, h := range []string{homeA, homeB} {
		_ = os.MkdirAll(filepath.Join(h, ".gemini", "antigravity-cli"), 0o700)
		_ = os.WriteFile(auth.AgyTokenFilePath(h), []byte(`{"token":{"access_token":"at","refresh_token":"rt"},"auth_method":"consumer"}`), 0o600)
	}

	countLog := filepath.Join(t.TempDir(), "quota-calls.log")
	mockAgy := filepath.Join(t.TempDir(), "mock-agy-counter.sh")
	script := fmt.Sprintf(`#!/bin/sh
echo "$HOME" >> %q
cat <<'EOF'
{"status":"SUCCESS","command":{"name":"usage","data":{"groups":[{"name":"Gemini Models","buckets":[{"id":"gemini-5h","window":"5h","remaining_fraction":0.85,"reset_time":"2029-12-03T08:22:25Z"}]}]}}}
EOF
`, countLog)
	if err := os.WriteFile(mockAgy, []byte(script), 0o755); err != nil {
		t.Fatal(err)
	}

	cfg := &config.WorkerConfig{
		WorkerID: "w-bg-interval-only",
		Slots: []config.SlotConfig{
			{SlotID: "slot-a", EngineType: config.EngineAntigravityCLI, HomeDir: homeA, CLIBinary: mockAgy, Models: []string{"gemini-4-neon"}, Enabled: true},
			{SlotID: "slot-b", EngineType: config.EngineAntigravityCLI, HomeDir: homeB, CLIBinary: mockAgy, Models: []string{"gemini-4-neon"}, Enabled: true},
		},
	}
	pool := dispatch.New(cfg, filepath.Join(t.TempDir(), "accounts.yaml"), func(slot config.SlotConfig) engine.Engine {
		return &dummyEngine{slot: slot}
	})
	defer pool.CloseAll()

	adm := NewServer("127.0.0.1:0", pool, nil)
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()

	adm.startBackgroundQuotaSyncWithDelays(ctx, 20*time.Millisecond, func() time.Duration {
		return 35 * time.Millisecond
	})

	// 1. 启动后未调用任何账号，等待数个计时周期仍应 0 次调用配额接口
	time.Sleep(110 * time.Millisecond)
	if raw, err := os.ReadFile(countLog); err == nil && strings.TrimSpace(string(raw)) != "" {
		t.Fatalf("expected 0 quota calls when no slot invoked, got:\n%s", string(raw))
	}

	// 2. 仅调用 slot-a 一次，等待周期同步完成，随后再等数个空闲周期不应重复刷 slot-a 或刷 slot-b
	if err := pool.Infer(context.Background(), &edgepb.CanonicalRequest{
		RequestID: "call-slot-a-once",
		Model:     "gemini-4-neon",
	}, dispatch.SelectionFilter{AllowedSlots: []string{"slot-a"}}, nil); err != nil {
		t.Fatalf("Infer(slot-a) failed: %v", err)
	}

	deadline := time.Now().Add(5 * time.Second)
	for time.Now().Before(deadline) {
		if _, ok := adm.QuotaService().GetCached("slot-a"); ok {
			break
		}
		time.Sleep(15 * time.Millisecond)
	}
	if _, ok := adm.QuotaService().GetCached("slot-a"); !ok {
		t.Fatalf("expected slot-a quota refreshed after invocation")
	}

	// 再等待多个计时周期（期间无调用），验证 slot-a 只查询过 1 次且 slot-b 为 0 次
	time.Sleep(130 * time.Millisecond)
	readCounts := func() (int, int, []string) {
		rawBytes, readErr := os.ReadFile(countLog)
		if readErr != nil {
			t.Fatalf("expected quota call log to exist, got err=%v", readErr)
		}
		lines := strings.Split(strings.TrimSpace(string(rawBytes)), "\n")
		ca, cb := 0, 0
		for _, line := range lines {
			switch strings.TrimSpace(line) {
			case homeA:
				ca++
			case homeB:
				cb++
			}
		}
		return ca, cb, lines
	}
	countA, countB, lines := readCounts()
	if countA != 1 || countB != 0 {
		t.Fatalf("expected exactly 1 quota call for slot-a and 0 for uncalled slot-b, got countA=%d countB=%d lines=%v", countA, countB, lines)
	}

	// 3. 下一计时区间仅调用 slot-b，验证只刷新 slot-b，已空闲的 slot-a 仍保持 1 次
	if err := pool.Infer(context.Background(), &edgepb.CanonicalRequest{
		RequestID: "call-slot-b-once",
		Model:     "gemini-4-neon",
	}, dispatch.SelectionFilter{AllowedSlots: []string{"slot-b"}}, nil); err != nil {
		t.Fatalf("Infer(slot-b) failed: %v", err)
	}
	deadlineB := time.Now().Add(5 * time.Second)
	for time.Now().Before(deadlineB) {
		if _, ok := adm.QuotaService().GetCached("slot-b"); ok {
			break
		}
		time.Sleep(15 * time.Millisecond)
	}
	if _, ok := adm.QuotaService().GetCached("slot-b"); !ok {
		t.Fatalf("expected slot-b quota refreshed after invocation")
	}
	time.Sleep(110 * time.Millisecond)
	countA, countB, lines = readCounts()
	if countA != 1 || countB != 1 {
		t.Fatalf("expected countA=1 and countB=1 after calling slot-b only, got countA=%d countB=%d lines=%v", countA, countB, lines)
	}
}

func TestAdminDeleteSlotUpdatesListClearsCachesAndPreventsBrowserCache(t *testing.T) {
	cfgPath := filepath.Join(t.TempDir(), "accounts.yaml")
	cfg := &config.WorkerConfig{
		WorkerID: "w-delete-slot",
		Slots: []config.SlotConfig{
			{SlotID: "slot-1", Name: "账号一", EngineType: config.EngineClaudeCLI, Models: []string{"claude-sonnet-4-5"}, Enabled: true},
			{SlotID: "slot-2", Name: "账号二", EngineType: config.EngineClaudeCLI, Models: []string{"claude-sonnet-4-5"}, Enabled: true},
		},
	}
	if err := config.Save(cfgPath, cfg); err != nil {
		t.Fatalf("config.Save failed: %v", err)
	}
	pool := dispatch.New(cfg, cfgPath, func(slot config.SlotConfig) engine.Engine {
		return &dummyEngine{slot: slot}
	})
	adm := NewServer("127.0.0.1:0", pool, nil)
	adm.QuotaService().RestoreSnapshots([]discovery.AccountQuotaSnapshot{
		{
			SlotID: "slot-1",
			Source: "live",
			Email:  "one@example.com",
		},
	})

	ts := httptest.NewServer(adm.Handler())
	defer ts.Close()

	// 1. 删除前 GET /api/slots 返回 2 个账号，并带 Cache-Control: no-store
	respBefore, err := http.Get(ts.URL + "/api/slots")
	if err != nil || respBefore.StatusCode != http.StatusOK {
		t.Fatalf("GET /api/slots failed: err=%v resp=%v", err, respBefore)
	}
	if cc := respBefore.Header.Get("Cache-Control"); cc != "no-store" {
		t.Fatalf("expected Cache-Control=no-store on /api/slots, got %q", cc)
	}
	var beforeBody struct {
		Slots []slotViewResponse `json:"slots"`
		Total int                `json:"total"`
	}
	_ = json.NewDecoder(respBefore.Body).Decode(&beforeBody)
	respBefore.Body.Close()
	if beforeBody.Total != 2 || len(beforeBody.Slots) != 2 {
		t.Fatalf("expected 2 slots before delete, got %+v", beforeBody)
	}

	// 2. DELETE /api/slots/slot-1 成功后应立即从列表、YAML 与配额缓存中移除
	delReq, _ := http.NewRequest(http.MethodDelete, ts.URL+"/api/slots/slot-1", nil)
	delResp, err := http.DefaultClient.Do(delReq)
	if err != nil || delResp.StatusCode != http.StatusOK {
		t.Fatalf("DELETE /api/slots/slot-1 failed: err=%v resp=%v", err, delResp)
	}
	delResp.Body.Close()

	respAfter, err := http.Get(ts.URL + "/api/slots")
	if err != nil || respAfter.StatusCode != http.StatusOK {
		t.Fatalf("GET /api/slots after delete failed: err=%v resp=%v", err, respAfter)
	}
	var afterBody struct {
		Slots []slotViewResponse `json:"slots"`
		Total int                `json:"total"`
	}
	_ = json.NewDecoder(respAfter.Body).Decode(&afterBody)
	respAfter.Body.Close()
	if afterBody.Total != 1 || len(afterBody.Slots) != 1 || afterBody.Slots[0].Config.SlotID != "slot-2" {
		t.Fatalf("expected only slot-2 after delete, got %+v", afterBody)
	}
	if _, ok := adm.QuotaService().GetCached("slot-1"); ok {
		t.Fatalf("expected quota cache for deleted slot-1 to be cleared")
	}

	reloaded, err := config.Load(cfgPath)
	if err != nil {
		t.Fatalf("config.Load after delete failed: %v", err)
	}
	if len(reloaded.Slots) != 1 || reloaded.Slots[0].SlotID != "slot-2" {
		t.Fatalf("expected accounts.yaml to persist only slot-2, got %+v", reloaded.Slots)
	}

	// 3. 验证 UI 内嵌删除即刻更新列表与轮询序列保护逻辑
	uiResp, err := http.Get(ts.URL + "/")
	if err != nil || uiResp.StatusCode != http.StatusOK {
		t.Fatalf("GET / failed: %v", err)
	}
	uiBytes, _ := io.ReadAll(uiResp.Body)
	uiResp.Body.Close()
	uiStr := string(uiBytes)
	for _, needle := range []string{"removeSlotsLocally", "_slotsSyncSeq", "opts.cache = 'no-store'"} {
		if !strings.Contains(uiStr, needle) {
			t.Fatalf("expected embedded UI HTML to contain %q", needle)
		}
	}
}

func TestRuntimeUninstallEndpointAndUI(t *testing.T) {
	cfg := &config.WorkerConfig{WorkerID: "w-rt-uninstall"}
	pool := dispatch.New(cfg, filepath.Join(t.TempDir(), "accounts.yaml"), func(slot config.SlotConfig) engine.Engine {
		return &dummyEngine{slot: slot}
	})
	defer pool.CloseAll()

	adm := NewServer("127.0.0.1:0", pool, nil)
	var seenActions []string
	adm.InstallManager().SetInstallRunner(func(ctx context.Context, req tdruntime.InstallRequest, logFn func(string)) (*tdruntime.RuntimeEntry, error) {
		seenActions = append(seenActions, req.Vendor+":"+req.Action)
		logFn("uninstalled " + req.Vendor)
		return &tdruntime.RuntimeEntry{Vendor: req.Vendor, Installed: false}, nil
	})

	ts := httptest.NewServer(adm.Handler())
	defer ts.Close()

	// 1. POST /api/runtimes/uninstall
	resp, err := http.Post(ts.URL+"/api/runtimes/uninstall", "application/json", strings.NewReader(`{"vendor":"codex"}`))
	if err != nil || resp.StatusCode != http.StatusOK {
		t.Fatalf("POST /api/runtimes/uninstall failed: err=%v resp=%v", err, resp)
	}
	var task tdruntime.InstallTaskSnapshot
	_ = json.NewDecoder(resp.Body).Decode(&task)
	resp.Body.Close()
	if task.TaskID == "" || task.Action != tdruntime.ActionUninstall {
		t.Fatalf("unexpected uninstall task snapshot: %+v", task)
	}

	var finalSnap tdruntime.InstallTaskSnapshot
	for i := 0; i < 40; i++ {
		stResp, err := http.Get(ts.URL + "/api/runtimes/install/" + task.TaskID)
		if err != nil {
			t.Fatalf("GET task status failed: %v", err)
		}
		_ = json.NewDecoder(stResp.Body).Decode(&finalSnap)
		stResp.Body.Close()
		if finalSnap.Status != "running" {
			break
		}
		time.Sleep(15 * time.Millisecond)
	}
	if finalSnap.Status != "succeeded" || finalSnap.Action != tdruntime.ActionUninstall {
		t.Fatalf("expected uninstall task succeeded, got %+v", finalSnap)
	}

	// 2. POST /api/runtimes/install with action=uninstall
	resp2, err := http.Post(ts.URL+"/api/runtimes/install", "application/json", strings.NewReader(`{"vendor":"antigravity","action":"uninstall"}`))
	if err != nil || resp2.StatusCode != http.StatusOK {
		t.Fatalf("POST /api/runtimes/install action=uninstall failed: err=%v resp=%v", err, resp2)
	}
	var task2 tdruntime.InstallTaskSnapshot
	_ = json.NewDecoder(resp2.Body).Decode(&task2)
	resp2.Body.Close()
	for i := 0; i < 40; i++ {
		stResp, _ := http.Get(ts.URL + "/api/runtimes/install/" + task2.TaskID)
		var s tdruntime.InstallTaskSnapshot
		_ = json.NewDecoder(stResp.Body).Decode(&s)
		stResp.Body.Close()
		if s.Status != "running" {
			if s.Status != "succeeded" {
				t.Fatalf("expected second uninstall task succeeded, got %+v", s)
			}
			break
		}
		time.Sleep(15 * time.Millisecond)
	}

	if len(seenActions) != 2 || seenActions[0] != "codex:uninstall" || seenActions[1] != "antigravity:uninstall" {
		t.Fatalf("unexpected runner invocations: %v", seenActions)
	}

	// 3. 验证 UI 页面包含卸载按钮与接口调用
	uiResp, err := http.Get(ts.URL + "/")
	if err != nil || uiResp.StatusCode != http.StatusOK {
		t.Fatalf("GET / failed: %v", err)
	}
	uiBytes, _ := io.ReadAll(uiResp.Body)
	uiResp.Body.Close()
	uiStr := string(uiBytes)
	for _, needle := range []string{"uninstallRuntime", "/api/runtimes/uninstall", "卸载中…"} {
		if !strings.Contains(uiStr, needle) {
			t.Fatalf("expected embedded UI HTML to contain %q", needle)
		}
	}
}

func TestAdminAgyLoginReturnsEmailAndDisplayNameFallsBackFromSlotID(t *testing.T) {
	slotHome := t.TempDir()
	payload := base64.RawURLEncoding.EncodeToString([]byte(`{"email":"agy-login-user@gmail.com"}`))
	idToken := "eyJhbGciOiJSUzI1NiJ9." + payload + ".sig"

	fakeAgy := filepath.Join(t.TempDir(), "fake-agy.sh")
	script := fmt.Sprintf(`#!/bin/sh
mkdir -p "$HOME/.gemini/antigravity-cli"
cat > "$HOME/.gemini/antigravity-cli/antigravity-oauth-token" <<'EOF'
{"token":{"access_token":"at-agy","refresh_token":"1//rt-agy"},"auth_method":"consumer","id_token":%q}
EOF
echo "Signed in"
exit 0
`, idToken)
	if err := os.WriteFile(fakeAgy, []byte(script), 0o755); err != nil {
		t.Fatal(err)
	}

	cfg := &config.WorkerConfig{
		WorkerID: "w-agy-email",
		Slots: []config.SlotConfig{
			{
				SlotID:     "agy-abc123",
				Name:       "agy-abc123", // 历史默认把 slot_id 当成 name 保存的场景
				EngineType: config.EngineAntigravityCLI,
				HomeDir:    slotHome,
				CLIBinary:  fakeAgy,
				Models:     []string{"gemini-4-neon"},
				Enabled:    true,
			},
		},
	}
	pool := dispatch.New(cfg, filepath.Join(t.TempDir(), "accounts.yaml"), func(slot config.SlotConfig) engine.Engine {
		return &mockReloadableEngine{slot: slot}
	})
	defer pool.CloseAll()

	adm := NewServer("127.0.0.1:0", pool, nil)
	ts := httptest.NewServer(adm.Handler())
	defer ts.Close()

	// 1. CLI 登录完成后 /api/login/status/{id} 应直接返回解析出的 email
	startResp, err := http.Post(ts.URL+"/api/login/start", "application/json", strings.NewReader(`{
		"provider":"antigravity",
		"slot_id":"agy-abc123",
		"home_dir":`+strconv.Quote(slotHome)+`,
		"cli_binary":`+strconv.Quote(fakeAgy)+`
	}`))
	if err != nil || startResp.StatusCode != http.StatusOK {
		t.Fatalf("POST /api/login/start failed: err=%v resp=%v", err, startResp)
	}
	var snap LoginSessionSnapshot
	_ = json.NewDecoder(startResp.Body).Decode(&snap)
	startResp.Body.Close()

	deadline := time.Now().Add(3 * time.Second)
	for snap.Status == "RUNNING" && time.Now().Before(deadline) {
		time.Sleep(30 * time.Millisecond)
		stResp, err := http.Get(ts.URL + "/api/login/status/" + snap.SessionID)
		if err != nil || stResp.StatusCode != http.StatusOK {
			t.Fatalf("GET /api/login/status failed: err=%v resp=%v", err, stResp)
		}
		_ = json.NewDecoder(stResp.Body).Decode(&snap)
		stResp.Body.Close()
	}
	if snap.Status != "SUCCEEDED" || snap.Email != "agy-login-user@gmail.com" {
		t.Fatalf("expected SUCCEEDED with email agy-login-user@gmail.com, got %+v", snap)
	}

	// 2. GET /api/slots 即使历史 name == slot_id，也应自动展示邮箱而非 agy-abc123
	slResp, err := http.Get(ts.URL + "/api/slots")
	if err != nil || slResp.StatusCode != http.StatusOK {
		t.Fatalf("GET /api/slots failed: err=%v resp=%v", err, slResp)
	}
	var slBody struct {
		Slots []slotViewResponse `json:"slots"`
	}
	_ = json.NewDecoder(slResp.Body).Decode(&slBody)
	slResp.Body.Close()
	if len(slBody.Slots) != 1 || slBody.Slots[0].Email != "agy-login-user@gmail.com" || slBody.Slots[0].DisplayName != "agy-login-user@gmail.com" {
		t.Fatalf("expected slot email and display_name resolved to agy-login-user@gmail.com, got %+v", slBody.Slots)
	}

	// 3. 验证 UI 包含自动保存提示、授权校验状态提示，以及仅 HTTP 模式显示提交按钮
	uiResp, err := http.Get(ts.URL + "/")
	if err != nil || uiResp.StatusCode != http.StatusOK {
		t.Fatalf("GET / failed: %v", err)
	}
	uiBytes, _ := io.ReadAll(uiResp.Body)
	uiResp.Body.Close()
	uiStr := string(uiBytes)
	for _, needle := range []string{"cli-auto-save-hint", "btn-cli-send-input", "btn-edit-cli-send", "校验成功！", "btn-submit-slot"} {
		if !strings.Contains(uiStr, needle) {
			t.Fatalf("expected embedded UI HTML to contain %q", needle)
		}
	}
}

func TestBackgroundQuotaSyncDefersWhenGlobalAgySlotsBusy(t *testing.T) {
	homeA := t.TempDir()
	_ = os.MkdirAll(filepath.Join(homeA, ".gemini", "antigravity-cli"), 0o700)
	_ = os.WriteFile(auth.AgyTokenFilePath(homeA), []byte(`{"token":{"access_token":"at","refresh_token":"rt"},"auth_method":"consumer"}`), 0o600)

	countLog := filepath.Join(t.TempDir(), "quota-busy-defer.log")
	mockAgy := filepath.Join(t.TempDir(), "mock-agy-busy-defer.sh")
	script := fmt.Sprintf(`#!/bin/sh
echo "$HOME" >> %q
cat <<'EOF'
{"status":"SUCCESS","command":{"name":"usage","data":{"groups":[{"name":"Gemini Models","buckets":[{"id":"gemini-5h","window":"5h","remaining_fraction":0.85,"reset_time":"2029-12-03T08:22:25Z"}]}]}}}
EOF
`, countLog)
	if err := os.WriteFile(mockAgy, []byte(script), 0o755); err != nil {
		t.Fatal(err)
	}

	antigravity.SetGlobalMaxLiveAgyProcs(1)
	defer antigravity.SetGlobalMaxLiveAgyProcs(0)

	releaseSlot, err := antigravity.AcquireExternalAgySlot(context.Background())
	if err != nil {
		t.Fatalf("AcquireExternalAgySlot failed: %v", err)
	}
	defer func() {
		if releaseSlot != nil {
			releaseSlot()
		}
	}()

	cfg := &config.WorkerConfig{
		WorkerID: "w-bg-defer-busy",
		Slots: []config.SlotConfig{
			{SlotID: "slot-a", EngineType: config.EngineAntigravityCLI, HomeDir: homeA, CLIBinary: mockAgy, Models: []string{"gemini-4-neon"}, Enabled: true},
		},
	}
	pool := dispatch.New(cfg, filepath.Join(t.TempDir(), "accounts.yaml"), func(slot config.SlotConfig) engine.Engine {
		return &dummyEngine{slot: slot}
	})
	defer pool.CloseAll()

	adm := NewServer("127.0.0.1:0", pool, nil)
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()

	if err := pool.Infer(context.Background(), &edgepb.CanonicalRequest{
		RequestID: "call-slot-a-busy",
		Model:     "gemini-4-neon",
	}, dispatch.SelectionFilter{AllowedSlots: []string{"slot-a"}}, nil); err != nil {
		t.Fatalf("Infer(slot-a) failed: %v", err)
	}

	adm.startBackgroundQuotaSyncWithDelays(ctx, 15*time.Millisecond, func() time.Duration {
		return 30 * time.Millisecond
	})

	// 当全局唯一 agy 名额被外部占满时，后台配额巡检必须延后，不能强行拉起或阻塞
	time.Sleep(110 * time.Millisecond)
	if raw, err := os.ReadFile(countLog); err == nil && strings.TrimSpace(string(raw)) != "" {
		t.Fatalf("expected background quota sync deferred while global agy slot busy, got:\n%s", string(raw))
	}
	if _, ok := adm.QuotaService().GetCached("slot-a"); ok {
		t.Fatalf("expected slot-a quota cache still empty while deferred")
	}

	// 释放全局名额后，下一轮周期应恢复 prevSeq 并补齐 slot-a 的配额刷新
	releaseSlot()
	releaseSlot = nil

	deadline := time.Now().Add(5 * time.Second)
	for time.Now().Before(deadline) {
		if _, ok := adm.QuotaService().GetCached("slot-a"); ok {
			break
		}
		time.Sleep(15 * time.Millisecond)
	}
	if _, ok := adm.QuotaService().GetCached("slot-a"); !ok {
		t.Fatalf("expected slot-a quota refreshed after global agy slot freed")
	}
}

func TestAdminAgyRawRTImportResolvesEmailAfterQuotaRefresh(t *testing.T) {
	slotHome := t.TempDir()
	mockAgy := filepath.Join(t.TempDir(), "mock-agy-rt-admin.sh")
	script := `#!/bin/sh
if [ "$1" = "usage" ] && [ "$2" = "--json" ]; then
  mkdir -p "$HOME/.gemini/antigravity-cli"
  echo "I1208 10:15:13.438920 1 server_oauth.go:221] applyAuthResult: email=rt-admin-user@gmail.com, authMethod=consumer, quotaProject=" >> "$HOME/.gemini/antigravity-cli/cli.log"
  cat <<'EOF'
{"status":"SUCCESS","command":{"name":"usage","data":{"groups":[{"name":"Gemini Models","buckets":[{"id":"gemini-5h","window":"5h","remaining_fraction":0.92,"reset_time":"2029-12-03T08:22:25Z"}]}]}}}
EOF
  exit 0
fi
exit 0
`
	if err := os.WriteFile(mockAgy, []byte(script), 0o755); err != nil {
		t.Fatal(err)
	}

	cfg := &config.WorkerConfig{WorkerID: "w-agy-rt-email"}
	pool := dispatch.New(cfg, filepath.Join(t.TempDir(), "accounts.yaml"), func(slot config.SlotConfig) engine.Engine {
		return &mockReloadableEngine{slot: slot}
	})
	defer pool.CloseAll()

	adm := NewServer("127.0.0.1:0", pool, nil)
	ts := httptest.NewServer(adm.Handler())
	defer ts.Close()

	// 1. 离线写入纯 raw refresh_token（不含 email / id_token）
	impResp, err := http.Post(ts.URL+"/api/auth/import", "application/json", strings.NewReader(fmt.Sprintf(`{
		"provider":"antigravity",
		"method":"refresh_token",
		"slot_id":"agy-ef98c2",
		"home_dir":%q,
		"refresh_token":"1//0g_raw_rt_only"
	}`, slotHome)))
	if err != nil || impResp.StatusCode != http.StatusOK {
		t.Fatalf("POST /api/auth/import failed: err=%v resp=%v", err, impResp)
	}
	impResp.Body.Close()

	// 2. 创建槽位（name 留空）
	addResp, err := http.Post(ts.URL+"/api/slots", "application/json", strings.NewReader(fmt.Sprintf(`{
		"slot_id":"agy-ef98c2",
		"name":"",
		"engine_type":"ANTIGRAVITY_CLI",
		"home_dir":%q,
		"cli_binary":%q,
		"models":["gemini-4-neon"],
		"enabled":true
	}`, slotHome, mockAgy)))
	if err != nil || addResp.StatusCode != http.StatusOK {
		t.Fatalf("POST /api/slots failed: err=%v resp=%v", err, addResp)
	}
	addResp.Body.Close()

	// 3. 触发单槽配额刷新（模拟新增账号后前端立即刷新）
	qResp, err := http.Post(ts.URL+"/api/slots/agy-ef98c2/quota?refresh=1", "application/json", nil)
	if err != nil || qResp.StatusCode != http.StatusOK {
		t.Fatalf("POST /api/slots/agy-ef98c2/quota failed: err=%v resp=%v", err, qResp)
	}
	qResp.Body.Close()

	// 4. GET /api/slots 应已显示真实邮箱而非 agy-ef98c2
	slResp, err := http.Get(ts.URL + "/api/slots")
	if err != nil || slResp.StatusCode != http.StatusOK {
		t.Fatalf("GET /api/slots failed: err=%v resp=%v", err, slResp)
	}
	var slBody struct {
		Slots []slotViewResponse `json:"slots"`
	}
	_ = json.NewDecoder(slResp.Body).Decode(&slBody)
	slResp.Body.Close()
	if len(slBody.Slots) != 1 || slBody.Slots[0].Email != "rt-admin-user@gmail.com" || slBody.Slots[0].DisplayName != "rt-admin-user@gmail.com" {
		t.Fatalf("expected slot email and display_name resolved to rt-admin-user@gmail.com, got %+v", slBody.Slots)
	}
}

func TestAdminTokenAuth(t *testing.T) {
	cfg := &config.WorkerConfig{WorkerID: "w-auth-test"}
	pool := dispatch.New(cfg, "", nil)
	infSrv := httpapi.NewServer(pool)
	adm := NewServer("127.0.0.1:0", pool, infSrv)
	adm.SetAdminToken("secret-admin-token")

	ts := httptest.NewServer(adm.Handler())
	defer ts.Close()

	// UI 入口页保持可访问，以便浏览器弹出认证口令框
	uiResp, err := http.Get(ts.URL + "/")
	if err != nil || uiResp.StatusCode != http.StatusOK {
		t.Fatalf("GET / should return 200, got err=%v resp=%v", err, uiResp)
	}
	uiResp.Body.Close()

	// 未携带口令访问 /api/* 与 /metrics 应返回 401
	for _, path := range []string{"/api/status", "/metrics"} {
		resp, err := http.Get(ts.URL + path)
		if err != nil {
			t.Fatalf("GET %s failed: %v", path, err)
		}
		resp.Body.Close()
		if resp.StatusCode != http.StatusUnauthorized {
			t.Fatalf("expected 401 for unauthenticated %s, got %d", path, resp.StatusCode)
		}
	}

	// 支持 X-Admin-Token、Authorization Bearer 与 Basic Auth 三种方式
	req1, _ := http.NewRequest(http.MethodGet, ts.URL+"/api/status", nil)
	req1.Header.Set("X-Admin-Token", "secret-admin-token")
	resp1, err := http.DefaultClient.Do(req1)
	if err != nil || resp1.StatusCode != http.StatusOK {
		t.Fatalf("X-Admin-Token auth failed: err=%v resp=%v", err, resp1)
	}
	resp1.Body.Close()

	req2, _ := http.NewRequest(http.MethodGet, ts.URL+"/metrics", nil)
	req2.Header.Set("Authorization", "Bearer secret-admin-token")
	resp2, err := http.DefaultClient.Do(req2)
	if err != nil || resp2.StatusCode != http.StatusOK {
		t.Fatalf("Bearer auth failed: err=%v resp=%v", err, resp2)
	}
	resp2.Body.Close()

	req3, _ := http.NewRequest(http.MethodGet, ts.URL+"/api/status", nil)
	req3.SetBasicAuth("admin", "secret-admin-token")
	resp3, err := http.DefaultClient.Do(req3)
	if err != nil || resp3.StatusCode != http.StatusOK {
		t.Fatalf("Basic auth failed: err=%v resp=%v", err, resp3)
	}
	resp3.Body.Close()
}

func TestAdminRuntimeUpdateCheckAndBackgroundScheduler(t *testing.T) {
	cfgPath := filepath.Join(t.TempDir(), "accounts.yaml")
	cfg := &config.WorkerConfig{WorkerID: "w-rt-update"}
	pool := dispatch.New(cfg, cfgPath, func(slot config.SlotConfig) engine.Engine {
		return &dummyEngine{slot: slot}
	})
	defer pool.CloseAll()

	adm := NewServer("127.0.0.1:0", pool, nil)

	var latestCodex atomic.Value
	latestCodex.Store("0.177.4")
	var installedCodex atomic.Value
	installedCodex.Store("0.114.0")

	var upstreamHits atomic.Int32
	upstreamSrv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		upstreamHits.Add(1)
		w.Header().Set("Content-Type", "application/json")
		switch r.URL.Path {
		case "/@openai/codex/latest":
			_, _ = fmt.Fprintf(w, `{"version":%q}`, latestCodex.Load().(string))
		case "/@anthropic-ai/claude-code/latest":
			_, _ = w.Write([]byte(`{"version":"2.1.347"}`))
		default:
			if strings.HasPrefix(r.URL.Path, "/manifests/") {
				_, _ = w.Write([]byte(`{"version":"1.5.31"}`))
				return
			}
			w.WriteHeader(http.StatusNotFound)
		}
	}))
	defer upstreamSrv.Close()

	checker := adm.RuntimeUpdateChecker()
	checker.SetEndpoints(tdruntime.UpdateEndpoints{
		NpmmirrorBaseURL:           upstreamSrv.URL,
		NpmOfficialBaseURL:         upstreamSrv.URL,
		AntigravityManifestBaseURL: upstreamSrv.URL,
	})
	checker.SetDetectFunc(func(ctx context.Context, baseHome ...string) tdruntime.RuntimesReport {
		return tdruntime.RuntimesReport{
			Runtimes: []tdruntime.RuntimeEntry{
				{
					Vendor:      tdruntime.VendorCodex,
					DisplayName: "OpenAI Codex CLI",
					Installed:   true,
					Version:     installedCodex.Load().(string),
					Source:      tdruntime.SourceManaged,
				},
				{
					Vendor:      tdruntime.VendorClaude,
					DisplayName: "Claude Code CLI",
					Installed:   true,
					Version:     "2.1.347",
					Source:      tdruntime.SourceManaged,
				},
				{
					Vendor:      tdruntime.VendorAntigravity,
					DisplayName: "Google Antigravity CLI (agy)",
					Installed:   false,
				},
			},
		}
	})

	adm.InstallManager().SetInstallRunner(func(ctx context.Context, req tdruntime.InstallRequest, logFn func(string)) (*tdruntime.RuntimeEntry, error) {
		installedCodex.Store(latestCodex.Load().(string))
		return &tdruntime.RuntimeEntry{
			Vendor:     req.Vendor,
			Installed:  true,
			Version:    installedCodex.Load().(string),
			BinaryPath: "/mock/codex",
			Source:     tdruntime.SourceManaged,
		}, nil
	})

	ts := httptest.NewServer(adm.Handler())
	defer ts.Close()

	// 1. 启动后台定时检查协程，确认自动探测到 Codex 新版本并同步到 /api/status
	bgCtx, bgCancel := context.WithCancel(context.Background())
	defer bgCancel()
	adm.startBackgroundRuntimeUpdateCheckWithDelays(bgCtx, 15*time.Millisecond, func() (bool, time.Duration, tdruntime.CheckUpdatesRequest) {
		return true, 60 * time.Millisecond, tdruntime.CheckUpdatesRequest{Mirror: tdruntime.MirrorNpmmirror}
	})

	var gotStatus struct {
		WorkerID       string                         `json:"worker_id"`
		RuntimeUpdates tdruntime.RuntimeUpdateSummary `json:"runtime_updates"`
	}
	foundInStatus := false
	for i := 0; i < 40; i++ {
		resp, err := http.Get(ts.URL + "/api/status")
		if err != nil {
			t.Fatalf("GET /api/status failed: %v", err)
		}
		_ = json.NewDecoder(resp.Body).Decode(&gotStatus)
		resp.Body.Close()
		if gotStatus.RuntimeUpdates.UpdateCount == 1 && len(gotStatus.RuntimeUpdates.Updates) == 1 {
			foundInStatus = true
			break
		}
		time.Sleep(15 * time.Millisecond)
	}
	if !foundInStatus || gotStatus.RuntimeUpdates.Updates[0].LatestVersion != "0.177.4" {
		t.Fatalf("expected background runtime update check in /api/status, got %+v", gotStatus)
	}
	bgCancel()

	// 2. GET /api/runtimes 直接带回缓存的 update_available 信息，不触发额外上游请求
	hitsBefore := upstreamHits.Load()
	rtResp, err := http.Get(ts.URL + "/api/runtimes")
	if err != nil || rtResp.StatusCode != http.StatusOK {
		t.Fatalf("GET /api/runtimes failed: err=%v resp=%v", err, rtResp)
	}
	var report tdruntime.RuntimesReport
	_ = json.NewDecoder(rtResp.Body).Decode(&report)
	rtResp.Body.Close()
	if report.UpdateCount != 1 || upstreamHits.Load() != hitsBefore {
		t.Fatalf("expected cached update_count=1 without extra upstream hits, got report=%+v hitsBefore=%d hitsAfter=%d", report, hitsBefore, upstreamHits.Load())
	}

	// 3. POST /api/runtimes/check-updates 主动检查新发布的 0.178.0
	latestCodex.Store("0.178.0")
	chkResp, err := http.Post(ts.URL+"/api/runtimes/check-updates", "application/json", strings.NewReader(`{}`))
	if err != nil || chkResp.StatusCode != http.StatusOK {
		t.Fatalf("POST /api/runtimes/check-updates failed: err=%v resp=%v", err, chkResp)
	}
	var chkReport tdruntime.RuntimesReport
	_ = json.NewDecoder(chkResp.Body).Decode(&chkReport)
	chkResp.Body.Close()
	if chkReport.UpdateCount != 1 || chkReport.Runtimes[0].LatestVersion != "0.178.0" || !chkReport.Runtimes[0].UpdateAvailable {
		t.Fatalf("expected manual check to detect 0.178.0, got %+v", chkReport)
	}

	// 4. 通过 InstallManager 更新 Codex 后，回调自动刷新 /api/status 中的 runtime_updates 为 0
	instResp, err := http.Post(ts.URL+"/api/runtimes/install", "application/json", strings.NewReader(`{"vendor":"codex","action":"update","mirror":"npmmirror"}`))
	if err != nil || instResp.StatusCode != http.StatusOK {
		t.Fatalf("POST /api/runtimes/install failed: err=%v resp=%v", err, instResp)
	}
	instResp.Body.Close()

	cleared := false
	for i := 0; i < 40; i++ {
		resp, _ := http.Get(ts.URL + "/api/status")
		_ = json.NewDecoder(resp.Body).Decode(&gotStatus)
		resp.Body.Close()
		if gotStatus.RuntimeUpdates.UpdateCount == 0 {
			cleared = true
			break
		}
		time.Sleep(15 * time.Millisecond)
	}
	if !cleared {
		t.Fatalf("expected runtime_updates cleared after CLI update task completed, got %+v", gotStatus.RuntimeUpdates)
	}

	// 5. PUT /api/config 更新 runtime_check 部分字段时保留其余字段
	putReq, _ := http.NewRequest(http.MethodPut, ts.URL+"/api/config", strings.NewReader(`{"runtime_check":{"proxy_url":"http://127.0.0.1:7890","check_interval_sec":3600}}`))
	putResp, err := http.DefaultClient.Do(putReq)
	if err != nil || putResp.StatusCode != http.StatusOK {
		t.Fatalf("PUT /api/config runtime_check failed: err=%v resp=%v", err, putResp)
	}
	putResp.Body.Close()

	putReq2, _ := http.NewRequest(http.MethodPut, ts.URL+"/api/config", strings.NewReader(`{"runtime_check":{"enabled":false}}`))
	putResp2, err := http.DefaultClient.Do(putReq2)
	if err != nil || putResp2.StatusCode != http.StatusOK {
		t.Fatalf("PUT /api/config partial runtime_check failed: err=%v resp=%v", err, putResp2)
	}
	var putBody2 struct {
		OK     bool                `json:"ok"`
		Config dispatch.ConfigView `json:"config"`
	}
	_ = json.NewDecoder(putResp2.Body).Decode(&putBody2)
	putResp2.Body.Close()
	if putBody2.Config.RuntimeCheck.EffectiveEnabled() ||
		putBody2.Config.RuntimeCheck.ProxyURL != "http://127.0.0.1:7890" ||
		putBody2.Config.RuntimeCheck.EffectiveIntervalSec() != 3600 {
		t.Fatalf("unexpected partial runtime_check update result: %+v", putBody2.Config.RuntimeCheck)
	}

	// 6. 验证嵌入式 Web 管理台包含 CLI 版本检查提示与更新交互元素
	uiResp, err := http.Get(ts.URL + "/")
	if err != nil || uiResp.StatusCode != http.StatusOK {
		t.Fatalf("GET / failed: err=%v resp=%v", err, uiResp)
	}
	uiBytes, _ := io.ReadAll(uiResp.Body)
	uiResp.Body.Close()
	uiStr := string(uiBytes)
	for _, needle := range []string{"runtime-update-banner", "sb-runtime-update-badge", "checkRuntimeUpdates", "/api/runtimes/check-updates", "updateAllRuntimes"} {
		if !strings.Contains(uiStr, needle) {
			t.Fatalf("expected embedded UI HTML to contain %q", needle)
		}
	}
}

type tosErrTestEngine struct {
	dummyEngine
	errEv *edgepb.ErrorDetail
}

func (e *tosErrTestEngine) Infer(ctx context.Context, req *edgepb.CanonicalRequest, emit engine.EventEmitter) error {
	return emit(&edgepb.CanonicalEvent{
		EventType: edgepb.EventError,
		Error:     e.errEv,
	})
}

func TestAdminSlotTestAutoDisablesOn403ToSBanAndSurfacesReasonInUI(t *testing.T) {
	tosMsg := "This service has been disabled in this account for violation of Terms of Service. Please submit an appeal to continue using this product. Submit Appeal: https://antigravity.google.com/appeal"
	cfg := &config.WorkerConfig{
		WorkerID: "w-admin-tos",
		Slots: []config.SlotConfig{{
			SlotID:     "agy-tos-1",
			Name:       "封禁测试号",
			EngineType: config.EngineAntigravityCLI,
			Models:     []string{"gemini-4-hydrogen"},
			Enabled:    true,
		}},
	}
	pool := dispatch.New(cfg, filepath.Join(t.TempDir(), "accounts.yaml"), func(slot config.SlotConfig) engine.Engine {
		return &tosErrTestEngine{
			dummyEngine: dummyEngine{slot: slot},
			errEv: &edgepb.ErrorDetail{
				Code:        "authentication_error",
				HTTPStatus:  403,
				Message:     tosMsg,
				AuthExpired: true,
			},
		}
	})
	adm := NewServer("127.0.0.1:0", pool, nil)
	ts := httptest.NewServer(adm.Handler())
	defer ts.Close()

	resp, err := http.Post(ts.URL+"/api/slots/agy-tos-1/test", "application/json", strings.NewReader(`{"prompt":"hi"}`))
	if err != nil || resp.StatusCode != http.StatusOK {
		t.Fatalf("POST /api/slots/agy-tos-1/test failed: err=%v resp=%v", err, resp)
	}
	var testRes dispatch.SlotTestResult
	_ = json.NewDecoder(resp.Body).Decode(&testRes)
	resp.Body.Close()
	if testRes.OK || !testRes.AutoDisabled || testRes.HTTPStatus != 403 {
		t.Fatalf("expected auto_disabled 403 test failure, got %+v", testRes)
	}

	slResp, err := http.Get(ts.URL + "/api/slots")
	if err != nil || slResp.StatusCode != http.StatusOK {
		t.Fatalf("GET /api/slots failed: %v", err)
	}
	var slBody struct {
		Slots []struct {
			Config  config.SlotConfig       `json:"config"`
			Runtime engine.SlotRuntimeState `json:"runtime"`
		} `json:"slots"`
	}
	_ = json.NewDecoder(slResp.Body).Decode(&slBody)
	slResp.Body.Close()
	if len(slBody.Slots) != 1 || slBody.Slots[0].Config.Enabled || slBody.Slots[0].Runtime.DisabledReason != tosMsg {
		t.Fatalf("expected slot disabled with reason in /api/slots, got %+v", slBody.Slots)
	}

	uiResp, _ := http.Get(ts.URL + "/")
	uiBytes, _ := io.ReadAll(uiResp.Body)
	uiResp.Body.Close()
	uiStr := string(uiBytes)
	for _, needle := range []string{"getSlotRuntimeErrorText", "异常停用", "账号异常已自动停用", "auto_disabled"} {
		if !strings.Contains(uiStr, needle) {
			t.Fatalf("expected UI HTML to contain %q", needle)
		}
	}
}

