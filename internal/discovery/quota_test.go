package discovery

import (
	"context"
	"encoding/base64"
	"encoding/json"
	"fmt"
	"os"
	"path/filepath"
	"runtime"
	"strconv"
	"strings"
	"testing"
	"time"

	"github.com/codefarmer4GDP/tokendos-worker/internal/auth"
	"github.com/codefarmer4GDP/tokendos-worker/internal/config"
)

type mockCodexRPCSession struct {
	handler func(method string, params any) (json.RawMessage, error)
}

func (m *mockCodexRPCSession) Call(ctx context.Context, method string, params any) (json.RawMessage, error) {
	return m.handler(method, params)
}

func (m *mockCodexRPCSession) Close() error { return nil }

func TestQuotaServiceAntigravityViaCLIAndNoDirectV1Internal(t *testing.T) {
	tmpHome := t.TempDir()
	agyDir := filepath.Join(tmpHome, ".gemini", "antigravity-cli")
	if err := os.MkdirAll(agyDir, 0o700); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(auth.AgyTokenFilePath(tmpHome), []byte(`{"token":{"access_token":"at-agy-valid","refresh_token":"rt-agy-123"},"auth_method":"consumer"}`), 0o600); err != nil {
		t.Fatalf("write agy token failed: %v", err)
	}
	_ = os.WriteFile(filepath.Join(agyDir, "oauth_credentials.json"), []byte(`{"email":"agy-pro@gmail.com"}`), 0o600)

	mockAgy := filepath.Join(t.TempDir(), "mock-agy.sh")
	proxyCapture := filepath.Join(t.TempDir(), "proxy.txt")
	script := fmt.Sprintf(`#!/bin/sh
if [ "$1" = "usage" ] && [ "$2" = "--json" ]; then
  printf '%%s' "$HTTPS_PROXY" > %q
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
            {"id": "gemini-weekly", "name": "Weekly Limit Remaining", "window": "weekly", "remaining_fraction": 0.25, "reset_time": "2026-12-08T07:33:50Z"},
            {"id": "gemini-5h", "name": "Five Hour Limit Remaining", "window": "5h", "remaining_fraction": 0.63, "reset_time": "2026-12-03T08:22:25Z"}
          ]
        },
        {
          "name": "Claude Models",
          "buckets": [
            {"id": "claude-5h", "name": "Five Hour Limit Remaining", "window": "5h", "remaining_fraction": 0.80, "reset_time": "2026-12-03T08:22:25Z"}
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
`, proxyCapture)
	if err := os.WriteFile(mockAgy, []byte(script), 0o755); err != nil {
		t.Fatal(err)
	}

	qs := NewQuotaService()
	sc := config.SlotConfig{
		SlotID:     "agy-slot-1",
		EngineType: config.EngineAntigravityCLI,
		HomeDir:    tmpHome,
		ProxyURL:   "http://127.0.0.1:8899",
		CLIBinary:  mockAgy,
	}

	snap := qs.QuerySlot(context.Background(), sc, true)
	if snap.Source != "live" || snap.Email != "agy-pro@gmail.com" || snap.Error != "" || len(snap.Windows) != 3 {
		t.Fatalf("expected live agy usage windows, got %+v", snap)
	}
	// 排序应为 Claude · 5h -> Gemini · 5h -> Gemini · Weekly
	if snap.Windows[0].Key != "claude-5h" || snap.Windows[0].RemainingPercent != 80 ||
		snap.Windows[1].Key != "gemini-5h" || snap.Windows[1].RemainingPercent != 63 ||
		snap.Windows[2].Key != "gemini-weekly" || snap.Windows[2].RemainingPercent != 25 {
		t.Fatalf("unexpected agy usage window mapping: %+v", snap.Windows)
	}
	if px, err := os.ReadFile(proxyCapture); err != nil || string(px) != "http://127.0.0.1:8899" {
		t.Fatalf("expected proxy env passed to agy CLI, got err=%v val=%q", err, string(px))
	}

	// 指定的 agy 二进制报错时明确返回 error 快照
	errAgy := filepath.Join(t.TempDir(), "err-agy.sh")
	_ = os.WriteFile(errAgy, []byte("#!/bin/sh\necho 'Error: Please sign in to view account usage.' >&2\nexit 1\n"), 0o755)
	errSnap := qs.QuerySlot(context.Background(), config.SlotConfig{
		SlotID:     "agy-slot-err",
		EngineType: config.EngineAntigravityCLI,
		HomeDir:    tmpHome,
		CLIBinary:  errAgy,
	}, true)
	if errSnap.Source != "error" || !strings.Contains(errSnap.Error, "Please sign in") {
		t.Fatalf("expected agy usage error snapshot, got %+v", errSnap)
	}

	keyHome := t.TempDir()
	keyAgyDir := filepath.Join(keyHome, ".gemini", "antigravity-cli")
	_ = os.MkdirAll(keyAgyDir, 0o700)
	_ = os.WriteFile(filepath.Join(keyAgyDir, "oauth_credentials.json"), []byte(`{"gemini_api_key":"AIzaMockKey"}`), 0o600)
	keySnap := qs.QuerySlot(context.Background(), config.SlotConfig{
		SlotID:     "agy-slot-key",
		EngineType: config.EngineAntigravityCLI,
		HomeDir:    keyHome,
	}, true)
	if keySnap.Source != "local" || keySnap.PlanTier != "GEMINI_API_KEY" {
		t.Fatalf("unexpected gemini_api_key local quota snap: %+v", keySnap)
	}
}

func TestQuotaServiceAntigravityLegacyFallbackToPrintSlashUsage(t *testing.T) {
	tmpHome := t.TempDir()
	agyDir := filepath.Join(tmpHome, ".gemini", "antigravity-cli")
	if err := os.MkdirAll(agyDir, 0o700); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(auth.AgyTokenFilePath(tmpHome), []byte(`{"token":{"access_token":"at-agy-legacy","refresh_token":"rt-agy-legacy"},"auth_method":"consumer"}`), 0o600); err != nil {
		t.Fatalf("write agy token failed: %v", err)
	}
	_ = os.WriteFile(filepath.Join(agyDir, "oauth_credentials.json"), []byte(`{"email":"legacy@gmail.com"}`), 0o600)

	// 1. 模拟旧版 agy (<= 1.5.21)：不认识 usage 子命令，但支持 -p /usage --output-format json
	legacyAgy := filepath.Join(t.TempDir(), "legacy-agy.sh")
	proxyCapture := filepath.Join(t.TempDir(), "legacy-proxy.txt")
	legacyScript := fmt.Sprintf(`#!/bin/sh
if [ "$1" = "usage" ]; then
  echo 'Error: unexpected argument "usage".' >&2
  echo 'Prompts are read only from -p/--print, -i/--prompt-interactive, or stdin, so this argument would have been ignored.' >&2
  exit 1
fi
if [ "$1" = "-p" ] && [ "$2" = "/usage" ] && [ "$3" = "--output-format" ] && [ "$4" = "json" ]; then
  printf '%%s' "$HTTPS_PROXY" > %q
  echo 'I1203 13:06:53 server.go:2846] Language server version: 1.5.18' >&2
  cat <<'EOF'
{
  "conversation_id": "",
  "status": "SUCCESS",
  "command": {
    "name": "usage",
    "data": {
      "groups": [
        {
          "name": "Claude Models",
          "buckets": [
            {"id": "claude-5h", "name": "Five Hour Limit Remaining", "window": "5h", "remaining_fraction": 0.90, "reset_time": "2026-12-03T18:00:00Z"}
          ]
        },
        {
          "name": "Gemini Models",
          "buckets": [
            {"id": "gemini-5h", "name": "Five Hour Limit Remaining", "window": "5h", "remaining_fraction": 0.55, "reset_time": "2026-12-03T18:00:00Z"}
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
`, proxyCapture)
	if err := os.WriteFile(legacyAgy, []byte(legacyScript), 0o755); err != nil {
		t.Fatal(err)
	}

	qs := NewQuotaService()
	snap := qs.QuerySlot(context.Background(), config.SlotConfig{
		SlotID:     "agy-legacy-1",
		EngineType: config.EngineAntigravityCLI,
		HomeDir:    tmpHome,
		ProxyURL:   "http://127.0.0.1:7890",
		CLIBinary:  legacyAgy,
	}, true)
	if snap.Source != "live" || snap.Email != "legacy@gmail.com" || snap.Error != "" || len(snap.Windows) != 2 {
		t.Fatalf("expected legacy -p /usage fallback live windows, got %+v", snap)
	}
	if snap.Windows[0].Key != "claude-5h" || snap.Windows[0].RemainingPercent != 90 ||
		snap.Windows[1].Key != "gemini-5h" || snap.Windows[1].RemainingPercent < 54.99 || snap.Windows[1].RemainingPercent > 55.01 {
		t.Fatalf("unexpected fallback window mapping: %+v", snap.Windows)
	}
	if px, err := os.ReadFile(proxyCapture); err != nil || string(px) != "http://127.0.0.1:7890" {
		t.Fatalf("expected proxy env passed to fallback agy CLI, got err=%v val=%q", err, string(px))
	}

	// 2. 回退模式返回 JSON status=ERROR（exit 0）时正确透传错误原因
	errJSONAgy := filepath.Join(t.TempDir(), "legacy-err-json-agy.sh")
	_ = os.WriteFile(errJSONAgy, []byte(`#!/bin/sh
if [ "$1" = "usage" ]; then
  echo 'Error: unexpected argument "usage".' >&2
  exit 1
fi
echo '{"conversation_id":"","status":"ERROR","response":"","error":"/usage failed: retrieving quota summary: i/o timeout"}'
exit 0
`), 0o755)
	errJSONSnap := qs.QuerySlot(context.Background(), config.SlotConfig{
		SlotID:     "agy-legacy-err-json",
		EngineType: config.EngineAntigravityCLI,
		HomeDir:    tmpHome,
		CLIBinary:  errJSONAgy,
	}, true)
	if errJSONSnap.Source != "error" || !strings.Contains(errJSONSnap.Error, "/usage failed") {
		t.Fatalf("expected fallback JSON error snapshot, got %+v", errJSONSnap)
	}

	// 3. 回退模式触发交互登录等待（Waiting for authentication）时立即中止并返回明确提示
	authHangAgy := filepath.Join(t.TempDir(), "legacy-auth-hang-agy.sh")
	_ = os.WriteFile(authHangAgy, []byte(`#!/bin/sh
if [ "$1" = "usage" ]; then
  echo 'Error: unexpected argument "usage".' >&2
  exit 1
fi
echo 'Waiting for authentication (timeout 60s)...' >&2
sleep 10
exit 1
`), 0o755)
	authSnap := qs.QuerySlot(context.Background(), config.SlotConfig{
		SlotID:     "agy-legacy-auth-hang",
		EngineType: config.EngineAntigravityCLI,
		HomeDir:    tmpHome,
		CLIBinary:  authHangAgy,
	}, true)
	if authSnap.Source != "error" || !strings.Contains(authSnap.Error, "登录态已失效") {
		t.Fatalf("expected fast auth-expired error snapshot, got %+v", authSnap)
	}
}

func TestQuotaServiceClaudeLocalAndCodexAppServerAndExport(t *testing.T) {
	tmpBase := t.TempDir()
	claudeHome := filepath.Join(tmpBase, "claude-1")
	claudeKeyHome := filepath.Join(tmpBase, "claude-key-1")
	codexHome := filepath.Join(tmpBase, "codex-1")
	agyHome := filepath.Join(tmpBase, "agy-1")

	if err := os.MkdirAll(filepath.Join(claudeHome, ".claude"), 0o700); err != nil {
		t.Fatal(err)
	}
	_ = os.WriteFile(filepath.Join(claudeHome, ".claude", ".credentials.json"), []byte(`{
		"claudeAiOauth": {
			"accessToken": "sk-ant-oat-secret",
			"refreshToken": "sk-ant-ort-secret",
			"expiresAt": 4102444800000,
			"subscriptionType": "max"
		}
	}`), 0o600)
	_ = os.WriteFile(filepath.Join(claudeHome, ".claude.json"), []byte(`{"oauthAccount":{"emailAddress":"claude@example.com"}}`), 0o600)

	_ = os.MkdirAll(filepath.Join(claudeKeyHome, ".claude"), 0o700)
	_ = os.WriteFile(filepath.Join(claudeKeyHome, ".claude", "settings.json"), []byte(`{"env":{"ANTHROPIC_API_KEY":"sk-ant-api03-test"}}`), 0o600)

	if err := os.MkdirAll(filepath.Join(codexHome, ".codex"), 0o700); err != nil {
		t.Fatal(err)
	}
	_ = os.WriteFile(filepath.Join(codexHome, ".codex", "auth.json"), []byte(`{
		"auth_mode": "chatgpt",
		"tokens": {
			"access_token": "at-codex-initial",
			"refresh_token": "rt-codex-initial",
			"account_id": "acc_123"
		},
		"email": "codex@example.com",
		"plan_type": "pro"
	}`), 0o600)

	if err := os.MkdirAll(filepath.Join(agyHome, ".gemini", "antigravity-cli"), 0o700); err != nil {
		t.Fatal(err)
	}
	_ = os.WriteFile(filepath.Join(agyHome, ".gemini", "antigravity-cli", "oauth_credentials.json"), []byte(`{
		"project_id": "proj-agy",
		"email": "agy@example.com"
	}`), 0o600)

	// 模拟官方 codex app-server --stdio：处理 initialize / account/read / account/rateLimits/read，并模拟自动刷新 auth.json 回写
	mockCodex := filepath.Join(t.TempDir(), "mock-codex.sh")
	script := `#!/bin/sh
if [ "$1" != "app-server" ] || [ "$2" != "--stdio" ]; then
  exit 2
fi
while IFS= read -r line; do
  case "$line" in
    *'"method":"initialize"'*)
      printf '{"jsonrpc":"2.0","id":1,"result":{"serverInfo":{"name":"mock-codex"}}}\n'
      ;;
    *'"method":"account/read"'*)
      printf '{"auth_mode":"chatgpt","tokens":{"access_token":"at-codex-refreshed","refresh_token":"rt-codex-rotated","account_id":"acc_123"},"email":"codex@example.com","plan_type":"team"}\n' > "$CODEX_HOME/auth.json"
      printf '{"jsonrpc":"2.0","id":2,"result":{"account":{"type":"chatgpt","email":"codex@example.com","planType":"team"},"requiresOpenaiAuth":true}}\n'
      ;;
    *'"method":"account/rateLimits/read"'*)
      printf '{"jsonrpc":"2.0","id":3,"result":{"rateLimits":{"limitId":"codex","planType":"team","primary":{"usedPercent":25,"windowDurationMins":300,"resetsAt":1795790000},"secondary":{"usedPercent":40,"windowDurationMins":10080,"resetsAt":1796300000}}}}\n'
      ;;
  esac
done
`
	if err := os.WriteFile(mockCodex, []byte(script), 0o755); err != nil {
		t.Fatal(err)
	}

	qs := NewQuotaService()

	claudeSlot := config.SlotConfig{
		SlotID:         "claude-a",
		Name:           "claude@example.com",
		EngineType:     config.EngineClaudeCLI,
		HomeDir:        claudeHome,
		ProxyURL:       "://invalid-proxy-must-not-be-used",
		MaxConcurrency: 1,
	}
	claudeKeySlot := config.SlotConfig{
		SlotID:         "claude-k",
		EngineType:     config.EngineClaudeCLI,
		HomeDir:        claudeKeyHome,
		MaxConcurrency: 1,
	}
	codexSlot := config.SlotConfig{
		SlotID:         "codex-b",
		EngineType:     config.EngineCodexAppServer,
		HomeDir:        codexHome,
		CLIBinary:      mockCodex,
		MaxConcurrency: 1,
	}
	agySlot := config.SlotConfig{
		SlotID:         "agy-c",
		EngineType:     config.EngineAntigravityCLI,
		HomeDir:        agyHome,
		MaxConcurrency: 1,
	}

	// 1. Claude 订阅槽位纯本地零网络请求
	cSnap := qs.QuerySlot(context.Background(), claudeSlot, true)
	if cSnap.Source != "local" || cSnap.Email != "claude@example.com" || cSnap.PlanTier != "MAX" || len(cSnap.Windows) != 0 {
		t.Fatalf("unexpected claude local quota snap: %+v", cSnap)
	}
	ckSnap := qs.QuerySlot(context.Background(), claudeKeySlot, true)
	if ckSnap.Source != "local" || ckSnap.PlanTier != "ANTHROPIC_API_KEY" {
		t.Fatalf("unexpected claude api_key quota snap: %+v", ckSnap)
	}

	// 2. Codex 订阅槽位经由原生 app-server JSON-RPC 获取实时多窗口余量，并验证自动续期的 auth.json 回写到槽位目录
	xSnap := qs.QuerySlot(context.Background(), codexSlot, true)
	if xSnap.Source != "live" || xSnap.PlanTier != "TEAM" || len(xSnap.Windows) != 2 || xSnap.Windows[0].RemainingPercent != 75 || xSnap.Windows[1].RemainingPercent != 60 {
		t.Fatalf("unexpected codex app-server quota snap: %+v", xSnap)
	}
	syncedAuth, err := os.ReadFile(filepath.Join(codexHome, ".codex", "auth.json"))
	if err != nil || !strings.Contains(string(syncedAuth), "rt-codex-rotated") {
		t.Fatalf("expected refreshed auth.json synced back to slot home, got err=%v body=%s", err, string(syncedAuth))
	}

	// 3. 验证 sub2api-data 导出：三家消费者 cli_login 严禁泄露任何 OAuth access_token / refresh_token / id_token；官方 API Key 正常导出
	claudeSlot.ProxyURL = "socks5://u:p@1.2.3.4:1080"
	codexSlot.ProxyURL = "socks5://u:p@1.2.3.4:1080"
	payload := BuildSub2APIExport([]config.SlotConfig{claudeSlot, codexSlot, agySlot, claudeKeySlot}, tmpBase, true, map[string]AccountQuotaSnapshot{
		"codex-b": xSnap,
	})
	if payload.Type != "sub2api-data" || payload.Version != 1 {
		t.Fatalf("unexpected export header: %+v", payload)
	}
	if len(payload.Proxies) != 1 || payload.Proxies[0].ProxyKey != "socks5|1.2.3.4|1080|u|p" {
		t.Fatalf("expected 1 deduped proxy, got %+v", payload.Proxies)
	}
	if len(payload.Accounts) != 4 {
		t.Fatalf("expected 4 accounts, got %d", len(payload.Accounts))
	}
	for idx, wantPlat := range []string{"anthropic", "openai", "antigravity"} {
		acc := payload.Accounts[idx]
		if acc.Platform != wantPlat || acc.Type != "cli_login" {
			t.Fatalf("account[%d] expected %s/cli_login, got %+v", idx, wantPlat, acc)
		}
		for _, secretKey := range []string{"access_token", "refresh_token", "id_token"} {
			if _, leaked := acc.Credentials[secretKey]; leaked {
				t.Fatalf("account[%d] (%s) leaked %s: %+v", idx, wantPlat, secretKey, acc.Credentials)
			}
		}
	}
	if payload.Accounts[3].Platform != "anthropic" || payload.Accounts[3].Type != "apikey" || payload.Accounts[3].Credentials["api_key"] != "sk-ant-api03-test" {
		t.Fatalf("expected claude apikey exported cleanly, got %+v", payload.Accounts[3])
	}

	noProxy := BuildSub2APIExport([]config.SlotConfig{agySlot}, tmpBase, false, nil)
	rawBytes, _ := json.Marshal(noProxy)
	if !strings.Contains(string(rawBytes), `"proxies":[]`) {
		t.Fatalf("expected empty proxies array [], got %s", string(rawBytes))
	}
}

func TestQuotaServiceCodexResetCreditsViaAppServerAndNotification(t *testing.T) {
	codexHome := t.TempDir()
	if err := os.MkdirAll(filepath.Join(codexHome, ".codex"), 0o700); err != nil {
		t.Fatal(err)
	}
	// 构造含 chatgpt_subscription_active_until 的本地 JWT，验证无需私域 /subscriptions HTTP 也能展示订阅有效期
	jwtPayload := base64.RawURLEncoding.EncodeToString([]byte(`{
		"email": "codex-plus@example.com",
		"https://api.openai.com/auth": {
			"chatgpt_account_id": "acc_personal",
			"chatgpt_plan_type": "plus",
			"chatgpt_subscription_active_until": "2026-12-21T21:30:00Z"
		}
	}`))
	mockJWT := "eyJhbGciOiJub25lIn0." + jwtPayload + ".sig"
	_ = os.WriteFile(filepath.Join(codexHome, ".codex", "auth.json"), []byte(fmt.Sprintf(`{
		"auth_mode": "chatgpt",
		"tokens": {
			"access_token": %q,
			"refresh_token": "rt-codex-test",
			"account_id": "acc_personal"
		}
	}`, mockJWT)), 0o600)

	creditsCount := 2
	weeklyUsed := 100.0
	var consumeSeen bool
	var lastIdempotencyKey string

	qs := NewQuotaService()
	qs.SetCodexRPCResolver(func(slot config.SlotConfig) (CodexRPCSession, bool) {
		return &mockCodexRPCSession{
			handler: func(method string, params any) (json.RawMessage, error) {
				switch method {
				case "account/read":
					return json.RawMessage(`{"account":{"type":"chatgpt","email":"codex-plus@example.com","planType":"plus"},"requiresOpenaiAuth":true}`), nil
				case "account/rateLimits/read":
					credits := []map[string]any{
						{"id": "c1", "resetType": "codexRateLimits", "status": "available", "expiresAt": int64(1798463280)}, // 2026-12-28T13:08:00Z
						{"id": "c2", "resetType": "codexRateLimits", "status": "used", "expiresAt": int64(1796083200)},
						{"id": "c3", "resetType": "codexRateLimits", "status": "available", "expiresAt": int64(1798290480)}, // 2026-12-26T13:08:00Z
					}
					if creditsCount == 1 {
						credits = credits[:1]
					}
					b, _ := json.Marshal(map[string]any{
						"rateLimitsByLimitId": map[string]any{
							"codex": map[string]any{
								"limitId":   "codex",
								"planType":  "plus",
								"primary":   map[string]any{"usedPercent": 10, "windowDurationMins": 300, "resetsAt": 1795790000},
								"secondary": map[string]any{"usedPercent": weeklyUsed, "windowDurationMins": 10080, "resetsAt": 1796300000},
							},
						},
						"rateLimitResetCredits": map[string]any{
							"availableCount": creditsCount,
							"credits":        credits,
						},
					})
					return b, nil
				case "account/rateLimitResetCredit/consume":
					if m, ok := params.(map[string]any); ok {
						lastIdempotencyKey, _ = m["idempotencyKey"].(string)
					}
					if creditsCount <= 0 {
						return json.RawMessage(`{"outcome":"noCredit"}`), nil
					}
					consumeSeen = true
					creditsCount = 1
					weeklyUsed = 0
					return json.RawMessage(`{"outcome":"reset"}`), nil
				default:
					return nil, fmt.Errorf("unexpected rpc method: %s", method)
				}
			},
		}, true
	})

	slot := config.SlotConfig{
		SlotID:     "codex-plus-1",
		EngineType: config.EngineCodexAppServer,
		HomeDir:    codexHome,
	}

	snap := qs.QuerySlot(context.Background(), slot, true)
	if snap.Source != "live" || snap.PlanTier != "PLUS" {
		t.Fatalf("unexpected codex snap: %+v", snap)
	}
	if snap.SubscriptionExpiresAt != "2026-12-21T21:30:00Z" {
		t.Fatalf("expected subscription_expires_at from local JWT, got %q", snap.SubscriptionExpiresAt)
	}
	if snap.ResetCredits == nil || snap.ResetCredits.AvailableCount == nil || *snap.ResetCredits.AvailableCount != 2 {
		t.Fatalf("expected available_count=2, got %+v", snap.ResetCredits)
	}
	if len(snap.ResetCredits.Credits) != 2 || snap.ResetCredits.Credits[0].ExpiresAt != "2026-12-26T13:08:00Z" {
		t.Fatalf("expected sorted Unix-timestamp reset credits starting with 2026-12-26T13:08:00Z, got %+v", snap.ResetCredits.Credits)
	}

	res, err := qs.ResetCodexQuota(context.Background(), slot)
	if err != nil {
		t.Fatalf("ResetCodexQuota failed: %v", err)
	}
	if !consumeSeen || strings.TrimSpace(lastIdempotencyKey) == "" || res.Code != "reset" || res.WindowsReset != 1 || res.Quota == nil {
		t.Fatalf("unexpected reset result: %+v", res)
	}
	if res.Quota.ResetCredits == nil || res.Quota.ResetCredits.AvailableCount == nil || *res.Quota.ResetCredits.AvailableCount != 1 {
		t.Fatalf("expected post-reset available_count=1, got %+v", res.Quota.ResetCredits)
	}
	if len(res.Quota.Windows) < 2 || res.Quota.Windows[1].RemainingPercent != 100 {
		t.Fatalf("expected post-reset weekly window restored to 100%%, got %+v", res.Quota.Windows)
	}

	// 验证 noCredit 错误归类
	creditsCount = 0
	if _, err := qs.ResetCodexQuota(context.Background(), slot); err == nil || !strings.Contains(err.Error(), "noCredit") {
		t.Fatalf("expected noCredit error, got %v", err)
	}

	// 验证被动 account/rateLimits/updated 通知实时更新缓存
	pushed, ok := qs.IngestCodexRateLimitsNotification(slot.SlotID, slot, json.RawMessage(`{
		"rateLimits": {
			"limitId": "codex",
			"primary": {"usedPercent": 88, "windowDurationMins": 300, "resetsAt": 1795799999}
		}
	}`))
	if !ok || pushed.Source != "live" || len(pushed.Windows) != 1 || pushed.Windows[0].RemainingPercent != 12 {
		t.Fatalf("unexpected ingested rateLimits notification: ok=%v snap=%+v", ok, pushed)
	}
	cached, exists := qs.GetCached(slot.SlotID)
	if !exists || len(cached.Windows) != 1 || cached.Windows[0].UsedPercent != 88 || cached.Email != "codex-plus@example.com" {
		t.Fatalf("expected cached snapshot merged with existing email & updated window, got %+v", cached)
	}
}

func TestQuotaServiceClaudeRateLimitEventAndRestore(t *testing.T) {
	claudeHome := t.TempDir()
	_ = os.MkdirAll(filepath.Join(claudeHome, ".claude"), 0o700)
	_ = os.WriteFile(filepath.Join(claudeHome, ".claude", ".credentials.json"), []byte(`{
		"claudeAiOauth": {
			"accessToken": "sk-ant-oat-secret",
			"refreshToken": "sk-ant-ort-secret",
			"subscriptionType": "pro"
		}
	}`), 0o600)
	_ = os.WriteFile(filepath.Join(claudeHome, ".claude.json"), []byte(`{"oauthAccount":{"emailAddress":"claude-pro@example.com"}}`), 0o600)

	claudeSlot := config.SlotConfig{
		SlotID:     "claude-pro-1",
		EngineType: config.EngineClaudeCLI,
		HomeDir:    claudeHome,
	}

	qs := NewQuotaService()
	snap, updated := qs.IngestClaudeRateLimitsEvent("claude-pro-1", claudeSlot, json.RawMessage(`{
		"status": "allowed_warning",
		"rateLimitType": "five_hour",
		"utilization": 0.42,
		"resetsAt": 1893456000,
		"unifiedWindows": {
			"five_hour": {"utilization": 0.42, "resetsAt": 1893456000, "status": "allowed"},
			"seven_day": {"utilization": 0.15, "resetsAt": 1894060800, "status": "allowed"}
		}
	}`))
	if !updated || snap.Source != "live" || snap.PlanTier != "PRO" || snap.Email != "claude-pro@example.com" || len(snap.Windows) != 2 {
		t.Fatalf("unexpected claude rate_limit_event snap: updated=%v snap=%+v", updated, snap)
	}
	if snap.Windows[0].Key != "claude-5h" || snap.Windows[0].RemainingPercent != 58 ||
		snap.Windows[1].Key != "claude-7d" || snap.Windows[1].RemainingPercent != 85 {
		t.Fatalf("unexpected claude windows: %+v", snap.Windows)
	}

	// 单窗口更新 + rejected 时保留未过期的 7d 窗口并把 5h 置 0% 剩余
	snap2, updated2 := qs.IngestClaudeRateLimitsEvent("claude-pro-1", claudeSlot, json.RawMessage(`{
		"status": "rejected",
		"rateLimitType": "five_hour",
		"resetsAt": 1893456000
	}`))
	if !updated2 || len(snap2.Windows) != 2 || snap2.Windows[0].RemainingPercent != 0 || snap2.Windows[1].RemainingPercent != 85 {
		t.Fatalf("expected merged rejected 5h + retained 7d window, got %+v", snap2.Windows)
	}

	// QuerySlot 刷新不会冲掉已捕获到的 Claude 真实窗口
	queried := qs.QuerySlot(context.Background(), claudeSlot, true)
	if queried.Source != "live" || len(queried.Windows) != 2 {
		t.Fatalf("expected QuerySlot to preserve live claude windows, got %+v", queried)
	}

	// 新建实例验证 RestoreSnapshots 恢复能力
	qs2 := NewQuotaService()
	qs2.RestoreSnapshots([]AccountQuotaSnapshot{queried})
	restored, ok := qs2.GetCached("claude-pro-1")
	if !ok || restored.Source != "live" || len(restored.Windows) != 2 {
		t.Fatalf("expected restored claude snapshot, got ok=%v snap=%+v", ok, restored)
	}
}

func TestQuotaServiceAntigravityTimeoutRetentionAndBoundedConcurrency(t *testing.T) {
	if runtime.GOOS == "windows" {
		t.Skip("unix shell script test")
	}

	// 1. 验证 RecommendedBatchQuotaTimeout 随账号波次合理放大
	if got := RecommendedBatchQuotaTimeout(nil); got != defaultQuotaBatchMinTimeout {
		t.Fatalf("expected min batch timeout %v, got %v", defaultQuotaBatchMinTimeout, got)
	}
	sixAgy := make([]config.SlotConfig, 6)
	for i := range sixAgy {
		sixAgy[i] = config.SlotConfig{SlotID: fmt.Sprintf("a-%d", i), EngineType: config.EngineAntigravityCLI}
	}
	if got := RecommendedBatchQuotaTimeout(sixAgy); got < 90*time.Second {
		t.Fatalf("expected >= 90s batch timeout for 6 agy slots (3 waves), got %v", got)
	}

	tmpHome := t.TempDir()
	agyDir := filepath.Join(tmpHome, ".gemini", "antigravity-cli")
	if err := os.MkdirAll(agyDir, 0o700); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(auth.AgyTokenFilePath(tmpHome), []byte(`{"token":{"access_token":"at-agy-valid","refresh_token":"rt-agy-123"},"auth_method":"consumer"}`), 0o600); err != nil {
		t.Fatal(err)
	}
	_ = os.WriteFile(filepath.Join(agyDir, "oauth_credentials.json"), []byte(`{"email":"keep-win@gmail.com"}`), 0o600)

	modeFile := filepath.Join(t.TempDir(), "mode.txt")
	_ = os.WriteFile(modeFile, []byte("ok"), 0o600)

	mockAgy := filepath.Join(t.TempDir(), "stateful-agy.sh")
	script := fmt.Sprintf(`#!/bin/sh
MODE=$(cat %q)
if [ "$MODE" = "ok" ]; then
  cat <<'EOF'
{
  "status": "SUCCESS",
  "command": {
    "name": "usage",
    "data": {
      "groups": [
        {
          "name": "Claude Models",
          "buckets": [
            {"id": "claude-5h", "name": "Five Hour Limit Remaining", "window": "5h", "remaining_fraction": 0.65, "reset_time": "2029-12-03T08:22:25Z"}
          ]
        }
      ]
    }
  }
}
EOF
  exit 0
fi
if [ "$MODE" = "hang" ]; then
  echo 'I1203 16:10:00 server.go:2846] Language server version: 1.5.22' >&2
  sleep 10
  exit 0
fi
if [ "$MODE" = "auth" ]; then
  echo 'Error: Please sign in to view account usage.' >&2
  exit 1
fi
exit 1
`, modeFile)
	if err := os.WriteFile(mockAgy, []byte(script), 0o755); err != nil {
		t.Fatal(err)
	}

	qs := NewQuotaService()
	slot := config.SlotConfig{
		SlotID:     "agy-retain-1",
		EngineType: config.EngineAntigravityCLI,
		HomeDir:    tmpHome,
		CLIBinary:  mockAgy,
	}

	// 首次成功拿到真实窗口
	liveSnap := qs.QuerySlot(context.Background(), slot, true)
	if liveSnap.Source != "live" || len(liveSnap.Windows) != 1 || liveSnap.Windows[0].RemainingPercent != 65 {
		t.Fatalf("expected initial live snapshot, got %+v", liveSnap)
	}

	// 2. 后续刷新超时：应返回明确的“查询超时”提示（而非原始 signal: killed），同时保留上次有效窗口（含连续两次错误）
	_ = os.WriteFile(modeFile, []byte("hang"), 0o600)
	for round := 1; round <= 2; round++ {
		tCtx, cancel := context.WithTimeout(context.Background(), 150*time.Millisecond)
		errSnap := qs.QuerySlot(tCtx, slot, true)
		cancel()
		if errSnap.Source != "error" || !strings.Contains(errSnap.Error, "查询超时") {
			t.Fatalf("round %d: expected explicit timeout message, got %+v", round, errSnap)
		}
		if len(errSnap.Windows) != 1 || errSnap.Windows[0].RemainingPercent != 65 {
			t.Fatalf("round %d: expected preserved prior windows on transient timeout, got %+v", round, errSnap)
		}
		if errSnap.FetchedAt != liveSnap.FetchedAt {
			t.Fatalf("round %d: expected preserved FetchedAt %q, got %q", round, liveSnap.FetchedAt, errSnap.FetchedAt)
		}
	}

	// 3. 登录态失效类错误应清空旧窗口，提醒重新登录
	_ = os.WriteFile(modeFile, []byte("auth"), 0o600)
	authErrSnap := qs.QuerySlot(context.Background(), slot, true)
	if authErrSnap.Source != "error" || !strings.Contains(authErrSnap.Error, "Please sign in") {
		t.Fatalf("expected auth error message, got %+v", authErrSnap)
	}
	if len(authErrSnap.Windows) != 0 {
		t.Fatalf("expected stale windows cleared on auth failure, got %+v", authErrSnap.Windows)
	}

	// 4. QueryAll 限制 agy 并发上限为 2，且整批取消时不会静默丢掉排队槽位
	activeDir := filepath.Join(t.TempDir(), "active")
	logDir := filepath.Join(t.TempDir(), "logs")
	_ = os.MkdirAll(activeDir, 0o755)
	_ = os.MkdirAll(logDir, 0o755)
	concAgy := filepath.Join(t.TempDir(), "conc-agy.sh")
	concScript := fmt.Sprintf(`#!/bin/sh
MARK=$(mktemp %q)
CNT=$(ls -1 %q | wc -l | tr -d ' ')
echo "$CNT" > %q/obs.$$
sleep 0.12
rm -f "$MARK"
cat <<'EOF'
{"status":"SUCCESS","command":{"name":"usage","data":{"groups":[{"name":"Gemini Models","buckets":[{"id":"gemini-5h","window":"5h","remaining_fraction":0.8,"reset_time":"2029-12-03T08:22:25Z"}]}]}}}
EOF
`, filepath.Join(activeDir, "run.XXXXXX"), activeDir, logDir)
	if err := os.WriteFile(concAgy, []byte(concScript), 0o755); err != nil {
		t.Fatal(err)
	}

	var slots []config.SlotConfig
	for i := 0; i < 4; i++ {
		slots = append(slots, config.SlotConfig{
			SlotID:     fmt.Sprintf("agy-conc-%d", i),
			EngineType: config.EngineAntigravityCLI,
			HomeDir:    tmpHome,
			CLIBinary:  concAgy,
		})
	}
	resMap := qs.QueryAll(context.Background(), slots, true)
	if len(resMap) != 4 {
		t.Fatalf("expected all 4 slots in QueryAll result, got %d", len(resMap))
	}
	for _, s := range slots {
		if resMap[s.SlotID].Source != "live" || len(resMap[s.SlotID].Windows) != 1 {
			t.Fatalf("expected live result for %s, got %+v", s.SlotID, resMap[s.SlotID])
		}
	}
	entries, err := os.ReadDir(logDir)
	if err != nil || len(entries) != 4 {
		t.Fatalf("expected 4 concurrency log files, got err=%v len=%d", err, len(entries))
	}
	for _, e := range entries {
		raw, _ := os.ReadFile(filepath.Join(logDir, e.Name()))
		cnt, convErr := strconv.Atoi(strings.TrimSpace(string(raw)))
		if convErr != nil {
			t.Fatalf("parse concurrency log %s: %v", e.Name(), convErr)
		}
		if cnt > defaultAgyQuotaConcurrency {
			t.Fatalf("expected at most %d concurrent agy invocations, observed %d", defaultAgyQuotaConcurrency, cnt)
		}
	}

	// 验证 QueryAll 外部 ctx 取消时仍为所有排队槽位返回明确错误快照而不遗漏 key
	cancelCtx, cancelAll := context.WithTimeout(context.Background(), 40*time.Millisecond)
	defer cancelAll()
	var hangSlots []config.SlotConfig
	for i := 0; i < 4; i++ {
		hangSlots = append(hangSlots, config.SlotConfig{
			SlotID:     fmt.Sprintf("agy-hang-%d", i),
			EngineType: config.EngineAntigravityCLI,
			HomeDir:    tmpHome,
			CLIBinary:  concAgy,
		})
	}
	canceledMap := qs.QueryAll(cancelCtx, hangSlots, true)
	if len(canceledMap) != 4 {
		t.Fatalf("expected all 4 slots populated even on batch timeout, got %d (%+v)", len(canceledMap), canceledMap)
	}
	for _, s := range hangSlots {
		if canceledMap[s.SlotID].Source != "error" || canceledMap[s.SlotID].Error == "" {
			t.Fatalf("expected error snapshot for %s on batch timeout, got %+v", s.SlotID, canceledMap[s.SlotID])
		}
	}
}

func TestQuotaServiceAuthInvalidDetectionAndWindowClear(t *testing.T) {
	if runtime.GOOS == "windows" {
		t.Skip("unix shell script test")
	}

	tmpHome := t.TempDir()
	agyDir := filepath.Join(tmpHome, ".gemini", "antigravity-cli")
	if err := os.MkdirAll(agyDir, 0o700); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(auth.AgyTokenFilePath(tmpHome), []byte(`{"token":{"access_token":"at-agy","refresh_token":"rt-agy"},"auth_method":"consumer"}`), 0o600); err != nil {
		t.Fatal(err)
	}
	_ = os.WriteFile(filepath.Join(agyDir, "oauth_credentials.json"), []byte(`{"email":"agy-auth@gmail.com"}`), 0o600)

	modeFile := filepath.Join(t.TempDir(), "mode.txt")
	mockAgy := filepath.Join(t.TempDir(), "agy-auth.sh")
	script := fmt.Sprintf(`#!/bin/sh
MODE=$(cat %q)
if [ "$MODE" = "ok" ]; then
  cat <<'EOF'
{"status":"SUCCESS","command":{"name":"usage","data":{"groups":[{"name":"Gemini Models","buckets":[{"id":"gemini-5h","window":"5h","remaining_fraction":0.8,"reset_time":"2029-12-03T08:22:25Z"}]}]}}}
EOF
  exit 0
fi
if [ "$MODE" = "signin_url" ]; then
  echo 'https://accounts.google.com/v3/signin/continue?plt=AKgnsbtTEST&continue=https://developers.google.com/gemini-code-assist/auth/auth_success_gemini&sarp=1&scc=1&flowName=GlifWebSignIn&authuser' >&2
  exit 1
fi
if [ "$MODE" = "signin_hang" ]; then
  echo 'https://accounts.google.com/v3/signin/continue?plt=AKgnsbtHANG&continue=https://developers.google.com/gemini-code-assist/auth/auth_success_gemini' >&2
  sleep 10
  exit 1
fi
if [ "$MODE" = "please_signin" ]; then
  echo 'Error: Please sign in to view account usage. Launch the CLI without arguments to sign in.' >&2
  exit 1
fi
exit 1
`, modeFile)
	if err := os.WriteFile(mockAgy, []byte(script), 0o755); err != nil {
		t.Fatal(err)
	}

	qs := NewQuotaService()
	agySlot := config.SlotConfig{
		SlotID:     "agy-auth-check",
		EngineType: config.EngineAntigravityCLI,
		HomeDir:    tmpHome,
		CLIBinary:  mockAgy,
	}

	// 1. 先拿到 live 窗口，再触发 signin URL 错误 -> 标记 AuthInvalid=true 并清空旧窗口
	_ = os.WriteFile(modeFile, []byte("ok"), 0o600)
	liveSnap := qs.QuerySlot(context.Background(), agySlot, true)
	if liveSnap.Source != "live" || len(liveSnap.Windows) != 1 || liveSnap.AuthInvalid {
		t.Fatalf("expected live snapshot, got %+v", liveSnap)
	}

	_ = os.WriteFile(modeFile, []byte("signin_url"), 0o600)
	urlErrSnap := qs.QuerySlot(context.Background(), agySlot, true)
	if urlErrSnap.Source != "error" || !urlErrSnap.AuthInvalid || len(urlErrSnap.Windows) != 0 ||
		!strings.Contains(urlErrSnap.Error, "accounts.google.com/v3/signin") {
		t.Fatalf("expected AuthInvalid=true and cleared windows for signin URL, got %+v", urlErrSnap)
	}

	// 2. Please sign in 提示 -> 标记 AuthInvalid=true 且保留 Please sign in 文本
	_ = os.WriteFile(modeFile, []byte("please_signin"), 0o600)
	signInSnap := qs.QuerySlot(context.Background(), agySlot, true)
	if signInSnap.Source != "error" || !signInSnap.AuthInvalid || !strings.Contains(signInSnap.Error, "Please sign in") {
		t.Fatalf("expected AuthInvalid=true for Please sign in, got %+v", signInSnap)
	}

	// 3. 打印 Google 登录 URL 后挂起 -> 快速中断（远小于 25s）并标记 AuthInvalid=true
	_ = os.WriteFile(modeFile, []byte("signin_hang"), 0o600)
	started := time.Now()
	hangSnap := qs.QuerySlot(context.Background(), agySlot, true)
	if elapsed := time.Since(started); elapsed > 3*time.Second {
		t.Fatalf("expected hanging signin URL canceled quickly, took %v", elapsed)
	}
	if hangSnap.Source != "error" || !hangSnap.AuthInvalid {
		t.Fatalf("expected AuthInvalid=true on hanging signin URL, got %+v", hangSnap)
	}

	// 4. Codex token_revoked & account=null requiresOpenaiAuth=true -> 标记 AuthInvalid=true
	codexHome := t.TempDir()
	_ = os.MkdirAll(filepath.Join(codexHome, ".codex"), 0o700)
	_ = os.WriteFile(filepath.Join(codexHome, ".codex", "auth.json"), []byte(`{"auth_mode":"chatgpt","tokens":{"access_token":"at","refresh_token":"rt"}}`), 0o600)

	codexMode := "revoked"
	qs.SetCodexRPCResolver(func(slot config.SlotConfig) (CodexRPCSession, bool) {
		return &mockCodexRPCSession{
			handler: func(method string, params any) (json.RawMessage, error) {
				if method == "account/read" {
					if codexMode == "logged_out" {
						return json.RawMessage(`{"account":null,"requiresOpenaiAuth":true}`), nil
					}
					return json.RawMessage(`{"account":{"type":"chatgpt","email":"cx@example.com","planType":"plus"},"requiresOpenaiAuth":true}`), nil
				}
				if method == "account/rateLimits/read" {
					if codexMode == "revoked" {
						return nil, fmt.Errorf(`failed to fetch codex rate limits: GET https://chatgpt.com/backend-api/wham/usage failed: 401 Unauthorized; content-type=text/plain; body={ "error": { "message": "Encountered invalidated oauth token for user, failing request", "type": null, "code": "token_revoked", "param": null }, "status": 401 }`)
					}
					return json.RawMessage(`{}`), nil
				}
				return nil, fmt.Errorf("unexpected method %s", method)
			},
		}, true
	})

	codexSlot := config.SlotConfig{
		SlotID:     "codex-auth-check",
		EngineType: config.EngineCodexAppServer,
		HomeDir:    codexHome,
	}
	revSnap := qs.QuerySlot(context.Background(), codexSlot, true)
	if revSnap.Source != "error" || !revSnap.AuthInvalid || !strings.Contains(revSnap.Error, "token_revoked") {
		t.Fatalf("expected AuthInvalid=true for codex token_revoked, got %+v", revSnap)
	}

	codexMode = "logged_out"
	outSnap := qs.QuerySlot(context.Background(), codexSlot, true)
	if outSnap.Source != "error" || !outSnap.AuthInvalid {
		t.Fatalf("expected AuthInvalid=true when account=null and requiresOpenaiAuth=true, got %+v", outSnap)
	}
}

func TestQuotaServiceAgyHealsTruncatedTokenAndRetries(t *testing.T) {
	if runtime.GOOS == "windows" {
		t.Skip("unix shell script test")
	}

	tmpHome := t.TempDir()
	tokenPath := auth.AgyTokenFilePath(tmpHome)
	if err := auth.WriteAgyTokenFile(tmpHome, "ya29.init", "1//rt-heal-check", "Bearer", time.Now().Add(time.Hour), "consumer"); err != nil {
		t.Fatalf("WriteAgyTokenFile failed: %v", err)
	}

	// 模拟第 1 次执行时 token 文件被意外写坏截断并打印登录提示，第 2 次自愈后恢复正常返回配额
	countFile := filepath.Join(t.TempDir(), "count.txt")
	mockAgy := filepath.Join(t.TempDir(), "agy-heal.sh")
	script := fmt.Sprintf(`#!/bin/sh
TOK=%q
CNT_FILE=%q
N=0
if [ -f "$CNT_FILE" ]; then N=$(cat "$CNT_FILE"); fi
N=$((N+1))
printf '%%s' "$N" > "$CNT_FILE"
if [ "$N" -eq 1 ]; then
  printf '{"token":' > "$TOK"
  echo 'Error: Please sign in to view account usage.' >&2
  exit 1
fi
if grep -q '1//rt-heal-check' "$TOK"; then
  cat <<'EOF'
{"status":"SUCCESS","command":{"name":"usage","data":{"groups":[{"name":"Gemini Models","buckets":[{"id":"gemini-5h","window":"5h","remaining_fraction":0.9,"reset_time":"2029-12-03T08:22:25Z"}]}]}}}
EOF
  exit 0
fi
exit 1
`, tokenPath, countFile)
	if err := os.WriteFile(mockAgy, []byte(script), 0o755); err != nil {
		t.Fatal(err)
	}

	qs := NewQuotaService()
	snap := qs.QuerySlot(context.Background(), config.SlotConfig{
		SlotID:     "agy-heal-retry",
		EngineType: config.EngineAntigravityCLI,
		HomeDir:    tmpHome,
		CLIBinary:  mockAgy,
	}, true)
	if snap.Source != "live" || snap.AuthInvalid || len(snap.Windows) != 1 {
		t.Fatalf("expected live snapshot after self-heal & retry, got %+v", snap)
	}
	raw, err := os.ReadFile(tokenPath)
	if err != nil || !strings.Contains(string(raw), "1//rt-heal-check") {
		t.Fatalf("expected repaired token file retained, got err=%v raw=%s", err, string(raw))
	}
}

func TestResolveLocalIdentityAntigravityIDTokenEmail(t *testing.T) {
	tmpHome := t.TempDir()
	agyDir := filepath.Join(tmpHome, ".gemini", "antigravity-cli")
	if err := os.MkdirAll(agyDir, 0o700); err != nil {
		t.Fatal(err)
	}
	payload := base64.RawURLEncoding.EncodeToString([]byte(`{"email":"agy-oauth-user@gmail.com","sub":"123456"}`))
	idToken := "eyJhbGciOiJSUzI1NiJ9." + payload + ".sig"
	tokenBody, _ := json.Marshal(map[string]any{
		"token": map[string]any{
			"access_token":  "ya29.test",
			"refresh_token": "1//rt-test",
			"token_type":    "Bearer",
		},
		"auth_method": "consumer",
		"id_token":    idToken,
	})
	if err := os.WriteFile(auth.AgyTokenFilePath(tmpHome), tokenBody, 0o600); err != nil {
		t.Fatal(err)
	}

	qs := NewQuotaService()
	sc := config.SlotConfig{
		SlotID:     "agy-id-1",
		EngineType: config.EngineAntigravityCLI,
		HomeDir:    tmpHome,
	}
	email, tier := qs.ResolveLocalIdentity(sc)
	if email != "agy-oauth-user@gmail.com" || tier != "" {
		t.Fatalf("expected email from agy id_token, got email=%q tier=%q", email, tier)
	}

	// 导出仍然严禁泄露任何 OAuth Token
	exp := BuildSub2APIExport([]config.SlotConfig{sc}, "", false, nil)
	if len(exp.Accounts) != 1 || exp.Accounts[0].Name != "agy-oauth-user@gmail.com" {
		t.Fatalf("unexpected export account: %+v", exp.Accounts)
	}
	for _, secretKey := range []string{"access_token", "refresh_token", "id_token"} {
		if _, leaked := exp.Accounts[0].Credentials[secretKey]; leaked {
			t.Fatalf("export leaked %s: %+v", secretKey, exp.Accounts[0].Credentials)
		}
	}
}

func TestAntigravityRTImportQuotaRefreshesEmailFromCLILog(t *testing.T) {
	tmpHome := t.TempDir()
	agyDir := filepath.Join(tmpHome, ".gemini", "antigravity-cli")
	if err := os.MkdirAll(agyDir, 0o700); err != nil {
		t.Fatal(err)
	}
	// 1. 先模拟仅导入 raw refresh_token：本地无 email / id_token，但存在更早的旧日志不应误用
	logDir := filepath.Join(agyDir, "log")
	if err := os.MkdirAll(logDir, 0o700); err != nil {
		t.Fatal(err)
	}
	staleLog := filepath.Join(agyDir, "cli.log")
	if err := os.WriteFile(staleLog, []byte("I1208 09:00:00.000000 1 server_oauth.go:221] applyAuthResult: email=stale-old@gmail.com, authMethod=consumer, quotaProject=\n"), 0o600); err != nil {
		t.Fatal(err)
	}
	oldTime := time.Now().Add(-5 * time.Minute)
	_ = os.Chtimes(staleLog, oldTime, oldTime)

	if err := auth.WriteAgyTokenFile(tmpHome, "", "1//0g_raw_rt", "Bearer", time.Time{}, "consumer"); err != nil {
		t.Fatal(err)
	}

	qs := NewQuotaService()
	sc := config.SlotConfig{
		SlotID:     "agy-ef98c2",
		EngineType: config.EngineAntigravityCLI,
		HomeDir:    tmpHome,
	}
	if em, _ := qs.ResolveLocalIdentity(sc); em != "" {
		t.Fatalf("expected stale cli.log ignored before new RT runs, got %q", em)
	}

	// 2. 模拟官方 agy usage --json 运行期间通过 userinfo 识别邮箱并写入 cli.log，stdout 本身不返回 email
	mockAgy := filepath.Join(t.TempDir(), "mock-agy-rt-log.sh")
	script := `#!/bin/sh
if [ "$1" = "usage" ] && [ "$2" = "--json" ]; then
  mkdir -p "$HOME/.gemini/antigravity-cli"
  echo "I1208 10:15:13.438920 1 server_oauth.go:221] applyAuthResult: email=rt-real-user@gmail.com, authMethod=consumer, quotaProject=" >> "$HOME/.gemini/antigravity-cli/cli.log"
  cat <<'EOF'
{"status":"SUCCESS","command":{"name":"usage","data":{"groups":[{"name":"Gemini Models","buckets":[{"id":"gemini-5h","window":"5h","remaining_fraction":0.95,"reset_time":"2029-12-03T08:22:25Z"}]}]}}}
EOF
  exit 0
fi
exit 1
`
	if err := os.WriteFile(mockAgy, []byte(script), 0o755); err != nil {
		t.Fatal(err)
	}
	sc.CLIBinary = mockAgy
	snap := qs.QuerySlot(context.Background(), sc, true)
	if snap.Source != "live" || snap.Email != "rt-real-user@gmail.com" {
		t.Fatalf("expected email resolved from cli.log after agy usage, got %+v", snap)
	}
}

func TestAntigravityUnifiedTokenQuotaAndEmail(t *testing.T) {
	tmpHome := t.TempDir()
	agyDir := filepath.Join(tmpHome, ".gemini", "antigravity-cli")
	if err := os.MkdirAll(agyDir, 0o700); err != nil {
		t.Fatal(err)
	}
	if err := auth.WriteAgyTokenFileWithMeta(tmpHome, "ya29.uni", "1//rt-uni", "Bearer", time.Now().Add(time.Hour), "consumer", "", "unified-quota@gmail.com", true); err != nil {
		t.Fatal(err)
	}

	qs := NewQuotaService()
	sc := config.SlotConfig{
		SlotID:     "agy-unified-slot",
		EngineType: config.EngineAntigravityCLI,
		HomeDir:    tmpHome,
	}
	em, _ := qs.ResolveLocalIdentity(sc)
	if em != "unified-quota@gmail.com" {
		t.Fatalf("expected ResolveLocalIdentity email=unified-quota@gmail.com, got %q", em)
	}

	envCapture := filepath.Join(t.TempDir(), "force-file.txt")
	mockAgy := filepath.Join(t.TempDir(), "mock-agy-unified-usage.sh")
	script := fmt.Sprintf(`#!/bin/sh
if [ "$1" = "usage" ] && [ "$2" = "--json" ]; then
  printf '%%s' "$AGY_CLI_FORCE_FILE_TOKEN_STORAGE" > %q
  cat <<'EOF'
{"status":"SUCCESS","command":{"name":"usage","data":{"groups":[{"name":"Claude Models","buckets":[{"id":"claude-5h","window":"5h","remaining_fraction":0.9,"reset_time":"2029-12-03T08:22:25Z"}]}]}}}
EOF
  exit 0
fi
exit 1
`, envCapture)
	if err := os.WriteFile(mockAgy, []byte(script), 0o755); err != nil {
		t.Fatal(err)
	}
	sc.CLIBinary = mockAgy
	snap := qs.QuerySlot(context.Background(), sc, true)
	if snap.Source != "live" || snap.Email != "unified-quota@gmail.com" || len(snap.Windows) != 1 || snap.Windows[0].RemainingPercent != 90 {
		t.Fatalf("expected live unified quota snapshot with email, got %+v", snap)
	}
	gotEnv, _ := os.ReadFile(envCapture)
	if string(gotEnv) != "true" {
		t.Fatalf("expected AGY_CLI_FORCE_FILE_TOKEN_STORAGE=true, got %q", string(gotEnv))
	}

	// incomplete unified onboarding 应归类为 AuthInvalid=true
	if !IsQuotaAuthFailure("agy usage 查询失败: incomplete unified onboarding: no plan selected") {
		t.Fatalf("expected incomplete unified onboarding classified as AuthInvalid")
	}
}


