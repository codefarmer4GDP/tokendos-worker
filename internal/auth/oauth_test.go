package auth

import (
	"context"
	"encoding/base64"
	"encoding/json"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"
)

func makeTestJWT(t *testing.T, claims map[string]any) string {
	t.Helper()
	header := base64.RawURLEncoding.EncodeToString([]byte(`{"alg":"none","typ":"JWT"}`))
	bodyBytes, err := json.Marshal(claims)
	if err != nil {
		t.Fatalf("marshal jwt claims: %v", err)
	}
	payload := base64.RawURLEncoding.EncodeToString(bodyBytes)
	return header + "." + payload + ".sig"
}

func TestCodexAuthFlowsAndFileMaterialization(t *testing.T) {
	tmpDir := t.TempDir()
	mgr := NewManager()
	mgr.SetDefaultBasePath(tmpDir)
	ctx := context.Background()

	// 0. ListMethods 仅保留 device_auth / cli_login / codex_session / api_key
	_, methods, err := ListMethods(ProviderCodex)
	if err != nil {
		t.Fatalf("ListMethods codex failed: %v", err)
	}
	gotIDs := make([]string, 0, len(methods))
	for _, m := range methods {
		gotIDs = append(gotIDs, m.ID)
	}
	if strings.Join(gotIDs, ",") != "device_auth,cli_login,codex_session,api_key" {
		t.Fatalf("unexpected codex auth methods: %v", gotIDs)
	}

	// 1. 第三方 OAuth PKCE / Refresh Token / Mobile RT / PAT 必须全部被拒绝
	if _, err := mgr.GenerateAuthURL(AuthUrlRequest{
		Provider: ProviderCodex,
		SlotID:   "codex-slot-1",
	}); err == nil {
		t.Fatalf("expected GenerateAuthURL for codex to be rejected")
	}
	if _, err := mgr.ExchangeCode(ctx, AuthExchangeRequest{SessionID: "s1", Code: "c1"}); err == nil {
		t.Fatalf("expected ExchangeCode to be rejected")
	}
	for _, m := range []string{"refresh_token", "rt", "mobile_refresh_token", "mobile_rt", "codex_pat", "pat", "manual"} {
		if _, err := mgr.ImportCredential(ctx, AuthImportRequest{
			Provider:     ProviderCodex,
			Method:       m,
			SlotID:       "codex-slot-reject",
			RefreshToken: "rt_should_reject",
			AccessToken:  "at-should-reject",
		}); err == nil {
			t.Fatalf("expected ImportCredential(%s) for codex to be rejected", m)
		}
	}

	// 2. codex_session 导入官方 auth.json（0600 权限且无需外部网络调用）
	exp := time.Now().Add(2 * time.Hour).Unix()
	mockIDToken := makeTestJWT(t, map[string]any{
		"email": "codex-user@example.com",
		"exp":   exp,
		"https://api.openai.com/auth": map[string]any{
			"chatgpt_account_id": "acc_openai_123",
			"chatgpt_user_id":    "usr_openai_456",
			"chatgpt_plan_type":  "pro",
		},
	})
	mockAccessToken := makeTestJWT(t, map[string]any{
		"email": "codex-user@example.com",
		"exp":   exp,
	})
	authJSON, _ := json.Marshal(map[string]any{
		"auth_mode": "chatgpt",
		"tokens": map[string]any{
			"id_token":      mockIDToken,
			"access_token":  mockAccessToken,
			"refresh_token": "rt_openai_from_cli",
			"account_id":    "acc_openai_123",
		},
	})

	sessRes, err := mgr.ImportCredential(ctx, AuthImportRequest{
		Provider: ProviderCodex,
		Method:   "codex_session",
		SlotID:   "codex-slot-session",
		Content:  string(authJSON),
	})
	if err != nil || !sessRes.OK || sessRes.Email != "codex-user@example.com" || sessRes.PlanType != "pro" {
		t.Fatalf("codex_session import failed: err=%v res=%+v", err, sessRes)
	}
	info, err := os.Stat(sessRes.CredentialPath)
	if err != nil || info.Mode().Perm() != 0o600 {
		t.Fatalf("expected 0600 auth.json, stat err=%v perm=%v", err, info)
	}

	// 2b. 含 refresh_token 的旧 access_token auth.json 允许导入由官方 codex CLI 自动续期；无 refresh_token 且过期则拒绝
	expiredAT := makeTestJWT(t, map[string]any{
		"email": "expired@example.com",
		"exp":   time.Now().Add(-1 * time.Hour).Unix(),
	})
	withRTJSON, _ := json.Marshal(map[string]any{
		"tokens": map[string]any{
			"access_token":  expiredAT,
			"refresh_token": "rt_valid_for_cli_refresh",
		},
	})
	if _, err := mgr.ImportCredential(ctx, AuthImportRequest{
		Provider: ProviderCodex,
		Method:   "codex_session",
		SlotID:   "codex-slot-with-rt",
		Content:  string(withRTJSON),
	}); err != nil {
		t.Fatalf("expected auth.json with refresh_token to be allowed for CLI auto-refresh, got: %v", err)
	}
	noRTJSON, _ := json.Marshal(map[string]any{
		"tokens": map[string]any{"access_token": expiredAT},
	})
	if _, err := mgr.ImportCredential(ctx, AuthImportRequest{
		Provider: ProviderCodex,
		Method:   "codex_session",
		SlotID:   "codex-slot-no-rt",
		Content:  string(noRTJSON),
	}); err == nil {
		t.Fatalf("expected expired access_token without refresh_token to be rejected")
	}

	// 3. OpenAI API Key 模式（官方按量通道）
	keyRes, err := mgr.ImportCredential(ctx, AuthImportRequest{
		Provider: ProviderCodex,
		Method:   "api_key",
		SlotID:   "codex-slot-key",
		APIKey:   "sk-openai-test-123",
	})
	if err != nil || !keyRes.OK || keyRes.PlanType != "openai_api_key" {
		t.Fatalf("codex api_key import failed: err=%v res=%+v", err, keyRes)
	}
	rawKey, err := os.ReadFile(keyRes.CredentialPath)
	if err != nil || !strings.Contains(string(rawKey), `"OPENAI_API_KEY": "sk-openai-test-123"`) || !strings.Contains(string(rawKey), `"auth_mode": "apikey"`) {
		t.Fatalf("unexpected codex api_key auth.json: %s (err=%v)", string(rawKey), err)
	}
}

func TestClaudeAuthFlowsAndAPIKeyMaterialization(t *testing.T) {
	tmpDir := t.TempDir()
	mgr := NewManager()
	mgr.SetDefaultBasePath(tmpDir)
	ctx := context.Background()

	// 0. ListMethods 仅保留 cli_login / api_key，彻底移除 manual / refresh_token / cookie
	_, methods, err := ListMethods(ProviderClaude)
	if err != nil {
		t.Fatalf("ListMethods claude failed: %v", err)
	}
	gotIDs := make([]string, 0, len(methods))
	for _, m := range methods {
		gotIDs = append(gotIDs, m.ID)
	}
	if strings.Join(gotIDs, ",") != "cli_login,api_key" {
		t.Fatalf("unexpected claude auth methods: %v", gotIDs)
	}

	// 1. 第三方 OAuth PKCE / Refresh Token / Cookie 必须全部被拒绝
	if _, err := mgr.GenerateAuthURL(AuthUrlRequest{
		Provider: ProviderClaude,
		SlotID:   "claude-slot-1",
	}); err == nil {
		t.Fatalf("expected GenerateAuthURL for claude to be rejected")
	}
	for _, m := range []string{"cookie", "session_key", "refresh_token", "rt", "manual"} {
		if _, err := mgr.ImportCredential(ctx, AuthImportRequest{
			Provider:     ProviderClaude,
			Method:       m,
			SlotID:       "claude-slot-reject",
			SessionKey:   "sk-ant-sid01-reject",
			RefreshToken: "sk-ant-ort01-reject",
		}); err == nil {
			t.Fatalf("expected ImportCredential(%s) for claude to be rejected", m)
		}
	}

	// 2. Anthropic API Key 模式：合并写入 .claude/settings.json（保留既有字段）与 .claude.json onboarding
	slotHome := filepath.Join(tmpDir, "claude-key-1")
	if err := os.MkdirAll(filepath.Join(slotHome, ".claude"), 0o700); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(slotHome, ".claude", "settings.json"), []byte(`{"theme":"dark"}`), 0o600); err != nil {
		t.Fatal(err)
	}

	keyRes, err := mgr.ImportCredential(ctx, AuthImportRequest{
		Provider: ProviderClaude,
		Method:   "api_key",
		SlotID:   "claude-key-1",
		HomeDir:  slotHome,
		APIKey:   "sk-ant-api03-mock-key",
	})
	if err != nil || !keyRes.OK || keyRes.PlanType != "anthropic_api_key" {
		t.Fatalf("claude api_key import failed: err=%v res=%+v", err, keyRes)
	}
	info, err := os.Stat(keyRes.CredentialPath)
	if err != nil || info.Mode().Perm() != 0o600 {
		t.Fatalf("expected 0600 settings.json, err=%v info=%v", err, info)
	}
	settingsRaw, err := os.ReadFile(keyRes.CredentialPath)
	if err != nil {
		t.Fatalf("read settings.json failed: %v", err)
	}
	if !strings.Contains(string(settingsRaw), `"ANTHROPIC_API_KEY": "sk-ant-api03-mock-key"`) || !strings.Contains(string(settingsRaw), `"theme": "dark"`) {
		t.Fatalf("expected merged settings.json, got %s", string(settingsRaw))
	}
	onboardingBytes, err := os.ReadFile(filepath.Join(slotHome, ".claude.json"))
	if err != nil || !strings.Contains(string(onboardingBytes), `"hasCompletedOnboarding": true`) {
		t.Fatalf("expected .claude.json onboarding flag, got err=%v body=%s", err, string(onboardingBytes))
	}
}

func TestAntigravityAuthFlows(t *testing.T) {
	tmpDir := t.TempDir()
	mgr := NewManager()
	mgr.SetDefaultBasePath(tmpDir)
	ctx := context.Background()

	// 0. ListMethods 保留 cli_login / refresh_token(离线) / gemini_api_key / adc，不再暴露 manual
	_, methods, err := ListMethods(ProviderAntigravity)
	if err != nil {
		t.Fatalf("ListMethods antigravity failed: %v", err)
	}
	gotIDs := make([]string, 0, len(methods))
	for _, m := range methods {
		gotIDs = append(gotIDs, m.ID)
	}
	if strings.Join(gotIDs, ",") != "cli_login,refresh_token,gemini_api_key,adc" {
		t.Fatalf("unexpected antigravity auth methods: %v", gotIDs)
	}

	// 1. 第三方 OAuth PKCE 必须继续被拒绝（避免触发条款 6(a)）
	if _, err := mgr.GenerateAuthURL(AuthUrlRequest{
		Provider: ProviderAntigravity,
		SlotID:   "agy-slot-1",
	}); err == nil {
		t.Fatalf("expected GenerateAuthURL for antigravity to be rejected")
	}
	if _, err := mgr.ImportCredential(ctx, AuthImportRequest{
		Provider: ProviderAntigravity,
		Method:   "manual",
		SlotID:   "agy-slot-manual",
		Content:  "4/0code",
	}); err == nil {
		t.Fatalf("expected ImportCredential(manual) for antigravity to be rejected")
	}

	// 2. 纯离线 Refresh Token 导入：仅落盘 antigravity-oauth-token（0600，expiry 为过去时间以触发官方 agy 自刷新）
	rtRes, err := mgr.ImportCredential(ctx, AuthImportRequest{
		Provider:     ProviderAntigravity,
		Method:       "refresh_token",
		SlotID:       "agy-slot-rt",
		RefreshToken: "1//0imported_rt",
	})
	if err != nil || !rtRes.OK || rtRes.Method != "refresh_token" || rtRes.PlanType != "consumer_rt" || rtRes.ExpiresAt != "" {
		t.Fatalf("antigravity refresh_token import failed: err=%v res=%+v", err, rtRes)
	}
	tokenPath := AgyTokenFilePath(rtRes.HomeDir)
	tokInfo, err := os.Stat(tokenPath)
	if err != nil || tokInfo.Mode().Perm() != 0o600 {
		t.Fatalf("expected 0600 antigravity-oauth-token, err=%v info=%v", err, tokInfo)
	}
	tokBytes, err := os.ReadFile(tokenPath)
	if err != nil {
		t.Fatal(err)
	}
	var parsedTok agyTokenFile
	if err := json.Unmarshal(tokBytes, &parsedTok); err != nil {
		t.Fatalf("unmarshal antigravity-oauth-token failed: %v", err)
	}
	if parsedTok.AuthMethod != "consumer" || parsedTok.Token.TokenType != "Bearer" ||
		parsedTok.Token.RefreshToken != "1//0imported_rt" || parsedTok.Token.AccessToken != "" ||
		!parsedTok.Token.Expiry.Before(time.Now().UTC()) {
		t.Fatalf("unexpected antigravity-oauth-token content: %+v", parsedTok)
	}
	if _, err := os.Stat(filepath.Join(rtRes.HomeDir, ".gemini", "antigravity-cli", "oauth_credentials.json")); !os.IsNotExist(err) {
		t.Fatalf("expected no oauth_credentials.json created for plain RT import, stat err=%v", err)
	}
	rtSettingsRaw, err := os.ReadFile(filepath.Join(rtRes.HomeDir, ".gemini", "antigravity-cli", "settings.json"))
	if err != nil || !strings.Contains(string(rtSettingsRaw), `"toolPermission": "always-proceed"`) {
		t.Fatalf("expected default settings.json initialized, got %s (err=%v)", string(rtSettingsRaw), err)
	}

	// 2b. 支持 alias=rt、URL 编码 refresh_token=、完整 JSON 及单账号导出 JSON
	encRes, err := mgr.ImportCredential(ctx, AuthImportRequest{
		Provider: ProviderAntigravity,
		Method:   "rt",
		SlotID:   "agy-slot-rt-enc",
		Content:  `refresh_token="1%2F%2F0encoded_rt"`,
	})
	if err != nil {
		t.Fatalf("encoded rt import failed: %v", err)
	}
	if b, _ := os.ReadFile(encRes.CredentialPath); !strings.Contains(string(b), `"refresh_token": "1//0encoded_rt"`) {
		t.Fatalf("expected decoded refresh_token in %s", string(b))
	}

	futureExp := time.Now().UTC().Add(45 * time.Minute).Truncate(time.Second)
	fullJSON, _ := json.Marshal(map[string]any{
		"auth_method": "consumer",
		"token": map[string]any{
			"access_token":  "ya29.valid_at",
			"token_type":    "Bearer",
			"refresh_token": "1//0full_json_rt",
			"expiry":        futureExp.Format(time.RFC3339),
		},
	})
	fullRes, err := mgr.ImportCredential(ctx, AuthImportRequest{
		Provider: ProviderAntigravity,
		Method:   "refresh_token",
		SlotID:   "agy-slot-full-json",
		Content:  string(fullJSON),
	})
	if err != nil || fullRes.ExpiresAt != futureExp.Format(time.RFC3339) {
		t.Fatalf("full json import failed: err=%v res=%+v", err, fullRes)
	}

	sub2apiSingle, _ := json.Marshal(map[string]any{
		"type": "sub2api-data",
		"accounts": []map[string]any{
			{
				"email": "sub-agy@gmail.com",
				"credentials": map[string]any{
					"refresh_token": "1//0sub2api_rt",
				},
			},
		},
	})
	subRes, err := mgr.ImportCredential(ctx, AuthImportRequest{
		Provider: ProviderAntigravity,
		Method:   "refresh_token",
		SlotID:   "agy-slot-sub",
		Content:  string(sub2apiSingle),
	})
	if err != nil || subRes.Email != "sub-agy@gmail.com" {
		t.Fatalf("single-account sub2api json import failed: err=%v res=%+v", err, subRes)
	}
	subCredRaw, err := os.ReadFile(filepath.Join(subRes.HomeDir, ".gemini", "antigravity-cli", "oauth_credentials.json"))
	if err != nil || !strings.Contains(string(subCredRaw), `"email": "sub-agy@gmail.com"`) || strings.Contains(string(subCredRaw), "1//0sub2api_rt") {
		t.Fatalf("oauth_credentials.json should only store email and never leak RT, got: %s (err=%v)", string(subCredRaw), err)
	}

	// 2c. 非法输入校验（空白、多行、多账号 JSON、API Key、短期 AT、授权码、邮箱）
	for _, bad := range []string{
		"",
		"1//0first\n1//0second",
		`{"accounts":[{"credentials":{"refresh_token":"1//0a"}},{"credentials":{"refresh_token":"1//0b"}}]}`,
		"AIzaSyMockGeminiKey123",
		"sk-openai-wrong",
		"ya29.only_access_token",
		"4/0one_time_auth_code",
		"user@gmail.com",
		"1//0has space",
	} {
		if _, err := mgr.ImportCredential(ctx, AuthImportRequest{
			Provider: ProviderAntigravity,
			Method:   "refresh_token",
			SlotID:   "agy-slot-bad",
			Content:  bad,
		}); err == nil {
			t.Fatalf("expected invalid input %q to be rejected", bad)
		}
	}

	// 3. Gemini API Key 模式（官方按量付费渠道保留）
	keyRes, err := mgr.ImportCredential(ctx, AuthImportRequest{
		Provider: ProviderAntigravity,
		Method:   "gemini_api_key",
		SlotID:   "agy-slot-2",
		APIKey:   "AIzaSyMockGeminiKey123",
	})
	if err != nil {
		t.Fatalf("gemini_api_key import failed: %v", err)
	}
	settingsRaw, err := os.ReadFile(filepath.Join(keyRes.HomeDir, ".gemini", "antigravity-cli", "settings.json"))
	if err != nil || !strings.Contains(string(settingsRaw), `"modelProvider": "gemini"`) {
		t.Fatalf("expected settings.json with modelProvider=gemini, got %s (err=%v)", string(settingsRaw), err)
	}

	// 3b. 从 gemini_api_key 切换回离线 RT 时，必须清掉 settings.json 中的 modelProvider 与旧 oauth_credentials.json 覆盖
	fpBeforeSwitch := AgyAuthFingerprint(keyRes.HomeDir)
	if _, err := mgr.ImportCredential(ctx, AuthImportRequest{
		Provider:     ProviderAntigravity,
		Method:       "refresh_token",
		SlotID:       "agy-slot-2",
		HomeDir:      keyRes.HomeDir,
		RefreshToken: "1//0switched_back_rt",
	}); err != nil {
		t.Fatalf("switch gemini_api_key -> refresh_token failed: %v", err)
	}
	switchedSettings, _ := os.ReadFile(filepath.Join(keyRes.HomeDir, ".gemini", "antigravity-cli", "settings.json"))
	if strings.Contains(string(switchedSettings), "modelProvider") {
		t.Fatalf("expected modelProvider removed from settings.json after switching to RT, got %s", string(switchedSettings))
	}
	if _, err := os.Stat(filepath.Join(keyRes.HomeDir, ".gemini", "antigravity-cli", "oauth_credentials.json")); !os.IsNotExist(err) {
		t.Fatalf("expected stale gemini_api_key oauth_credentials.json removed after switching to RT, stat err=%v", err)
	}
	if fpAfterSwitch := AgyAuthFingerprint(keyRes.HomeDir); fpAfterSwitch == "" || fpAfterSwitch == fpBeforeSwitch {
		t.Fatalf("expected fingerprint changed after switching to RT, before=%q after=%q", fpBeforeSwitch, fpAfterSwitch)
	}

	// 4. ADC 模式（Google Cloud 官方渠道保留）
	adcRes, err := mgr.ImportCredential(ctx, AuthImportRequest{
		Provider:  ProviderAntigravity,
		Method:    "adc",
		SlotID:    "agy-slot-3",
		ProjectID: "my-gcp-project-01",
	})
	if err != nil {
		t.Fatalf("adc import failed: %v", err)
	}
	credRaw, err := os.ReadFile(adcRes.CredentialPath)
	if err != nil || !strings.Contains(string(credRaw), `"adc_enabled": true`) || !strings.Contains(string(credRaw), `"my-gcp-project-01"`) {
		t.Fatalf("expected adc credentials file, got %s", string(credRaw))
	}
}

func TestAgyAuthFingerprint(t *testing.T) {
	home := filepath.Join(t.TempDir(), "slot-fp")
	if fp := AgyAuthFingerprint(home); fp != "" {
		t.Fatalf("expected empty fingerprint for fresh dir, got %q", fp)
	}

	agyDir := filepath.Join(home, ".gemini", "antigravity-cli")
	if err := os.MkdirAll(agyDir, 0o700); err != nil {
		t.Fatal(err)
	}

	// 官方 agy CLI 写入的文件令牌：仅刷新 access_token / expiry 时指纹应保持稳定
	tokenPath := AgyTokenFilePath(home)
	if err := os.WriteFile(tokenPath, []byte(`{"token":{"access_token":"ya29.first","refresh_token":"1//secret_rt_A","expiry":"2026-12-02T10:00:00Z"},"auth_method":"consumer"}`), 0o600); err != nil {
		t.Fatal(err)
	}
	fp1 := AgyAuthFingerprint(home)
	if fp1 == "" || strings.Contains(fp1, "secret_rt_A") || strings.Contains(fp1, "ya29.first") {
		t.Fatalf("expected opaque non-empty sha256 fingerprint, got %q", fp1)
	}

	if err := os.WriteFile(tokenPath, []byte(`{"token":{"access_token":"ya29.refreshed","refresh_token":"1//secret_rt_A","expiry":"2026-12-02T11:00:00Z"},"auth_method":"consumer"}`), 0o600); err != nil {
		t.Fatal(err)
	}
	fp2 := AgyAuthFingerprint(home)
	if fp2 != fp1 {
		t.Fatalf("expected stable fingerprint on access_token refresh, got %q vs %q", fp1, fp2)
	}

	// 重新 cli_login 换号后指纹应变化，触发常驻 agy 子进程平滑重启
	if err := os.WriteFile(tokenPath, []byte(`{"token":{"access_token":"ya29.other","refresh_token":"1//secret_rt_B","expiry":"2026-12-02T12:00:00Z"},"auth_method":"consumer"}`), 0o600); err != nil {
		t.Fatal(err)
	}
	fp3 := AgyAuthFingerprint(home)
	if fp3 == "" || fp3 == fp1 {
		t.Fatalf("expected fingerprint change after re-login, got %q vs %q", fp3, fp1)
	}

	// 切换至 gemini_api_key 模式也应改变指纹且不泄露明文 key
	if err := os.WriteFile(filepath.Join(agyDir, "oauth_credentials.json"), []byte(`{"model_provider":"gemini","gemini_api_key":"AIzaSecretKey"}`), 0o600); err != nil {
		t.Fatal(err)
	}
	fp4 := AgyAuthFingerprint(home)
	if fp4 == "" || fp4 == fp3 || strings.Contains(fp4, "AIzaSecretKey") {
		t.Fatalf("expected opaque changed fingerprint after api_key override, got %q", fp4)
	}
}

func TestGuardJSONCredentialFileAndAgySelfHealing(t *testing.T) {
	home := filepath.Join(t.TempDir(), "slot-heal")
	if err := WriteAgyTokenFile(home, "ya29.healthy", "1//healthy_rt", "Bearer", time.Now().Add(time.Hour), "consumer"); err != nil {
		t.Fatalf("WriteAgyTokenFile failed: %v", err)
	}
	tokenPath := AgyTokenFilePath(home)
	bakPath := CredentialBackupPath(tokenPath)
	if _, err := os.Stat(bakPath); err != nil {
		t.Fatalf("expected backup file %s created, got err=%v", bakPath, err)
	}

	// 1. 模拟强杀导致的 0 字节截断 -> 应自动从 .tokendos.bak 修复
	if err := os.WriteFile(tokenPath, nil, 0o600); err != nil {
		t.Fatal(err)
	}
	repaired, err := EnsureHealthyAgyTokenFile(home)
	if err != nil || !repaired {
		t.Fatalf("expected corrupt 0-byte file repaired, got repaired=%v err=%v", repaired, err)
	}
	raw, err := os.ReadFile(tokenPath)
	if err != nil || !strings.Contains(string(raw), "1//healthy_rt") {
		t.Fatalf("expected restored refresh_token after 0-byte truncation, got err=%v raw=%s", err, string(raw))
	}

	// 2. 模拟半截非法 JSON -> 同样应自动修复
	if err := os.WriteFile(tokenPath, []byte(`{"token":{"access_token":"ya29.`), 0o600); err != nil {
		t.Fatal(err)
	}
	repaired2, err := EnsureHealthyAgyTokenFile(home)
	if err != nil || !repaired2 {
		t.Fatalf("expected truncated json repaired, got repaired=%v err=%v", repaired2, err)
	}

	// 3. 若用户/CLI 主动删除文件（登出）-> 绝不擅自复活
	if err := os.Remove(tokenPath); err != nil {
		t.Fatal(err)
	}
	repaired3, err := EnsureHealthyAgyTokenFile(home)
	if err != nil || repaired3 {
		t.Fatalf("expected deleted token file NOT resurrected, got repaired=%v err=%v", repaired3, err)
	}
	if _, statErr := os.Stat(tokenPath); !os.IsNotExist(statErr) {
		t.Fatalf("expected token file to stay deleted, got statErr=%v", statErr)
	}
}

func TestImportAntigravityTokenJSONPreservesIDTokenAndExtractsEmail(t *testing.T) {
	mgr := NewManager()
	home := filepath.Join(t.TempDir(), "agy-json")
	idTok := makeTestJWT(t, map[string]any{
		"email": "agy-json-user@gmail.com",
		"sub":   "user-sub-1",
	})
	rawJSON, _ := json.Marshal(map[string]any{
		"token": map[string]any{
			"access_token":  "ya29.imported",
			"refresh_token": "1//0g_imported_rt",
			"token_type":    "Bearer",
		},
		"auth_method": "consumer",
		"id_token":    idTok,
	})

	res, err := mgr.ImportCredential(context.Background(), AuthImportRequest{
		Provider: ProviderAntigravity,
		Method:   "refresh_token",
		SlotID:   "agy-json-1",
		HomeDir:  home,
		Content:  string(rawJSON),
	})
	if err != nil {
		t.Fatalf("ImportCredential failed: %v", err)
	}
	if res.Email != "agy-json-user@gmail.com" {
		t.Fatalf("expected email extracted from id_token, got %+v", res)
	}
	savedRaw, err := os.ReadFile(AgyTokenFilePath(home))
	if err != nil {
		t.Fatalf("read saved agy token file failed: %v", err)
	}
	var saved map[string]any
	if err := json.Unmarshal(savedRaw, &saved); err != nil {
		t.Fatalf("unmarshal saved token failed: %v", err)
	}
	if saved["id_token"] != idTok {
		t.Fatalf("expected id_token preserved in antigravity-oauth-token, got %v", saved["id_token"])
	}
}

func TestImportAntigravityUnifiedTokenAndFingerprint(t *testing.T) {
	mgr := NewManager()
	home := filepath.Join(t.TempDir(), "agy-unified")
	rawJSON, _ := json.Marshal(map[string]any{
		"token": map[string]any{
			"access_token":  "ya29.unified",
			"refresh_token": "1//0g_unified_rt",
			"token_type":    "Bearer",
			"expiry":        "2029-12-01T00:00:00Z",
		},
		"auth_method":    "consumer",
		"id_token_email": "unified-user@gmail.com",
		"unified":        true,
	})

	res, err := mgr.ImportCredential(context.Background(), AuthImportRequest{
		Provider: ProviderAntigravity,
		Method:   "refresh_token",
		SlotID:   "agy-unified-1",
		HomeDir:  home,
		Content:  string(rawJSON),
	})
	if err != nil {
		t.Fatalf("ImportCredential unified failed: %v", err)
	}
	if res.Email != "unified-user@gmail.com" {
		t.Fatalf("expected email extracted from id_token_email, got %+v", res)
	}
	if res.CredentialPath != AgyUnifiedTokenFilePath(home) {
		t.Fatalf("expected unified credential path %q, got %q", AgyUnifiedTokenFilePath(home), res.CredentialPath)
	}
	if _, err := os.Stat(AgyUnifiedSessionFlagPath(home)); err != nil {
		t.Fatalf("expected unified session flag created, err=%v", err)
	}
	fp1 := AgyAuthFingerprint(home)
	if fp1 == "" {
		t.Fatalf("expected non-empty AgyAuthFingerprint for unified token")
	}

	// 验证自愈机制可修复被截断的 antigravity-oauth-token-unified
	if err := os.WriteFile(AgyUnifiedTokenFilePath(home), nil, 0o600); err != nil {
		t.Fatal(err)
	}
	repaired, err := EnsureHealthyAgyTokenFile(home)
	if err != nil || !repaired {
		t.Fatalf("expected unified token file repaired, got repaired=%v err=%v", repaired, err)
	}
}


