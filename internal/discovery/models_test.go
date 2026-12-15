package discovery

import (
	"context"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strings"
	"testing"

	"github.com/codefarmer4GDP/tokendos-worker/internal/config"
)

func TestDiscoverCodexViaAppServerAndAPIKey(t *testing.T) {
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		switch r.URL.Path {
		case "/v1/models":
			if r.Header.Get("Authorization") != "Bearer sk-openai-live" {
				w.WriteHeader(http.StatusUnauthorized)
				return
			}
			w.Header().Set("Content-Type", "application/json")
			_, _ = w.Write([]byte(`{"data":[{"id":"gpt-5.3-codex"},{"id":"o4-mini"}]}`))
		default:
			t.Errorf("unexpected private HTTP call during Codex discovery: %s", r.URL.Path)
			http.NotFound(w, r)
		}
	}))
	defer srv.Close()

	// 1. ChatGPT 订阅槽位：走原生 codex app-server --stdio JSON-RPC (model/list 分页 + 过滤 hidden)
	homeDir := t.TempDir()
	codexDir := filepath.Join(homeDir, ".codex")
	if err := os.MkdirAll(codexDir, 0o700); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(codexDir, "auth.json"),
		[]byte(`{"auth_mode":"chatgpt","tokens":{"access_token":"at-sub","refresh_token":"rt-sub","account_id":"acct-123"}}`), 0o600); err != nil {
		t.Fatal(err)
	}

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
    *'"method":"model/list"'*'"cursor":"p2"'*)
      printf '{"jsonrpc":"2.0","id":3,"result":{"data":[{"id":"gpt-5.3-codex","displayName":"GPT-5.3 Codex","hidden":false},{"id":"internal-hidden","hidden":true}],"nextCursor":null}}\n'
      ;;
    *'"method":"model/list"'*)
      printf '{"jsonrpc":"2.0","id":2,"result":{"data":[{"id":"gpt-6.2-sol","displayName":"GPT-6.2 Sol","hidden":false}],"nextCursor":"p2"}}\n'
      ;;
  esac
done
`
	if err := os.WriteFile(mockCodex, []byte(script), 0o755); err != nil {
		t.Fatal(err)
	}

	svc := NewService()
	svc.SetEndpoints(Endpoints{OpenAIBaseURL: srv.URL + "/v1"})

	res, err := svc.Discover(context.Background(), DiscoverModelsRequest{
		EngineType: config.EngineCodexAppServer,
		HomeDir:    homeDir,
		CLIBinary:  mockCodex,
	})
	if err != nil {
		t.Fatalf("Discover Codex via app-server failed: %v", err)
	}
	if res.Source != "live" || len(res.Models) != 2 || res.Models[0].ID != "gpt-5.3-codex" || res.Models[1].ID != "gpt-6.2-sol" {
		t.Fatalf("unexpected codex app-server models: %+v", res)
	}

	// 1b. codex app-server 不可用时优雅回退至预置清单
	failCodex := filepath.Join(t.TempDir(), "fail-codex.sh")
	_ = os.WriteFile(failCodex, []byte("#!/bin/sh\nexit 1\n"), 0o755)
	fallbackRes, err := svc.Discover(context.Background(), DiscoverModelsRequest{
		EngineType: config.EngineCodexAppServer,
		HomeDir:    homeDir,
		CLIBinary:  failCodex,
	})
	if err != nil {
		t.Fatalf("Discover Codex preset fallback failed: %v", err)
	}
	if fallbackRes.Source != "preset" || len(fallbackRes.Models) == 0 {
		t.Fatalf("expected preset fallback for Codex, got %+v", fallbackRes)
	}

	// 2. 纯 OPENAI_API_KEY 模式走官方 /v1/models
	keyHome := t.TempDir()
	_ = os.MkdirAll(filepath.Join(keyHome, ".codex"), 0o700)
	_ = os.WriteFile(filepath.Join(keyHome, ".codex", "auth.json"),
		[]byte(`{"auth_mode":"apikey","OPENAI_API_KEY":"sk-openai-live","tokens":null}`), 0o600)
	resKey, err := svc.Discover(context.Background(), DiscoverModelsRequest{
		EngineType: config.EngineCodexAppServer,
		HomeDir:    keyHome,
	})
	if err != nil {
		t.Fatalf("Discover Codex API key failed: %v", err)
	}
	if resKey.Source != "live" || len(resKey.Models) != 2 {
		t.Fatalf("unexpected Codex API key models: %+v", resKey)
	}
}

func TestDiscoverClaudeLocalPresetAndAPIKey(t *testing.T) {
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.Header.Get("anthropic-beta") != "" {
			t.Errorf("must not send oauth anthropic-beta header, got %q", r.Header.Get("anthropic-beta"))
		}
		if r.Header.Get("x-api-key") != "sk-ant-api03-live" {
			w.WriteHeader(http.StatusUnauthorized)
			return
		}
		w.Header().Set("Content-Type", "application/json")
		if r.URL.Query().Get("after_id") == "" {
			_, _ = w.Write([]byte(`{"data":[{"id":"claude-opus-4-6","display_name":"Claude Opus 4.6"}],"has_more":true,"last_id":"claude-opus-4-6"}`))
			return
		}
		_, _ = w.Write([]byte(`{"data":[{"id":"claude-sonnet-4-6","display_name":"Claude Sonnet 4.6"}],"has_more":false}`))
	}))
	defer srv.Close()

	// 1. 订阅 OAuth 槽位绝不发起任何外部 HTTP 请求，直接返回预置清单
	oauthHome := t.TempDir()
	_ = os.MkdirAll(filepath.Join(oauthHome, ".claude"), 0o700)
	_ = os.WriteFile(filepath.Join(oauthHome, ".claude", ".credentials.json"),
		[]byte(`{"claudeAiOauth":{"accessToken":"sk-ant-oat-secret","refreshToken":"sk-ant-ort-secret"}}`), 0o600)

	svc := NewService()
	svc.SetEndpoints(Endpoints{AnthropicBaseURL: srv.URL})

	oauthRes, err := svc.Discover(context.Background(), DiscoverModelsRequest{
		EngineType: config.EngineClaudeCLI,
		HomeDir:    oauthHome,
	})
	if err != nil {
		t.Fatalf("Discover Claude subscription preset failed: %v", err)
	}
	if oauthRes.Source != "preset" || len(oauthRes.Models) == 0 {
		t.Fatalf("expected preset models for Claude OAuth slot, got %+v", oauthRes)
	}

	// 2. 官方 ANTHROPIC_API_KEY 模式（优先于 .credentials.json）走官方 /v1/models 分页
	apiKeyHome := t.TempDir()
	_ = os.MkdirAll(filepath.Join(apiKeyHome, ".claude"), 0o700)
	_ = os.WriteFile(filepath.Join(apiKeyHome, ".claude", ".credentials.json"),
		[]byte(`{"claudeAiOauth":{"accessToken":"stale-oauth"}}`), 0o600)
	_ = os.WriteFile(filepath.Join(apiKeyHome, ".claude", "settings.json"),
		[]byte(`{"env":{"ANTHROPIC_API_KEY":"sk-ant-api03-live"}}`), 0o600)

	keyRes, err := svc.Discover(context.Background(), DiscoverModelsRequest{
		EngineType: config.EngineClaudeCLI,
		HomeDir:    apiKeyHome,
	})
	if err != nil {
		t.Fatalf("Discover Claude API key failed: %v", err)
	}
	if keyRes.Source != "live" || len(keyRes.Models) != 2 {
		t.Fatalf("expected 2 live Claude models via API key, got %+v", keyRes)
	}

	// 3. 无凭据目录时优雅回退 preset
	emptyHome := t.TempDir()
	svc.SetDefaultBasePath(emptyHome)
	fallbackRes, err := svc.Discover(context.Background(), DiscoverModelsRequest{
		EngineType: config.EngineClaudeCLI,
		HomeDir:    emptyHome,
	})
	if err != nil || fallbackRes.Source != "preset" || len(fallbackRes.Models) == 0 {
		t.Fatalf("unexpected Claude fallback result: err=%v res=%+v", err, fallbackRes)
	}
}

func TestDiscoverAntigravityViaCLIAndGeminiKey(t *testing.T) {
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		switch {
		case strings.HasPrefix(r.URL.Path, "/v1beta/models"):
			if r.Header.Get("x-goog-api-key") != "AIza-test-key" {
				w.WriteHeader(http.StatusForbidden)
				return
			}
			w.Header().Set("Content-Type", "application/json")
			_, _ = w.Write([]byte(`{
				"models": [
					{"name":"models/gemini-2.5-pro","displayName":"Gemini 2.5 Pro","supportedGenerationMethods":["generateContent"]},
					{"name":"models/text-embedding-004","displayName":"Embed","supportedGenerationMethods":["embedContent"]}
				]
			}`))
		default:
			t.Errorf("unexpected HTTP request during Antigravity discovery: %s", r.URL.Path)
			http.NotFound(w, r)
		}
	}))
	defer srv.Close()

	svc := NewService()
	svc.SetEndpoints(Endpoints{
		GeminiBaseURL: srv.URL,
	})

	// 1. CLI 模式：经由官方 agy models 子命令探测（带思考档位合并折叠校验），绝不发起 v1internal 直连
	cliHome := t.TempDir()
	agyDir := filepath.Join(cliHome, ".gemini", "antigravity-cli")
	_ = os.MkdirAll(agyDir, 0o700)
	_ = os.WriteFile(filepath.Join(agyDir, "antigravity-oauth-token"),
		[]byte(`{"token":{"access_token":"ya29.test","refresh_token":"1//rt"},"auth_method":"consumer"}`), 0o600)

	mockAgy := filepath.Join(t.TempDir(), "mock-agy.sh")
	script := "#!/bin/sh\n" +
		"if [ \"$1\" = \"models\" ]; then\n" +
		"  printf 'gemini-3.8-flash-high\\tGemini 3.8 Flash (High)\\n'\n" +
		"  printf 'gemini-3.8-flash-low\\tGemini 3.8 Flash (Low)\\n'\n" +
		"  printf 'gemini-4-neon-high\\tGemini 4 Neon (High)\\n'\n" +
		"  printf 'gemini-4-neon-xhigh\\tGemini 4 Neon (XHigh)\\n'\n" +
		"  printf 'gemini-4-hydrogen-sonar\\tGemini 4 Hydrogen Sonar\\n'\n" +
		"  printf 'claude-opus-5-5-high\\tClaude Opus 5.5 (High)\\n'\n" +
		"  printf 'claude-opus-5-5-medium\\tClaude Opus 5.5 (Medium)\\n'\n" +
		"  printf 'claude-opus-5-5-low\\tClaude Opus 5.5 (Low)\\n'\n" +
		"  printf 'gpt-oss-120b-medium\\tGPT-OSS 120B (Medium)\\n'\n" +
		"  exit 0\n" +
		"fi\n" +
		"exit 1\n"
	if err := os.WriteFile(mockAgy, []byte(script), 0o755); err != nil {
		t.Fatalf("write mock agy failed: %v", err)
	}

	res, err := svc.Discover(context.Background(), DiscoverModelsRequest{
		EngineType: config.EngineAntigravityCLI,
		HomeDir:    cliHome,
		CLIBinary:  mockAgy,
	})
	if err != nil {
		t.Fatalf("Discover Antigravity CLI failed: %v", err)
	}
	if res.Source != "live" || len(res.Models) != 5 {
		t.Fatalf("expected 5 collapsed Antigravity models via CLI, got %+v", res)
	}
	gotByID := map[string]DiscoveredModel{}
	for _, m := range res.Models {
		gotByID[m.ID] = m
	}
	for _, expectedID := range []string{"claude-opus-5-5", "gemini-3.8-flash", "gemini-4-neon", "gemini-4-hydrogen-sonar", "gpt-oss-120b-medium"} {
		if _, ok := gotByID[expectedID]; !ok {
			t.Fatalf("missing expected model %q in %+v", expectedID, res.Models)
		}
	}
	if gotByID["claude-opus-5-5"].Protocol != "ANTHROPIC" {
		t.Fatalf("expected claude-opus-5-5 protocol ANTHROPIC, got %q", gotByID["claude-opus-5-5"].Protocol)
	}

	// 1b. CLI 不可用时优雅回退至预置清单
	failAgy := filepath.Join(t.TempDir(), "fail-agy.sh")
	_ = os.WriteFile(failAgy, []byte("#!/bin/sh\nexit 1\n"), 0o755)
	fallbackRes, err := svc.Discover(context.Background(), DiscoverModelsRequest{
		EngineType: config.EngineAntigravityCLI,
		HomeDir:    cliHome,
		CLIBinary:  failAgy,
	})
	if err != nil {
		t.Fatalf("Discover Antigravity preset fallback failed: %v", err)
	}
	if fallbackRes.Source != "preset" || len(fallbackRes.Models) == 0 {
		t.Fatalf("expected preset fallback models, got %+v", fallbackRes)
	}

	// 2. Gemini API Key 模式（官方公开 /v1beta/models 保留）
	keyHome := t.TempDir()
	agyDir2 := filepath.Join(keyHome, ".gemini", "antigravity-cli")
	_ = os.MkdirAll(agyDir2, 0o700)
	_ = os.WriteFile(filepath.Join(agyDir2, "oauth_credentials.json"),
		[]byte(`{"gemini_api_key":"AIza-test-key"}`), 0o600)

	res2, err := svc.Discover(context.Background(), DiscoverModelsRequest{
		EngineType: config.EngineAntigravityCLI,
		HomeDir:    keyHome,
	})
	if err != nil {
		t.Fatalf("Discover Antigravity Gemini Key failed: %v", err)
	}
	if res2.Source != "live" || len(res2.Models) != 1 || res2.Models[0].ID != "gemini-2.5-pro" {
		t.Fatalf("expected 1 generateContent Gemini model, got %+v", res2)
	}
}

func TestDiscoverHTTPPassthroughOpenAIAndAnthropic(t *testing.T) {
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		switch r.URL.Path {
		case "/v4/models":
			// 模拟智谱等无 /v1 前缀、/v1/models 404 后降级 /models
			w.Header().Set("Content-Type", "application/json")
			_, _ = w.Write([]byte(`{"data":[{"id":"glm-4.6","owned_by":"zhipu"},{"id":"glm-4.5"}]}`))
		case "/anth/v1/models":
			if r.Header.Get("x-api-key") != "sk-anth-1" {
				w.WriteHeader(http.StatusUnauthorized)
				return
			}
			w.Header().Set("Content-Type", "application/json")
			_, _ = w.Write([]byte(`{"data":[{"id":"claude-sonnet-4-5","display_name":"Claude Sonnet 4.5"}],"has_more":false}`))
		default:
			http.NotFound(w, r)
		}
	}))
	defer srv.Close()

	svc := NewService()

	res1, err := svc.Discover(context.Background(), DiscoverModelsRequest{
		EngineType:       config.EngineHTTPPassthrough,
		UpstreamBaseURL:  srv.URL + "/v4",
		UpstreamAPIKey:   "sk-test",
		UpstreamProtocol: "OPENAI",
	})
	if err != nil {
		t.Fatalf("Discover HTTP OpenAI failed: %v", err)
	}
	if len(res1.Models) != 2 || res1.Models[0].ID != "glm-4.5" || res1.Models[1].ID != "glm-4.6" {
		t.Fatalf("unexpected OpenAI passthrough models: %+v", res1.Models)
	}

	res2, err := svc.Discover(context.Background(), DiscoverModelsRequest{
		EngineType:       config.EngineHTTPPassthrough,
		UpstreamBaseURL:  srv.URL + "/anth",
		UpstreamAPIKey:   "sk-anth-1",
		UpstreamProtocol: "ANTHROPIC",
	})
	if err != nil {
		t.Fatalf("Discover HTTP Anthropic failed: %v", err)
	}
	if len(res2.Models) != 1 || res2.Models[0].ID != "claude-sonnet-4-5" {
		t.Fatalf("unexpected Anthropic passthrough models: %+v", res2)
	}
}

func TestLoadAntigravityUnifiedTokenEmailAndForceFileEnv(t *testing.T) {
	home := t.TempDir()
	agyDir := filepath.Join(home, ".gemini", "antigravity-cli")
	if err := os.MkdirAll(agyDir, 0o700); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(agyDir, "antigravity-oauth-token-unified"), []byte(`{
		"token": {"access_token": "ya29.u", "refresh_token": "1//rt-u", "token_type": "Bearer"},
		"auth_method": "consumer",
		"id_token_email": "unified-model@gmail.com",
		"unified": true
	}`), 0o600); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(agyDir, "antigravity-oauth-token-unified-session"), []byte("1\n"), 0o600); err != nil {
		t.Fatal(err)
	}

	cred, ok := loadAntigravityCred([]string{home})
	if !ok || !cred.HasCLIAuth || cred.Email != "unified-model@gmail.com" {
		t.Fatalf("expected unified cred with id_token_email, got ok=%v cred=%+v", ok, cred)
	}

	envCapture := filepath.Join(t.TempDir(), "force-file.txt")
	mockAgy := filepath.Join(t.TempDir(), "mock-agy-unified.sh")
	script := "#!/bin/sh\n" +
		"printf '%s' \"$AGY_CLI_FORCE_FILE_TOKEN_STORAGE\" > '" + envCapture + "'\n" +
		"printf 'gemini-4-neon-high\\tGemini 4 Neon (High)\\n'\n"
	if err := os.WriteFile(mockAgy, []byte(script), 0o755); err != nil {
		t.Fatal(err)
	}
	svc := NewService()
	res, err := svc.Discover(context.Background(), DiscoverModelsRequest{
		EngineType: config.EngineAntigravityCLI,
		HomeDir:    home,
		CLIBinary:  mockAgy,
	})
	if err != nil || res.Source != "live" || len(res.Models) != 1 {
		t.Fatalf("expected live unified model discovery, err=%v res=%+v", err, res)
	}
	gotEnv, _ := os.ReadFile(envCapture)
	if string(gotEnv) != "true" {
		t.Fatalf("expected AGY_CLI_FORCE_FILE_TOKEN_STORAGE=true, got %q", string(gotEnv))
	}
}

