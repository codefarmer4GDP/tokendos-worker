package discovery

import (
	"bytes"
	"context"
	"encoding/base64"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"net/url"
	"os"
	"os/exec"
	"path/filepath"
	"sort"
	"strings"
	"sync"
	"time"

	"github.com/codefarmer4GDP/tokendos-worker/internal/auth"
	"github.com/codefarmer4GDP/tokendos-worker/internal/config"
	tdruntime "github.com/codefarmer4GDP/tokendos-worker/internal/runtime"
)

const (
	MaxDiscoveredModels = 500

	DefaultOpenAIBaseURL    = "https://api.openai.com/v1"
	DefaultAnthropicBaseURL = "https://api.anthropic.com"
	DefaultGeminiBaseURL    = "https://generativelanguage.googleapis.com"
)

// DiscoveredModel 自动发现到的单条模型信息
type DiscoveredModel struct {
	ID          string `json:"id"`
	DisplayName string `json:"display_name,omitempty"`
	Protocol    string `json:"protocol,omitempty"`
	OwnedBy     string `json:"owned_by,omitempty"`
}

// DiscoverModelsRequest 模型自动发现请求
type DiscoverModelsRequest struct {
	SlotID           string `json:"slot_id,omitempty"`
	EngineType       string `json:"engine_type,omitempty"`
	HomeDir          string `json:"home_dir,omitempty"`
	ProxyURL         string `json:"proxy_url,omitempty"`
	CLIBinary        string `json:"cli_binary,omitempty"`
	UpstreamBaseURL  string `json:"upstream_base_url,omitempty"`
	UpstreamAPIKey   string `json:"upstream_api_key,omitempty"`
	UpstreamProtocol string `json:"upstream_protocol,omitempty"`
}

// DiscoverModelsResponse 模型自动发现响应
type DiscoverModelsResponse struct {
	EngineType string            `json:"engine_type"`
	Source     string            `json:"source"` // "live" | "preset"
	Models     []DiscoveredModel `json:"models"`
	Warnings   []string          `json:"warnings,omitempty"`
}

// Endpoints 可覆盖的官方公开 API Key 模型发现端点配置（方便单元测试注入 httptest.Server）
type Endpoints struct {
	OpenAIBaseURL    string
	AnthropicBaseURL string
	GeminiBaseURL    string
}

func DefaultEndpoints() Endpoints {
	return Endpoints{
		OpenAIBaseURL:    DefaultOpenAIBaseURL,
		AnthropicBaseURL: DefaultAnthropicBaseURL,
		GeminiBaseURL:    DefaultGeminiBaseURL,
	}
}

func normalizeEndpoints(ep Endpoints) Endpoints {
	def := DefaultEndpoints()
	if ep.OpenAIBaseURL == "" {
		ep.OpenAIBaseURL = def.OpenAIBaseURL
	}
	if ep.AnthropicBaseURL == "" {
		ep.AnthropicBaseURL = def.AnthropicBaseURL
	}
	if ep.GeminiBaseURL == "" {
		ep.GeminiBaseURL = def.GeminiBaseURL
	}
	return ep
}

// Service 提供面向四类推理引擎的合规模型发现服务
type Service struct {
	mu              sync.RWMutex
	endpoints       Endpoints
	defaultBasePath string
	codexResolver   CodexRPCResolver
}

func NewService() *Service {
	return &Service{
		endpoints: DefaultEndpoints(),
	}
}

// SetEndpoints 覆盖上游公开 API 发现端点（用于单测或自定义环境）
func (s *Service) SetEndpoints(ep Endpoints) {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.endpoints = normalizeEndpoints(ep)
}

// SetCodexRPCResolver 注入常驻 codex app-server JSON-RPC 复用器
func (s *Service) SetCodexRPCResolver(fn CodexRPCResolver) {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.codexResolver = fn
}

// SetDefaultBasePath 设置默认槽位隔离目录根路径（供测试与本地自定义目录复用）
func (s *Service) SetDefaultBasePath(base string) {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.defaultBasePath = strings.TrimSpace(base)
}

// Discover 根据槽位或表单参数探测可用模型列表
func (s *Service) Discover(ctx context.Context, req DiscoverModelsRequest) (DiscoverModelsResponse, error) {
	engineType := strings.ToUpper(strings.TrimSpace(req.EngineType))
	if engineType == "" {
		return DiscoverModelsResponse{}, errors.New("缺少 engine_type，无法自动发现模型")
	}

	client, err := buildProxyHTTPClient(req.ProxyURL, 20*time.Second)
	if err != nil {
		return DiscoverModelsResponse{}, err
	}

	s.mu.RLock()
	ep := s.endpoints
	basePath := s.defaultBasePath
	codexResolver := s.codexResolver
	s.mu.RUnlock()

	var (
		models   []DiscoveredModel
		warnings []string
		source   = "live"
	)

	switch engineType {
	case config.EngineCodexAppServer:
		models, warnings, source, err = s.discoverCodex(ctx, client, ep, basePath, codexResolver, req)
		if err != nil {
			return DiscoverModelsResponse{}, err
		}

	case config.EngineClaudeCLI:
		models, warnings, source, err = s.discoverClaude(ctx, client, ep, basePath, req)
		if err != nil {
			return DiscoverModelsResponse{}, err
		}

	case config.EngineAntigravityCLI:
		models, warnings, source, err = s.discoverAntigravity(ctx, client, ep, basePath, req)
		if err != nil {
			return DiscoverModelsResponse{}, err
		}

	case config.EngineHTTPPassthrough:
		models, warnings, err = s.discoverHTTPPassthrough(ctx, client, req)
		if err != nil {
			return DiscoverModelsResponse{}, err
		}

	default:
		return DiscoverModelsResponse{}, fmt.Errorf("不支持的执行引擎 %q", engineType)
	}

	models = dedupeAndSortModels(models)
	if len(models) == 0 {
		if len(warnings) > 0 {
			return DiscoverModelsResponse{}, errors.New(strings.Join(warnings, "；"))
		}
		return DiscoverModelsResponse{}, errors.New("未发现可用模型")
	}

	return DiscoverModelsResponse{
		EngineType: engineType,
		Source:     source,
		Models:     models,
		Warnings:   warnings,
	}, nil
}

// ── 1. Codex App-Server 模型发现（对齐 ProviderModelDiscoveryService.fetchCodexModels） ──

type codexLocalCred struct {
	AccessToken             string
	RefreshToken            string
	IDToken                 string
	AccountID               string
	OrganizationID          string
	OpenAIAPIKey            string
	Email                   string
	PlanType                string
	SubscriptionActiveUntil string
	ExpUnix                 int64
}

func (s *Service) discoverCodex(ctx context.Context, client *http.Client, ep Endpoints, basePath string, resolver CodexRPCResolver, req DiscoverModelsRequest) ([]DiscoveredModel, []string, string, error) {
	cred, _, hasCred := loadCodexCred(candidateHomeDirs(req.HomeDir, req.SlotID, basePath))

	// 分支 1：纯 OPENAI_API_KEY 模式 -> 官方公开 GET /v1/models
	if hasCred && cred.AccessToken == "" && cred.RefreshToken == "" && cred.OpenAIAPIKey != "" {
		models, err := fetchOpenAICompatibleModels(ctx, client, ep.OpenAIBaseURL, cred.OpenAIAPIKey, "OPENAI")
		if err != nil {
			return presetCodexModels(), []string{
				fmt.Sprintf("通过 OpenAI API Key 拉取模型失败（%s），已回退到预置清单，可按需勾选", err.Error()),
			}, "preset", nil
		}
		return models, nil, "live", nil
	}

	// 分支 2：ChatGPT 订阅模式 -> 通过未修改官方 codex app-server 原生 JSON-RPC (model/list) 实时拉取
	slot := config.SlotConfig{
		SlotID:     req.SlotID,
		EngineType: config.EngineCodexAppServer,
		HomeDir:    req.HomeDir,
		ProxyURL:   req.ProxyURL,
		CLIBinary:  req.CLIBinary,
	}
	if sess, err := openCodexRPCSession(ctx, resolver, basePath, slot); err == nil {
		defer sess.Close()
		if models, merr := callCodexModelListRPC(ctx, sess); merr == nil && len(models) > 0 {
			return models, nil, "live", nil
		} else if merr != nil {
			return presetCodexModels(), []string{
				fmt.Sprintf("通过 codex app-server model/list 探测模型失败（%s），已回退到预置清单，可按需勾选", merr.Error()),
			}, "preset", nil
		}
	} else {
		return presetCodexModels(), []string{
			fmt.Sprintf("本地 codex app-server 不可用（%s），已回退到预置清单，可按需勾选", err.Error()),
		}, "preset", nil
	}

	return presetCodexModels(), []string{
		"codex app-server 未返回可用模型，已回退到预置清单，可按需勾选",
	}, "preset", nil
}

func loadCodexCred(dirs []string) (codexLocalCred, string, bool) {
	for _, dir := range dirs {
		for _, p := range []string{
			filepath.Join(dir, ".codex", "auth.json"),
			filepath.Join(dir, "auth.json"),
		} {
			raw, err := os.ReadFile(p)
			if err != nil || len(bytes.TrimSpace(raw)) == 0 {
				continue
			}
			var doc map[string]any
			if err := json.Unmarshal(raw, &doc); err != nil {
				continue
			}
			var cred codexLocalCred
			if tokensObj, ok := doc["tokens"].(map[string]any); ok {
				cred.AccessToken = firstMapString(tokensObj, "access_token", "accessToken")
				cred.RefreshToken = firstMapString(tokensObj, "refresh_token", "refreshToken")
				cred.IDToken = firstMapString(tokensObj, "id_token", "idToken")
				cred.AccountID = firstMapString(tokensObj, "account_id", "accountId", "chatgpt_account_id")
				if accID, email, plan, exp := extractOpenAIJWTProfile(cred.IDToken); accID != "" || email != "" || plan != "" || exp > 0 {
					if cred.AccountID == "" {
						cred.AccountID = accID
					}
					if cred.Email == "" {
						cred.Email = email
					}
					if cred.PlanType == "" {
						cred.PlanType = plan
					}
					cred.ExpUnix = exp
				}
			}
			if cred.AccessToken == "" {
				cred.AccessToken = firstMapString(doc, "access_token", "accessToken", "token")
			}
			if cred.RefreshToken == "" {
				cred.RefreshToken = firstMapString(doc, "refresh_token", "refreshToken")
			}
			if cred.IDToken == "" {
				cred.IDToken = firstMapString(doc, "id_token", "idToken")
			}
			if cred.AccountID == "" {
				cred.AccountID = firstMapString(doc, "chatgpt_account_id", "chatgptAccountId", "account_id", "accountId")
			}
			if cred.Email == "" {
				cred.Email = firstMapString(doc, "email")
			}
			if cred.PlanType == "" {
				cred.PlanType = firstMapString(doc, "plan_type", "planType")
			}
			cred.SubscriptionActiveUntil = firstMapString(doc, "subscription_expires_at", "subscriptionExpiresAt", "chatgpt_subscription_active_until")
			cred.OrganizationID = firstMapString(doc, "organization_id", "organizationId")
			if orgID, subUntil := extractOpenAIJWTExtra(cred.IDToken); orgID != "" || subUntil != "" {
				if cred.OrganizationID == "" {
					cred.OrganizationID = orgID
				}
				if cred.SubscriptionActiveUntil == "" {
					cred.SubscriptionActiveUntil = subUntil
				}
			}
			cred.OpenAIAPIKey = firstMapString(doc, "OPENAI_API_KEY", "openai_api_key", "api_key")
			if orgID, subUntil := extractOpenAIJWTExtra(cred.AccessToken); orgID != "" || subUntil != "" {
				if cred.OrganizationID == "" {
					cred.OrganizationID = orgID
				}
				if cred.SubscriptionActiveUntil == "" {
					cred.SubscriptionActiveUntil = subUntil
				}
			}
			if accID, email, plan, exp := extractOpenAIJWTProfile(cred.AccessToken); accID != "" || email != "" || plan != "" || exp > 0 {
				if cred.AccountID == "" {
					cred.AccountID = accID
				}
				if cred.Email == "" {
					cred.Email = email
				}
				if cred.PlanType == "" {
					cred.PlanType = plan
				}
				if exp > 0 {
					cred.ExpUnix = exp
				}
			}
			if cred.AccessToken != "" || cred.RefreshToken != "" || cred.OpenAIAPIKey != "" {
				return cred, p, true
			}
		}
	}
	return codexLocalCred{}, "", false
}

// ── 2. Claude CLI 模型发现（API Key 模式走官方 /v1/models；订阅 cli_login 返回预置清单，绝不外部调用 OAuth /v1/models） ──

type claudeLocalCred struct {
	APIKey           string
	BaseURL          string
	Email            string
	SubscriptionType string
	IsOAuth          bool
}

func (s *Service) discoverClaude(ctx context.Context, client *http.Client, ep Endpoints, basePath string, req DiscoverModelsRequest) ([]DiscoveredModel, []string, string, error) {
	cred, ok := loadClaudeCred(candidateHomeDirs(req.HomeDir, req.SlotID, basePath))
	if !ok {
		return presetClaudeModels(), []string{
			"未在槽位隔离目录检测到 Claude API Key（若使用官方 claude auth login 订阅登录属正常现象），已返回预置模型清单，可按需勾选",
		}, "preset", nil
	}

	// 个人订阅 OAuth 模式：严禁外部携带订阅 OAuth Token 与 oauth-2025-04-20 直调接口，直接返回官方预置模型清单
	if cred.IsOAuth || strings.TrimSpace(cred.APIKey) == "" {
		return presetClaudeModels(), []string{
			"Claude 订阅账号不直连私域 OAuth 模型接口，已返回官方模型预置清单，可按需勾选",
		}, "preset", nil
	}

	baseURL := ep.AnthropicBaseURL
	if strings.TrimSpace(cred.BaseURL) != "" {
		baseURL = strings.TrimSpace(cred.BaseURL)
	}
	models, _, err := fetchAnthropicModels(ctx, client, baseURL, cred.APIKey, false)
	if err == nil && len(models) > 0 {
		return models, nil, "live", nil
	}
	reason := "未知错误"
	if err != nil {
		reason = err.Error()
	}
	return presetClaudeModels(), []string{
		fmt.Sprintf("实时拉取 Anthropic 模型列表失败（%s），已回退到预置清单，可按需勾选", reason),
	}, "preset", nil
}

func loadClaudeCred(dirs []string) (claudeLocalCred, bool) {
	for _, dir := range dirs {
		// 1. 优先检查 settings.json 中显式配置的 ANTHROPIC_API_KEY / ANTHROPIC_AUTH_TOKEN（官方 CLI 中其优先级高于订阅登录态）
		settingsPath := filepath.Join(dir, ".claude", "settings.json")
		if raw, err := os.ReadFile(settingsPath); err == nil && len(bytes.TrimSpace(raw)) > 0 {
			var doc map[string]any
			if err := json.Unmarshal(raw, &doc); err == nil {
				if envObj, ok := doc["env"].(map[string]any); ok {
					apiKey := firstMapString(envObj, "ANTHROPIC_API_KEY", "ANTHROPIC_AUTH_TOKEN")
					if apiKey != "" {
						return claudeLocalCred{
							APIKey:  apiKey,
							BaseURL: firstMapString(envObj, "ANTHROPIC_BASE_URL"),
							IsOAuth: false,
						}, true
					}
				}
			}
		}

		// 2. 仅只读识别官方 claude auth login 写入的本地身份元数据（邮箱与套餐类型），绝不向外传输或导出明文 token
		for _, p := range []string{
			filepath.Join(dir, ".claude", ".credentials.json"),
			filepath.Join(dir, ".claude", "credentials.json"),
		} {
			raw, err := os.ReadFile(p)
			if err != nil || len(bytes.TrimSpace(raw)) == 0 {
				continue
			}
			var doc map[string]any
			if err := json.Unmarshal(raw, &doc); err != nil {
				continue
			}
			var subType string
			hasToken := false
			if oauthObj, ok := doc["claudeAiOauth"].(map[string]any); ok {
				subType = firstMapString(oauthObj, "subscriptionType", "subscription_type")
				if firstMapString(oauthObj, "accessToken", "access_token", "refreshToken", "refresh_token") != "" {
					hasToken = true
				}
			}
			if !hasToken && firstMapString(doc, "accessToken", "access_token", "refreshToken", "refresh_token") != "" {
				hasToken = true
			}
			if hasToken {
				cred := claudeLocalCred{
					SubscriptionType: subType,
					IsOAuth:          true,
				}
				if rawCfg, cerr := os.ReadFile(filepath.Join(dir, ".claude.json")); cerr == nil && len(bytes.TrimSpace(rawCfg)) > 0 {
					var cfgDoc map[string]any
					if json.Unmarshal(rawCfg, &cfgDoc) == nil {
						if oa, ok := cfgDoc["oauthAccount"].(map[string]any); ok {
							cred.Email = firstMapString(oa, "emailAddress", "email")
						}
					}
				}
				return cred, true
			}
		}
	}
	return claudeLocalCred{}, false
}

func fetchAnthropicModels(ctx context.Context, client *http.Client, baseURL, apiKey string, useBearer bool) ([]DiscoveredModel, int, error) {
	baseEndpoint := anthropicModelsEndpoint(baseURL)
	var all []DiscoveredModel
	afterID := ""
	lastStatus := 0

	for page := 0; page < 10 && len(all) < MaxDiscoveredModels; page++ {
		endpoint := baseEndpoint + "?limit=100"
		if afterID != "" {
			endpoint += "&after_id=" + url.QueryEscape(afterID)
		}
		req, err := http.NewRequestWithContext(ctx, http.MethodGet, endpoint, nil)
		if err != nil {
			return nil, 0, err
		}
		req.Header.Set("Accept", "application/json")
		req.Header.Set("anthropic-version", "2023-06-01")
		if apiKey != "" {
			if useBearer {
				req.Header.Set("Authorization", "Bearer "+apiKey)
			} else {
				req.Header.Set("x-api-key", apiKey)
			}
		}

		resp, err := client.Do(req)
		if err != nil {
			return nil, 0, err
		}
		body, _ := io.ReadAll(io.LimitReader(resp.Body, 2*1024*1024))
		resp.Body.Close()
		lastStatus = resp.StatusCode

		if resp.StatusCode < 200 || resp.StatusCode >= 300 {
			return nil, resp.StatusCode, fmt.Errorf("HTTP %d: %s", resp.StatusCode, conciseBody(body))
		}

		var pageResp struct {
			Data []struct {
				ID          string `json:"id"`
				DisplayName string `json:"display_name"`
				Name        string `json:"name"`
			} `json:"data"`
			HasMore bool   `json:"has_more"`
			LastID  string `json:"last_id"`
		}
		if err := json.Unmarshal(body, &pageResp); err != nil {
			return nil, resp.StatusCode, fmt.Errorf("解析 Anthropic 模型响应失败: %w", err)
		}
		if len(pageResp.Data) == 0 && page == 0 {
			// 兼容部分 Anthropic 代理返回非标准结构（如 models[]）
			if fallback, ferr := parseOpenAICompatibleModels(body, "ANTHROPIC"); ferr == nil && len(fallback) > 0 {
				return fallback, resp.StatusCode, nil
			}
		}
		for _, item := range pageResp.Data {
			id := strings.TrimSpace(item.ID)
			if id == "" {
				continue
			}
			display := strings.TrimSpace(item.DisplayName)
			if display == "" {
				display = strings.TrimSpace(item.Name)
			}
			if display == "" {
				display = id
			}
			all = append(all, DiscoveredModel{
				ID:          id,
				DisplayName: display,
				Protocol:    "ANTHROPIC",
			})
		}
		if !pageResp.HasMore || strings.TrimSpace(pageResp.LastID) == "" {
			break
		}
		afterID = strings.TrimSpace(pageResp.LastID)
	}
	return all, lastStatus, nil
}

// ── 3. Antigravity CLI 模型发现（仅走官方 Gemini API Key 接口或官方 agy CLI models 子命令，禁止直连 v1internal） ──

type antigravityLocalCred struct {
	GeminiAPIKey string
	ProjectID    string
	Email        string
	ADCEnabled   bool
	HasCLIAuth   bool
}

func (s *Service) discoverAntigravity(ctx context.Context, client *http.Client, ep Endpoints, basePath string, req DiscoverModelsRequest) ([]DiscoveredModel, []string, string, error) {
	dirs := candidateHomeDirs(req.HomeDir, req.SlotID, basePath)
	cred, ok := loadAntigravityCred(dirs)

	// 分支 1：Gemini API Key 模式 -> 官方公开 GET /v1beta/models
	if ok && cred.GeminiAPIKey != "" {
		models, err := fetchGeminiNativeModels(ctx, client, ep.GeminiBaseURL, cred.GeminiAPIKey)
		if err == nil && len(models) > 0 {
			return models, nil, "live", nil
		}
		reason := "未知错误"
		if err != nil {
			reason = err.Error()
		}
		return presetAntigravityModels(), []string{
			fmt.Sprintf("实时拉取 Gemini API 模型列表失败（%s），已回退到预置清单", reason),
		}, "preset", nil
	}

	// 分支 2：官方 agy CLI 本地探测（cli_login / ADC 统一经由未修改的官方 agy models 探测，绝不直连 v1internal）
	if cliModels, cliErr := discoverAntigravityViaCLI(ctx, dirs, req.ProxyURL, req.CLIBinary, cred); cliErr == nil && len(cliModels) > 0 {
		return cliModels, nil, "live", nil
	}

	if !ok {
		return presetAntigravityModels(), []string{
			"未检测到本地 Antigravity 登录态或 agy models 探测不可用，已返回预置模型清单，可按需勾选",
		}, "preset", nil
	}
	return presetAntigravityModels(), []string{
		"本地 agy models 实时探测未返回可用模型，已回退到预置模型清单，可按需勾选",
	}, "preset", nil
}

func loadAntigravityCred(dirs []string) (antigravityLocalCred, bool) {
	for _, dir := range dirs {
		var cred antigravityLocalCred
		foundAny := false

		for _, p := range []string{
			filepath.Join(dir, ".gemini", "antigravity-cli", "oauth_credentials.json"),
			filepath.Join(dir, ".gemini", "antigravity", "oauth_credentials.json"),
		} {
			raw, err := os.ReadFile(p)
			if err != nil || len(bytes.TrimSpace(raw)) == 0 {
				continue
			}
			var doc map[string]any
			if err := json.Unmarshal(raw, &doc); err != nil {
				continue
			}
			if v := firstMapString(doc, "gemini_api_key", "geminiApiKey", "api_key"); v != "" && cred.GeminiAPIKey == "" {
				cred.GeminiAPIKey = v
			}
			if v := firstMapString(doc, "project_id", "projectId"); v != "" && cred.ProjectID == "" {
				cred.ProjectID = v
			}
			if v := firstMapString(doc, "email"); v != "" && cred.Email == "" {
				cred.Email = v
			}
			if adc, ok := doc["adc_enabled"].(bool); ok && adc {
				cred.ADCEnabled = true
			}
			if cred.GeminiAPIKey != "" || cred.ADCEnabled || cred.Email != "" {
				foundAny = true
			}
		}

		// 仅检查官方 agy CLI 文件令牌是否存在，并从非敏感的 id_token_email/id_token/email 中提取展示邮箱（绝不读取或导出 access_token/refresh_token）
		var tokenModTime time.Time
		for _, agyTokenPath := range auth.AgyTokenFilePaths(dir) {
			if info, err := os.Stat(agyTokenPath); err == nil && !info.IsDir() && info.Size() > 0 {
				cred.HasCLIAuth = true
				foundAny = true
				tokenModTime = info.ModTime()
				if cred.Email == "" {
					if raw, rerr := os.ReadFile(agyTokenPath); rerr == nil && len(bytes.TrimSpace(raw)) > 0 {
						var doc map[string]any
						if json.Unmarshal(raw, &doc) == nil {
							if v := firstMapString(doc, "id_token_email", "idTokenEmail", "email", "user_email", "userEmail"); v != "" {
								cred.Email = v
							} else if tokObj, ok := doc["token"].(map[string]any); ok {
								if v := firstMapString(tokObj, "id_token_email", "idTokenEmail", "email", "user_email", "userEmail"); v != "" {
									cred.Email = v
								}
							}
							if cred.Email == "" {
								idTok := firstMapString(doc, "id_token", "idToken")
								if idTok == "" {
									if tokObj, ok := doc["token"].(map[string]any); ok {
										idTok = firstMapString(tokObj, "id_token", "idToken")
									}
								}
								if claims := extractJWTClaimsMap(idTok); claims != nil {
									cred.Email = firstMapString(claims, "email")
								}
							}
						}
					}
				}
				break
			}
		}

		// 当离线 RT 导入或无 id_token 刷新后仅保留 refresh_token 时，从官方 agy CLI 写入的本地日志兜底提取最新登录邮箱
		if cred.HasCLIAuth && cred.Email == "" {
			if em := extractAgyEmailFromLogs(filepath.Join(dir, ".gemini", "antigravity-cli"), tokenModTime); em != "" {
				cred.Email = em
			}
		}

		if foundAny {
			return cred, true
		}
	}
	return antigravityLocalCred{}, false
}

func extractAgyEmailFromLogs(agyDir string, tokenModTime time.Time) string {
	if strings.TrimSpace(agyDir) == "" {
		return ""
	}
	candidates := []string{filepath.Join(agyDir, "cli.log")}
	logDir := filepath.Join(agyDir, "log")
	if entries, err := os.ReadDir(logDir); err == nil && len(entries) > 0 {
		type logItem struct {
			path    string
			modTime time.Time
		}
		var logs []logItem
		for _, ent := range entries {
			if ent.IsDir() || !strings.HasPrefix(ent.Name(), "cli-") || !strings.HasSuffix(ent.Name(), ".log") {
				continue
			}
			p := filepath.Join(logDir, ent.Name())
			if info, serr := os.Stat(p); serr == nil && !info.IsDir() {
				logs = append(logs, logItem{path: p, modTime: info.ModTime()})
			}
		}
		sort.Slice(logs, func(i, j int) bool {
			return logs[i].modTime.After(logs[j].modTime)
		})
		for i := 0; i < len(logs) && i < 3; i++ {
			candidates = append(candidates, logs[i].path)
		}
	}

	for _, path := range candidates {
		info, err := os.Stat(path)
		if err != nil || info.IsDir() || info.Size() <= 0 {
			continue
		}
		if !tokenModTime.IsZero() && info.ModTime().Add(30*time.Second).Before(tokenModTime) {
			// 跳过早于当前令牌文件写入时间的旧日志，防止更换 RT 后残留旧账号邮箱
			continue
		}
		tail, err := readFileTail(path, 256*1024)
		if err != nil || len(tail) == 0 {
			continue
		}
		if em := parseAgyEmailFromLogContent(string(tail)); em != "" {
			return em
		}
	}
	return ""
}

func readFileTail(path string, maxBytes int64) ([]byte, error) {
	f, err := os.Open(path)
	if err != nil {
		return nil, err
	}
	defer f.Close()
	info, err := f.Stat()
	if err != nil {
		return nil, err
	}
	size := info.Size()
	if size <= maxBytes {
		return io.ReadAll(f)
	}
	if _, err := f.Seek(size-maxBytes, io.SeekStart); err != nil {
		return nil, err
	}
	return io.ReadAll(f)
}

func parseAgyEmailFromLogContent(content string) string {
	lines := strings.Split(strings.ReplaceAll(content, "\r\n", "\n"), "\n")
	for i := len(lines) - 1; i >= 0; i-- {
		line := lines[i]
		if idx := strings.Index(line, "applyAuthResult: email="); idx >= 0 {
			rest := line[idx+len("applyAuthResult: email="):]
			if end := strings.IndexAny(rest, ", \t\r\n"); end >= 0 {
				rest = rest[:end]
			}
			if em := sanitizeExtractedEmail(rest); em != "" {
				return em
			}
		}
		if idx := strings.Index(line, "Already authenticated as "); idx >= 0 {
			rest := line[idx+len("Already authenticated as "):]
			if end := strings.IndexAny(rest, " \t\r\n,"); end >= 0 {
				rest = rest[:end]
			}
			rest = strings.TrimSuffix(rest, ".")
			if em := sanitizeExtractedEmail(rest); em != "" {
				return em
			}
		}
		if idx := strings.Index(line, "Signed in as "); idx >= 0 {
			rest := line[idx+len("Signed in as "):]
			if end := strings.IndexAny(rest, " \t\r\n,("); end >= 0 {
				rest = rest[:end]
			}
			rest = strings.TrimSuffix(rest, ".")
			if em := sanitizeExtractedEmail(rest); em != "" {
				return em
			}
		}
	}
	return ""
}

func sanitizeExtractedEmail(raw string) string {
	s := strings.TrimSpace(raw)
	if s == "" || strings.ContainsAny(s, " \t\r\n,<>\"'") {
		return ""
	}
	at := strings.IndexByte(s, '@')
	if at <= 0 || at >= len(s)-1 || !strings.ContainsRune(s[at+1:], '.') {
		return ""
	}
	return s
}

func discoverAntigravityViaCLI(ctx context.Context, dirs []string, proxyURL, cliBinary string, cred antigravityLocalCred) ([]DiscoveredModel, error) {
	bin, extraPathDir, _, _ := tdruntime.ResolveBinary(tdruntime.VendorAntigravity, cliBinary)
	if strings.TrimSpace(bin) == "" {
		return nil, errors.New("agy binary not found")
	}
	var targetHome string
	for _, d := range dirs {
		if st, err := os.Stat(d); err == nil && st.IsDir() {
			targetHome = d
			break
		}
	}
	if targetHome == "" {
		return nil, errors.New("no existing home dir")
	}

	cliCtx, cancel := context.WithTimeout(ctx, 8*time.Second)
	defer cancel()

	unlockSlot, lockErr := tdruntime.AcquireSlotHomeLock(cliCtx, targetHome)
	if lockErr != nil {
		return nil, lockErr
	}
	defer unlockSlot()
	_, _ = auth.EnsureHealthyAgyTokenFile(targetHome)

	var overrides []string
	if _, exists := os.LookupEnv("AGY_CLI_DISABLE_AUTO_UPDATE"); !exists {
		overrides = append(overrides, "AGY_CLI_DISABLE_AUTO_UPDATE=true")
	}
	if cred.HasCLIAuth {
		overrides = append(overrides, "AGY_CLI_FORCE_FILE_TOKEN_STORAGE=true")
	}
	if cred.ADCEnabled {
		overrides = append(overrides, "AGY_ADC_AUTH=true")
		if strings.TrimSpace(cred.ProjectID) != "" {
			overrides = append(overrides, "GOOGLE_CLOUD_QUOTA_PROJECT="+strings.TrimSpace(cred.ProjectID))
		}
	}

	cmd := exec.CommandContext(cliCtx, bin, "models")
	cmd.Env = tdruntime.BuildSlotEnv(tdruntime.SlotEnvOptions{
		ExtraPathDir: extraPathDir,
		SlotHome:     targetHome,
		ProxyURL:     proxyURL,
		Provider:     "antigravity",
		Overrides:    overrides,
	})

	outBytes, err := cmd.Output()
	_, _ = auth.EnsureHealthyAgyTokenFile(targetHome)
	if err != nil {
		return nil, err
	}
	var raw []DiscoveredModel
	for _, line := range strings.Split(string(outBytes), "\n") {
		line = strings.TrimSpace(line)
		if line == "" || strings.HasPrefix(strings.ToLower(line), "fetching") || strings.HasPrefix(strings.ToLower(line), "error:") {
			continue
		}
		fields := strings.SplitN(line, "\t", 2)
		id := strings.TrimSpace(fields[0])
		if id == "" || strings.Contains(id, " ") {
			continue
		}
		display := id
		if len(fields) == 2 && strings.TrimSpace(fields[1]) != "" {
			display = strings.TrimSpace(fields[1])
		}
		raw = append(raw, DiscoveredModel{
			ID:          id,
			DisplayName: display,
		})
	}
	if len(raw) == 0 {
		return nil, errors.New("agy models output empty")
	}
	return collapseAntigravityThinkingTiers(raw), nil
}

var antigravityOrderedTierSuffixes = []string{
	"-tiered-xhigh",
	"-tiered-high",
	"-extra-low",
	"-xhigh",
	"-high",
	"-medium",
	"-low",
	"-tiered",
}

var antigravityTierDisplayOrder = map[string]int{
	"extra-low":    1,
	"low":          2,
	"medium":       3,
	"high":         4,
	"xhigh":        5,
	"tiered":       6,
	"tiered-high":  7,
	"tiered-xhigh": 8,
}

func splitAntigravityModelTier(id string) (baseID, tier string) {
	trimmed := strings.TrimSpace(id)
	lower := strings.ToLower(trimmed)
	if (!strings.HasPrefix(lower, "claude-") && !strings.HasPrefix(lower, "gemini-")) || strings.Contains(lower, "orchestrator") {
		return trimmed, ""
	}
	for _, suf := range antigravityOrderedTierSuffixes {
		if strings.HasSuffix(lower, suf) && len(trimmed) > len(suf) {
			return trimmed[:len(trimmed)-len(suf)], strings.TrimPrefix(suf, "-")
		}
	}
	return trimmed, ""
}

func cleanAntigravityDisplayBase(display string) string {
	d := strings.TrimSpace(display)
	lower := strings.ToLower(d)
	for _, tail := range []string{
		"(tiered xhigh)", "(tiered high)", "(extra low)", "(extra-low)",
		"(xhigh)", "(high)", "(medium)", "(low)", "(tiered)",
		" tiered xhigh", " tiered high", " extra low",
		" xhigh", " high", " medium", " low", " tiered",
	} {
		if strings.HasSuffix(lower, tail) && len(d) > len(tail) {
			d = strings.TrimSpace(d[:len(d)-len(tail)])
			lower = strings.ToLower(d)
			break
		}
	}
	return d
}

// collapseAntigravityThinkingTiers 将 Antigravity 带思考档位后缀的多变体折叠为去档位基础模型名
func collapseAntigravityThinkingTiers(raw []DiscoveredModel) []DiscoveredModel {
	type agg struct {
		id          string
		baseDisplay string
		protocol    string
		ownedBy     string
		tiers       map[string]bool
	}
	groups := make(map[string]*agg, len(raw))
	for _, m := range raw {
		id := strings.TrimSpace(m.ID)
		if id == "" {
			continue
		}
		baseID, tier := splitAntigravityModelTier(id)
		key := strings.ToLower(baseID)
		proto := m.Protocol
		if proto == "" {
			if strings.HasPrefix(key, "claude-") {
				proto = "ANTHROPIC"
			} else {
				proto = "OPENAI"
			}
		}
		cleanDisp := cleanAntigravityDisplayBase(m.DisplayName)
		if cleanDisp == "" || strings.EqualFold(cleanDisp, id) {
			cleanDisp = baseID
		}
		g, exists := groups[key]
		if !exists {
			g = &agg{
				id:          baseID,
				baseDisplay: cleanDisp,
				protocol:    proto,
				ownedBy:     m.OwnedBy,
				tiers:       make(map[string]bool),
			}
			groups[key] = g
		} else if g.baseDisplay == g.id && cleanDisp != baseID {
			g.baseDisplay = cleanDisp
		}
		if tier != "" {
			g.tiers[tier] = true
		}
	}

	out := make([]DiscoveredModel, 0, len(groups))
	for _, g := range groups {
		disp := g.baseDisplay
		if len(g.tiers) > 0 {
			tierList := make([]string, 0, len(g.tiers))
			for t := range g.tiers {
				tierList = append(tierList, t)
			}
			sort.Slice(tierList, func(i, j int) bool {
				oi := antigravityTierDisplayOrder[tierList[i]]
				oj := antigravityTierDisplayOrder[tierList[j]]
				if oi != oj {
					return oi < oj
				}
				return tierList[i] < tierList[j]
			})
			disp = fmt.Sprintf("%s (effort: %s)", g.baseDisplay, strings.Join(tierList, "/"))
		}
		out = append(out, DiscoveredModel{
			ID:          g.id,
			DisplayName: disp,
			Protocol:    g.protocol,
			OwnedBy:     g.ownedBy,
		})
	}
	return dedupeAndSortModels(out)
}

func fetchGeminiNativeModels(ctx context.Context, client *http.Client, baseURL, apiKey string) ([]DiscoveredModel, error) {
	endpoint := strings.TrimRight(strings.TrimSpace(baseURL), "/") + "/v1beta/models?pageSize=200"
	req, err := http.NewRequestWithContext(ctx, http.MethodGet, endpoint, nil)
	if err != nil {
		return nil, err
	}
	req.Header.Set("Accept", "application/json")
	req.Header.Set("x-goog-api-key", apiKey)
	req.Header.Set("Authorization", "Bearer "+apiKey)

	resp, err := client.Do(req)
	if err != nil {
		return nil, err
	}
	defer resp.Body.Close()
	body, _ := io.ReadAll(io.LimitReader(resp.Body, 2*1024*1024))
	if resp.StatusCode < 200 || resp.StatusCode >= 300 {
		return nil, fmt.Errorf("HTTP %d: %s", resp.StatusCode, conciseBody(body))
	}

	var parsed struct {
		Models []struct {
			Name                       string   `json:"name"`
			DisplayName                string   `json:"displayName"`
			SupportedGenerationMethods []string `json:"supportedGenerationMethods"`
		} `json:"models"`
	}
	if err := json.Unmarshal(body, &parsed); err != nil {
		return nil, fmt.Errorf("解析 Gemini 模型列表失败: %w", err)
	}
	var out []DiscoveredModel
	for _, item := range parsed.Models {
		if len(item.SupportedGenerationMethods) > 0 {
			supportsGenerate := false
			for _, m := range item.SupportedGenerationMethods {
				if m == "generateContent" {
					supportsGenerate = true
					break
				}
			}
			if !supportsGenerate {
				continue
			}
		}
		id := strings.TrimSpace(strings.TrimPrefix(strings.TrimSpace(item.Name), "models/"))
		if id == "" {
			continue
		}
		display := strings.TrimSpace(item.DisplayName)
		if display == "" {
			display = id
		}
		out = append(out, DiscoveredModel{
			ID:          id,
			DisplayName: display,
			Protocol:    "GEMINI",
		})
	}
	if len(out) == 0 {
		return nil, errors.New("Gemini 上游未返回支持 generateContent 的模型")
	}
	return out, nil
}

// ── 4. HTTP Passthrough 模型发现（标准 OpenAI / Anthropic / 本地 Ollama / vLLM） ──

func (s *Service) discoverHTTPPassthrough(ctx context.Context, client *http.Client, req DiscoverModelsRequest) ([]DiscoveredModel, []string, error) {
	baseURL := strings.TrimSpace(req.UpstreamBaseURL)
	if baseURL == "" {
		return nil, nil, errors.New("请先填写上游 Base URL，再自动发现模型")
	}
	u, err := url.Parse(baseURL)
	if err != nil || (u.Scheme != "http" && u.Scheme != "https") || u.Host == "" {
		return nil, nil, fmt.Errorf("上游 Base URL %q 不是合法的 http/https 地址", baseURL)
	}

	protocol := strings.ToUpper(strings.TrimSpace(req.UpstreamProtocol))
	if protocol == "" {
		protocol = "OPENAI"
	}

	var warnings []string
	switch protocol {
	case "ANTHROPIC":
		models, statusCode, err := fetchAnthropicModels(ctx, client, baseURL, req.UpstreamAPIKey, false)
		if err != nil && (statusCode == http.StatusUnauthorized || statusCode == http.StatusForbidden) && req.UpstreamAPIKey != "" {
			// 兼容使用 Bearer 鉴权的第三方 Anthropic 兼容中转
			if altModels, _, altErr := fetchAnthropicModels(ctx, client, baseURL, req.UpstreamAPIKey, true); altErr == nil && len(altModels) > 0 {
				return altModels, nil, nil
			}
		}
		if err != nil {
			// 兜底尝试 OpenAI 兼容 /v1/models（部分中转仅开放统一 OpenAI 模型列表）
			if oaiModels, oaiErr := fetchOpenAICompatibleModels(ctx, client, baseURL, req.UpstreamAPIKey, "ANTHROPIC"); oaiErr == nil && len(oaiModels) > 0 {
				warnings = append(warnings, "上游 Anthropic 原生列表不可用，已通过兼容 /v1/models 获取")
				return oaiModels, warnings, nil
			}
			return nil, nil, fmt.Errorf("拉取上游 Anthropic 模型列表失败: %w", err)
		}
		return models, warnings, nil

	default:
		models, err := fetchOpenAICompatibleModels(ctx, client, baseURL, req.UpstreamAPIKey, "OPENAI")
		if err != nil {
			return nil, nil, fmt.Errorf("拉取上游 OpenAI 兼容模型列表失败: %w", err)
		}
		return models, warnings, nil
	}
}

func fetchOpenAICompatibleModels(ctx context.Context, client *http.Client, baseURL, apiKey, protocol string) ([]DiscoveredModel, error) {
	endpoints := openAIModelEndpoints(baseURL)
	var lastErr error
	for _, ep := range endpoints {
		req, err := http.NewRequestWithContext(ctx, http.MethodGet, ep, nil)
		if err != nil {
			lastErr = err
			continue
		}
		req.Header.Set("Accept", "application/json")
		if strings.TrimSpace(apiKey) != "" {
			req.Header.Set("Authorization", "Bearer "+strings.TrimSpace(apiKey))
		}

		resp, err := client.Do(req)
		if err != nil {
			lastErr = err
			continue
		}
		body, _ := io.ReadAll(io.LimitReader(resp.Body, 4*1024*1024))
		resp.Body.Close()

		if resp.StatusCode < 200 || resp.StatusCode >= 300 {
			lastErr = fmt.Errorf("HTTP %d: %s", resp.StatusCode, conciseBody(body))
			// 仅 404 时继续尝试备选路径（如 /models）
			if resp.StatusCode == http.StatusNotFound {
				continue
			}
			return nil, lastErr
		}
		models, err := parseOpenAICompatibleModels(body, protocol)
		if err != nil {
			lastErr = err
			continue
		}
		return models, nil
	}
	if lastErr != nil {
		return nil, lastErr
	}
	return nil, errors.New("上游未返回可用模型列表")
}

// ── 通用解析与工具函数 ──

func openAIModelEndpoints(rawBase string) []string {
	normalized := strings.TrimRight(strings.TrimSpace(rawBase), "/")
	if strings.HasSuffix(normalized, "/chat/completions") {
		normalized = strings.TrimSuffix(normalized, "/chat/completions")
	} else if strings.HasSuffix(normalized, "/responses") {
		normalized = strings.TrimSuffix(normalized, "/responses")
	} else if strings.HasSuffix(normalized, "/messages") {
		normalized = strings.TrimSuffix(normalized, "/messages")
	}
	if strings.HasSuffix(normalized, "/models") {
		return []string{normalized}
	}
	if strings.Contains(normalized, "generativelanguage.googleapis.com") || strings.HasSuffix(normalized, "/v1") {
		return []string{normalized + "/models"}
	}
	// 默认先拼 /v1/models，若上游已含版本号（如 /api/paas/v4）返回 404 时降级拼 /models
	return []string{normalized + "/v1/models", normalized + "/models"}
}

func anthropicModelsEndpoint(rawBase string) string {
	normalized := strings.TrimRight(strings.TrimSpace(rawBase), "/")
	if strings.HasSuffix(normalized, "/messages") {
		normalized = strings.TrimSuffix(normalized, "/messages")
	}
	if strings.HasSuffix(normalized, "/models") {
		return normalized
	}
	if strings.HasSuffix(normalized, "/v1") {
		return normalized + "/models"
	}
	return normalized + "/v1/models"
}

func parseOpenAICompatibleModels(body []byte, protocol string) ([]DiscoveredModel, error) {
	trimmed := bytes.TrimSpace(body)
	if len(trimmed) == 0 {
		return nil, errors.New("上游返回空响应")
	}

	var items []map[string]any
	if trimmed[0] == '[' {
		if err := json.Unmarshal(trimmed, &items); err != nil {
			return nil, fmt.Errorf("解析模型数组失败: %w", err)
		}
	} else {
		var envelope map[string]any
		if err := json.Unmarshal(trimmed, &envelope); err != nil {
			return nil, fmt.Errorf("解析模型列表 JSON 失败: %w", err)
		}
		var rawList any
		if v, ok := envelope["data"]; ok {
			rawList = v
		} else if v, ok := envelope["models"]; ok {
			rawList = v
		}
		arr, ok := rawList.([]any)
		if !ok {
			return nil, errors.New("上游未返回标准模型列表（缺少 data 或 models 数组）")
		}
		for _, elem := range arr {
			if m, ok := elem.(map[string]any); ok {
				items = append(items, m)
			} else if s, ok := elem.(string); ok && strings.TrimSpace(s) != "" {
				items = append(items, map[string]any{"id": strings.TrimSpace(s)})
			}
		}
	}

	var out []DiscoveredModel
	for _, item := range items {
		id := firstMapString(item, "id", "slug", "name")
		id = strings.TrimSpace(strings.TrimPrefix(id, "models/"))
		if id == "" {
			continue
		}
		display := firstMapString(item, "display_name", "displayName", "name")
		if display == "" {
			display = id
		}
		out = append(out, DiscoveredModel{
			ID:          id,
			DisplayName: display,
			Protocol:    protocol,
			OwnedBy:     firstMapString(item, "owned_by", "ownedBy"),
		})
	}
	if len(out) == 0 {
		return nil, errors.New("上游返回的模型列表为空")
	}
	return out, nil
}

func dedupeAndSortModels(models []DiscoveredModel) []DiscoveredModel {
	unique := make(map[string]DiscoveredModel, len(models))
	for _, m := range models {
		id := strings.TrimSpace(m.ID)
		if id == "" {
			continue
		}
		m.ID = id
		if strings.TrimSpace(m.DisplayName) == "" {
			m.DisplayName = id
		}
		key := strings.ToLower(id)
		prev, exists := unique[key]
		if !exists || (prev.Protocol != "OPENAI" && m.Protocol == "OPENAI") {
			unique[key] = m
		}
	}
	out := make([]DiscoveredModel, 0, len(unique))
	for _, m := range unique {
		out = append(out, m)
	}
	sort.Slice(out, func(i, j int) bool {
		return strings.ToLower(out[i].ID) < strings.ToLower(out[j].ID)
	})
	if len(out) > MaxDiscoveredModels {
		out = out[:MaxDiscoveredModels]
	}
	return out
}

func candidateHomeDirs(explicitHome, slotID, basePath string) []string {
	seen := make(map[string]bool)
	var dirs []string
	add := func(p string) {
		p = strings.TrimSpace(p)
		if p == "" {
			return
		}
		if strings.HasPrefix(p, "~/") {
			if uh, err := os.UserHomeDir(); err == nil && uh != "" {
				p = filepath.Join(uh, p[2:])
			}
		}
		p = filepath.Clean(p)
		if !seen[p] {
			seen[p] = true
			dirs = append(dirs, p)
		}
	}

	if strings.TrimSpace(explicitHome) != "" {
		add(explicitHome)
		return dirs
	}

	sid := strings.TrimSpace(slotID)
	if sid != "" {
		if basePath != "" {
			add(filepath.Join(basePath, sid))
		}
		add(filepath.Join("/data/accounts", sid))
		if uh, err := os.UserHomeDir(); err == nil && uh != "" {
			add(filepath.Join(uh, ".tokendos", "accounts", sid))
		}
	}
	if basePath != "" {
		add(basePath)
	}
	if uh, err := os.UserHomeDir(); err == nil && uh != "" {
		add(uh)
	}
	return dirs
}

func presetCodexModels() []DiscoveredModel {
	names := []string{
		"gpt-5.3-codex",
		"gpt-5.2-codex",
		"gpt-5.1-codex-max",
		"gpt-5.1-codex",
		"gpt-5.1-codex-mini",
		"gpt-6.2-sol",
		"o4-mini",
	}
	out := make([]DiscoveredModel, 0, len(names))
	for _, n := range names {
		out = append(out, DiscoveredModel{ID: n, DisplayName: n, Protocol: "OPENAI"})
	}
	return out
}

func presetClaudeModels() []DiscoveredModel {
	names := []string{
		"claude-opus-4-6",
		"claude-sonnet-4-6",
		"claude-opus-4-5",
		"claude-sonnet-4-5",
		"claude-haiku-4-5",
	}
	out := make([]DiscoveredModel, 0, len(names))
	for _, n := range names {
		out = append(out, DiscoveredModel{ID: n, DisplayName: n, Protocol: "ANTHROPIC"})
	}
	return out
}

func presetAntigravityModels() []DiscoveredModel {
	items := []struct {
		id    string
		proto string
	}{
		{"gemini-4-neon", "OPENAI"},
		{"gemini-4-hydrogen", "OPENAI"},
		{"gemini-4-carbon", "OPENAI"},
		{"gemini-4-argon", "OPENAI"},
		{"gemini-3.8-flash", "OPENAI"},
		{"claude-opus-5-5", "ANTHROPIC"},
		{"claude-sonnet-5-5", "ANTHROPIC"},
		{"gemini-2.5-flash", "OPENAI"},
		{"gemini-2.5-pro", "OPENAI"},
	}
	out := make([]DiscoveredModel, 0, len(items))
	for _, it := range items {
		out = append(out, DiscoveredModel{ID: it.id, DisplayName: it.id, Protocol: it.proto})
	}
	return out
}

func extractJWTClaimsMap(jwtStr string) map[string]any {
	parts := strings.Split(strings.TrimSpace(jwtStr), ".")
	if len(parts) != 3 {
		return nil
	}
	payloadBytes, err := base64.RawURLEncoding.DecodeString(parts[1])
	if err != nil {
		payloadBytes, err = base64.URLEncoding.DecodeString(parts[1])
		if err != nil {
			return nil
		}
	}
	var claims map[string]any
	if err := json.Unmarshal(payloadBytes, &claims); err != nil {
		return nil
	}
	return claims
}

func extractOpenAIJWTProfile(jwtStr string) (accountID, email, planType string, expUnix int64) {
	claims := extractJWTClaimsMap(jwtStr)
	if claims == nil {
		return "", "", "", 0
	}
	accountID = firstMapString(claims, "chatgpt_account_id", "account_id")
	email = firstMapString(claims, "email")
	planType = firstMapString(claims, "chatgpt_plan_type", "plan_type")
	if authObj, ok := claims["https://api.openai.com/auth"].(map[string]any); ok {
		if accountID == "" {
			accountID = firstMapString(authObj, "chatgpt_account_id", "account_id")
		}
		if email == "" {
			email = firstMapString(authObj, "email")
		}
		if planType == "" {
			planType = firstMapString(authObj, "chatgpt_plan_type", "plan_type")
		}
	}
	if expVal, ok := claims["exp"].(float64); ok && expVal > 0 {
		expUnix = int64(expVal)
	}
	return accountID, email, planType, expUnix
}

func extractOpenAIJWTExtra(jwtStr string) (orgID, subActiveUntil string) {
	parts := strings.Split(strings.TrimSpace(jwtStr), ".")
	if len(parts) != 3 {
		return "", ""
	}
	payloadBytes, err := base64.RawURLEncoding.DecodeString(parts[1])
	if err != nil {
		payloadBytes, err = base64.URLEncoding.DecodeString(parts[1])
		if err != nil {
			return "", ""
		}
	}
	var claims map[string]any
	if err := json.Unmarshal(payloadBytes, &claims); err != nil {
		return "", ""
	}
	orgID = firstMapString(claims, "chatgpt_org_id", "organization_id", "poid")
	subActiveUntil = firstMapString(claims, "chatgpt_subscription_active_until", "subscription_active_until")
	if authObj, ok := claims["https://api.openai.com/auth"].(map[string]any); ok {
		if orgID == "" {
			orgID = firstMapString(authObj, "poid", "chatgpt_org_id", "organization_id")
		}
		if subActiveUntil == "" {
			subActiveUntil = firstMapString(authObj, "chatgpt_subscription_active_until", "subscription_active_until")
		}
	}
	return orgID, subActiveUntil
}

func firstMapString(m map[string]any, keys ...string) string {
	for _, k := range keys {
		if v, ok := m[k]; ok && v != nil {
			if s, ok := v.(string); ok && strings.TrimSpace(s) != "" {
				return strings.TrimSpace(s)
			}
		}
	}
	return ""
}

func buildProxyHTTPClient(proxyURL string, timeout time.Duration) (*http.Client, error) {
	transport := &http.Transport{
		Proxy: nil,
	}
	if p := strings.TrimSpace(proxyURL); p != "" && !strings.EqualFold(p, "direct") {
		parsed, err := url.Parse(p)
		if err != nil {
			return nil, fmt.Errorf("解析代理地址 %q 失败: %w", p, err)
		}
		transport.Proxy = http.ProxyURL(parsed)
	}
	return &http.Client{
		Transport: transport,
		Timeout:   timeout,
	}, nil
}

func conciseBody(raw []byte) string {
	s := strings.TrimSpace(string(raw))
	s = strings.ReplaceAll(s, "\r", " ")
	s = strings.ReplaceAll(s, "\n", " ")
	if len(s) > 160 {
		s = s[:160] + "..."
	}
	if s == "" {
		return "empty response"
	}
	return s
}
