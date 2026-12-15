package auth

import (
	"context"
	"encoding/base64"
	"encoding/json"
	"errors"
	"fmt"
	"net/url"
	"os"
	"path/filepath"
	"strconv"
	"strings"
	"sync"
	"time"
)

const (
	ProviderCodex       = "codex"
	ProviderClaude      = "claude"
	ProviderAntigravity = "antigravity"

	// --- 合规授权说明（三家订阅均仅走未修改官方 CLI 登录，禁止第三方冒用 OAuth ClientID / Cookie 换票） ---
	CodexAuthNote          = "个人订阅请使用官方 codex login --device-auth (device_auth) 或粘贴本机 ~/.codex/auth.json (codex_session)；按量/企业渠道可使用 OpenAI API Key (api_key)。"
	ClaudeAuthNote         = "个人订阅请使用官方 claude auth login (cli_login)，凭据仅由官方 CLI 在独立 CLAUDE_CONFIG_DIR 目录管理；按量/企业渠道可使用 Anthropic API Key (api_key)。"
	AntigravityKeyringNote = "个人订阅推荐官方 agy 远程登录 (cli_login)；已有官方 agy 签出的 Refresh Token 时可使用纯离线导入 (refresh_token) 写入 antigravity-oauth-token，由官方 agy CLI 自行通过槽位代理刷新；按量/企业渠道可使用 Gemini API Key 或 Google Cloud ADC。"
)

// Endpoints 保留结构体以维持历史调用方签名的向后兼容（所有第三方 OAuth / Cookie / PAT 上游端点已全面移除）
type Endpoints struct{}

func DefaultEndpoints() Endpoints {
	return Endpoints{}
}

// AuthMethodOption 支持的登录/授权方式元数据（严格对齐契约 C2.1）
type AuthMethodOption struct {
	ID          string `json:"id"`
	Label       string `json:"label"`
	Description string `json:"description"`
}

// AuthUrlRequest 生成 PKCE 授权链接请求（严格对齐契约 C2.2；已全面停用第三方 OAuth PKCE）
type AuthUrlRequest struct {
	Provider    string `json:"provider"`
	SlotID      string `json:"slot_id"`
	HomeDir     string `json:"home_dir,omitempty"`
	ProxyURL    string `json:"proxy_url,omitempty"`
	AccountType string `json:"account_type,omitempty"`
}

// AuthUrlResponse 生成 PKCE 授权链接响应（严格对齐契约 C2.2）
type AuthUrlResponse struct {
	SessionID   string `json:"session_id"`
	Provider    string `json:"provider"`
	SlotID      string `json:"slot_id"`
	HomeDir     string `json:"home_dir"`
	AuthURL     string `json:"auth_url"`
	RedirectURI string `json:"redirect_uri"`
	Hint        string `json:"hint"`
}

// AuthExchangeRequest 授权码交换请求（严格对齐契约 C2.3；已全面停用第三方 OAuth PKCE）
type AuthExchangeRequest struct {
	SessionID string `json:"session_id"`
	Code      string `json:"code"`
}

// AuthImportRequest 本地凭据导入与 API Key / ADC 配置请求（严格对齐契约 C2.4）
type AuthImportRequest struct {
	Provider     string `json:"provider"`
	Method       string `json:"method"`
	SlotID       string `json:"slot_id"`
	HomeDir      string `json:"home_dir,omitempty"`
	ProxyURL     string `json:"proxy_url,omitempty"`
	RefreshToken string `json:"refresh_token,omitempty"`
	SessionKey   string `json:"session_key,omitempty"`
	Content      string `json:"content,omitempty"`
	AccessToken  string `json:"access_token,omitempty"`
	APIKey       string `json:"api_key,omitempty"`
	ProjectID    string `json:"project_id,omitempty"`
	SetupToken   bool   `json:"setup_token,omitempty"`
}

// AuthCredentialResult 凭据物化落盘结果（严格对齐契约 C2.3/C2.4）
type AuthCredentialResult struct {
	OK             bool   `json:"ok"`
	Provider       string `json:"provider"`
	Method         string `json:"method,omitempty"`
	SlotID         string `json:"slot_id"`
	HomeDir        string `json:"home_dir"`
	Email          string `json:"email"`
	PlanType       string `json:"plan_type"`
	ExpiresAt      string `json:"expires_at"`
	CredentialPath string `json:"credential_path"`
	Note           string `json:"note,omitempty"`
}

// Manager 管理本地槽位隔离目录的合法凭据导入（Codex auth.json / API Key / Claude API Key / Antigravity 离线 RT / Gemini API Key / ADC）
// 绝不发起任何第三方 OAuth 换票、Cookie 交换或 Refresh Token 外部刷新请求。
type Manager struct {
	mu              sync.RWMutex
	endpoints       Endpoints
	defaultBasePath string
}

func NewManager() *Manager {
	return &Manager{
		endpoints: DefaultEndpoints(),
	}
}

// SetEndpoints 保留兼容签名（无外部 OAuth 端点可覆盖）
func (m *Manager) SetEndpoints(ep Endpoints) {
	m.mu.Lock()
	defer m.mu.Unlock()
	m.endpoints = ep
}

// SetDefaultBasePath 供单元测试覆盖默认槽位 HOME 根目录
func (m *Manager) SetDefaultBasePath(base string) {
	m.mu.Lock()
	defer m.mu.Unlock()
	m.defaultBasePath = strings.TrimSpace(base)
}

func normalizeProvider(p string) (string, error) {
	switch strings.ToLower(strings.TrimSpace(p)) {
	case ProviderCodex, "openai", "codex_app_server":
		return ProviderCodex, nil
	case ProviderClaude, "anthropic", "claude_cli":
		return ProviderClaude, nil
	case ProviderAntigravity, "agy", "antigravity_cli":
		return ProviderAntigravity, nil
	default:
		return "", fmt.Errorf("不支持的 provider %q（仅支持 codex, claude, antigravity）", p)
	}
}

// ListMethods 返回指定 provider 合规支持的本地登录/凭据配置方式
func ListMethods(provider string) (string, []AuthMethodOption, error) {
	p, err := normalizeProvider(provider)
	if err != nil {
		return "", nil, err
	}
	switch p {
	case ProviderCodex:
		return p, []AuthMethodOption{
			{ID: "device_auth", Label: "Codex 设备码登录（推荐）", Description: "在隔离目录启动官方 codex login --device-auth，无头服务器可用任意浏览器输入设备码完成登录"},
			{ID: "cli_login", Label: "Codex 本地浏览器登录", Description: "在隔离目录启动官方 codex login 子进程完成本地浏览器登录"},
			{ID: "codex_session", Label: "导入官方 auth.json", Description: "粘贴本机 codex login 生成的 ~/.codex/auth.json 内容落盘（OpenAI 文档支持的无头迁移方式）"},
			{ID: "api_key", Label: "OpenAI API Key 模式", Description: "配置槽位独立 OPENAI_API_KEY（走官方 API 按量付费通道）"},
		}, nil

	case ProviderClaude:
		return p, []AuthMethodOption{
			{ID: "cli_login", Label: "Claude 官方 CLI 登录（推荐）", Description: "在独立 CLAUDE_CONFIG_DIR 目录启动官方 claude auth login 完成订阅登录，凭据仅由官方 CLI 管理"},
			{ID: "api_key", Label: "Anthropic API Key 模式", Description: "配置槽位独立 ANTHROPIC_API_KEY（写入 .claude/settings.json，走官方 API 按量付费通道）"},
		}, nil

	case ProviderAntigravity:
		return p, []AuthMethodOption{
			{ID: "cli_login", Label: "agy 远程授权码登录（推荐）", Description: "以 Remote SSH + PTY 模式启动官方 agy CLI 完成登录，所有凭据仅由官方 CLI 自行管理"},
			{ID: "refresh_token", Label: "导入 Refresh Token (离线写入)", Description: "纯离线将官方 agy 签出的 Refresh Token 或 antigravity-oauth-token JSON 写入隔离目录，Worker 不发起任何外部换票请求，首次使用时由官方 agy CLI 通过槽位代理自行刷新"},
			{ID: "gemini_api_key", Label: "Gemini API Key 模式", Description: "配置槽位独立 GEMINI_API_KEY 并自动切换 modelProvider=gemini（官方 API Key 按量通道）"},
			{ID: "adc", Label: "Google Cloud ADC 模式", Description: "启用 Application Default Credentials (AGY_ADC_AUTH=true) 并绑定 GCP 配额项目 ID"},
		}, nil
	}
	return p, nil, nil
}

func (m *Manager) resolveSlotHome(slotID, rawHome string) (string, error) {
	slotID = strings.TrimSpace(slotID)
	if slotID == "" {
		return "", errors.New("slot_id 不能为空")
	}
	m.mu.RLock()
	basePath := m.defaultBasePath
	m.mu.RUnlock()

	target := strings.TrimSpace(rawHome)
	if strings.HasPrefix(target, "~/") {
		if uh, err := os.UserHomeDir(); err == nil && uh != "" {
			target = filepath.Join(uh, target[2:])
		}
	}
	if target == "" {
		if basePath != "" {
			target = filepath.Join(basePath, slotID)
		} else {
			target = filepath.Join("/data/accounts", slotID)
		}
	}
	if err := os.MkdirAll(target, 0o700); err != nil {
		if strings.TrimSpace(rawHome) == "" && basePath == "" {
			fallbackRoot := os.TempDir()
			if uh, uerr := os.UserHomeDir(); uerr == nil && uh != "" {
				fallbackRoot = filepath.Join(uh, ".tokendos", "accounts")
			} else {
				fallbackRoot = filepath.Join(fallbackRoot, "tokendos-accounts")
			}
			target = filepath.Join(fallbackRoot, slotID)
			if err2 := os.MkdirAll(target, 0o700); err2 != nil {
				return "", fmt.Errorf("创建槽位隔离目录 %s 失败: %w", target, err2)
			}
		} else {
			return "", fmt.Errorf("创建槽位隔离目录 %s 失败: %w", target, err)
		}
	}
	return target, nil
}

// GenerateAuthURL 已全面停用第三方 OAuth PKCE 登录，避免冒用官方客户端 ClientID 触发各厂商风控与条款违规
func (m *Manager) GenerateAuthURL(req AuthUrlRequest) (AuthUrlResponse, error) {
	provider, err := normalizeProvider(req.Provider)
	if err != nil {
		return AuthUrlResponse{}, err
	}
	switch provider {
	case ProviderCodex:
		return AuthUrlResponse{}, errors.New("Codex 不再支持第三方 OAuth PKCE 换票（避免冒用官方 ClientID 触发风控），请改用 device_auth（官方 codex login --device-auth）、cli_login、codex_session 或 api_key")
	case ProviderClaude:
		return AuthUrlResponse{}, errors.New("Claude 不再支持第三方 OAuth PKCE 换票（Anthropic 条款禁止第三方中介 claude.ai 凭据），请改用 cli_login（官方 claude auth login）或 api_key")
	case ProviderAntigravity:
		return AuthUrlResponse{}, errors.New("Antigravity 不再支持第三方 OAuth PKCE 登录（避免触发条款 6(a) 凭据风控），请改用 cli_login（官方 agy 远程登录）、refresh_token（纯离线写入本地令牌）、gemini_api_key 或 adc")
	default:
		return AuthUrlResponse{}, fmt.Errorf("不支持的 provider %q", provider)
	}
}

// ExchangeCode 已全面停用第三方 OAuth 授权码交换
func (m *Manager) ExchangeCode(ctx context.Context, req AuthExchangeRequest) (AuthCredentialResult, error) {
	_ = ctx
	_ = req
	return AuthCredentialResult{}, errors.New("已全面停用第三方 OAuth PKCE 授权码交换，请直接使用官方 CLI 登录 (cli_login / device_auth) 或官方 API Key")
}

// ImportCredential 执行合规本地凭据写入（codex_session / api_key / Antigravity 离线 refresh_token / gemini_api_key / adc），
// 严格拒绝任何第三方 Refresh Token 外部换票、Mobile RT、Cookie 交换或 PAT 外部校验。
func (m *Manager) ImportCredential(ctx context.Context, req AuthImportRequest) (AuthCredentialResult, error) {
	_ = ctx
	provider, err := normalizeProvider(req.Provider)
	if err != nil {
		return AuthCredentialResult{}, err
	}
	homeDir, err := m.resolveSlotHome(req.SlotID, req.HomeDir)
	if err != nil {
		return AuthCredentialResult{}, err
	}
	slotID := strings.TrimSpace(req.SlotID)
	method := strings.ToLower(strings.TrimSpace(req.Method))

	switch provider {
	case ProviderCodex:
		switch method {
		case "refresh_token", "rt", "mobile_refresh_token", "mobile_rt", "codex_pat", "pat", "manual":
			return AuthCredentialResult{}, fmt.Errorf("Codex 不再支持 %q 外部 OAuth 换票（避免冒用桌面/移动端 ClientID 触发条款风控），请改用 device_auth（codex login --device-auth）、cli_login、codex_session（导入官方 auth.json）或 api_key", req.Method)
		case "codex_session", "session":
			content := strings.TrimSpace(req.Content)
			if content == "" {
				content = strings.TrimSpace(req.AccessToken)
			}
			return importCodexSession(slotID, homeDir, content)
		case "api_key", "openai_api_key":
			apiKey := strings.TrimSpace(req.APIKey)
			if apiKey == "" {
				apiKey = strings.TrimSpace(req.Content)
			}
			return saveCodexAPIKey(slotID, homeDir, apiKey)
		default:
			return AuthCredentialResult{}, fmt.Errorf("Codex 不支持授权方式 %q（仅支持 device_auth, cli_login, codex_session, api_key）", req.Method)
		}

	case ProviderClaude:
		switch method {
		case "refresh_token", "rt", "cookie", "session_key", "manual":
			return AuthCredentialResult{}, fmt.Errorf("Claude 不再支持 %q 外部凭据换票（Anthropic 条款禁止第三方收集/中介 claude.ai Cookie 或 OAuth Token），个人订阅请改用 cli_login（官方 claude auth login），按量通道请改用 api_key", req.Method)
		case "api_key", "anthropic_api_key":
			apiKey := strings.TrimSpace(req.APIKey)
			if apiKey == "" {
				apiKey = strings.TrimSpace(req.Content)
			}
			return saveClaudeAPIKey(slotID, homeDir, apiKey)
		default:
			return AuthCredentialResult{}, fmt.Errorf("Claude 不支持授权方式 %q（仅支持 cli_login, api_key）", req.Method)
		}

	case ProviderAntigravity:
		switch method {
		case "manual":
			return AuthCredentialResult{}, errors.New("Antigravity 不再支持第三方 OAuth PKCE 登录（避免触发条款 6(a) 凭据风控），请改用 cli_login（官方 agy 远程登录）、refresh_token（纯离线写入本地令牌）、gemini_api_key 或 adc")
		case "refresh_token", "rt":
			rawInput := strings.TrimSpace(req.RefreshToken)
			if rawInput == "" {
				rawInput = strings.TrimSpace(req.Content)
			}
			return importAntigravityRefreshToken(slotID, homeDir, rawInput)
		case "gemini_api_key", "api_key":
			apiKey := strings.TrimSpace(req.APIKey)
			if apiKey == "" {
				apiKey = strings.TrimSpace(req.Content)
			}
			return saveAntigravityGeminiAPIKey(slotID, homeDir, apiKey)
		case "adc":
			proj := strings.TrimSpace(req.ProjectID)
			if proj == "" {
				proj = strings.TrimSpace(req.Content)
			}
			return saveAntigravityADC(slotID, homeDir, proj)
		default:
			return AuthCredentialResult{}, fmt.Errorf("Antigravity 不支持授权方式 %q（仅支持 cli_login, refresh_token, gemini_api_key, adc）", req.Method)
		}
	}

	return AuthCredentialResult{}, fmt.Errorf("不支持的 provider %q", provider)
}

// --- Codex 本地合规凭据写入（导入官方 auth.json / OPENAI_API_KEY） ---

func importCodexSession(slotID, homeDir, content string) (AuthCredentialResult, error) {
	trimmed := strings.TrimSpace(content)
	if trimmed == "" {
		return AuthCredentialResult{}, errors.New("请输入本机 codex login 生成的 ~/.codex/auth.json 内容")
	}

	var accessToken, refreshToken, idToken, email, planType, accountID, apiKey string

	if strings.HasPrefix(trimmed, "{") {
		var raw map[string]any
		if err := json.Unmarshal([]byte(trimmed), &raw); err != nil {
			return AuthCredentialResult{}, fmt.Errorf("解析 Codex auth.json 失败: %w", err)
		}
		apiKey = firstString(raw, "OPENAI_API_KEY", "openai_api_key", "api_key")
		if tokensObj, ok := raw["tokens"].(map[string]any); ok {
			accessToken = firstString(tokensObj, "access_token", "accessToken")
			refreshToken = firstString(tokensObj, "refresh_token", "refreshToken")
			idToken = firstString(tokensObj, "id_token", "idToken")
			accountID = firstString(tokensObj, "account_id", "accountId")
		}
		if accessToken == "" {
			accessToken = firstString(raw, "access_token", "accessToken", "token")
		}
		if refreshToken == "" {
			refreshToken = firstString(raw, "refresh_token", "refreshToken")
		}
		if idToken == "" {
			idToken = firstString(raw, "id_token", "idToken")
		}
		if accountID == "" {
			accountID = firstString(raw, "chatgpt_account_id", "chatgptAccountId", "account_id", "accountId")
		}
		email = firstString(raw, "email")
		planType = firstString(raw, "plan_type", "planType")
	} else {
		firstLine := strings.TrimSpace(strings.Split(trimmed, "\n")[0])
		accessToken = firstLine
	}

	if accessToken == "" && refreshToken == "" && apiKey != "" {
		return saveCodexAPIKey(slotID, homeDir, apiKey)
	}
	if accessToken == "" {
		return AuthCredentialResult{}, errors.New("auth.json 中缺少有效的 access_token")
	}

	em1, pl1, acc1, exp1 := extractOpenAIJWTClaims(accessToken)
	em2, pl2, acc2, exp2 := extractOpenAIJWTClaims(idToken)
	if email == "" {
		if em1 != "" {
			email = em1
		} else {
			email = em2
		}
	}
	if planType == "" {
		if pl1 != "" {
			planType = pl1
		} else {
			planType = pl2
		}
	}
	if accountID == "" {
		if acc1 != "" {
			accountID = acc1
		} else {
			accountID = acc2
		}
	}
	expUnix := exp1
	if expUnix == 0 {
		expUnix = exp2
	}
	// 无 refresh_token 时检查 access_token 是否已过期；含官方 refresh_token 时允许由官方 codex CLI 启动后自行续期
	if refreshToken == "" && expUnix > 0 && time.Now().Unix() > expUnix+120 {
		return AuthCredentialResult{}, errors.New("access_token 已过期且缺少 refresh_token，请在本机重新执行 codex login 后导出 auth.json")
	}

	expiresAt := ""
	if expUnix > 0 {
		expiresAt = time.Unix(expUnix, 0).UTC().Format(time.RFC3339)
	}

	credPath, err := writeCodexAuthFile(homeDir, idToken, accessToken, refreshToken, accountID)
	if err != nil {
		return AuthCredentialResult{}, err
	}

	return AuthCredentialResult{
		OK:             true,
		Provider:       ProviderCodex,
		Method:         "codex_session",
		SlotID:         slotID,
		HomeDir:        homeDir,
		Email:          email,
		PlanType:       planType,
		ExpiresAt:      expiresAt,
		CredentialPath: credPath,
		Note:           CodexAuthNote,
	}, nil
}

func saveCodexAPIKey(slotID, homeDir, apiKey string) (AuthCredentialResult, error) {
	key := strings.TrimSpace(apiKey)
	if key == "" {
		return AuthCredentialResult{}, errors.New("请输入有效的 OPENAI_API_KEY")
	}
	codexDir := filepath.Join(homeDir, ".codex")
	if err := os.MkdirAll(codexDir, 0o700); err != nil {
		return AuthCredentialResult{}, err
	}
	targetPath := filepath.Join(codexDir, "auth.json")
	payload := map[string]any{
		"auth_mode":      "apikey",
		"OPENAI_API_KEY": key,
		"tokens":         nil,
		"last_refresh":   time.Now().UTC().Format(time.RFC3339),
	}
	if err := writeJSONAtomic0600(targetPath, payload); err != nil {
		return AuthCredentialResult{}, err
	}
	RemoveCredentialBackup(targetPath)
	return AuthCredentialResult{
		OK:             true,
		Provider:       ProviderCodex,
		Method:         "api_key",
		SlotID:         slotID,
		HomeDir:        homeDir,
		Email:          "openai-api-key",
		PlanType:       "openai_api_key",
		ExpiresAt:      "",
		CredentialPath: targetPath,
		Note:           CodexAuthNote,
	}, nil
}

func writeCodexAuthFile(homeDir, idToken, accessToken, refreshToken, accountID string) (string, error) {
	codexDir := filepath.Join(homeDir, ".codex")
	if err := os.MkdirAll(codexDir, 0o700); err != nil {
		return "", err
	}
	targetPath := filepath.Join(codexDir, "auth.json")

	tokensMap := map[string]any{
		"id_token":      nullableString(idToken),
		"access_token":  accessToken,
		"refresh_token": nullableString(refreshToken),
		"account_id":    nullableString(accountID),
	}
	payload := map[string]any{
		"auth_mode":      "chatgpt",
		"OPENAI_API_KEY": nil,
		"tokens":         tokensMap,
		"last_refresh":   time.Now().UTC().Format(time.RFC3339),
	}

	if err := writeJSONAtomic0600(targetPath, payload); err != nil {
		return "", err
	}
	if strings.TrimSpace(refreshToken) != "" {
		if raw, rerr := os.ReadFile(targetPath); rerr == nil && len(raw) > 0 {
			UpdateCredentialBackup(targetPath, raw)
		}
	} else {
		RemoveCredentialBackup(targetPath)
	}
	return targetPath, nil
}

// --- Claude 官方按量 API Key 落盘（个人订阅仅由官方 claude auth login 在独立 CLAUDE_CONFIG_DIR 管理） ---

func saveClaudeAPIKey(slotID, homeDir, apiKey string) (AuthCredentialResult, error) {
	key := strings.TrimSpace(apiKey)
	if key == "" {
		return AuthCredentialResult{}, errors.New("请输入有效的 ANTHROPIC_API_KEY")
	}
	claudeDir := filepath.Join(homeDir, ".claude")
	if err := os.MkdirAll(claudeDir, 0o700); err != nil {
		return AuthCredentialResult{}, err
	}

	settingsPath := filepath.Join(claudeDir, "settings.json")
	settings := map[string]any{}
	if raw, err := os.ReadFile(settingsPath); err == nil && len(raw) > 0 {
		_ = json.Unmarshal(raw, &settings)
	}
	envMap, ok := settings["env"].(map[string]any)
	if !ok || envMap == nil {
		envMap = map[string]any{}
	}
	envMap["ANTHROPIC_API_KEY"] = key
	settings["env"] = envMap
	if err := writeJSONAtomic0600(settingsPath, settings); err != nil {
		return AuthCredentialResult{}, err
	}

	// 若 <slot_home>/.claude.json 不存在，写入 {"hasCompletedOnboarding":true} 跳过首次交互向导
	claudeJSONPath := filepath.Join(homeDir, ".claude.json")
	if _, err := os.Stat(claudeJSONPath); os.IsNotExist(err) {
		_ = writeJSONAtomic0600(claudeJSONPath, map[string]any{
			"hasCompletedOnboarding": true,
		})
	}

	return AuthCredentialResult{
		OK:             true,
		Provider:       ProviderClaude,
		Method:         "api_key",
		SlotID:         slotID,
		HomeDir:        homeDir,
		Email:          "anthropic-api-key",
		PlanType:       "anthropic_api_key",
		ExpiresAt:      "",
		CredentialPath: settingsPath,
		Note:           ClaudeAuthNote,
	}, nil
}

// --- Antigravity 商业/按量模式落盘（gemini_api_key / adc）与纯离线 RT 写入（refresh_token） ---

type parsedAgyRTInput struct {
	RefreshToken string
	AccessToken  string
	TokenType    string
	AuthMethod   string
	IDToken      string
	IDTokenEmail string
	Email        string
	Unified      bool
	Expiry       time.Time
}

func importAntigravityRefreshToken(slotID, homeDir, rawInput string) (AuthCredentialResult, error) {
	parsed, err := parseAntigravityRefreshTokenInput(rawInput)
	if err != nil {
		return AuthCredentialResult{}, err
	}

	agyDir := filepath.Join(homeDir, ".gemini", "antigravity-cli")
	if err := os.MkdirAll(agyDir, 0o700); err != nil {
		return AuthCredentialResult{}, err
	}

	// 1. 仅写入官方 agy CLI 读取的 antigravity-oauth-token(-unified)，不发起任何外部 OAuth HTTP 请求
	idEmail := parsed.IDTokenEmail
	if idEmail == "" {
		idEmail = parsed.Email
	}
	if err := WriteAgyTokenFileWithMeta(homeDir, parsed.AccessToken, parsed.RefreshToken, parsed.TokenType, parsed.Expiry, parsed.AuthMethod, parsed.IDToken, idEmail, parsed.Unified); err != nil {
		return AuthCredentialResult{}, err
	}

	// 2. 若之前是 gemini_api_key 模式，清掉 settings.json 中的 modelProvider；不存在则初始化默认权限
	settingsPath := filepath.Join(agyDir, "settings.json")
	if raw, err := os.ReadFile(settingsPath); err == nil {
		settings := map[string]any{}
		if json.Unmarshal(raw, &settings) == nil {
			if _, hasMP := settings["modelProvider"]; hasMP {
				delete(settings, "modelProvider")
				if werr := writeJSONAtomic0600(settingsPath, settings); werr != nil {
					return AuthCredentialResult{}, werr
				}
			}
		}
	} else if os.IsNotExist(err) {
		_ = writeJSONAtomic0600(settingsPath, map[string]any{
			"toolPermission": "always-proceed",
		})
	}

	// 3. 清理可能冲突的 gemini_api_key / adc 覆盖文件，且严禁在 oauth_credentials.json 落盘任何 OAuth Token
	credPath := filepath.Join(agyDir, "oauth_credentials.json")
	if parsed.Email != "" {
		if err := writeJSONAtomic0600(credPath, map[string]any{
			"email": parsed.Email,
		}); err != nil {
			return AuthCredentialResult{}, err
		}
	} else {
		_ = os.Remove(credPath)
	}

	expiresAt := ""
	if parsed.AccessToken != "" && !parsed.Expiry.IsZero() && parsed.Expiry.After(time.Now().UTC()) {
		expiresAt = parsed.Expiry.UTC().Format(time.RFC3339)
	}

	return AuthCredentialResult{
		OK:             true,
		Provider:       ProviderAntigravity,
		Method:         "refresh_token",
		SlotID:         slotID,
		HomeDir:        homeDir,
		Email:          parsed.Email,
		PlanType:       "consumer_rt",
		ExpiresAt:      expiresAt,
		CredentialPath: ActiveAgyTokenFilePath(homeDir),
		Note:           AntigravityKeyringNote,
	}, nil
}

func parseAntigravityRefreshTokenInput(rawInput string) (parsedAgyRTInput, error) {
	trimmed := strings.TrimSpace(rawInput)
	if trimmed == "" {
		return parsedAgyRTInput{}, errors.New("请输入 Antigravity Refresh Token（1//...）或 antigravity-oauth-token JSON")
	}

	var out parsedAgyRTInput
	if strings.HasPrefix(trimmed, "{") || strings.HasPrefix(trimmed, "[") {
		var doc map[string]any
		if strings.HasPrefix(trimmed, "[") {
			var arr []map[string]any
			if err := json.Unmarshal([]byte(trimmed), &arr); err != nil {
				return parsedAgyRTInput{}, fmt.Errorf("解析 Antigravity 凭据 JSON 失败: %w", err)
			}
			if len(arr) == 0 {
				return parsedAgyRTInput{}, errors.New("JSON 数组为空，缺少 refresh_token")
			}
			if len(arr) > 1 {
				return parsedAgyRTInput{}, errors.New("检测到多账号 JSON，请每次只为单个隔离槽位导入一条账号凭据（一账号一槽位一代理）")
			}
			doc = arr[0]
		} else {
			if err := json.Unmarshal([]byte(trimmed), &doc); err != nil {
				return parsedAgyRTInput{}, fmt.Errorf("解析 Antigravity 凭据 JSON 失败: %w", err)
			}
		}
		if accs, ok := doc["accounts"].([]any); ok {
			if len(accs) == 0 {
				return parsedAgyRTInput{}, errors.New("JSON 中 accounts 数组为空")
			}
			if len(accs) > 1 {
				return parsedAgyRTInput{}, errors.New("检测到多账号导出 JSON，请每次只为单个隔离槽位导入一条账号凭据（一账号一槽位一代理）")
			}
			if single, ok := accs[0].(map[string]any); ok {
				doc = single
			}
		}

		extractFromMap := func(m map[string]any) {
			if m == nil {
				return
			}
			if out.RefreshToken == "" {
				out.RefreshToken = firstString(m, "refresh_token", "refreshToken", "rt")
			}
			if out.AccessToken == "" {
				out.AccessToken = firstString(m, "access_token", "accessToken")
			}
			if out.TokenType == "" {
				out.TokenType = firstString(m, "token_type", "tokenType")
			}
			if out.AuthMethod == "" {
				out.AuthMethod = firstString(m, "auth_method", "authMethod")
			}
			if out.IDToken == "" {
				out.IDToken = firstString(m, "id_token", "idToken")
			}
			if out.IDTokenEmail == "" {
				out.IDTokenEmail = firstString(m, "id_token_email", "idTokenEmail")
			}
			if out.Email == "" {
				out.Email = firstString(m, "email", "id_token_email", "idTokenEmail", "user_email", "userEmail")
			}
			if u, ok := m["unified"].(bool); ok && u {
				out.Unified = true
			}
			if out.Expiry.IsZero() {
				out.Expiry = parseExpiryValue(m["expiry"])
				if out.Expiry.IsZero() {
					out.Expiry = parseExpiryValue(m["expires_at"])
				}
			}
		}

		if tokObj, ok := doc["token"].(map[string]any); ok {
			extractFromMap(tokObj)
		}
		if credsObj, ok := doc["credentials"].(map[string]any); ok {
			extractFromMap(credsObj)
		}
		extractFromMap(doc)
		if out.Email == "" && out.IDToken != "" {
			if em, _, _, _ := extractOpenAIJWTClaims(out.IDToken); em != "" {
				out.Email = em
			}
		}
		if out.RefreshToken == "" {
			return parsedAgyRTInput{}, errors.New("JSON 中未找到有效的 refresh_token 字段")
		}
	} else {
		lines := strings.Split(strings.ReplaceAll(trimmed, "\r\n", "\n"), "\n")
		nonEmpty := make([]string, 0, len(lines))
		for _, line := range lines {
			if s := strings.TrimSpace(line); s != "" {
				nonEmpty = append(nonEmpty, s)
			}
		}
		if len(nonEmpty) > 1 {
			return parsedAgyRTInput{}, errors.New("检测到多行内容，请每次仅为一个隔离槽位导入一条 Refresh Token（建议一账号配一个独立住宅代理）")
		}
		rt := stripWrappedQuotes(nonEmpty[0])
		lowerRT := strings.ToLower(rt)
		switch {
		case strings.HasPrefix(lowerRT, "refresh_token="):
			rt = stripWrappedQuotes(strings.TrimSpace(rt[len("refresh_token="):]))
		case strings.HasPrefix(lowerRT, "refresh_token:"):
			rt = stripWrappedQuotes(strings.TrimSpace(rt[len("refresh_token:"):]))
		}
		if strings.Contains(rt, "%") {
			if unescaped, uerr := url.QueryUnescape(rt); uerr == nil && strings.TrimSpace(unescaped) != "" {
				rt = strings.TrimSpace(unescaped)
			}
		}
		out.RefreshToken = rt
	}

	rt := strings.TrimSpace(out.RefreshToken)
	if err := validateAntigravityRefreshTokenString(rt); err != nil {
		return parsedAgyRTInput{}, err
	}
	out.RefreshToken = rt
	return out, nil
}

func validateAntigravityRefreshTokenString(rt string) error {
	if rt == "" {
		return errors.New("refresh_token 不能为空")
	}
	if strings.ContainsAny(rt, " \t\r\n") {
		return errors.New("Refresh Token 格式无效：不能包含空格或换行")
	}
	switch {
	case strings.HasPrefix(rt, "AIza"):
		return errors.New("检测到 Gemini API Key（AIza...），请改选「Gemini API Key」授权方式")
	case strings.HasPrefix(rt, "sk-"):
		return errors.New("检测到 API Key（sk-...），请检查所选引擎或改选对应 API Key 模式")
	case strings.HasPrefix(rt, "ya29."):
		return errors.New("检测到短期 Google Access Token（ya29...），无法持久刷新，请粘贴 Refresh Token（通常以 1// 开头）")
	case strings.HasPrefix(rt, "4/"):
		return errors.New("检测到一次性授权码（4/...），请改为粘贴 Refresh Token（通常以 1// 开头）")
	case strings.Contains(rt, "@"):
		return errors.New("检测到邮箱地址而非 Refresh Token，请粘贴以 1// 开头的 Refresh Token")
	}
	return nil
}

func stripWrappedQuotes(s string) string {
	s = strings.TrimSpace(s)
	if len(s) >= 2 {
		if (s[0] == '"' && s[len(s)-1] == '"') || (s[0] == '\'' && s[len(s)-1] == '\'') {
			return strings.TrimSpace(s[1 : len(s)-1])
		}
	}
	return s
}

func parseExpiryValue(raw any) time.Time {
	switch v := raw.(type) {
	case string:
		s := strings.TrimSpace(v)
		if s == "" {
			return time.Time{}
		}
		if t, err := time.Parse(time.RFC3339Nano, s); err == nil {
			return t.UTC()
		}
		if t, err := time.Parse(time.RFC3339, s); err == nil {
			return t.UTC()
		}
		if n, err := strconv.ParseInt(s, 10, 64); err == nil {
			return unixNumberToTime(n)
		}
	case float64:
		return unixNumberToTime(int64(v))
	case int64:
		return unixNumberToTime(v)
	}
	return time.Time{}
}

func unixNumberToTime(n int64) time.Time {
	if n <= 0 {
		return time.Time{}
	}
	if n >= 1_000_000_000_000 {
		return time.UnixMilli(n).UTC()
	}
	return time.Unix(n, 0).UTC()
}

func saveAntigravityGeminiAPIKey(slotID, homeDir, apiKey string) (AuthCredentialResult, error) {
	key := strings.TrimSpace(apiKey)
	if key == "" {
		return AuthCredentialResult{}, errors.New("请输入有效的 GEMINI_API_KEY")
	}
	agyDir := filepath.Join(homeDir, ".gemini", "antigravity-cli")
	if err := os.MkdirAll(agyDir, 0o700); err != nil {
		return AuthCredentialResult{}, err
	}

	// 1. 写入 <slot_home>/.gemini/antigravity-cli/settings.json 设置 modelProvider: "gemini"
	settingsPath := filepath.Join(agyDir, "settings.json")
	settings := map[string]any{}
	if raw, err := os.ReadFile(settingsPath); err == nil {
		_ = json.Unmarshal(raw, &settings)
	}
	settings["modelProvider"] = "gemini"
	if err := writeJSONAtomic0600(settingsPath, settings); err != nil {
		return AuthCredentialResult{}, err
	}

	// 2. 写入 <slot_home>/.gemini/antigravity-cli/oauth_credentials.json 供引擎自动注入 GEMINI_API_KEY
	credPath := filepath.Join(agyDir, "oauth_credentials.json")
	credPayload := map[string]any{
		"platform":       "ANTIGRAVITY",
		"auth_method":    "gemini_api_key",
		"model_provider": "gemini",
		"gemini_api_key": key,
		"updated_at":     time.Now().UTC().Format(time.RFC3339),
		"note":           AntigravityKeyringNote,
	}
	if err := writeJSONAtomic0600(credPath, credPayload); err != nil {
		return AuthCredentialResult{}, err
	}

	return AuthCredentialResult{
		OK:             true,
		Provider:       ProviderAntigravity,
		Method:         "gemini_api_key",
		SlotID:         slotID,
		HomeDir:        homeDir,
		Email:          "gemini-api-key",
		PlanType:       "gemini_api_key",
		ExpiresAt:      "",
		CredentialPath: credPath,
		Note:           AntigravityKeyringNote,
	}, nil
}

func saveAntigravityADC(slotID, homeDir, projectID string) (AuthCredentialResult, error) {
	proj := strings.TrimSpace(projectID)
	if proj == "" {
		return AuthCredentialResult{}, errors.New("请输入 GCP project_id")
	}
	agyDir := filepath.Join(homeDir, ".gemini", "antigravity-cli")
	if err := os.MkdirAll(agyDir, 0o700); err != nil {
		return AuthCredentialResult{}, err
	}

	credPath := filepath.Join(agyDir, "oauth_credentials.json")
	credPayload := map[string]any{
		"platform":    "ANTIGRAVITY",
		"auth_method": "adc",
		"adc_enabled": true,
		"project_id":  proj,
		"updated_at":  time.Now().UTC().Format(time.RFC3339),
		"note":        AntigravityKeyringNote,
	}
	if err := writeJSONAtomic0600(credPath, credPayload); err != nil {
		return AuthCredentialResult{}, err
	}

	settingsPath := filepath.Join(agyDir, "settings.json")
	if _, err := os.Stat(settingsPath); os.IsNotExist(err) {
		_ = writeJSONAtomic0600(settingsPath, map[string]any{
			"toolPermission": "always-proceed",
		})
	}

	return AuthCredentialResult{
		OK:             true,
		Provider:       ProviderAntigravity,
		Method:         "adc",
		SlotID:         slotID,
		HomeDir:        homeDir,
		Email:          "adc:" + proj,
		PlanType:       "adc",
		ExpiresAt:      "",
		CredentialPath: credPath,
		Note:           AntigravityKeyringNote,
	}, nil
}

// --- 通用辅助函数 ---

func extractOpenAIJWTClaims(jwtStr string) (email, planType, accountID string, expUnix int64) {
	parts := strings.Split(strings.TrimSpace(jwtStr), ".")
	if len(parts) != 3 {
		return "", "", "", 0
	}
	payloadBytes, err := base64.RawURLEncoding.DecodeString(parts[1])
	if err != nil {
		// 兼容带 padding 的 base64url
		payloadBytes, err = base64.URLEncoding.DecodeString(parts[1])
		if err != nil {
			return "", "", "", 0
		}
	}
	var claims map[string]any
	if err := json.Unmarshal(payloadBytes, &claims); err != nil {
		return "", "", "", 0
	}
	email = firstString(claims, "email")
	planType = firstString(claims, "plan_type", "chatgpt_plan_type")
	accountID = firstString(claims, "chatgpt_account_id", "account_id")
	if authObj, ok := claims["https://api.openai.com/auth"].(map[string]any); ok {
		if email == "" {
			email = firstString(authObj, "email")
		}
		if planType == "" {
			planType = firstString(authObj, "chatgpt_plan_type", "plan_type")
		}
		if accountID == "" {
			accountID = firstString(authObj, "chatgpt_account_id", "account_id")
		}
	}
	if expVal, ok := claims["exp"].(float64); ok && expVal > 0 {
		expUnix = int64(expVal)
	}
	return email, planType, accountID, expUnix
}

func firstString(m map[string]any, keys ...string) string {
	for _, k := range keys {
		if v, ok := m[k]; ok && v != nil {
			if s, ok := v.(string); ok && strings.TrimSpace(s) != "" {
				return strings.TrimSpace(s)
			}
		}
	}
	return ""
}

func nullableString(s string) any {
	if strings.TrimSpace(s) == "" {
		return nil
	}
	return strings.TrimSpace(s)
}

func writeJSONAtomic0600(targetPath string, payload any) error {
	data, err := json.MarshalIndent(payload, "", "  ")
	if err != nil {
		return err
	}
	data = append(data, '\n')
	return writeBytesAtomic0600(targetPath, data)
}
