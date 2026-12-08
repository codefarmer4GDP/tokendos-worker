package discovery

import (
	"fmt"
	"net/url"
	"strconv"
	"strings"
	"time"

	"github.com/codefarmer4GDP/tokendos-worker/internal/config"
)

const (
	sub2apiDataType    = "sub2api-data"
	sub2apiDataVersion = 1
)

// Sub2APIDataPayload 兼容标准 sub2api-data 备份/导入格式
type Sub2APIDataPayload struct {
	Type       string               `json:"type"`
	Version    int                  `json:"version"`
	ExportedAt string               `json:"exported_at"`
	Proxies    []Sub2APIDataProxy   `json:"proxies"`
	Accounts   []Sub2APIDataAccount `json:"accounts"`
}

// Sub2APIDataProxy 对齐 sub2api DataProxy 结构
type Sub2APIDataProxy struct {
	ProxyKey string `json:"proxy_key"`
	Name     string `json:"name"`
	Protocol string `json:"protocol"`
	Host     string `json:"host"`
	Port     int    `json:"port"`
	Username string `json:"username,omitempty"`
	Password string `json:"password,omitempty"`
	Status   string `json:"status"`
}

// Sub2APIDataAccount 对齐 sub2api DataAccount 结构（管理员显式导出包含完整凭据，便于跨实例导入）
type Sub2APIDataAccount struct {
	Name        string         `json:"name"`
	Notes       *string        `json:"notes,omitempty"`
	Platform    string         `json:"platform"`
	Type        string         `json:"type"`
	Credentials map[string]any `json:"credentials"`
	Extra       map[string]any `json:"extra,omitempty"`
	ProxyKey    *string        `json:"proxy_key,omitempty"`
	Concurrency int            `json:"concurrency"`
	Priority    int            `json:"priority"`
}

// BuildSub2APIExport 将指定账号及其专属代理与本地凭据打包为 sub2api-data JSON 结构
func BuildSub2APIExport(slots []config.SlotConfig, basePath string, includeProxies bool, quotaCache map[string]AccountQuotaSnapshot) Sub2APIDataPayload {
	payload := Sub2APIDataPayload{
		Type:       sub2apiDataType,
		Version:    sub2apiDataVersion,
		ExportedAt: time.Now().UTC().Format(time.RFC3339),
		Proxies:    []Sub2APIDataProxy{},
		Accounts:   make([]Sub2APIDataAccount, 0, len(slots)),
	}

	proxySeen := make(map[string]bool)

	for _, sc := range slots {
		var proxyKey *string
		if includeProxies {
			if px, ok := parseProxyForExport(sc.ProxyURL, sc); ok {
				if !proxySeen[px.ProxyKey] {
					proxySeen[px.ProxyKey] = true
					payload.Proxies = append(payload.Proxies, px)
				}
				k := px.ProxyKey
				proxyKey = &k
			}
		}

		cachedQuota := quotaCache[sc.SlotID]
		platform, accType, creds, credEmail := extractExportCredentials(sc, basePath, cachedQuota)

		name := strings.TrimSpace(sc.Name)
		if name == "" {
			name = strings.TrimSpace(credEmail)
		}
		if name == "" {
			name = strings.TrimSpace(cachedQuota.Email)
		}
		if name == "" {
			name = sc.SlotID
		}

		extra := map[string]any{
			"worker_slot_id":   sc.SlotID,
			"engine_type":      sc.EngineType,
			"soft_cap_percent": sc.SoftCapPercent,
		}
		if len(sc.Models) > 0 {
			extra["models"] = sc.Models
		}
		if cachedQuota.PlanTier != "" {
			extra["plan_tier"] = cachedQuota.PlanTier
		}

		conc := sc.MaxConcurrency
		if conc <= 0 {
			conc = 1
		}

		payload.Accounts = append(payload.Accounts, Sub2APIDataAccount{
			Name:        name,
			Platform:    platform,
			Type:        accType,
			Credentials: creds,
			Extra:       extra,
			ProxyKey:    proxyKey,
			Concurrency: conc,
			Priority:    50,
		})
	}

	return payload
}

func parseProxyForExport(raw string, sc config.SlotConfig) (Sub2APIDataProxy, bool) {
	trimmed := strings.TrimSpace(raw)
	if trimmed == "" || strings.EqualFold(trimmed, "direct") {
		return Sub2APIDataProxy{}, false
	}
	u, err := url.Parse(trimmed)
	if err != nil || u.Hostname() == "" {
		return Sub2APIDataProxy{}, false
	}
	proto := strings.ToLower(strings.TrimSpace(u.Scheme))
	switch proto {
	case "http", "https", "socks5", "socks5h":
	default:
		return Sub2APIDataProxy{}, false
	}
	port := 0
	if pStr := strings.TrimSpace(u.Port()); pStr != "" {
		if p, err := strconv.Atoi(pStr); err == nil {
			port = p
		}
	}
	if port <= 0 {
		switch proto {
		case "https":
			port = 443
		case "socks5", "socks5h":
			port = 1080
		default:
			port = 80
		}
	}
	host := strings.TrimSpace(u.Hostname())
	var user, pass string
	if u.User != nil {
		user = u.User.Username()
		pass, _ = u.User.Password()
	}
	key := fmt.Sprintf("%s|%s|%d|%s|%s", proto, host, port, strings.TrimSpace(user), strings.TrimSpace(pass))
	pName := strings.TrimSpace(sc.Name)
	if pName == "" {
		pName = sc.SlotID
	}
	return Sub2APIDataProxy{
		ProxyKey: key,
		Name:     pName + "-proxy",
		Protocol: proto,
		Host:     host,
		Port:     port,
		Username: user,
		Password: pass,
		Status:   "active",
	}, true
}

func extractExportCredentials(sc config.SlotConfig, basePath string, cachedQuota AccountQuotaSnapshot) (platform, accType string, creds map[string]any, email string) {
	dirs := candidateHomeDirs(sc.HomeDir, sc.SlotID, basePath)
	engineType := strings.ToUpper(strings.TrimSpace(sc.EngineType))

	switch engineType {
	case config.EngineAntigravityCLI:
		if cred, ok := loadAntigravityCred(dirs); ok {
			em := strings.TrimSpace(cred.Email)
			if em == "" {
				em = strings.TrimSpace(cachedQuota.Email)
			}
			if cred.GeminiAPIKey != "" {
				return "gemini", "apikey", map[string]any{
					"api_key": cred.GeminiAPIKey,
				}, em
			}
			if cred.ADCEnabled {
				c := map[string]any{
					"auth_method": "adc",
					"adc_enabled": true,
				}
				if cred.ProjectID != "" {
					c["project_id"] = cred.ProjectID
				}
				if em != "" {
					c["email"] = em
				}
				return "antigravity", "adc", c, em
			}
			// 消费者 cli_login 凭据仅由官方 agy CLI 本地管理，严禁导出 OAuth Token 供外部直连（条款 6(a)）
			c := map[string]any{
				"auth_method": "cli_login",
			}
			if em != "" {
				c["email"] = em
			}
			return "antigravity", "cli_login", c, em
		}
		return "antigravity", "cli_login", map[string]any{"auth_method": "cli_login"}, ""

	case config.EngineClaudeCLI:
		if cred, ok := loadClaudeCred(dirs); ok {
			email = strings.TrimSpace(cred.Email)
			if email == "" {
				email = strings.TrimSpace(cachedQuota.Email)
			}
			if !cred.IsOAuth && cred.APIKey != "" {
				c := map[string]any{
					"api_key": cred.APIKey,
				}
				if cred.BaseURL != "" {
					c["base_url"] = cred.BaseURL
				}
				return "anthropic", "apikey", c, email
			}
			// 消费者 cli_login 凭据仅由官方 claude CLI 本地管理，严禁导出 OAuth Token 供外部转发
			c := map[string]any{
				"auth_method": "cli_login",
			}
			if email != "" {
				c["email"] = email
			}
			if cred.SubscriptionType != "" {
				c["subscription_type"] = cred.SubscriptionType
			}
			return "anthropic", "cli_login", c, email
		}
		return "anthropic", "cli_login", map[string]any{"auth_method": "cli_login"}, ""

	case config.EngineCodexAppServer:
		if cred, _, ok := loadCodexCred(dirs); ok {
			email = strings.TrimSpace(cred.Email)
			if email == "" {
				email = strings.TrimSpace(cachedQuota.Email)
			}
			if cred.OpenAIAPIKey != "" && cred.AccessToken == "" && cred.RefreshToken == "" {
				return "openai", "apikey", map[string]any{
					"api_key": cred.OpenAIAPIKey,
				}, email
			}
			// 消费者订阅凭据仅由官方 codex CLI 本地管理，严禁导出 OAuth Token 供外部共享或池化
			c := map[string]any{
				"auth_method": "cli_login",
			}
			if email != "" {
				c["email"] = email
			}
			planType := strings.TrimSpace(cred.PlanType)
			if planType == "" {
				planType = strings.TrimSpace(cachedQuota.PlanTier)
			}
			if planType != "" {
				c["plan_type"] = planType
			}
			return "openai", "cli_login", c, email
		}
		return "openai", "cli_login", map[string]any{"auth_method": "cli_login"}, ""

	default:
		plat := "openai"
		if strings.EqualFold(strings.TrimSpace(sc.UpstreamProtocol), "ANTHROPIC") {
			plat = "anthropic"
		}
		c := map[string]any{
			"api_key":  sc.UpstreamAPIKey,
			"base_url": sc.UpstreamBaseURL,
		}
		return plat, "apikey", c, ""
	}
}
