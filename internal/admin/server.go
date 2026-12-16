package admin

import (
	"context"
	"crypto/subtle"
	_ "embed"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net"
	"net/http"
	"strings"
	"time"

	"github.com/codefarmer4GDP/tokendos-worker/internal/auth"
	"github.com/codefarmer4GDP/tokendos-worker/internal/config"
	"github.com/codefarmer4GDP/tokendos-worker/internal/discovery"
	"github.com/codefarmer4GDP/tokendos-worker/internal/dispatch"
	"github.com/codefarmer4GDP/tokendos-worker/internal/egress"
	"github.com/codefarmer4GDP/tokendos-worker/internal/engine"
	"github.com/codefarmer4GDP/tokendos-worker/internal/engine/antigravity"
	"github.com/codefarmer4GDP/tokendos-worker/internal/httpapi"
	tdruntime "github.com/codefarmer4GDP/tokendos-worker/internal/runtime"
)

//go:embed ui.html
var embeddedUIHTML []byte

// Server 提供 127.0.0.1:9528 本地管理 API、Prometheus 指标与简体中文单页管理面板
type Server struct {
	listenAddr    string
	adminToken    string
	pool          *dispatch.Pool
	infSrv        *httpapi.Server
	loginMgr       *LoginSessionManager
	installMgr     *tdruntime.InstallManager
	runtimeUpdater *tdruntime.UpdateChecker
	authMgr        *auth.Manager
	discoverer    *discovery.Service
	quotaSvc      *discovery.QuotaService
	ipDiscoverer  *discovery.PublicIPService
	probeEndpoint string
	discoverHome  string
	httpSrv       *http.Server
	ln            net.Listener
}

func NewServer(listenAddr string, pool *dispatch.Pool, infSrv *httpapi.Server) *Server {
	if strings.TrimSpace(listenAddr) == "" {
		listenAddr = config.DefaultAdminListen
	}
	s := &Server{
		listenAddr:     listenAddr,
		pool:           pool,
		infSrv:         infSrv,
		loginMgr:       NewLoginSessionManager(),
		installMgr:     tdruntime.NewInstallManager(),
		runtimeUpdater: tdruntime.NewUpdateChecker(),
		authMgr:        auth.NewManager(),
		discoverer:     discovery.NewService(),
		quotaSvc:       discovery.NewQuotaService(),
		ipDiscoverer:   discovery.NewPublicIPService(),
	}
	s.syncRuntimeCheckDefaults()
	if s.installMgr != nil && s.runtimeUpdater != nil {
		s.installMgr.SetOnCompleted(func(snap tdruntime.InstallTaskSnapshot) {
			if strings.ToLower(strings.TrimSpace(snap.Status)) != "succeeded" {
				return
			}
			ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
			defer cancel()
			s.runtimeUpdater.RefreshLocal(ctx, s.discoverHome)
		})
	}
	if pool != nil {
		codexResolver := func(slot config.SlotConfig) (discovery.CodexRPCSession, bool) {
			sid := strings.TrimSpace(slot.SlotID)
			if sid == "" {
				return nil, false
			}
			eng, ok := pool.GetSlotEngine(sid)
			if !ok || eng == nil {
				return nil, false
			}
			rpcClient, ok := eng.(engine.CodexRPCClient)
			if !ok {
				return nil, false
			}
			return &borrowedCodexRPCSession{client: rpcClient}, true
		}
		if s.loginMgr != nil {
			s.loginMgr.SetOnSucceeded(func(snap LoginSessionSnapshot) {
				s.onSlotCredentialsUpdated(snap.SlotID)
			})
		}
		if s.quotaSvc != nil {
			s.quotaSvc.SetCodexRPCResolver(codexResolver)
			s.quotaSvc.SetAgyProcessSlotHook(antigravity.AcquireExternalAgySlot)
		}
		if s.discoverer != nil {
			s.discoverer.SetCodexRPCResolver(codexResolver)
		}
		if s.quotaSvc != nil {
			pool.SetOnSlotRateLimited(func(slotID string) {
				cfg, ok := pool.GetSlotConfig(slotID)
				if !ok || !cfg.Enabled ||
					strings.EqualFold(cfg.EngineType, config.EngineClaudeCLI) ||
					strings.EqualFold(cfg.EngineType, config.EngineHTTPPassthrough) {
					return
				}
				ctx, cancel := context.WithTimeout(context.Background(), 35*time.Second)
				defer cancel()
				snap := s.quotaSvc.QuerySlot(ctx, cfg, true)
				s.syncQuotaSnapshotToPool(snap)
			})
			pool.SetOnCodexRateLimits(func(slotID string, rawParams json.RawMessage) {
				cfg, ok := pool.GetSlotConfig(slotID)
				if !ok {
					return
				}
				if snap, updated := s.quotaSvc.IngestCodexRateLimitsNotification(slotID, cfg, rawParams); updated {
					s.syncQuotaSnapshotToPool(snap)
				}
			})
			pool.SetOnClaudeRateLimits(func(slotID string, rawInfo json.RawMessage) {
				cfg, ok := pool.GetSlotConfig(slotID)
				if !ok {
					return
				}
				if snap, updated := s.quotaSvc.IngestClaudeRateLimitsEvent(slotID, cfg, rawInfo); updated {
					s.syncQuotaSnapshotToPool(snap)
				}
			})
		}
	}
	return s
}

type borrowedCodexRPCSession struct {
	client engine.CodexRPCClient
}

func (b *borrowedCodexRPCSession) Call(ctx context.Context, method string, params any) (json.RawMessage, error) {
	return b.client.CallRPC(ctx, method, params)
}

func (b *borrowedCodexRPCSession) Close() error {
	return nil
}

// SetAdminToken 配置管理面可选访问口令（非空时对 /api/* 与 /metrics 强制校验）
func (s *Server) SetAdminToken(token string) {
	s.adminToken = strings.TrimSpace(token)
}

// LoginManager 返回本地 CLI OAuth 登录会话管理器（可供测试注入命令覆盖）
func (s *Server) LoginManager() *LoginSessionManager {
	return s.loginMgr
}

// InstallManager 返回终端运行时异步安装管理器（可供测试注入 mock runner）
func (s *Server) InstallManager() *tdruntime.InstallManager {
	return s.installMgr
}

// RuntimeUpdateChecker 返回终端运行时新版本定时检查器（可供测试注入 mock 端点）
func (s *Server) RuntimeUpdateChecker() *tdruntime.UpdateChecker {
	return s.runtimeUpdater
}

func (s *Server) syncRuntimeCheckDefaults() {
	if s.runtimeUpdater == nil || s.pool == nil {
		return
	}
	cfg := s.pool.ConfigSnapshot().RuntimeCheck
	s.runtimeUpdater.SetDefaults(cfg.EffectiveMirror(), cfg.ProxyURL, cfg.EffectiveIntervalSec())
}

// AuthManager 返回本地多方式 OAuth 与凭据物化管理器（可供测试覆盖 Endpoints）
func (s *Server) AuthManager() *auth.Manager {
	return s.authMgr
}

// ModelDiscoverer 返回实时模型发现服务（可供测试覆盖上游 Endpoints）
func (s *Server) ModelDiscoverer() *discovery.Service {
	return s.discoverer
}

// QuotaService 返回账号余量与配额查询服务（可供测试覆盖上游 Endpoints）
func (s *Server) QuotaService() *discovery.QuotaService {
	return s.quotaSvc
}

// PublicIPDiscoverer 返回公网 IP 自动探测服务（可供测试覆盖探测 Endpoints）
func (s *Server) PublicIPDiscoverer() *discovery.PublicIPService {
	return s.ipDiscoverer
}

// SetProbeAndDiscoverOverrides 供单元测试覆盖探测 URL 与本机目录
func (s *Server) SetProbeAndDiscoverOverrides(probeURL, discoverHome string) {
	s.probeEndpoint = probeURL
	s.discoverHome = discoverHome
	if s.pool != nil && probeURL != "" {
		s.pool.SetProbeEndpoint(probeURL)
	}
	if discoverHome != "" {
		if s.authMgr != nil {
			s.authMgr.SetDefaultBasePath(discoverHome)
		}
		if s.loginMgr != nil {
			s.loginMgr.SetDefaultBasePath(discoverHome)
		}
		if s.discoverer != nil {
			s.discoverer.SetDefaultBasePath(discoverHome)
		}
		if s.quotaSvc != nil {
			s.quotaSvc.SetDefaultBasePath(discoverHome)
		}
	}
}

// Handler 构建全部管理面 HTTP 路由处理器
func (s *Server) Handler() http.Handler {
	mux := http.NewServeMux()
	mux.HandleFunc("/", s.handleUI)
	mux.HandleFunc("/api/status", s.handleStatus)
	mux.HandleFunc("/api/config", s.handleConfig)
	mux.HandleFunc("/api/inference", s.handleInference)
	mux.HandleFunc("/api/keys", s.handleKeys)
	mux.HandleFunc("/api/keys/", s.handleKeyAction)
	mux.HandleFunc("/api/connect-info", s.handleConnectInfo)
	mux.HandleFunc("/api/slots", s.handleSlots)
	mux.HandleFunc("/api/slots/quotas", s.handleSlotsQuotas)
	mux.HandleFunc("/api/slots/export", s.handleSlotsExport)
	mux.HandleFunc("/api/slots/", s.handleSlotAction)
	mux.HandleFunc("/api/models/discover", s.handleDiscoverModels)
	mux.HandleFunc("/api/system/public-ip", s.handlePublicIP)
	mux.HandleFunc("/api/runtimes", s.handleRuntimes)
	mux.HandleFunc("/api/runtimes/check-updates", s.handleRuntimeCheckUpdates)
	mux.HandleFunc("/api/runtimes/install", s.handleRuntimeInstall)
	mux.HandleFunc("/api/runtimes/install/", s.handleRuntimeInstallStatus)
	mux.HandleFunc("/api/runtimes/uninstall", s.handleRuntimeUninstall)
	mux.HandleFunc("/api/auth/methods", s.handleAuthMethods)
	mux.HandleFunc("/api/auth/url", s.handleAuthURL)
	mux.HandleFunc("/api/auth/exchange", s.handleAuthExchange)
	mux.HandleFunc("/api/auth/import", s.handleAuthImport)
	mux.HandleFunc("/api/login/start", s.handleLoginStart)
	mux.HandleFunc("/api/login/status/", s.handleLoginStatus)
	mux.HandleFunc("/api/login/", s.handleLoginSubroutes)
	mux.HandleFunc("/api/drain", s.handleDrain)
	mux.HandleFunc("/api/reload", s.handleReload)
	mux.HandleFunc("/api/discover", s.handleDiscover)
	mux.HandleFunc("/api/doctor", s.handleDoctor)
	mux.HandleFunc("/api/dashboard/snapshot", s.handleDashboardSnapshot)
	mux.HandleFunc("/api/usage/logs", s.handleUsageLogs)
	mux.HandleFunc("/api/usage/prune", s.handleUsagePrune)
	mux.HandleFunc("/metrics", s.handleMetrics)
	return s.wrapAuth(mux)
}

func (s *Server) wrapAuth(next http.Handler) http.Handler {
	token := strings.TrimSpace(s.adminToken)
	if token == "" {
		return next
	}
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path == "/" || r.URL.Path == "/index.html" {
			next.ServeHTTP(w, r)
			return
		}
		if s.isAuthorizedRequest(r, token) {
			next.ServeHTTP(w, r)
			return
		}
		w.Header().Set("WWW-Authenticate", `Bearer realm="tokendos-worker-admin"`)
		writeJSON(w, http.StatusUnauthorized, map[string]any{
			"error":         "需要管理口令认证 (X-Admin-Token / Authorization: Bearer)",
			"auth_required": true,
		})
	})
}

func (s *Server) isAuthorizedRequest(r *http.Request, expected string) bool {
	if subtle.ConstantTimeCompare([]byte(strings.TrimSpace(r.Header.Get("X-Admin-Token"))), []byte(expected)) == 1 {
		return true
	}
	if authz := strings.TrimSpace(r.Header.Get("Authorization")); len(authz) > 7 && strings.EqualFold(authz[:7], "Bearer ") {
		if subtle.ConstantTimeCompare([]byte(strings.TrimSpace(authz[7:])), []byte(expected)) == 1 {
			return true
		}
	}
	if _, pass, ok := r.BasicAuth(); ok {
		if subtle.ConstantTimeCompare([]byte(pass), []byte(expected)) == 1 {
			return true
		}
	}
	return false
}

func (s *Server) Start() (string, error) {
	ln, err := net.Listen("tcp", s.listenAddr)
	if err != nil {
		return "", fmt.Errorf("admin: 监听 %s 失败: %w", s.listenAddr, err)
	}
	s.ln = ln
	s.httpSrv = &http.Server{
		Handler:           s.Handler(),
		ReadHeaderTimeout: 5 * time.Second,
	}
	go func() {
		_ = s.httpSrv.Serve(ln)
	}()
	return ln.Addr().String(), nil
}

func (s *Server) Close() error {
	if s.loginMgr != nil {
		s.loginMgr.CloseAll()
	}
	if s.httpSrv != nil {
		return s.httpSrv.Close()
	}
	return nil
}

func (s *Server) runtimeStatus() dispatch.InferenceStatusSnapshot {
	if s.infSrv != nil {
		return s.infSrv.RuntimeStatus()
	}
	return s.pool.StatusSnapshot(nil).Inference
}

func (s *Server) handleUI(w http.ResponseWriter, r *http.Request) {
	if r.URL.Path != "/" && r.URL.Path != "/index.html" {
		http.NotFound(w, r)
		return
	}
	w.Header().Set("Content-Type", "text/html; charset=utf-8")
	_, _ = w.Write(embeddedUIHTML)
}

func (s *Server) handleStatus(w http.ResponseWriter, r *http.Request) {
	if r.Method != http.MethodGet {
		w.WriteHeader(http.StatusMethodNotAllowed)
		return
	}
	var infProvider dispatch.InferenceStatusProvider
	if s.infSrv != nil {
		infProvider = s.infSrv
	}
	var summary tdruntime.RuntimeUpdateSummary
	if s.runtimeUpdater != nil {
		summary = s.runtimeUpdater.CachedSummary()
	}
	writeJSON(w, http.StatusOK, struct {
		dispatch.WorkerStatusSnapshot
		RuntimeUpdates tdruntime.RuntimeUpdateSummary `json:"runtime_updates"`
	}{
		WorkerStatusSnapshot: s.pool.StatusSnapshot(infProvider),
		RuntimeUpdates:       summary,
	})
}

func (s *Server) handleConfig(w http.ResponseWriter, r *http.Request) {
	switch r.Method {
	case http.MethodGet:
		writeJSON(w, http.StatusOK, s.pool.GetConfigView())
	case http.MethodPut:
		var patch dispatch.ConfigPatch
		if err := json.NewDecoder(r.Body).Decode(&patch); err != nil {
			writeJSON(w, http.StatusBadRequest, map[string]any{"error": "解析 JSON 失败: " + err.Error()})
			return
		}
		cfgView, err := s.pool.UpdateConfig(patch)
		if err != nil {
			writeJSON(w, http.StatusBadRequest, map[string]any{"error": err.Error()})
			return
		}
		s.syncRuntimeCheckDefaults()
		writeJSON(w, http.StatusOK, map[string]any{
			"ok":     true,
			"config": cfgView,
		})
	default:
		w.WriteHeader(http.StatusMethodNotAllowed)
	}
}

func (s *Server) handleInference(w http.ResponseWriter, r *http.Request) {
	switch r.Method {
	case http.MethodGet:
		infCfg := s.pool.GetInferenceConfig()
		infCfg.APIKeys = nil // 密钥列表由 /api/keys 单独返回脱敏视图
		writeJSON(w, http.StatusOK, map[string]any{
			"config":  infCfg,
			"runtime": s.runtimeStatus(),
		})
	case http.MethodPut:
		var patch dispatch.InferenceConfigPatch
		if err := json.NewDecoder(r.Body).Decode(&patch); err != nil {
			writeJSON(w, http.StatusBadRequest, map[string]any{"error": "解析 JSON 失败: " + err.Error()})
			return
		}
		updated, err := s.pool.UpdateInferenceConfig(patch)
		if err != nil {
			writeJSON(w, http.StatusBadRequest, map[string]any{"error": err.Error()})
			return
		}
		updated.APIKeys = nil
		writeJSON(w, http.StatusOK, map[string]any{
			"ok":      true,
			"config":  updated,
			"runtime": s.runtimeStatus(),
		})
	default:
		w.WriteHeader(http.StatusMethodNotAllowed)
	}
}

func (s *Server) handleKeys(w http.ResponseWriter, r *http.Request) {
	switch r.Method {
	case http.MethodGet:
		keys := s.pool.ListAPIKeys()
		writeJSON(w, http.StatusOK, map[string]any{
			"keys":    keys,
			"total":   len(keys),
			"runtime": s.runtimeStatus(),
		})
	case http.MethodPost:
		var req dispatch.CreateAPIKeyRequest
		if err := json.NewDecoder(r.Body).Decode(&req); err != nil {
			writeJSON(w, http.StatusBadRequest, map[string]any{"error": "解析 JSON 失败: " + err.Error()})
			return
		}
		res, err := s.pool.CreateAPIKey(req)
		if err != nil {
			writeJSON(w, http.StatusBadRequest, map[string]any{"error": err.Error()})
			return
		}
		writeJSON(w, http.StatusOK, map[string]any{
			"ok":      true,
			"api_key": res.APIKey,
			"key":     res.Key,
			"runtime": s.runtimeStatus(),
		})
	default:
		w.WriteHeader(http.StatusMethodNotAllowed)
	}
}

func (s *Server) handleKeyAction(w http.ResponseWriter, r *http.Request) {
	keyID := strings.Trim(strings.TrimPrefix(r.URL.Path, "/api/keys/"), "/")
	if keyID == "" || strings.Contains(keyID, "/") {
		writeJSON(w, http.StatusNotFound, map[string]any{"error": "无效的 API Key 路径"})
		return
	}

	switch r.Method {
	case http.MethodPatch, http.MethodPut:
		var patch dispatch.UpdateAPIKeyPatch
		if err := json.NewDecoder(r.Body).Decode(&patch); err != nil {
			writeJSON(w, http.StatusBadRequest, map[string]any{"error": "解析 JSON 失败: " + err.Error()})
			return
		}
		updated, err := s.pool.UpdateAPIKey(keyID, patch)
		if err != nil {
			writeJSON(w, http.StatusNotFound, map[string]any{"error": err.Error()})
			return
		}
		writeJSON(w, http.StatusOK, map[string]any{
			"ok":      true,
			"key":     updated,
			"runtime": s.runtimeStatus(),
		})
	case http.MethodDelete:
		if err := s.pool.DeleteAPIKey(keyID); err != nil {
			writeJSON(w, http.StatusNotFound, map[string]any{"error": err.Error()})
			return
		}
		writeJSON(w, http.StatusOK, map[string]any{
			"ok":      true,
			"id":      keyID,
			"runtime": s.runtimeStatus(),
		})
	default:
		w.WriteHeader(http.StatusMethodNotAllowed)
	}
}

func (s *Server) handleConnectInfo(w http.ResponseWriter, r *http.Request) {
	if r.Method != http.MethodGet {
		w.WriteHeader(http.StatusMethodNotAllowed)
		return
	}
	infCfg := s.pool.GetInferenceConfig()
	rt := s.runtimeStatus()

	baseURL := strings.TrimRight(strings.TrimSpace(infCfg.PublicBaseURL), "/")
	isPlaceholder := false
	if baseURL == "" {
		port := "9530"
		if _, p, err := net.SplitHostPort(infCfg.Listen); err == nil && p != "" {
			port = p
		}
		baseURL = fmt.Sprintf("http://<你的服务器公网IP>:%s", port)
		isPlaceholder = true
	}

	models := s.pool.ListAvailableModels(dispatch.SelectionFilter{})
	sampleModel := "claude-sonnet-4-5"
	if len(models) > 0 {
		sampleModel = models[0]
	}

	protocolURLs := []map[string]string{
		{"protocol": "ANTHROPIC", "url": baseURL},
		{"protocol": "OPENAI", "url": baseURL + "/v1"},
	}
	protocolURLsJSON, _ := json.MarshalIndent(protocolURLs, "", "  ")

	curlAnthropic := fmt.Sprintf(`curl -N %s/v1/messages \
  -H "Content-Type: application/json" \
  -H "x-api-key: tdw_sk_请替换为你的Key" \
  -d '{"model":%q,"max_tokens":128,"stream":true,"messages":[{"role":"user","content":"你好"}]}'`, baseURL, sampleModel)

	curlOpenAI := fmt.Sprintf(`curl -N %s/v1/chat/completions \
  -H "Content-Type: application/json" \
  -H "Authorization: Bearer tdw_sk_请替换为你的Key" \
  -d '{"model":%q,"stream":true,"messages":[{"role":"user","content":"你好"}]}'`, baseURL, sampleModel)

	writeJSON(w, http.StatusOK, map[string]any{
		"base_url":           baseURL,
		"v1_base_url":        baseURL + "/v1",
		"is_placeholder_url": isPlaceholder,
		"listening":          rt.Listening,
		"enabled_keys":       rt.EnabledKeys,
		"available_models":   models,
		"sample_model":       sampleModel,
		"endpoints": map[string]string{
			"healthz":            baseURL + "/healthz",
			"models":             baseURL + "/v1/models",
			"anthropic_messages": baseURL + "/v1/messages",
			"openai_chat":        baseURL + "/v1/chat/completions",
			"openai_responses":   baseURL + "/v1/responses",
		},
		"tokendos_account": map[string]any{
			"credential_type":    "APIKEY",
			"protocol_urls":      protocolURLs,
			"protocol_urls_json": string(protocolURLsJSON),
		},
		"curl_anthropic": curlAnthropic,
		"curl_openai":    curlOpenAI,
	})
}

type slotViewResponse struct {
	dispatch.SlotView
	Quota *discovery.AccountQuotaSnapshot `json:"quota,omitempty"`
}

func (s *Server) enrichSlotView(sv dispatch.SlotView) slotViewResponse {
	resp := slotViewResponse{SlotView: sv}
	if s.quotaSvc == nil {
		return resp
	}
	sid := sv.Config.SlotID
	fullCfg, ok := s.pool.GetSlotConfig(sid)
	if !ok {
		fullCfg = sv.Config
	}
	localEmail, localTier := s.quotaSvc.ResolveLocalIdentity(fullCfg)
	if localEmail != "" {
		resp.Email = localEmail
	}
	if localTier != "" {
		resp.PlanTier = localTier
	}
	if cached, hasQuota := s.quotaSvc.GetCached(sid); hasQuota {
		cp := cached
		resp.Quota = &cp
		if cp.Email != "" && resp.Email == "" {
			resp.Email = cp.Email
		}
		if cp.PlanTier != "" {
			resp.PlanTier = cp.PlanTier
		}
	}
	trimmedName := strings.TrimSpace(sv.Config.Name)
	if trimmedName != "" && trimmedName != sid {
		resp.DisplayName = trimmedName
	} else if resp.Email != "" {
		resp.DisplayName = resp.Email
	} else if trimmedName != "" {
		resp.DisplayName = trimmedName
	} else {
		resp.DisplayName = sid
	}
	return resp
}

func (s *Server) handleSlots(w http.ResponseWriter, r *http.Request) {
	switch r.Method {
	case http.MethodGet:
		rawViews := s.pool.ListSlotViews()
		views := make([]slotViewResponse, 0, len(rawViews))
		for _, sv := range rawViews {
			views = append(views, s.enrichSlotView(sv))
		}
		writeJSON(w, http.StatusOK, map[string]any{
			"slots": views,
			"total": len(views),
		})
	case http.MethodPost:
		slotCfg := config.SlotConfig{Enabled: true}
		if err := json.NewDecoder(r.Body).Decode(&slotCfg); err != nil {
			writeJSON(w, http.StatusBadRequest, map[string]any{"error": "解析 JSON 失败: " + err.Error()})
			return
		}
		view, err := s.pool.AddSlot(r.Context(), slotCfg)
		if err != nil {
			writeJSON(w, http.StatusBadRequest, map[string]any{"error": err.Error()})
			return
		}
		writeJSON(w, http.StatusOK, s.enrichSlotView(view))
	default:
		w.WriteHeader(http.StatusMethodNotAllowed)
	}
}

func (s *Server) syncQuotaSnapshotToPool(snap discovery.AccountQuotaSnapshot) {
	s.applyQuotaSnapshotToPoolOnly(snap)
	if s.pool == nil || strings.TrimSpace(snap.SlotID) == "" {
		return
	}
	store := s.pool.UsageStore()
	if store == nil {
		return
	}
	if (snap.Source == "live" || snap.Source == "fallback") && len(snap.Windows) > 0 {
		if raw, err := json.Marshal(snap); err == nil {
			pctx, cancel := context.WithTimeout(context.Background(), 3*time.Second)
			_ = store.SaveQuotaSnapshot(pctx, snap.SlotID, raw)
			cancel()
		}
	} else if snap.Source == "error" && (snap.AuthInvalid || discovery.IsQuotaAuthFailure(snap.Error)) {
		// 登录态已失效时移除旧的持久化配额快照，避免重启恢复后短暂把失效窗口当成有效余量
		pctx, cancel := context.WithTimeout(context.Background(), 3*time.Second)
		_ = store.DeleteQuotaSnapshot(pctx, snap.SlotID)
		cancel()
	}
}

func (s *Server) applyQuotaSnapshotToPoolOnly(snap discovery.AccountQuotaSnapshot) {
	if s.pool == nil || strings.TrimSpace(snap.SlotID) == "" {
		return
	}
	windows := make([]dispatch.QuotaWindowSnapshot, 0, len(snap.Windows))
	for _, w := range snap.Windows {
		windows = append(windows, dispatch.QuotaWindowSnapshot{
			Key:              w.Key,
			Label:            w.Label,
			Group:            w.Group,
			Window:           w.Window,
			RemainingPercent: w.RemainingPercent,
			UsedPercent:      w.UsedPercent,
			ResetAt:          w.ResetAt,
			Status:           w.Status,
		})
	}
	s.pool.ApplyQuotaSnapshot(snap.SlotID, dispatch.SlotQuotaSnapshot{
		SlotID:      snap.SlotID,
		Source:      snap.Source,
		Email:       snap.Email,
		PlanTier:    snap.PlanTier,
		Windows:     windows,
		FetchedAt:   snap.FetchedAt,
		Error:       snap.Error,
		AuthInvalid: snap.AuthInvalid || discovery.IsQuotaAuthFailure(snap.Error),
	})
}

// RestorePersistedQuotas 在 Worker 启动时从 SQLite 恢复最近一次记录的账号真实配额快照，避免重启丢失展示状态
func (s *Server) RestorePersistedQuotas(ctx context.Context) {
	if s.pool == nil || s.quotaSvc == nil {
		return
	}
	store := s.pool.UsageStore()
	if store == nil {
		return
	}
	rawMap, err := store.LoadQuotaSnapshots(ctx)
	if err != nil || len(rawMap) == 0 {
		return
	}
	activeSlots := make(map[string]bool)
	for _, sv := range s.pool.ListSlotViews() {
		activeSlots[sv.Config.SlotID] = true
	}
	var restored []discovery.AccountQuotaSnapshot
	for sid, raw := range rawMap {
		if !activeSlots[sid] {
			continue
		}
		var snap discovery.AccountQuotaSnapshot
		if err := json.Unmarshal(raw, &snap); err != nil {
			continue
		}
		if strings.TrimSpace(snap.SlotID) == "" {
			snap.SlotID = sid
		}
		if (snap.Source == "live" || snap.Source == "fallback") && len(snap.Windows) > 0 {
			restored = append(restored, snap)
		}
	}
	if len(restored) == 0 {
		return
	}
	s.quotaSvc.RestoreSnapshots(restored)
	for _, snap := range restored {
		s.applyQuotaSnapshotToPoolOnly(snap)
	}
}

const authErrorBackgroundSyncCooldown = 15 * time.Minute

// quotaExhaustedBackgroundSyncInterval 额度耗尽自动摘流的账号即使没有新调用也按此低频刷新一次用量，
// 因为平台可能做活动提前重置额度；频率刻意放低以避免增加封号风险。
const quotaExhaustedBackgroundSyncInterval = 6 * time.Hour

type backgroundQuotaSyncState struct {
	lastAuthErrSync   map[string]time.Time
	lastInvokeSeq     map[string]uint64
	lastExhaustedSync map[string]time.Time
}

func newBackgroundQuotaSyncState() *backgroundQuotaSyncState {
	return &backgroundQuotaSyncState{
		lastAuthErrSync:   make(map[string]time.Time),
		lastInvokeSeq:     make(map[string]uint64),
		lastExhaustedSync: make(map[string]time.Time),
	}
}

func hasSlotQuotaExhaustedDrain(rt engine.SlotRuntimeState) bool {
	for _, entry := range rt.AutoDrains {
		if entry.Reason == "quota_exhausted" {
			return true
		}
	}
	return false
}

func hasSlotAuthErrorDrain(rt engine.SlotRuntimeState) bool {
	for _, entry := range rt.AutoDrains {
		if entry.Reason == "auth_error" {
			return true
		}
	}
	return false
}

func (s *Server) selectBackgroundQuotaSyncConfigs(now time.Time, state *backgroundQuotaSyncState) []config.SlotConfig {
	if state == nil {
		state = newBackgroundQuotaSyncState()
	}
	if state.lastAuthErrSync == nil {
		state.lastAuthErrSync = make(map[string]time.Time)
	}
	if state.lastInvokeSeq == nil {
		state.lastInvokeSeq = make(map[string]uint64)
	}
	if state.lastExhaustedSync == nil {
		state.lastExhaustedSync = make(map[string]time.Time)
	}

	views := s.pool.ListSlotViews()
	liveSlots := make(map[string]bool, len(views))
	configs := make([]config.SlotConfig, 0, len(views))
	for _, sv := range views {
		sid := sv.Config.SlotID
		liveSlots[sid] = true

		if !sv.Config.Enabled ||
			strings.EqualFold(sv.Config.EngineType, config.EngineHTTPPassthrough) ||
			strings.EqualFold(sv.Config.EngineType, config.EngineClaudeCLI) {
			// 账号停用期间跳过历史调用序号，避免后续重新启用时无新调用也触发刷新
			state.lastInvokeSeq[sid] = sv.InvokeSeq
			continue
		}

		// 仅刷新当前计时区间内有调用或仍有在途请求的账号，未调用账号跳过以降低接口频率与封号风险
		prevSeq := state.lastInvokeSeq[sid]
		calledOrActive := sv.Runtime.ActiveStreams > 0 || (sv.InvokeSeq > 0 && sv.InvokeSeq != prevSeq)
		// 额度耗尽摘流的账号没有新调用时也低频（6 小时）刷新一次，捕捉平台提前重置额度；
		// 首次发现耗尽时只起算计时（触发耗尽的那次调用已经刷新过），不立即额外请求。
		exhausted := hasSlotQuotaExhaustedDrain(sv.Runtime)
		exhaustedDue := false
		if exhausted {
			last, seen := state.lastExhaustedSync[sid]
			if !seen {
				state.lastExhaustedSync[sid] = now
			} else if now.Sub(last) >= quotaExhaustedBackgroundSyncInterval {
				exhaustedDue = true
			}
		} else {
			delete(state.lastExhaustedSync, sid)
		}
		if !calledOrActive && !exhaustedDue {
			continue
		}

		full, ok := s.pool.GetSlotConfig(sid)
		if !ok {
			continue
		}
		// 交互式登录进行中时跳过后台巡检，避免与登录 CLI 并发争抢凭据文件
		if tdruntime.IsSlotLoginActive(full.HomeDir) {
			continue
		}
		// 已经确认进入 auth_error 摘流的账号降低后台探活频次（15 分钟一次），防止无效令牌高频请求风控
		if hasSlotAuthErrorDrain(sv.Runtime) {
			if last, seen := state.lastAuthErrSync[full.SlotID]; seen && now.Sub(last) < authErrorBackgroundSyncCooldown {
				continue
			}
			state.lastAuthErrSync[full.SlotID] = now
		} else {
			delete(state.lastAuthErrSync, full.SlotID)
		}

		state.lastInvokeSeq[sid] = sv.InvokeSeq
		if exhausted {
			state.lastExhaustedSync[sid] = now
		}
		configs = append(configs, full)
	}

	for sid := range state.lastInvokeSeq {
		if !liveSlots[sid] {
			delete(state.lastInvokeSeq, sid)
		}
	}
	for sid := range state.lastAuthErrSync {
		if !liveSlots[sid] {
			delete(state.lastAuthErrSync, sid)
		}
	}
	for sid := range state.lastExhaustedSync {
		if !liveSlots[sid] {
			delete(state.lastExhaustedSync, sid)
		}
	}
	return configs
}

// StartBackgroundQuotaSync 启动后台周期性上游配额同步协程：仅刷新计时区间内有调用的账号并及时触发自动摘流；
// 额度耗尽摘流的账号无调用时每 6 小时低频刷新一次，用于发现平台提前重置额度
func (s *Server) StartBackgroundQuotaSync(ctx context.Context) {
	s.startBackgroundQuotaSyncWithDelays(ctx, 5*time.Second, func() time.Duration {
		infCfg := s.pool.GetInferenceConfig()
		intervalSec := infCfg.Routing.QuotaSyncIntervalSec
		if intervalSec < 60 {
			intervalSec = 60
		}
		return time.Duration(intervalSec) * time.Second
	})
}

func (s *Server) startBackgroundQuotaSyncWithDelays(ctx context.Context, initialDelay time.Duration, nextInterval func() time.Duration) {
	if s.pool == nil || s.quotaSvc == nil {
		return
	}
	syncState := newBackgroundQuotaSyncState()
	syncOnce := func() {
		prevSeq := make(map[string]uint64, len(syncState.lastInvokeSeq))
		for k, v := range syncState.lastInvokeSeq {
			prevSeq[k] = v
		}
		configs := s.selectBackgroundQuotaSyncConfigs(time.Now(), syncState)
		if len(configs) == 0 {
			return
		}
		hasAgy := false
		for _, sc := range configs {
			if strings.EqualFold(strings.TrimSpace(sc.EngineType), config.EngineAntigravityCLI) {
				hasAgy = true
				break
			}
		}
		baseCtx := ctx
		if hasAgy {
			relAgy, ok := antigravity.TryReserveBackgroundQuotaSlot()
			if ok {
				defer relAgy()
				baseCtx = discovery.WithAgySlotAlreadyReserved(baseCtx)
			} else {
				// 全局 agy 槽位全部正忙且无可驱逐空闲进程时，后台巡检主动让路至下一周期，避免叠加内存尖峰
				filtered := make([]config.SlotConfig, 0, len(configs))
				for _, sc := range configs {
					if strings.EqualFold(strings.TrimSpace(sc.EngineType), config.EngineAntigravityCLI) {
						if prev, had := prevSeq[sc.SlotID]; had {
							syncState.lastInvokeSeq[sc.SlotID] = prev
						} else {
							delete(syncState.lastInvokeSeq, sc.SlotID)
						}
						continue
					}
					filtered = append(filtered, sc)
				}
				configs = filtered
				if len(configs) == 0 {
					return
				}
			}
		}
		qCtx, cancel := context.WithTimeout(baseCtx, discovery.RecommendedBatchQuotaTimeout(configs))
		defer cancel()
		quotas := s.quotaSvc.QueryAll(qCtx, configs, false)
		for _, snap := range quotas {
			s.syncQuotaSnapshotToPool(snap)
		}
	}

	go func() {
		// 启动短延迟后执行首次检查，避免阻塞进程冷启动
		initTimer := time.NewTimer(initialDelay)
		select {
		case <-ctx.Done():
			initTimer.Stop()
			return
		case <-initTimer.C:
			syncOnce()
		}

		for {
			waitDur := nextInterval()
			if waitDur <= 0 {
				waitDur = 60 * time.Second
			}
			t := time.NewTimer(waitDur)
			select {
			case <-ctx.Done():
				t.Stop()
				return
			case <-t.C:
				syncOnce()
			}
		}
	}()
}

// StartBackgroundRuntimeUpdateCheck 启动后台周期性 CLI 运行时新版本检查协程（仅更新管理台状态，不主动打印终端日志）
func (s *Server) StartBackgroundRuntimeUpdateCheck(ctx context.Context) {
	s.startBackgroundRuntimeUpdateCheckWithDelays(ctx, 3*time.Second, func() (bool, time.Duration, tdruntime.CheckUpdatesRequest) {
		if s.pool == nil {
			return true, time.Duration(tdruntime.DefaultUpdateCheckIntervalSec) * time.Second, tdruntime.CheckUpdatesRequest{
				Mirror: tdruntime.MirrorNpmmirror,
			}
		}
		rc := s.pool.ConfigSnapshot().RuntimeCheck
		return rc.EffectiveEnabled(),
			time.Duration(rc.EffectiveIntervalSec()) * time.Second,
			tdruntime.CheckUpdatesRequest{
				Mirror:   rc.EffectiveMirror(),
				ProxyURL: rc.ProxyURL,
			}
	})
}

func (s *Server) startBackgroundRuntimeUpdateCheckWithDelays(
	ctx context.Context,
	initialDelay time.Duration,
	nextConfig func() (enabled bool, interval time.Duration, req tdruntime.CheckUpdatesRequest),
) {
	if s.runtimeUpdater == nil {
		return
	}
	checkOnce := func() {
		enabled, interval, req := nextConfig()
		s.runtimeUpdater.SetDefaults(req.Mirror, req.ProxyURL, int(interval.Seconds()))
		if !enabled {
			return
		}
		cctx, cancel := context.WithTimeout(ctx, 20*time.Second)
		defer cancel()
		s.runtimeUpdater.CheckAll(cctx, s.discoverHome, req)
	}

	go func() {
		initTimer := time.NewTimer(initialDelay)
		select {
		case <-ctx.Done():
			initTimer.Stop()
			return
		case <-initTimer.C:
			checkOnce()
		}

		for {
			_, waitDur, _ := nextConfig()
			if waitDur <= 0 {
				waitDur = time.Duration(tdruntime.DefaultUpdateCheckIntervalSec) * time.Second
			}
			t := time.NewTimer(waitDur)
			select {
			case <-ctx.Done():
				t.Stop()
				return
			case <-t.C:
				checkOnce()
			}
		}
	}()
}

func (s *Server) handleSlotsQuotas(w http.ResponseWriter, r *http.Request) {
	if r.Method != http.MethodGet && r.Method != http.MethodPost {
		w.WriteHeader(http.StatusMethodNotAllowed)
		return
	}
	q := r.URL.Query()
	force := r.Method == http.MethodPost || q.Get("refresh") == "1" || strings.EqualFold(q.Get("refresh"), "true")
	views := s.pool.ListSlotViews()
	configs := make([]config.SlotConfig, 0, len(views))
	for _, sv := range views {
		if full, ok := s.pool.GetSlotConfig(sv.Config.SlotID); ok {
			configs = append(configs, full)
		}
	}
	ctx, cancel := context.WithTimeout(r.Context(), discovery.RecommendedBatchQuotaTimeout(configs))
	defer cancel()
	quotas := s.quotaSvc.QueryAll(ctx, configs, force)
	for _, snap := range quotas {
		s.syncQuotaSnapshotToPool(snap)
	}
	writeJSON(w, http.StatusOK, map[string]any{
		"ok":     true,
		"quotas": quotas,
	})
}

func (s *Server) handleSlotsExport(w http.ResponseWriter, r *http.Request) {
	if r.Method != http.MethodGet {
		w.WriteHeader(http.StatusMethodNotAllowed)
		return
	}
	q := r.URL.Query()
	includeProxies := true
	if rawInc := strings.TrimSpace(q.Get("include_proxies")); rawInc == "0" || strings.EqualFold(rawInc, "false") {
		includeProxies = false
	}
	idsParam := strings.TrimSpace(q.Get("ids"))
	filterSet := make(map[string]bool)
	if idsParam != "" {
		for _, part := range strings.Split(idsParam, ",") {
			if id := strings.TrimSpace(part); id != "" {
				filterSet[id] = true
			}
		}
	}

	views := s.pool.ListSlotViews()
	var targets []config.SlotConfig
	quotaCache := make(map[string]discovery.AccountQuotaSnapshot, len(views))
	for _, sv := range views {
		sid := sv.Config.SlotID
		if len(filterSet) > 0 && !filterSet[sid] {
			continue
		}
		if full, ok := s.pool.GetSlotConfig(sid); ok {
			targets = append(targets, full)
			if s.quotaSvc != nil {
				if snap, ok := s.quotaSvc.GetCached(sid); ok {
					quotaCache[sid] = snap
				}
			}
		}
	}
	payload := discovery.BuildSub2APIExport(targets, s.discoverHome, includeProxies, quotaCache)
	writeJSON(w, http.StatusOK, payload)
}

func (s *Server) handleSlotAction(w http.ResponseWriter, r *http.Request) {
	rest := strings.Trim(strings.TrimPrefix(r.URL.Path, "/api/slots/"), "/")
	if rest == "" {
		writeJSON(w, http.StatusNotFound, map[string]any{"error": "无效的槽位操作路径"})
		return
	}
	parts := strings.Split(rest, "/")
	slotID := strings.TrimSpace(parts[0])
	if slotID == "" {
		writeJSON(w, http.StatusNotFound, map[string]any{"error": "无效的槽位 ID"})
		return
	}

	if len(parts) == 1 {
		if r.Method != http.MethodDelete {
			w.WriteHeader(http.StatusMethodNotAllowed)
			return
		}
		if err := s.pool.DeleteSlot(r.Context(), slotID); err != nil {
			status := http.StatusInternalServerError
			if strings.Contains(err.Error(), "未找到槽位") {
				status = http.StatusNotFound
			}
			writeJSON(w, status, map[string]any{"error": err.Error()})
			return
		}
		if store := s.pool.UsageStore(); store != nil {
			_ = store.DeleteQuotaSnapshot(r.Context(), slotID)
		}
		if s.quotaSvc != nil {
			s.quotaSvc.DeleteCached(slotID)
		}
		writeJSON(w, http.StatusOK, map[string]any{
			"ok":      true,
			"slot_id": slotID,
		})
		return
	}

	if len(parts) != 2 {
		writeJSON(w, http.StatusNotFound, map[string]any{"error": "无效的槽位操作路径"})
		return
	}
	action := parts[1]

	switch action {
	case "toggle":
		if r.Method != http.MethodPost {
			w.WriteHeader(http.StatusMethodNotAllowed)
			return
		}
		var reqBody struct {
			Enabled *bool `json:"enabled"`
		}
		_ = json.NewDecoder(r.Body).Decode(&reqBody)
		view, err := s.pool.ToggleSlot(r.Context(), slotID, reqBody.Enabled)
		if err != nil {
			writeJSON(w, http.StatusNotFound, map[string]any{"error": err.Error()})
			return
		}
		writeJSON(w, http.StatusOK, s.enrichSlotView(view))

	case "config":
		if r.Method != http.MethodPut {
			w.WriteHeader(http.StatusMethodNotAllowed)
			return
		}
		var patch dispatch.SlotConfigPatch
		if err := json.NewDecoder(r.Body).Decode(&patch); err != nil {
			writeJSON(w, http.StatusBadRequest, map[string]any{"error": "解析 JSON 失败: " + err.Error()})
			return
		}
		view, err := s.pool.UpdateSlotConfig(r.Context(), slotID, patch)
		if err != nil {
			status := http.StatusBadRequest
			if strings.Contains(err.Error(), "未找到槽位") {
				status = http.StatusNotFound
			}
			writeJSON(w, status, map[string]any{"error": err.Error()})
			return
		}
		writeJSON(w, http.StatusOK, s.enrichSlotView(view))

	case "tags":
		if r.Method != http.MethodPut && r.Method != http.MethodPost {
			w.WriteHeader(http.StatusMethodNotAllowed)
			return
		}
		var reqBody struct {
			Tags []string `json:"tags"`
		}
		if err := json.NewDecoder(r.Body).Decode(&reqBody); err != nil {
			writeJSON(w, http.StatusBadRequest, map[string]any{"error": "解析 JSON 失败: " + err.Error()})
			return
		}
		view, err := s.pool.UpdateSlotTags(r.Context(), slotID, reqBody.Tags)
		if err != nil {
			status := http.StatusBadRequest
			if strings.Contains(err.Error(), "未找到槽位") {
				status = http.StatusNotFound
			}
			writeJSON(w, status, map[string]any{"error": err.Error()})
			return
		}
		writeJSON(w, http.StatusOK, s.enrichSlotView(view))

	case "reset-quota":
		if r.Method != http.MethodPost {
			w.WriteHeader(http.StatusMethodNotAllowed)
			return
		}
		fullCfg, ok := s.pool.GetSlotConfig(slotID)
		if !ok {
			writeJSON(w, http.StatusNotFound, map[string]any{"error": "未找到账号 " + slotID})
			return
		}
		ctx, cancel := context.WithTimeout(r.Context(), 25*time.Second)
		defer cancel()
		res, err := s.quotaSvc.ResetCodexQuota(ctx, fullCfg)
		if err != nil {
			writeJSON(w, http.StatusBadGateway, map[string]any{"error": err.Error()})
			return
		}
		s.pool.ClearSlotAutoDrain(slotID)
		if wt := s.pool.WindowTracker(); wt != nil {
			wt.ResetSlot(slotID)
		}
		if res.Quota != nil {
			s.syncQuotaSnapshotToPool(*res.Quota)
		}
		writeJSON(w, http.StatusOK, res)

	case "drain":
		if r.Method != http.MethodPost {
			w.WriteHeader(http.StatusMethodNotAllowed)
			return
		}
		var reqBody struct {
			Draining bool `json:"draining"`
		}
		if err := json.NewDecoder(r.Body).Decode(&reqBody); err != nil {
			writeJSON(w, http.StatusBadRequest, map[string]any{"error": "解析 JSON 失败: " + err.Error()})
			return
		}
		view, err := s.pool.SetSlotDrain(r.Context(), slotID, reqBody.Draining)
		if err != nil {
			writeJSON(w, http.StatusNotFound, map[string]any{"error": err.Error()})
			return
		}
		writeJSON(w, http.StatusOK, s.enrichSlotView(view))

	case "discover-models":
		if r.Method != http.MethodPost {
			w.WriteHeader(http.StatusMethodNotAllowed)
			return
		}
		var req discovery.DiscoverModelsRequest
		if r.ContentLength > 0 {
			if err := json.NewDecoder(r.Body).Decode(&req); err != nil {
				writeJSON(w, http.StatusBadRequest, map[string]any{"error": "解析 JSON 失败: " + err.Error()})
				return
			}
		}
		req.SlotID = slotID
		s.serveDiscoverModels(w, r, req)

	case "test":
		if r.Method != http.MethodPost {
			w.WriteHeader(http.StatusMethodNotAllowed)
			return
		}
		var reqBody struct {
			Prompt string `json:"prompt"`
			Model  string `json:"model"`
		}
		if r.ContentLength > 0 {
			if err := json.NewDecoder(r.Body).Decode(&reqBody); err != nil {
				writeJSON(w, http.StatusBadRequest, map[string]any{"error": "解析 JSON 失败: " + err.Error()})
				return
			}
		}
		if _, ok := s.pool.GetSlotConfig(slotID); !ok {
			writeJSON(w, http.StatusNotFound, map[string]any{"error": "未找到账号 " + slotID})
			return
		}
		// 单次真实推理可能包含 CLI 冷启动，超时留足余量后由 dispatch 层统一收敛
		ctx, cancel := context.WithTimeout(r.Context(), 150*time.Second)
		defer cancel()
		writeJSON(w, http.StatusOK, s.pool.TestSlot(ctx, slotID, reqBody.Prompt, reqBody.Model))

	case "quota":
		if r.Method != http.MethodGet && r.Method != http.MethodPost {
			w.WriteHeader(http.StatusMethodNotAllowed)
			return
		}
		fullCfg, ok := s.pool.GetSlotConfig(slotID)
		if !ok {
			writeJSON(w, http.StatusNotFound, map[string]any{"error": "未找到账号 " + slotID})
			return
		}
		q := r.URL.Query()
		force := r.Method == http.MethodPost || q.Get("refresh") == "1" || strings.EqualFold(q.Get("refresh"), "true")
		ctx, cancel := context.WithTimeout(r.Context(), 35*time.Second)
		defer cancel()
		snap := s.quotaSvc.QuerySlot(ctx, fullCfg, force)
		s.syncQuotaSnapshotToPool(snap)
		writeJSON(w, http.StatusOK, snap)

	case "export":
		if r.Method != http.MethodGet {
			w.WriteHeader(http.StatusMethodNotAllowed)
			return
		}
		fullCfg, ok := s.pool.GetSlotConfig(slotID)
		if !ok {
			writeJSON(w, http.StatusNotFound, map[string]any{"error": "未找到账号 " + slotID})
			return
		}
		includeProxies := true
		if rawInc := strings.TrimSpace(r.URL.Query().Get("include_proxies")); rawInc == "0" || strings.EqualFold(rawInc, "false") {
			includeProxies = false
		}
		quotaCache := make(map[string]discovery.AccountQuotaSnapshot, 1)
		if s.quotaSvc != nil {
			if snap, ok := s.quotaSvc.GetCached(slotID); ok {
				quotaCache[slotID] = snap
			}
		}
		payload := discovery.BuildSub2APIExport([]config.SlotConfig{fullCfg}, s.discoverHome, includeProxies, quotaCache)
		writeJSON(w, http.StatusOK, payload)

	default:
		writeJSON(w, http.StatusNotFound, map[string]any{"error": "未知的账号操作: " + action})
	}
}

func (s *Server) handleDiscoverModels(w http.ResponseWriter, r *http.Request) {
	if r.Method != http.MethodPost {
		w.WriteHeader(http.StatusMethodNotAllowed)
		return
	}
	var req discovery.DiscoverModelsRequest
	if err := json.NewDecoder(r.Body).Decode(&req); err != nil {
		writeJSON(w, http.StatusBadRequest, map[string]any{"error": "解析 JSON 失败: " + err.Error()})
		return
	}
	s.serveDiscoverModels(w, r, req)
}

func (s *Server) serveDiscoverModels(w http.ResponseWriter, r *http.Request, req discovery.DiscoverModelsRequest) {
	if sid := strings.TrimSpace(req.SlotID); sid != "" && s.pool != nil {
		if slotCfg, ok := s.pool.GetSlotConfig(sid); ok {
			if strings.TrimSpace(req.EngineType) == "" {
				req.EngineType = slotCfg.EngineType
			}
			if strings.TrimSpace(req.HomeDir) == "" {
				req.HomeDir = slotCfg.HomeDir
			}
			if strings.TrimSpace(req.ProxyURL) == "" || strings.Contains(req.ProxyURL, "***") {
				req.ProxyURL = slotCfg.ProxyURL
			}
			if strings.TrimSpace(req.CLIBinary) == "" {
				req.CLIBinary = slotCfg.CLIBinary
			}
			if strings.TrimSpace(req.UpstreamBaseURL) == "" {
				req.UpstreamBaseURL = slotCfg.UpstreamBaseURL
			}
			if strings.TrimSpace(req.UpstreamAPIKey) == "" || strings.Contains(req.UpstreamAPIKey, "***") {
				req.UpstreamAPIKey = slotCfg.UpstreamAPIKey
			}
			if strings.TrimSpace(req.UpstreamProtocol) == "" {
				req.UpstreamProtocol = slotCfg.UpstreamProtocol
			}
		}
	}

	ctx, cancel := context.WithTimeout(r.Context(), 25*time.Second)
	defer cancel()
	res, err := s.discoverer.Discover(ctx, req)
	if err != nil {
		writeJSON(w, http.StatusBadRequest, map[string]any{"error": err.Error()})
		return
	}
	writeJSON(w, http.StatusOK, res)
}

func (s *Server) handleRuntimes(w http.ResponseWriter, r *http.Request) {
	if r.Method != http.MethodGet {
		w.WriteHeader(http.StatusMethodNotAllowed)
		return
	}
	q := r.URL.Query()
	forceCheck := q.Get("check") == "1" ||
		strings.EqualFold(q.Get("check"), "true") ||
		q.Get("check_updates") == "1" ||
		strings.EqualFold(q.Get("check_updates"), "true")

	if forceCheck && s.runtimeUpdater != nil {
		req := s.defaultRuntimeCheckRequest()
		if m := strings.TrimSpace(q.Get("mirror")); m != "" {
			req.Mirror = m
		}
		if p := strings.TrimSpace(q.Get("proxy_url")); p != "" {
			req.ProxyURL = p
		}
		ctx, cancel := context.WithTimeout(r.Context(), 20*time.Second)
		defer cancel()
		report := s.runtimeUpdater.CheckAll(ctx, s.discoverHome, req)
		writeJSON(w, http.StatusOK, report)
		return
	}

	ctx, cancel := context.WithTimeout(r.Context(), 10*time.Second)
	defer cancel()
	if s.runtimeUpdater != nil {
		report := s.runtimeUpdater.RefreshLocal(ctx, s.discoverHome)
		writeJSON(w, http.StatusOK, report)
		return
	}
	report := tdruntime.DetectAll(ctx, s.discoverHome)
	writeJSON(w, http.StatusOK, report)
}

func (s *Server) handleRuntimeCheckUpdates(w http.ResponseWriter, r *http.Request) {
	if r.Method != http.MethodPost {
		w.WriteHeader(http.StatusMethodNotAllowed)
		return
	}
	var req tdruntime.CheckUpdatesRequest
	if r.Body != nil {
		if err := json.NewDecoder(r.Body).Decode(&req); err != nil && !errors.Is(err, io.EOF) {
			writeJSON(w, http.StatusBadRequest, map[string]any{"error": "解析 JSON 失败: " + err.Error()})
			return
		}
	}
	defReq := s.defaultRuntimeCheckRequest()
	if strings.TrimSpace(req.Mirror) == "" {
		req.Mirror = defReq.Mirror
	}
	if strings.TrimSpace(req.ProxyURL) == "" {
		req.ProxyURL = defReq.ProxyURL
	}
	if m := strings.ToLower(strings.TrimSpace(req.Mirror)); m != tdruntime.MirrorNpmmirror && m != tdruntime.MirrorOfficial {
		writeJSON(w, http.StatusBadRequest, map[string]any{"error": fmt.Sprintf("不支持的 mirror %q（仅支持 npmmirror 或 official）", req.Mirror)})
		return
	}
	ctx, cancel := context.WithTimeout(r.Context(), 20*time.Second)
	defer cancel()
	report := s.runtimeUpdater.CheckAll(ctx, s.discoverHome, req)
	writeJSON(w, http.StatusOK, report)
}

func (s *Server) defaultRuntimeCheckRequest() tdruntime.CheckUpdatesRequest {
	if s.pool == nil {
		return tdruntime.CheckUpdatesRequest{Mirror: tdruntime.MirrorNpmmirror}
	}
	rc := s.pool.ConfigSnapshot().RuntimeCheck
	return tdruntime.CheckUpdatesRequest{
		Mirror:   rc.EffectiveMirror(),
		ProxyURL: rc.ProxyURL,
	}
}

func (s *Server) handleRuntimeInstall(w http.ResponseWriter, r *http.Request) {
	if r.Method != http.MethodPost {
		w.WriteHeader(http.StatusMethodNotAllowed)
		return
	}
	var req tdruntime.InstallRequest
	if err := json.NewDecoder(r.Body).Decode(&req); err != nil {
		writeJSON(w, http.StatusBadRequest, map[string]any{"error": "解析 JSON 失败: " + err.Error()})
		return
	}
	task, err := s.installMgr.StartInstall(req)
	if err != nil {
		writeJSON(w, http.StatusBadRequest, map[string]any{"error": err.Error()})
		return
	}
	writeJSON(w, http.StatusOK, task)
}

func (s *Server) handleRuntimeUninstall(w http.ResponseWriter, r *http.Request) {
	if r.Method != http.MethodPost {
		w.WriteHeader(http.StatusMethodNotAllowed)
		return
	}
	var req tdruntime.InstallRequest
	if err := json.NewDecoder(r.Body).Decode(&req); err != nil {
		writeJSON(w, http.StatusBadRequest, map[string]any{"error": "解析 JSON 失败: " + err.Error()})
		return
	}
	req.Action = tdruntime.ActionUninstall
	task, err := s.installMgr.StartInstall(req)
	if err != nil {
		writeJSON(w, http.StatusBadRequest, map[string]any{"error": err.Error()})
		return
	}
	writeJSON(w, http.StatusOK, task)
}

func (s *Server) handleRuntimeInstallStatus(w http.ResponseWriter, r *http.Request) {
	if r.Method != http.MethodGet {
		w.WriteHeader(http.StatusMethodNotAllowed)
		return
	}
	taskID := strings.Trim(strings.TrimPrefix(r.URL.Path, "/api/runtimes/install/"), "/")
	if taskID == "" {
		writeJSON(w, http.StatusBadRequest, map[string]any{"error": "task_id 不能为空"})
		return
	}
	task, ok := s.installMgr.GetTask(taskID)
	if !ok {
		writeJSON(w, http.StatusNotFound, map[string]any{"error": "未找到安装任务 " + taskID})
		return
	}
	writeJSON(w, http.StatusOK, task)
}

func (s *Server) handleAuthMethods(w http.ResponseWriter, r *http.Request) {
	if r.Method != http.MethodGet {
		w.WriteHeader(http.StatusMethodNotAllowed)
		return
	}
	provider := strings.TrimSpace(r.URL.Query().Get("provider"))
	if provider == "" {
		provider = "codex"
	}
	norm, methods, err := auth.ListMethods(provider)
	if err != nil {
		writeJSON(w, http.StatusBadRequest, map[string]any{"error": err.Error()})
		return
	}
	writeJSON(w, http.StatusOK, map[string]any{
		"provider": norm,
		"methods":  methods,
	})
}

func (s *Server) handleAuthURL(w http.ResponseWriter, r *http.Request) {
	if r.Method != http.MethodPost {
		w.WriteHeader(http.StatusMethodNotAllowed)
		return
	}
	var req auth.AuthUrlRequest
	if err := json.NewDecoder(r.Body).Decode(&req); err != nil {
		writeJSON(w, http.StatusBadRequest, map[string]any{"error": "解析 JSON 失败: " + err.Error()})
		return
	}
	res, err := s.authMgr.GenerateAuthURL(req)
	if err != nil {
		writeJSON(w, http.StatusBadRequest, map[string]any{"error": err.Error()})
		return
	}
	writeJSON(w, http.StatusOK, res)
}

func (s *Server) handleAuthExchange(w http.ResponseWriter, r *http.Request) {
	if r.Method != http.MethodPost {
		w.WriteHeader(http.StatusMethodNotAllowed)
		return
	}
	var req auth.AuthExchangeRequest
	if err := json.NewDecoder(r.Body).Decode(&req); err != nil {
		writeJSON(w, http.StatusBadRequest, map[string]any{"error": "解析 JSON 失败: " + err.Error()})
		return
	}
	res, err := s.authMgr.ExchangeCode(r.Context(), req)
	if err != nil {
		writeJSON(w, http.StatusBadRequest, map[string]any{"error": err.Error()})
		return
	}
	writeJSON(w, http.StatusOK, res)
}

func (s *Server) handleAuthImport(w http.ResponseWriter, r *http.Request) {
	if r.Method != http.MethodPost {
		w.WriteHeader(http.StatusMethodNotAllowed)
		return
	}
	var req auth.AuthImportRequest
	if err := json.NewDecoder(r.Body).Decode(&req); err != nil {
		writeJSON(w, http.StatusBadRequest, map[string]any{"error": "解析 JSON 失败: " + err.Error()})
		return
	}
	if s.pool != nil && strings.TrimSpace(req.SlotID) != "" {
		if cfg, ok := s.pool.GetSlotConfig(strings.TrimSpace(req.SlotID)); ok {
			if strings.TrimSpace(req.HomeDir) == "" && strings.TrimSpace(cfg.HomeDir) != "" {
				req.HomeDir = cfg.HomeDir
			}
		}
	}
	res, err := s.authMgr.ImportCredential(r.Context(), req)
	if err != nil {
		writeJSON(w, http.StatusBadRequest, map[string]any{"error": err.Error()})
		return
	}
	s.onSlotCredentialsUpdated(req.SlotID)
	writeJSON(w, http.StatusOK, res)
}

// onSlotCredentialsUpdated 在槽位通过 CLI 重新登录或凭据导入成功后，立即热重载常驻引擎、清除自动摘流并刷新实时额度。
func (s *Server) onSlotCredentialsUpdated(slotID string) {
	slotID = strings.TrimSpace(slotID)
	if s.pool == nil || slotID == "" {
		return
	}
	cfg, ok := s.pool.GetSlotConfig(slotID)
	if !ok {
		return
	}
	ctx, cancel := context.WithTimeout(context.Background(), 15*time.Second)
	defer cancel()
	_, _ = s.pool.ReloadSlotCredentials(ctx, slotID)

	if s.quotaSvc != nil && cfg.Enabled &&
		(strings.EqualFold(cfg.EngineType, config.EngineCodexAppServer) || strings.EqualFold(cfg.EngineType, config.EngineAntigravityCLI)) {
		go func(sc config.SlotConfig) {
			qctx, qcancel := context.WithTimeout(context.Background(), 35*time.Second)
			defer qcancel()
			snap := s.quotaSvc.QuerySlot(qctx, sc, true)
			s.syncQuotaSnapshotToPool(snap)
		}(cfg)
	}
}

func providerToEngineType(provider string) string {
	switch strings.ToLower(strings.TrimSpace(provider)) {
	case "antigravity":
		return config.EngineAntigravityCLI
	case "claude":
		return config.EngineClaudeCLI
	default:
		return config.EngineCodexAppServer
	}
}

func (s *Server) enrichLoginSnapshot(snap LoginSessionSnapshot) LoginSessionSnapshot {
	if strings.EqualFold(snap.Status, "SUCCEEDED") && snap.Email == "" && s.quotaSvc != nil {
		email, _ := s.quotaSvc.ResolveLocalIdentity(config.SlotConfig{
			SlotID:     snap.SlotID,
			EngineType: providerToEngineType(snap.Provider),
			HomeDir:    snap.HomeDir,
		})
		snap.Email = email
	}
	return snap
}

func (s *Server) handleLoginStart(w http.ResponseWriter, r *http.Request) {
	if r.Method != http.MethodPost {
		w.WriteHeader(http.StatusMethodNotAllowed)
		return
	}
	var req LoginStartRequest
	if err := json.NewDecoder(r.Body).Decode(&req); err != nil {
		writeJSON(w, http.StatusBadRequest, map[string]any{"error": "解析 JSON 失败: " + err.Error()})
		return
	}
	if s.pool != nil && strings.TrimSpace(req.SlotID) != "" {
		if cfg, ok := s.pool.GetSlotConfig(strings.TrimSpace(req.SlotID)); ok {
			if strings.TrimSpace(req.HomeDir) == "" && strings.TrimSpace(cfg.HomeDir) != "" {
				req.HomeDir = cfg.HomeDir
			}
			if strings.TrimSpace(req.CLIBinary) == "" && strings.TrimSpace(cfg.CLIBinary) != "" {
				req.CLIBinary = cfg.CLIBinary
			}
			rawProxy := strings.TrimSpace(req.ProxyURL)
			if (rawProxy == "" || strings.Contains(rawProxy, "***")) && strings.TrimSpace(cfg.ProxyURL) != "" {
				req.ProxyURL = cfg.ProxyURL
			}
		}
	}
	snap, err := s.loginMgr.Start(req)
	if err != nil {
		writeJSON(w, http.StatusBadRequest, map[string]any{"error": err.Error()})
		return
	}
	writeJSON(w, http.StatusOK, s.enrichLoginSnapshot(snap))
}

func (s *Server) handleLoginStatus(w http.ResponseWriter, r *http.Request) {
	if r.Method != http.MethodGet {
		w.WriteHeader(http.StatusMethodNotAllowed)
		return
	}
	sessionID := strings.Trim(strings.TrimPrefix(r.URL.Path, "/api/login/status/"), "/")
	if sessionID == "" {
		writeJSON(w, http.StatusBadRequest, map[string]any{"error": "session_id 不能为空"})
		return
	}
	snap, ok := s.loginMgr.Get(sessionID)
	if !ok {
		writeJSON(w, http.StatusNotFound, map[string]any{"error": "登录会话 " + sessionID + " 已失效（Worker 重启或超时会清除会话），请重新点击「启动 agy 远程登录」获取新的授权链接"})
		return
	}
	writeJSON(w, http.StatusOK, s.enrichLoginSnapshot(snap))
}

func (s *Server) handleLoginSubroutes(w http.ResponseWriter, r *http.Request) {
	rest := strings.Trim(strings.TrimPrefix(r.URL.Path, "/api/login/"), "/")
	if rest == "" || rest == "start" || strings.HasPrefix(rest, "status/") {
		writeJSON(w, http.StatusBadRequest, map[string]any{"error": "无效的登录会话路径"})
		return
	}
	parts := strings.Split(rest, "/")
	sessionID := strings.TrimSpace(parts[0])
	if sessionID == "" {
		writeJSON(w, http.StatusBadRequest, map[string]any{"error": "无效的 session_id"})
		return
	}

	if len(parts) == 2 && parts[1] == "input" {
		if r.Method != http.MethodPost {
			w.WriteHeader(http.StatusMethodNotAllowed)
			return
		}
		var req struct {
			Input string `json:"input"`
		}
		if err := json.NewDecoder(r.Body).Decode(&req); err != nil {
			writeJSON(w, http.StatusBadRequest, map[string]any{"error": "解析 JSON 失败: " + err.Error()})
			return
		}
		snap, err := s.loginMgr.SendInput(sessionID, req.Input)
		if err != nil {
			writeJSON(w, http.StatusBadRequest, map[string]any{"error": err.Error()})
			return
		}
		writeJSON(w, http.StatusOK, s.enrichLoginSnapshot(snap))
		return
	}

	if len(parts) == 1 {
		if r.Method != http.MethodDelete {
			w.WriteHeader(http.StatusMethodNotAllowed)
			return
		}
		if !s.loginMgr.Cancel(sessionID) {
			writeJSON(w, http.StatusNotFound, map[string]any{"error": "登录会话 " + sessionID + " 已失效（Worker 重启或超时会清除会话），请重新点击「启动 agy 远程登录」获取新的授权链接"})
			return
		}
		writeJSON(w, http.StatusOK, map[string]any{
			"ok":         true,
			"session_id": sessionID,
		})
		return
	}

	writeJSON(w, http.StatusNotFound, map[string]any{"error": "未知的登录操作路径"})
}

func (s *Server) handleDrain(w http.ResponseWriter, r *http.Request) {
	if r.Method != http.MethodPost {
		w.WriteHeader(http.StatusMethodNotAllowed)
		return
	}
	var req struct {
		Reason       string `json:"reason"`
		GraceSeconds int    `json:"grace_seconds"`
	}
	if r.ContentLength > 0 {
		_ = json.NewDecoder(r.Body).Decode(&req)
	}
	s.pool.TriggerDrain(req.Reason, req.GraceSeconds)
	writeJSON(w, http.StatusOK, map[string]any{
		"ok":       true,
		"draining": true,
	})
}

func (s *Server) handleReload(w http.ResponseWriter, r *http.Request) {
	if r.Method != http.MethodPost {
		w.WriteHeader(http.StatusMethodNotAllowed)
		return
	}
	var optionalCfg *config.WorkerConfig
	var bodyCfg config.WorkerConfig
	if r.ContentLength > 0 {
		if err := json.NewDecoder(r.Body).Decode(&bodyCfg); err == nil && len(bodyCfg.Slots) > 0 {
			optionalCfg = &bodyCfg
		}
	}
	diff, err := s.pool.ReloadConfig(r.Context(), optionalCfg)
	if err != nil {
		writeJSON(w, http.StatusBadRequest, map[string]any{"ok": false, "error": err.Error()})
		return
	}
	s.syncRuntimeCheckDefaults()
	writeJSON(w, http.StatusOK, map[string]any{
		"ok":   true,
		"diff": diff,
	})
}

func (s *Server) handleDiscover(w http.ResponseWriter, r *http.Request) {
	if r.Method != http.MethodGet {
		w.WriteHeader(http.StatusMethodNotAllowed)
		return
	}
	accs, err := config.DiscoverLocalAccounts(s.discoverHome)
	if err != nil {
		writeJSON(w, http.StatusInternalServerError, map[string]any{"error": err.Error()})
		return
	}
	writeJSON(w, http.StatusOK, map[string]any{
		"accounts": accs,
		"total":    len(accs),
	})
}

func (s *Server) handleDoctor(w http.ResponseWriter, r *http.Request) {
	if r.Method != http.MethodGet {
		w.WriteHeader(http.StatusMethodNotAllowed)
		return
	}
	ctx, cancel := context.WithTimeout(r.Context(), 15*time.Second)
	defer cancel()
	report, err := egress.RunDoctor(ctx, s.pool.ConfigSnapshot(), s.probeEndpoint)
	if err != nil {
		writeJSON(w, http.StatusInternalServerError, map[string]any{"error": err.Error()})
		return
	}
	writeJSON(w, http.StatusOK, report)
}

func (s *Server) handleMetrics(w http.ResponseWriter, r *http.Request) {
	if r.Method != http.MethodGet {
		w.WriteHeader(http.StatusMethodNotAllowed)
		return
	}
	st := s.pool.StatusSnapshot(s.infSrv)
	slots := s.pool.ListSlotViews()

	var sb strings.Builder
	sb.WriteString("# HELP tokendos_worker_inference_listening Whether the HTTP inference server is listening.\n")
	sb.WriteString("# TYPE tokendos_worker_inference_listening gauge\n")
	listenVal := 0
	if st.Inference.Listening {
		listenVal = 1
	}
	sb.WriteString(fmt.Sprintf("tokendos_worker_inference_listening{worker_id=%q} %d\n", st.WorkerID, listenVal))

	sb.WriteString("# HELP tokendos_worker_enabled_api_keys Number of enabled non-expired API keys.\n")
	sb.WriteString("# TYPE tokendos_worker_enabled_api_keys gauge\n")
	sb.WriteString(fmt.Sprintf("tokendos_worker_enabled_api_keys{worker_id=%q} %d\n", st.WorkerID, st.Inference.EnabledKeys))

	sb.WriteString("# HELP tokendos_worker_active_streams Total active inference streams on this worker.\n")
	sb.WriteString("# TYPE tokendos_worker_active_streams gauge\n")
	sb.WriteString(fmt.Sprintf("tokendos_worker_active_streams{worker_id=%q} %d\n", st.WorkerID, st.ActiveStreams))

	sb.WriteString("# HELP tokendos_slot_cooling Whether the slot is cooling due to soft cap or inactive window.\n")
	sb.WriteString("# TYPE tokendos_slot_cooling gauge\n")
	sb.WriteString("# HELP tokendos_slot_window_5h_usage_percent Estimated 5h rolling window usage percentage.\n")
	sb.WriteString("# TYPE tokendos_slot_window_5h_usage_percent gauge\n")
	sb.WriteString("# HELP tokendos_slot_window_5h_tokens Actual total tokens consumed in the 5h rolling window.\n")
	sb.WriteString("# TYPE tokendos_slot_window_5h_tokens gauge\n")
	sb.WriteString("# HELP tokendos_slot_window_5h_requests Total requests handled in the 5h rolling window.\n")
	sb.WriteString("# TYPE tokendos_slot_window_5h_requests gauge\n")
	sb.WriteString("# HELP tokendos_slot_active_streams Active inference streams on this slot.\n")
	sb.WriteString("# TYPE tokendos_slot_active_streams gauge\n")
	sb.WriteString("# HELP tokendos_slot_builtin_attempts_total Total blocked built-in tool attempts.\n")
	sb.WriteString("# TYPE tokendos_slot_builtin_attempts_total counter\n")
	sb.WriteString("# HELP tokendos_slot_rewritten_paths_total Total sanitized sandbox paths in outgoing tool calls.\n")
	sb.WriteString("# TYPE tokendos_slot_rewritten_paths_total counter\n")

	for _, sv := range slots {
		rt := sv.Runtime
		coolVal := 0
		if rt.Cooling {
			coolVal = 1
		}
		labels := fmt.Sprintf("slot_id=%q,engine=%q,tier=%q", rt.SlotID, rt.EngineType, rt.CapabilityTier)
		sb.WriteString(fmt.Sprintf("tokendos_slot_cooling{%s} %d\n", labels, coolVal))
		sb.WriteString(fmt.Sprintf("tokendos_slot_window_5h_usage_percent{%s} %.2f\n", labels, rt.Window5hUsagePercent))
		sb.WriteString(fmt.Sprintf("tokendos_slot_window_5h_tokens{%s} %d\n", labels, rt.Window5hTokens))
		sb.WriteString(fmt.Sprintf("tokendos_slot_window_5h_requests{%s} %d\n", labels, rt.Window5hRequests))
		sb.WriteString(fmt.Sprintf("tokendos_slot_active_streams{%s} %d\n", labels, rt.ActiveStreams))
		sb.WriteString(fmt.Sprintf("tokendos_slot_builtin_attempts_total{%s} %d\n", labels, rt.BuiltinAttempts))
		sb.WriteString(fmt.Sprintf("tokendos_slot_rewritten_paths_total{%s} %d\n", labels, rt.RewrittenPaths))
	}

	appendUsagePrometheusMetrics(r.Context(), &sb, st.WorkerID, s.pool.UsageStore())

	w.Header().Set("Content-Type", "text/plain; version=0.0.4; charset=utf-8")
	_, _ = w.Write([]byte(sb.String()))
}

func (s *Server) handlePublicIP(w http.ResponseWriter, r *http.Request) {
	if r.Method != http.MethodGet && r.Method != http.MethodPost {
		w.WriteHeader(http.StatusMethodNotAllowed)
		return
	}
	if s.ipDiscoverer == nil {
		writeJSON(w, http.StatusServiceUnavailable, map[string]any{"error": "公网 IP 探测服务未初始化"})
		return
	}
	q := r.URL.Query()
	force := q.Get("refresh") == "1" || strings.EqualFold(q.Get("refresh"), "true") ||
		q.Get("force") == "1" || strings.EqualFold(q.Get("force"), "true")

	res, err := s.ipDiscoverer.Discover(r.Context(), force)
	if err != nil {
		writeJSON(w, http.StatusBadGateway, map[string]any{"error": err.Error()})
		return
	}
	infCfg := s.pool.GetInferenceConfig()
	res.SuggestedBaseURL = discovery.SuggestPublicBaseURL(res.IP, infCfg.Listen)
	writeJSON(w, http.StatusOK, map[string]any{
		"ok":                 true,
		"ip":                 res.IP,
		"source":             res.Source,
		"cached":             res.Cached,
		"suggested_base_url": res.SuggestedBaseURL,
	})
}

func writeJSON(w http.ResponseWriter, status int, payload any) {
	w.Header().Set("Content-Type", "application/json; charset=utf-8")
	w.Header().Set("Cache-Control", "no-store")
	w.WriteHeader(status)
	_ = json.NewEncoder(w).Encode(payload)
}
