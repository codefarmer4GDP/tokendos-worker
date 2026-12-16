package httpapi

import (
	"compress/gzip"
	"context"
	"crypto/rand"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"log"
	"net"
	"net/http"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"github.com/codefarmer4GDP/tokendos-worker/internal/classify"
	"github.com/codefarmer4GDP/tokendos-worker/internal/config"
	"github.com/codefarmer4GDP/tokendos-worker/internal/dispatch"
	"github.com/codefarmer4GDP/tokendos-worker/internal/engine"
	"github.com/codefarmer4GDP/tokendos-worker/internal/ingress"
	edgepb "github.com/codefarmer4GDP/tokendos-worker/internal/proto"
	"github.com/codefarmer4GDP/tokendos-worker/internal/render"
	"github.com/codefarmer4GDP/tokendos-worker/internal/usage"
)

const (
	authFailureWindow = 60 * time.Second
	authFailureLimit  = 10
	authLockDuration  = 5 * time.Minute
	rpmWindowDuration = 60 * time.Second
)

var (
	sseKeepaliveInterval  = 15 * time.Second
	sseKeepaliveCheckTick = 5 * time.Second
)

type ctxKey string

const ctxKeyMatchedAPIKey ctxKey = "matched_api_key"

// Server 对外提供标准 OpenAI / Anthropic 兼容 HTTP 推理端点
type Server struct {
	pool *dispatch.Pool

	mu             sync.RWMutex
	cfg            config.InferenceConfig
	httpSrv        *http.Server
	ln             net.Listener
	boundAddr      string
	listening      bool
	disabledReason string
	lastError      string

	keyInflightMu sync.Mutex
	keyInflight   map[string]int

	rpmMu      sync.Mutex
	rpmWindows map[string][]time.Time

	authFailMu  sync.Mutex
	authFails   map[string][]time.Time
	lockedUntil map[string]time.Time

	reqSeq atomic.Uint64
}

// NewServer 创建独立 HTTP 推理服务端实例
func NewServer(pool *dispatch.Pool) *Server {
	s := &Server{
		pool:        pool,
		keyInflight: make(map[string]int),
		rpmWindows:  make(map[string][]time.Time),
		authFails:   make(map[string][]time.Time),
		lockedUntil: make(map[string]time.Time),
	}
	if pool != nil {
		s.cfg = pool.GetInferenceConfig()
	}
	return s
}

// Reconcile 根据当前 InferenceConfig 与已启用 Key 数量动态启停 HTTP 监听
func (s *Server) Reconcile(cfg config.InferenceConfig) error {
	cfg.ApplyDefaults()

	now := time.Now()
	enabledKeys := 0
	for _, k := range cfg.APIKeys {
		if k.Enabled && !k.IsExpired(now) {
			enabledKeys++
		}
	}

	s.mu.Lock()
	defer s.mu.Unlock()

	prevListen := s.cfg.Listen
	s.cfg = cfg
	wantListen := cfg.Enabled && enabledKeys > 0
	if !wantListen {
		s.stopListenerLocked()
		s.lastError = ""
		if !cfg.Enabled {
			s.disabledReason = "推理端点已停用"
		} else {
			s.disabledReason = "尚未创建已启用的 API Key（出于安全防护暂不开启监听）"
		}
		return nil
	}

	s.disabledReason = ""
	if s.listening && s.httpSrv != nil && prevListen == cfg.Listen && s.boundAddr != "" {
		// 监听地址未变化且已在运行，只刷新配置即可热生效
		s.lastError = ""
		return nil
	}

	s.stopListenerLocked()

	ln, err := net.Listen("tcp", cfg.Listen)
	if err != nil {
		s.lastError = err.Error()
		return fmt.Errorf("httpapi: 监听 %s 失败: %w", cfg.Listen, err)
	}

	srv := &http.Server{
		Handler:           s.Handler(),
		ReadHeaderTimeout: 10 * time.Second,
	}
	s.ln = ln
	s.httpSrv = srv
	s.boundAddr = ln.Addr().String()
	s.listening = true
	s.lastError = ""

	go func(server *http.Server, listener net.Listener) {
		_ = server.Serve(listener)
	}(srv, ln)

	return nil
}

func (s *Server) stopListenerLocked() {
	if s.httpSrv != nil {
		ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
		_ = s.httpSrv.Shutdown(ctx)
		cancel()
		s.httpSrv = nil
	}
	if s.ln != nil {
		_ = s.ln.Close()
		s.ln = nil
	}
	s.listening = false
	s.boundAddr = ""
}

// Close 优雅关闭推理 HTTP 服务
func (s *Server) Close() error {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.stopListenerLocked()
	return nil
}

// RuntimeStatus 返回供管理台与状态接口使用的实时运行快照
func (s *Server) RuntimeStatus() dispatch.InferenceStatusSnapshot {
	cfg := s.pool.GetInferenceConfig()
	now := time.Now()
	enabledKeys := 0
	for _, k := range cfg.APIKeys {
		if k.Enabled && !k.IsExpired(now) {
			enabledKeys++
		}
	}

	s.mu.RLock()
	defer s.mu.RUnlock()
	reason := s.disabledReason
	if !s.listening && reason == "" {
		if !cfg.Enabled {
			reason = "推理端点已停用"
		} else if enabledKeys == 0 {
			reason = "尚未创建已启用的 API Key（出于安全防护暂不开启监听）"
		}
	}
	return dispatch.InferenceStatusSnapshot{
		Enabled:        cfg.Enabled,
		Listening:      s.listening,
		ListenAddr:     cfg.Listen,
		BoundAddr:      s.boundAddr,
		PublicBaseURL:  cfg.PublicBaseURL,
		EnabledKeys:    enabledKeys,
		TotalKeys:      len(cfg.APIKeys),
		DisabledReason: reason,
		LastError:      s.lastError,
	}
}

// Handler 构建全部推理端点与健康检查路由
func (s *Server) Handler() http.Handler {
	mux := http.NewServeMux()
	mux.HandleFunc("/healthz", s.handleHealthz)
	mux.HandleFunc("/v1/models", s.withAuth("OPENAI_CHAT", s.handleModels))
	mux.HandleFunc("/models", s.withAuth("OPENAI_CHAT", s.handleModels))
	mux.HandleFunc("/v1/messages", s.withAuth(edgepb.IngressAnthropicMessages, s.handleInfer(edgepb.IngressAnthropicMessages)))
	mux.HandleFunc("/messages", s.withAuth(edgepb.IngressAnthropicMessages, s.handleInfer(edgepb.IngressAnthropicMessages)))
	mux.HandleFunc("/v1/chat/completions", s.withAuth(edgepb.IngressOpenAIChat, s.handleInfer(edgepb.IngressOpenAIChat)))
	mux.HandleFunc("/chat/completions", s.withAuth(edgepb.IngressOpenAIChat, s.handleInfer(edgepb.IngressOpenAIChat)))
	mux.HandleFunc("/v1/responses", s.withAuth(edgepb.IngressOpenAIResponses, s.handleInfer(edgepb.IngressOpenAIResponses)))
	mux.HandleFunc("/responses", s.withAuth(edgepb.IngressOpenAIResponses, s.handleInfer(edgepb.IngressOpenAIResponses)))
	return mux
}

func (s *Server) handleHealthz(w http.ResponseWriter, r *http.Request) {
	if r.Method != http.MethodGet {
		w.WriteHeader(http.StatusMethodNotAllowed)
		return
	}
	st := s.pool.StatusSnapshot(s)
	writeJSON(w, http.StatusOK, map[string]any{
		"status":         "ok",
		"worker_id":      st.WorkerID,
		"worker_version": st.WorkerVersion,
		"draining":       st.Draining,
		"listening":      st.Inference.Listening,
		"slots_count":    st.SlotsCount,
		"active_streams": st.ActiveStreams,
	})
}

func (s *Server) withAuth(ingressProto string, next http.HandlerFunc) http.HandlerFunc {
	return func(w http.ResponseWriter, r *http.Request) {
		remoteIP := extractRemoteIP(r.RemoteAddr)
		if s.isIPLocked(remoteIP) {
			w.Header().Set("Retry-After", "60")
			writeProtocolError(w, ingressProto, http.StatusTooManyRequests, "rate_limit_error", "Too many authentication failures, rate limit active")
			return
		}

		rawKey := extractBearerOrAPIKey(r.Header)
		if rawKey == "" {
			s.recordAuthFailure(remoteIP)
			writeProtocolError(w, ingressProto, http.StatusUnauthorized, "authentication_error", "Missing API key")
			return
		}

		matchedKey, ok := s.pool.MatchAPIKey(rawKey)
		if !ok {
			s.recordAuthFailure(remoteIP)
			writeProtocolError(w, ingressProto, http.StatusUnauthorized, "authentication_error", "Invalid or disabled API key")
			return
		}
		if matchedKey.IsExpired(time.Now()) {
			s.recordAuthFailure(remoteIP)
			writeProtocolError(w, ingressProto, http.StatusUnauthorized, "authentication_error", "API key has expired")
			return
		}
		if !isIPAllowed(remoteIP, matchedKey.IPAllowlist) {
			writeProtocolError(w, ingressProto, http.StatusForbidden, "permission_error", "Client IP is not in API key allowlist")
			return
		}

		s.clearAuthFailure(remoteIP)

		if matchedKey.RPM > 0 && !s.allowKeyRPM(matchedKey.ID, matchedKey.RPM) {
			w.Header().Set("Retry-After", "2")
			writeProtocolError(w, ingressProto, http.StatusTooManyRequests, "rate_limit_error", "API key RPM rate limit exceeded, please retry shortly")
			return
		}

		if !s.acquireKeyConcurrency(matchedKey.ID, matchedKey.MaxConcurrency) {
			w.Header().Set("Retry-After", "2")
			writeProtocolError(w, ingressProto, http.StatusTooManyRequests, "rate_limit_error", "API key concurrency rate limit reached, please retry shortly")
			return
		}
		defer s.releaseKeyConcurrency(matchedKey.ID)

		ctx := context.WithValue(r.Context(), ctxKeyMatchedAPIKey, matchedKey)
		next(w, r.WithContext(ctx))
	}
}

func (s *Server) handleModels(w http.ResponseWriter, r *http.Request) {
	if r.Method != http.MethodGet {
		w.WriteHeader(http.StatusMethodNotAllowed)
		return
	}
	keyCfg, _ := r.Context().Value(ctxKeyMatchedAPIKey).(config.APIKeyConfig)
	models := s.pool.ListAvailableModels(dispatch.SelectionFilter{
		AllowedSlots:   keyCfg.AllowedSlots,
		AllowedEngines: keyCfg.AllowedEngines,
		AllowedModels:  keyCfg.AllowedModels,
	})
	nowUnix := time.Now().Unix()
	data := make([]map[string]any, 0, len(models))
	for _, m := range models {
		data = append(data, map[string]any{
			"id":       m,
			"object":   "model",
			"created":  nowUnix,
			"owned_by": "tokendos-worker",
		})
	}
	writeJSON(w, http.StatusOK, map[string]any{
		"object": "list",
		"data":   data,
	})
}

var errUnsupportedEncoding = errors.New("unsupported request Content-Encoding")

// Bound both the wire bytes (including chunked uploads) and the expanded JSON.
// Read to EOF to validate the gzip trailer before dispatching any inference.
func readInferenceBody(w http.ResponseWriter, r *http.Request, maxBytes int64) ([]byte, error) {
	wire := http.MaxBytesReader(w, r.Body, maxBytes)
	if len(r.Header.Values("Content-Encoding")) > 1 {
		return nil, errUnsupportedEncoding
	}
	switch strings.ToLower(strings.TrimSpace(r.Header.Get("Content-Encoding"))) {
	case "", "identity":
		return io.ReadAll(wire)
	case "gzip":
		gz, err := gzip.NewReader(wire)
		if err != nil {
			return nil, err
		}
		defer gz.Close()
		body, err := io.ReadAll(http.MaxBytesReader(w, gz, maxBytes))
		if err == nil {
			// Even a later model/JSON error must not trigger a second uncompressed inference.
			w.Header().Set("X-TokenDos-Request-Decoded", "gzip")
			r.Header.Del("Content-Encoding")
			r.Header.Del("Content-Length")
			r.ContentLength = int64(len(body))
		}
		return body, err
	default:
		return nil, errUnsupportedEncoding
	}
}

func (s *Server) handleInfer(ingressProto string) http.HandlerFunc {
	return func(w http.ResponseWriter, r *http.Request) {
		if r.Method != http.MethodPost {
			w.WriteHeader(http.StatusMethodNotAllowed)
			return
		}

		keyCfg, _ := r.Context().Value(ctxKeyMatchedAPIKey).(config.APIKeyConfig)
		infCfg := s.pool.GetInferenceConfig()
		maxBytes := infCfg.MaxBodyBytes
		if maxBytes <= 0 {
			maxBytes = config.DefaultMaxBodyBytes
		}

		readStart := time.Now()
		rawBody, err := readInferenceBody(w, r, maxBytes)
		readEnd := time.Now()
		if err != nil {
			if errors.Is(err, errUnsupportedEncoding) {
				w.Header().Set("Accept-Encoding", "gzip, identity")
				writeProtocolError(w, ingressProto, http.StatusUnsupportedMediaType, "invalid_request_error", err.Error())
				return
			}
			var maxErr *http.MaxBytesError
			if errors.As(err, &maxErr) {
				writeProtocolError(w, ingressProto, http.StatusRequestEntityTooLarge, "invalid_request_error", "Request body exceeds max_body_bytes limit")
				return
			}
			writeProtocolError(w, ingressProto, http.StatusBadRequest, "invalid_request_error", "Failed to read request body: "+err.Error())
			return
		}

		// 仅返回有界诊断数据，不透出配置中的主机名。Worker 读包含解压，不含前置代理缓冲。
		node := sha256.Sum256([]byte(s.pool.WorkerID()))
		w.Header().Set("X-TokenDos-Worker-Node", hex.EncodeToString(node[:8]))
		w.Header().Set("X-TokenDos-Worker-Read-Ms", fmt.Sprint(readEnd.Sub(readStart).Milliseconds()))
		w.Header().Set("X-TokenDos-Worker-Body-Bytes", fmt.Sprint(len(rawBody)))
		cls := classify.Classify(rawBody, r.Header, false)
		reqID := s.nextRequestID(r.Header)
		req, err := ingress.ToCanonicalRequest(rawBody, ingressProto, reqID, "key:"+keyCfg.ID, r.Header, &cls)
		if err != nil {
			writeProtocolError(w, ingressProto, http.StatusBadRequest, "invalid_request_error", err.Error())
			return
		}
		if strings.TrimSpace(req.Model) == "" {
			writeProtocolError(w, ingressProto, http.StatusBadRequest, "invalid_request_error", "model is required")
			return
		}

		ignoredHeader := cls.IgnoredParamsHeaderValue()
		flusher, _ := w.(http.Flusher)

		inferCtx, cancelInfer := context.WithCancel(r.Context())
		defer cancelInfer()

		var zeroUsageContinuation bool
		var continuationSignaled bool
		var shortCircuit bool
		// 只记录引擎回调。短路响应没有引擎事件，不能把发出响应头的时间当成推理首包。
		var firstEvent atomic.Int64
		setTiming := func() {
			w.Header().Set("X-TokenDos-Worker-Before-Headers-Ms", fmt.Sprint(time.Since(readEnd).Milliseconds()))
			if elapsed := firstEvent.Load(); elapsed > 0 {
				w.Header().Set("X-TokenDos-Worker-First-Event-Ms", fmt.Sprint(elapsed/int64(time.Millisecond)))
			}
		}
		emitter := render.NewEmitter(
			ingressProto,
			req.Model,
			reqID,
			req.Stream,
			w,
			flusher,
			cls.StopSequences,
			req.Tools,
			cancelInfer,
			func() {
				setTiming()
				w.Header().Set("Content-Type", "text/event-stream; charset=utf-8")
				w.Header().Set("Cache-Control", "no-cache")
				w.Header().Set("Connection", "keep-alive")
				w.Header().Set("X-Accel-Buffering", "no")
				if ignoredHeader != "" {
					w.Header().Set(classify.HeaderIgnoredParams, ignoredHeader)
				}
				if zeroUsageContinuation {
					w.Header().Set("X-TokenDos-Tool-Continuation", "1")
				}
				if shortCircuit {
					w.Header().Set("X-TokenDos-Short-Circuit", "1")
				}
				w.WriteHeader(http.StatusOK)
			},
		)

		startedAt := time.Now()
		var (
			trace         dispatch.InferTrace
			firstOutputAt time.Time
			recStatus     = usage.StatusSuccess
			recHTTPStatus = http.StatusOK
			recErrCode    string
			recErrMsg     string
			recShortCirc  bool
		)
		setRecordErr := func(status int, code, msg string) {
			recStatus = usage.StatusError
			recHTTPStatus = status
			recErrCode = code
			recErrMsg = msg
		}
		defer func() {
			store := s.pool.UsageStore()
			if store == nil {
				return
			}
			durationMs := time.Since(startedAt).Milliseconds()
			var ttftMs int64
			if !firstOutputAt.IsZero() {
				ttftMs = firstOutputAt.Sub(startedAt).Milliseconds()
			}
			slotID := trace.SlotID
			if slotID == "" {
				slotID = req.SlotID
			}
			slotName := trace.SlotName
			if slotName == "" && slotID != "" {
				if sc, ok := s.pool.GetSlotConfig(slotID); ok {
					slotName = strings.TrimSpace(sc.Name)
				}
			}
			engineType := trace.EngineType
			upstreamModel := req.Model
			var inTok, outTok, cwTok, crTok, reasonTok int64
			var usageAvail bool
			if u := emitter.FinalUsage(); u != nil {
				inTok = int64(u.UncachedInputTokens)
				outTok = int64(u.OutputTokens)
				cwTok = int64(u.CacheWrite5mTokens) + int64(u.CacheWrite1hTokens)
				crTok = int64(u.CacheReadTokens)
				reasonTok = int64(u.ReasoningTokens)
				usageAvail = u.UsageAvailable
				if um := strings.TrimSpace(u.UpstreamModel); um != "" {
					upstreamModel = um
				}
				if engineType == "" && strings.TrimSpace(u.EngineType) != "" {
					engineType = strings.TrimSpace(u.EngineType)
				}
			}
			if recShortCirc {
				recStatus = usage.StatusShortCircuit
				engineType = "SHORT_CIRCUIT"
			} else if errDet := emitter.ErrorDetail(); errDet != nil && recStatus == usage.StatusSuccess {
				st := int(errDet.HTTPStatus)
				if st <= 0 {
					st = http.StatusBadGateway
				}
				setRecordErr(st, errDet.Code, errDet.Message)
			}
			store.Record(usage.Record{
				RequestID:           reqID,
				CreatedAt:           startedAt,
				APIKeyID:            keyCfg.ID,
				APIKeyName:          keyCfg.Name,
				SlotID:              slotID,
				SlotName:            slotName,
				EngineType:          engineType,
				IngressProtocol:     ingressProto,
				RequestedModel:      req.Model,
				UpstreamModel:       upstreamModel,
				Stream:              req.Stream,
				Status:              recStatus,
				HTTPStatus:          recHTTPStatus,
				ErrorCode:           recErrCode,
				ErrorMessage:        recErrMsg,
				DurationMs:          durationMs,
				TTFTMs:              ttftMs,
				InputTokens:         inTok,
				OutputTokens:        outTok,
				CacheCreationTokens: cwTok,
				CacheReadTokens:     crTok,
				ReasoningTokens:     reasonTok,
				UsageAvailable:      usageAvail,
				FailoverCount:       trace.FailoverCount,
			})
		}()

		// 声明式零消耗短路规则表：命中客户端明确允许空响应的 UI 装饰探针时，本地直接返回空响应，
		// 零上游配额消耗且避免污染主会话历史
		if sc, ok := engine.MatchShortCircuit(req); ok {
			log.Printf("[httpapi] req=%s model=%s stream=%v short-circuit rule=%s (0 upstream quota)", reqID, req.Model, req.Stream, sc.RuleName)
			recShortCirc = true
			shortCircuit = true
			if err := emitter.Accept(&edgepb.CanonicalEvent{
				EventType:  edgepb.EventFinish,
				StopReason: sc.StopReason,
				Usage:      &edgepb.UsageReceipt{},
			}); err != nil {
				setRecordErr(http.StatusInternalServerError, "api_error", "Failed to emit response")
				if !emitter.HasWrittenSSE() {
					writeProtocolError(w, ingressProto, http.StatusInternalServerError, "api_error", "Failed to emit response")
				}
				return
			}
			if req.Stream {
				return
			}
			respBytes, err := emitter.BuildNonStreamJSON()
			if err != nil {
				setRecordErr(http.StatusInternalServerError, "api_error", "Failed to serialize response")
				writeProtocolError(w, ingressProto, http.StatusInternalServerError, "api_error", "Failed to serialize response")
				return
			}
			if ignoredHeader != "" {
				w.Header().Set(classify.HeaderIgnoredParams, ignoredHeader)
			}
			w.Header().Set("X-TokenDos-Short-Circuit", "1")
			setTiming()
			w.Header().Set("Content-Type", "application/json; charset=utf-8")
			w.WriteHeader(http.StatusOK)
			_, _ = w.Write(respBytes)
			return
		}

		filter := dispatch.SelectionFilter{
			AllowedSlots:   keyCfg.AllowedSlots,
			AllowedEngines: keyCfg.AllowedEngines,
			AllowedModels:  keyCfg.AllowedModels,
			RequiresL0Only: cls.RequiresL0Only,
		}

		var stopKeepalive func()
		if req.Stream && sseKeepaliveInterval > 0 {
			kaCtx, kaCancel := context.WithCancel(inferCtx)
			kaDone := make(chan struct{})
			tickInterval := sseKeepaliveCheckTick
			if tickInterval <= 0 || tickInterval > sseKeepaliveInterval {
				tickInterval = sseKeepaliveInterval
			}
			go func() {
				defer close(kaDone)
				ticker := time.NewTicker(tickInterval)
				defer ticker.Stop()
				for {
					select {
					case <-kaCtx.Done():
						return
					case <-ticker.C:
						if err := emitter.WriteKeepalive(sseKeepaliveInterval); err != nil {
							return
						}
					}
				}
			}()
			stopKeepalive = func() {
				kaCancel()
				<-kaDone
			}
		}

		traceCtx := dispatch.WithInferTrace(inferCtx, &trace)
		inferErr := s.pool.Infer(traceCtx, req, filter, func(ev *edgepb.CanonicalEvent) error {
			if ev != nil && firstEvent.Load() == 0 {
				firstEvent.CompareAndSwap(0, time.Since(startedAt).Nanoseconds())
			}
			if ev != nil && (ev.ZeroUsageContinuation || (ev.Usage != nil && ev.Usage.ZeroUsageContinuation)) {
				zeroUsageContinuation = true
				if req.Stream && !continuationSignaled {
					continuationSignaled = true
					if emitter.HasWrittenSSE() {
						_ = emitter.WriteInternalComment(": x-tokendos-tool-continuation: 1")
					} else {
						w.Header().Set("X-TokenDos-Tool-Continuation", "1")
					}
				}
			}
			if ev != nil && firstOutputAt.IsZero() &&
				(ev.EventType == edgepb.EventTextDelta || ev.EventType == edgepb.EventThinkingDelta || ev.EventType == edgepb.EventToolCallStart) {
				firstOutputAt = time.Now()
			}
			return emitter.Accept(ev)
		})
		if stopKeepalive != nil {
			stopKeepalive()
		}

		// 若已进入 SSE 流但引擎异常返回且尚未写出终结帧，补发流内标准错误帧，避免静默截断流
		if emitter.HasWrittenSSE() && !emitter.Finished() && inferErr != nil &&
			!errors.Is(inferErr, context.Canceled) && r.Context().Err() == nil {
			_ = emitter.Accept(&edgepb.CanonicalEvent{
				RequestID: reqID,
				EventType: edgepb.EventError,
				Error: &edgepb.ErrorDetail{
					Code:       "engine_infer_error",
					HTTPStatus: http.StatusBadGateway,
					Message:    inferErr.Error(),
				},
			})
		}
		if (errors.Is(inferErr, context.Canceled) || r.Context().Err() != nil) && !emitter.Finished() {
			recStatus = usage.StatusCanceled
			recHTTPStatus = 499
			recErrCode = "client_canceled"
			recErrMsg = "Client canceled request"
		}

		// 若尚未向 SSE 写出任何帧，则统一映射 HTTP 错误状态码
		if !emitter.HasWrittenSSE() {
			setTiming()
			if errDetail := emitter.ErrorDetail(); errDetail != nil {
				status := int(errDetail.HTTPStatus)
				if status <= 0 {
					status = http.StatusBadGateway
				}
				if errDetail.RetryAfterSeconds > 0 {
					w.Header().Set("Retry-After", fmt.Sprintf("%d", errDetail.RetryAfterSeconds))
				}
				code := errDetail.Code
				if code == "" {
					code = "api_error"
				}
				setRecordErr(status, code, errDetail.Message)
				writeProtocolError(w, ingressProto, status, code, errDetail.Message)
				return
			}

			if inferErr != nil {
				switch {
				case errors.Is(inferErr, dispatch.ErrDraining):
					w.Header().Set("Retry-After", "5")
					setRecordErr(http.StatusServiceUnavailable, "overloaded_error", "Worker is draining")
					writeProtocolError(w, ingressProto, http.StatusServiceUnavailable, "overloaded_error", "Worker is draining")
				case errors.Is(inferErr, dispatch.ErrWorkerUnavailable):
					// 账号全部摘流/停用/冷却：重试不会自愈，回 503 而不是 429。
					// 对齐 sub2api no_account_error.go：429 会让 Codex 硬重试到上限，
					// 最终只显示 "exceeded retry limit, last status: 429" 并吞掉真实原因。
					w.Header().Set("Retry-After", "30")
					msg := "Service temporarily unavailable: all matching accounts are drained, disabled or cooling down. Please retry later"
					if raw := strings.TrimSpace(inferErr.Error()); raw != "" {
						prefix := dispatch.ErrWorkerUnavailable.Error() + ":"
						if strings.HasPrefix(raw, prefix) {
							if detail := strings.TrimSpace(strings.TrimPrefix(raw, prefix)); detail != "" {
								msg = fmt.Sprintf("Service temporarily unavailable: all matching accounts are drained, disabled or cooling down (%s). Please retry later", detail)
							}
						}
					}
					setRecordErr(http.StatusServiceUnavailable, "service_unavailable", msg)
					writeProtocolError(w, ingressProto, http.StatusServiceUnavailable, "service_unavailable", msg)
				case errors.Is(inferErr, dispatch.ErrWorkerBusy):
					w.Header().Set("Retry-After", "2")
					msg := "Worker busy: rate limit reached, please retry shortly"
					if raw := strings.TrimSpace(inferErr.Error()); raw != "" {
						prefix := dispatch.ErrWorkerBusy.Error() + ":"
						if strings.HasPrefix(raw, prefix) {
							if detail := strings.TrimSpace(strings.TrimPrefix(raw, prefix)); detail != "" {
								msg = fmt.Sprintf("Worker busy: rate limit reached (%s), please retry shortly", detail)
							}
						}
					}
					setRecordErr(http.StatusTooManyRequests, "rate_limit_error", msg)
					writeProtocolError(w, ingressProto, http.StatusTooManyRequests, "rate_limit_error", msg)
				case errors.Is(inferErr, dispatch.ErrUnsupportedByCLIEngine):
					reasons := strings.Join(cls.L0OnlyReasons, ", ")
					msg := "Request requires L0 parameters not supported by CLI engine: " + reasons
					setRecordErr(http.StatusBadRequest, "unsupported_by_cli_engine", msg)
					writeProtocolError(w, ingressProto, http.StatusBadRequest, "unsupported_by_cli_engine", msg)
				case errors.Is(inferErr, dispatch.ErrNoMatchingSlot):
					msg := "No enabled slot matches requested model or key permissions"
					setRecordErr(http.StatusNotFound, "model_not_found", msg)
					writeProtocolError(w, ingressProto, http.StatusNotFound, "model_not_found", msg)
				case errors.Is(inferErr, context.Canceled) || r.Context().Err() != nil:
					return
				default:
					setRecordErr(http.StatusBadGateway, "engine_infer_error", inferErr.Error())
					writeProtocolError(w, ingressProto, http.StatusBadGateway, "engine_infer_error", inferErr.Error())
				}
				return
			}
		}

		if req.Stream {
			return
		}

		respBytes, err := emitter.BuildNonStreamJSON()
		if err != nil {
			setRecordErr(http.StatusInternalServerError, "api_error", "Failed to serialize response")
			writeProtocolError(w, ingressProto, http.StatusInternalServerError, "api_error", "Failed to serialize response")
			return
		}
		if ignoredHeader != "" {
			w.Header().Set(classify.HeaderIgnoredParams, ignoredHeader)
		}
		if zeroUsageContinuation {
			w.Header().Set("X-TokenDos-Tool-Continuation", "1")
		}
		w.Header().Set("Content-Type", "application/json; charset=utf-8")
		w.WriteHeader(http.StatusOK)
		_, _ = w.Write(respBytes)
	}
}

func (s *Server) nextRequestID(h http.Header) string {
	if rid := strings.TrimSpace(h.Get("X-Request-Id")); rid != "" {
		return rid
	}
	seq := s.reqSeq.Add(1)
	b := make([]byte, 4)
	_, _ = rand.Read(b)
	return fmt.Sprintf("tdw_%d_%s", seq, hex.EncodeToString(b))
}

func (s *Server) acquireKeyConcurrency(keyID string, maxConc int) bool {
	if maxConc <= 0 {
		return true
	}
	s.keyInflightMu.Lock()
	defer s.keyInflightMu.Unlock()
	if s.keyInflight[keyID] >= maxConc {
		return false
	}
	s.keyInflight[keyID]++
	return true
}

func (s *Server) releaseKeyConcurrency(keyID string) {
	s.keyInflightMu.Lock()
	defer s.keyInflightMu.Unlock()
	if s.keyInflight[keyID] > 0 {
		s.keyInflight[keyID]--
	}
}

func (s *Server) allowKeyRPM(keyID string, rpm int) bool {
	if rpm <= 0 {
		return true
	}
	now := time.Now()
	cutoff := now.Add(-rpmWindowDuration)

	s.rpmMu.Lock()
	defer s.rpmMu.Unlock()
	ts := s.rpmWindows[keyID]
	kept := ts[:0]
	for _, t := range ts {
		if t.After(cutoff) {
			kept = append(kept, t)
		}
	}
	if len(kept) >= rpm {
		s.rpmWindows[keyID] = kept
		return false
	}
	kept = append(kept, now)
	s.rpmWindows[keyID] = kept
	return true
}

func (s *Server) isIPLocked(ip string) bool {
	if ip == "" {
		return false
	}
	now := time.Now()
	s.authFailMu.Lock()
	defer s.authFailMu.Unlock()
	until, ok := s.lockedUntil[ip]
	if !ok {
		return false
	}
	if now.After(until) {
		delete(s.lockedUntil, ip)
		return false
	}
	return true
}

func (s *Server) recordAuthFailure(ip string) {
	if ip == "" {
		return
	}
	now := time.Now()
	cutoff := now.Add(-authFailureWindow)
	s.authFailMu.Lock()
	defer s.authFailMu.Unlock()
	ts := s.authFails[ip]
	kept := ts[:0]
	for _, t := range ts {
		if t.After(cutoff) {
			kept = append(kept, t)
		}
	}
	kept = append(kept, now)
	if len(kept) >= authFailureLimit {
		s.lockedUntil[ip] = now.Add(authLockDuration)
		delete(s.authFails, ip)
		return
	}
	s.authFails[ip] = kept
}

func (s *Server) clearAuthFailure(ip string) {
	if ip == "" {
		return
	}
	s.authFailMu.Lock()
	delete(s.authFails, ip)
	delete(s.lockedUntil, ip)
	s.authFailMu.Unlock()
}

func extractRemoteIP(remoteAddr string) string {
	host, _, err := net.SplitHostPort(strings.TrimSpace(remoteAddr))
	if err != nil {
		return strings.TrimSpace(remoteAddr)
	}
	return host
}

func extractBearerOrAPIKey(h http.Header) string {
	auth := strings.TrimSpace(h.Get("Authorization"))
	if len(auth) > 7 && strings.EqualFold(auth[:7], "Bearer ") {
		return strings.TrimSpace(auth[7:])
	}
	if xk := strings.TrimSpace(h.Get("x-api-key")); xk != "" {
		return xk
	}
	return ""
}

func isIPAllowed(remoteIP string, allowlist []string) bool {
	if len(allowlist) == 0 {
		return true
	}
	ip := net.ParseIP(strings.TrimSpace(remoteIP))
	if ip == nil {
		return false
	}
	for _, item := range allowlist {
		c := strings.TrimSpace(item)
		if c == "" {
			continue
		}
		if _, ipNet, err := net.ParseCIDR(c); err == nil {
			if ipNet.Contains(ip) {
				return true
			}
		} else if allowIP := net.ParseIP(c); allowIP != nil {
			if allowIP.Equal(ip) {
				return true
			}
		}
	}
	return false
}

func writeProtocolError(w http.ResponseWriter, ingressProto string, status int, errType, message string) {
	if ingress.NormalizeIngressProtocol(ingressProto) == edgepb.IngressAnthropicMessages {
		writeJSON(w, status, map[string]any{
			"type": "error",
			"error": map[string]any{
				"type":    errType,
				"message": message,
			},
		})
		return
	}
	code := errType
	if status == http.StatusTooManyRequests {
		code = "rate_limit_exceeded"
	} else if errType == "model_not_found" {
		errType = "invalid_request_error"
		code = "model_not_found"
	}
	writeJSON(w, status, map[string]any{
		"error": map[string]any{
			"type":    errType,
			"code":    code,
			"message": message,
		},
	})
}

func writeJSON(w http.ResponseWriter, status int, payload any) {
	w.Header().Set("Content-Type", "application/json; charset=utf-8")
	w.WriteHeader(status)
	_ = json.NewEncoder(w).Encode(payload)
}
