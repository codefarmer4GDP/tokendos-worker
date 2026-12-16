package httpapi

import (
	"bytes"
	"compress/gzip"
	"context"
	"encoding/json"
	"fmt"
	"io"
	"net"
	"net/http"
	"net/http/httptest"
	"path/filepath"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/codefarmer4GDP/tokendos-worker/internal/classify"
	"github.com/codefarmer4GDP/tokendos-worker/internal/config"
	"github.com/codefarmer4GDP/tokendos-worker/internal/dispatch"
	"github.com/codefarmer4GDP/tokendos-worker/internal/engine"
	edgepb "github.com/codefarmer4GDP/tokendos-worker/internal/proto"
)

type fakeEngine struct {
	slot    config.SlotConfig
	inferFn func(ctx context.Context, req *edgepb.CanonicalRequest, emit engine.EventEmitter) error
}

func (f *fakeEngine) Start(ctx context.Context) error { return nil }
func (f *fakeEngine) Close() error                    { return nil }
func (f *fakeEngine) Health() engine.HealthStatus {
	return engine.HealthStatus{Healthy: true, Status: "ONLINE", UpdatedAt: time.Now()}
}
func (f *fakeEngine) SlotState() engine.SlotRuntimeState {
	return engine.SlotRuntimeState{
		SlotID:         f.slot.SlotID,
		EngineType:     f.slot.EngineType,
		CapabilityTier: f.slot.CapabilityTier(),
		Models:         f.slot.Models,
		Status:         "ONLINE",
		MaxConcurrency: int32(f.slot.MaxConcurrency),
		SoftCapPercent: int32(f.slot.SoftCapPercent),
	}
}
func (f *fakeEngine) Infer(ctx context.Context, req *edgepb.CanonicalRequest, emit engine.EventEmitter) error {
	if f.inferFn != nil {
		return f.inferFn(ctx, req, emit)
	}
	if len(req.Tools) > 0 && len(req.Messages) == 1 {
		_ = emit(&edgepb.CanonicalEvent{EventType: edgepb.EventToolCallStart, CallID: "tc_1", ToolName: req.Tools[0].Name})
		_ = emit(&edgepb.CanonicalEvent{EventType: edgepb.EventToolCallArgsDelta, CallID: "tc_1", ArgsJSONChunk: `{"path":"a.txt"}`})
		_ = emit(&edgepb.CanonicalEvent{EventType: edgepb.EventToolCallEnd, CallID: "tc_1"})
		return emit(&edgepb.CanonicalEvent{EventType: edgepb.EventFinish, StopReason: "tool_use", Usage: &edgepb.UsageReceipt{UncachedInputTokens: 12, OutputTokens: 8}})
	}
	_ = emit(&edgepb.CanonicalEvent{EventType: edgepb.EventTextDelta, Text: "Hello "})
	_ = emit(&edgepb.CanonicalEvent{EventType: edgepb.EventTextDelta, Text: "world"})
	return emit(&edgepb.CanonicalEvent{EventType: edgepb.EventFinish, Usage: &edgepb.UsageReceipt{UncachedInputTokens: 15, CacheReadTokens: 5, OutputTokens: 6}})
}

func TestHTTPAPIEndpointsAuthRateLimitBusyAndToolFlow(t *testing.T) {
	tmpDir := t.TempDir()
	cfgPath := filepath.Join(tmpDir, "accounts.yaml")

	cfg := &config.WorkerConfig{
		WorkerID: "w-http-1",
		Inference: config.InferenceConfig{
			Enabled:     true,
			Listen:      "127.0.0.1:0",
			QueueWaitMs: 60,
		},
		Slots: []config.SlotConfig{
			{
				SlotID:         "claude-slot-1",
				EngineType:     config.EngineClaudeCLI,
				Models:         []string{"claude-sonnet-4-5"},
				SoftCapPercent: 75,
				Enabled:        true,
			},
		},
	}

	holdCh := make(chan struct{})
	pool := dispatch.New(cfg, cfgPath, func(slot config.SlotConfig) engine.Engine {
		return &fakeEngine{
			slot: slot,
			inferFn: func(ctx context.Context, req *edgepb.CanonicalRequest, emit engine.EventEmitter) error {
				if req.RequestID == "hold-req" {
					select {
					case <-holdCh:
					case <-ctx.Done():
						return ctx.Err()
					}
				}
				return (&fakeEngine{slot: slot}).Infer(ctx, req, emit)
			},
		}
	})

	srv := NewServer(pool)
	defer srv.Close()

	// 1. 安全护栏：无 Key 时 Reconcile 不得监听
	if err := srv.Reconcile(pool.GetInferenceConfig()); err != nil {
		t.Fatalf("Reconcile without keys failed: %v", err)
	}
	if st := srv.RuntimeStatus(); st.Listening {
		t.Fatalf("expected listening=false without enabled keys")
	}

	// 2. 创建 Key 后热启用 Reconcile
	keyRes, err := pool.CreateAPIKey(dispatch.CreateAPIKeyRequest{Name: "gateway-main", RPM: 20})
	if err != nil {
		t.Fatalf("CreateAPIKey failed: %v", err)
	}
	if err := srv.Reconcile(pool.GetInferenceConfig()); err != nil {
		t.Fatalf("Reconcile with key failed: %v", err)
	}
	if st := srv.RuntimeStatus(); !st.Listening || st.BoundAddr == "" {
		t.Fatalf("expected listening=true after creating key, got %+v", st)
	}

	ts := httptest.NewServer(srv.Handler())
	defer ts.Close()

	// 3. 无 Key / 错 Key -> 401
	resp, _ := http.Post(ts.URL+"/v1/messages", "application/json", bytes.NewReader([]byte(`{}`)))
	resp.Body.Close()
	if resp.StatusCode != http.StatusUnauthorized {
		t.Fatalf("expected 401 without key, got %d", resp.StatusCode)
	}

	// 4. GET /healthz & GET /v1/models
	resp, _ = http.Get(ts.URL + "/healthz")
	resp.Body.Close()
	if resp.StatusCode != http.StatusOK {
		t.Fatalf("expected 200 on /healthz, got %d", resp.StatusCode)
	}

	mReq, _ := http.NewRequest(http.MethodGet, ts.URL+"/v1/models", nil)
	mReq.Header.Set("Authorization", "Bearer "+keyRes.APIKey)
	resp, _ = http.DefaultClient.Do(mReq)
	mBytes, _ := io.ReadAll(resp.Body)
	resp.Body.Close()
	if resp.StatusCode != 200 || !strings.Contains(string(mBytes), "claude-sonnet-4-5") {
		t.Fatalf("unexpected /v1/models response: status=%d body=%s", resp.StatusCode, string(mBytes))
	}

	// 5. 流式 Anthropic /v1/messages + X-TokenDos-Ignored-Params
	sReq, _ := http.NewRequest(http.MethodPost, ts.URL+"/v1/messages", bytes.NewReader([]byte(`{
		"model": "claude-sonnet-4-5",
		"stream": true,
		"temperature": 0.5,
		"messages": [{"role":"user","content":"hi"}]
	}`)))
	sReq.Header.Set("x-api-key", keyRes.APIKey)
	resp, _ = http.DefaultClient.Do(sReq)
	sBody, _ := io.ReadAll(resp.Body)
	resp.Body.Close()
	if resp.StatusCode != 200 || resp.Header.Get(classify.HeaderIgnoredParams) != "temperature" {
		t.Fatalf("unexpected stream response status=%d ignored=%s", resp.StatusCode, resp.Header.Get(classify.HeaderIgnoredParams))
	}
	if len(resp.Header.Get("X-TokenDos-Worker-Node")) != 16 || resp.Header.Get("X-TokenDos-Worker-First-Event-Ms") == "" ||
		resp.Header.Get("X-TokenDos-Worker-Before-Headers-Ms") == "" {
		t.Fatal("missing worker timing at SSE header commit")
	}
	if !strings.Contains(string(sBody), "event: message_start") || !strings.Contains(string(sBody), "Hello ") || !strings.Contains(string(sBody), "event: message_stop") {
		t.Fatalf("unexpected Anthropic SSE body: %s", string(sBody))
	}

	// 6. 非流式工具调用 (OpenAI Chat)
	tReq, _ := http.NewRequest(http.MethodPost, ts.URL+"/v1/chat/completions", bytes.NewReader([]byte(`{
		"model": "claude-sonnet-4-5",
		"stream": false,
		"messages": [{"role":"user","content":"read a.txt"}],
		"tools": [{"type":"function","function":{"name":"read","parameters":{"type":"object"}}}]
	}`)))
	tReq.Header.Set("Authorization", "Bearer "+keyRes.APIKey)
	resp, _ = http.DefaultClient.Do(tReq)
	tBody, _ := io.ReadAll(resp.Body)
	resp.Body.Close()
	if resp.StatusCode != 200 || !strings.Contains(string(tBody), `"tool_calls"`) || !strings.Contains(string(tBody), `"read"`) {
		t.Fatalf("unexpected OpenAI tool call response: %s", string(tBody))
	}

	// 7. 强特征 n=2 对纯 CLI 槽位返回 400 unsupported_by_cli_engine
	badReq, _ := http.NewRequest(http.MethodPost, ts.URL+"/v1/chat/completions", bytes.NewReader([]byte(`{
		"model": "claude-sonnet-4-5",
		"n": 2,
		"messages": [{"role":"user","content":"hi"}]
	}`)))
	badReq.Header.Set("Authorization", "Bearer "+keyRes.APIKey)
	resp, _ = http.DefaultClient.Do(badReq)
	badBody, _ := io.ReadAll(resp.Body)
	resp.Body.Close()
	if resp.StatusCode != http.StatusBadRequest || !strings.Contains(string(badBody), "unsupported_by_cli_engine") {
		t.Fatalf("expected 400 unsupported_by_cli_engine, got status=%d body=%s", resp.StatusCode, string(badBody))
	}

	// 8. 槽位占满时返回标准速率型 429 + Retry-After
	var wg sync.WaitGroup
	wg.Add(1)
	go func() {
		defer wg.Done()
		hReq, _ := http.NewRequest(http.MethodPost, ts.URL+"/v1/messages", bytes.NewReader([]byte(`{
			"model": "claude-sonnet-4-5",
			"messages": [{"role":"user","content":"hold"}]
		}`)))
		hReq.Header.Set("Authorization", "Bearer "+keyRes.APIKey)
		hReq.Header.Set("X-Request-Id", "hold-req")
		r, _ := http.DefaultClient.Do(hReq)
		if r != nil {
			r.Body.Close()
		}
	}()
	time.Sleep(25 * time.Millisecond)

	bReq, _ := http.NewRequest(http.MethodPost, ts.URL+"/v1/messages", bytes.NewReader([]byte(`{
		"model": "claude-sonnet-4-5",
		"messages": [{"role":"user","content":"busy"}]
	}`)))
	bReq.Header.Set("Authorization", "Bearer "+keyRes.APIKey)
	resp, _ = http.DefaultClient.Do(bReq)
	busyBytes, _ := io.ReadAll(resp.Body)
	resp.Body.Close()
	close(holdCh)
	wg.Wait()

	if resp.StatusCode != http.StatusTooManyRequests || resp.Header.Get("Retry-After") == "" {
		t.Fatalf("expected 429 + Retry-After, got status=%d retry=%s", resp.StatusCode, resp.Header.Get("Retry-After"))
	}
	var busyObj map[string]any
	_ = json.Unmarshal(busyBytes, &busyObj)
	if !strings.Contains(strings.ToLower(string(busyBytes)), "rate limit") {
		t.Fatalf("expected rate limit wording for server isRateLimit429 match, got %s", string(busyBytes))
	}

	// 9. IP 白名单限制 -> 403
	deniedKey, err := pool.CreateAPIKey(dispatch.CreateAPIKeyRequest{
		Name:        "strict-ip",
		IPAllowlist: []string{"203.0.113.10/32"},
	})
	if err != nil {
		t.Fatalf("CreateAPIKey strict-ip failed: %v", err)
	}
	fReq, _ := http.NewRequest(http.MethodPost, ts.URL+"/v1/messages", bytes.NewReader([]byte(`{"model":"claude-sonnet-4-5","messages":[{"role":"user","content":"hi"}]}`)))
	fReq.Header.Set("Authorization", "Bearer "+deniedKey.APIKey)
	resp, _ = http.DefaultClient.Do(fReq)
	resp.Body.Close()
	if resp.StatusCode != http.StatusForbidden {
		t.Fatalf("expected 403 for disallowed client IP, got %d", resp.StatusCode)
	}

	// 10. 不带 /v1 前缀的兼容路由（如 /responses）同样生效
	noV1Req, _ := http.NewRequest(http.MethodPost, ts.URL+"/responses", bytes.NewReader([]byte(`{
		"model": "claude-sonnet-4-5",
		"input": "hello without v1"
	}`)))
	noV1Req.Header.Set("Authorization", "Bearer "+keyRes.APIKey)
	resp, err = http.DefaultClient.Do(noV1Req)
	if err != nil {
		t.Fatalf("POST /responses failed: %v", err)
	}
	noV1Body, _ := io.ReadAll(resp.Body)
	resp.Body.Close()
	if resp.StatusCode != http.StatusOK || !strings.Contains(string(noV1Body), "Hello world") {
		t.Fatalf("expected 200 from /responses alias, got status=%d body=%s", resp.StatusCode, string(noV1Body))
	}
	for _, tc := range []struct {
		data   string
		status int
	}{
		{`{"model":"claude-sonnet-4-5","input":"` + strings.Repeat("hello ", 5000) + `"}`, 200},
		{`{"input":"missing model"}`, 400},
	} {
		var wire bytes.Buffer
		gz := gzip.NewWriter(&wire)
		io.WriteString(gz, tc.data)
		if err := gz.Close(); err != nil {
			t.Fatal(err)
		}
		req, _ := http.NewRequest(http.MethodPost, ts.URL+"/v1/responses", &wire)
		req.Header.Set("Authorization", "Bearer "+keyRes.APIKey)
		req.Header.Set("Content-Type", "application/json")
		req.Header.Set("Content-Encoding", "gzip")
		res, err := http.DefaultClient.Do(req)
		if err != nil {
			t.Fatal(err)
		}
		data, _ := io.ReadAll(res.Body)
		res.Body.Close()
		if len(res.Header.Get("X-TokenDos-Worker-Node")) != 16 || res.Header.Get("X-TokenDos-Worker-Read-Ms") == "" ||
			res.Header.Get("X-TokenDos-Worker-Body-Bytes") != fmt.Sprint(len(tc.data)) ||
			(tc.status == 200 && (res.Header.Get("X-TokenDos-Worker-Before-Headers-Ms") == "" || res.Header.Get("X-TokenDos-Worker-First-Event-Ms") == "")) {
			t.Fatalf("missing worker timing for compressed request, status=%d", res.StatusCode)
		}
		if res.StatusCode != tc.status || res.Header.Get("X-TokenDos-Request-Decoded") != "gzip" ||
			(tc.status == 200 && !bytes.Contains(data, []byte("Hello world"))) {
			t.Fatalf("unexpected compressed inference response: %d %s", res.StatusCode, data)
		}
	}

	// 10b. /responses 携带 web_search 等内置工具时，非严格模式应降级忽略而不是 400 unsupported_by_cli_engine
	webSearchReq, _ := http.NewRequest(http.MethodPost, ts.URL+"/responses", bytes.NewReader([]byte(`{
		"model": "claude-sonnet-4-5",
		"input": "hello with web_search",
		"tools": [{"type": "web_search"}]
	}`)))
	webSearchReq.Header.Set("Authorization", "Bearer "+keyRes.APIKey)
	resp, err = http.DefaultClient.Do(webSearchReq)
	if err != nil {
		t.Fatalf("POST /responses with web_search failed: %v", err)
	}
	wsBody, _ := io.ReadAll(resp.Body)
	resp.Body.Close()
	if resp.StatusCode != http.StatusOK || !strings.Contains(string(wsBody), "Hello world") {
		t.Fatalf("expected 200 from /responses with web_search, got status=%d body=%s", resp.StatusCode, string(wsBody))
	}
	if ignored := resp.Header.Get("X-TokenDos-Ignored-Params"); !strings.Contains(ignored, "tool:web_search") {
		t.Fatalf("expected X-TokenDos-Ignored-Params to contain tool:web_search, got %q", ignored)
	}

	// 10c. /v1/messages 携带 web_search_20250305 且 tool_choice 强制指向 web_search 时，非严格模式应降级放行
	anthropicWSReq, _ := http.NewRequest(http.MethodPost, ts.URL+"/v1/messages", bytes.NewReader([]byte(`{
		"model": "claude-sonnet-4-5",
		"messages": [{"role":"user","content":"search latest news"}],
		"tools": [{"type":"web_search_20250305","name":"web_search","max_uses":8}],
		"tool_choice": {"type":"tool","name":"web_search"}
	}`)))
	anthropicWSReq.Header.Set("Authorization", "Bearer "+keyRes.APIKey)
	resp, err = http.DefaultClient.Do(anthropicWSReq)
	if err != nil {
		t.Fatalf("POST /v1/messages with forced web_search failed: %v", err)
	}
	anthropicWSBody, _ := io.ReadAll(resp.Body)
	resp.Body.Close()
	if resp.StatusCode != http.StatusOK || !strings.Contains(string(anthropicWSBody), "Hello world") {
		t.Fatalf("expected 200 from /v1/messages with forced web_search, got status=%d body=%s", resp.StatusCode, string(anthropicWSBody))
	}
	ignored := resp.Header.Get("X-TokenDos-Ignored-Params")
	if !strings.Contains(ignored, "tool_choice") || !strings.Contains(ignored, "tool:web_search_20250305") {
		t.Fatalf("expected X-TokenDos-Ignored-Params to contain tool_choice and tool:web_search_20250305, got %q", ignored)
	}

	// 11. 修改 Listen 地址后 Reconcile 必须重新绑定新端口
	prevBound := srv.RuntimeStatus().BoundAddr
	if _, err := pool.UpdateInferenceConfig(dispatch.InferenceConfigPatch{
		Listen: strPtr("127.0.0.1:0"),
	}); err != nil {
		t.Fatalf("UpdateInferenceConfig failed: %v", err)
	}
	// 用带新配置调 Reconcile：将 Listen 从 prevListen("127.0.0.1:0") 切换到另一个显式随机端口后再切换
	lnProbe, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatalf("probe listen failed: %v", err)
	}
	nextListenAddr := lnProbe.Addr().String()
	_ = lnProbe.Close()

	nextInf := pool.GetInferenceConfig()
	nextInf.Listen = nextListenAddr
	if err := srv.Reconcile(nextInf); err != nil {
		t.Fatalf("Reconcile to new listen addr %s failed: %v", nextListenAddr, err)
	}
	newBound := srv.RuntimeStatus().BoundAddr
	if newBound == "" || newBound == prevBound || newBound != nextListenAddr {
		t.Fatalf("expected bound addr changed from %q to %q, got %q", prevBound, nextListenAddr, newBound)
	}
}

func TestHTTPAPIOpenAIResponsesToolResumeFallsBackToIdleSlot(t *testing.T) {
	cfgPath := filepath.Join(t.TempDir(), "accounts.yaml")
	cfg := &config.WorkerConfig{
		WorkerID: "w-http-tool-fallback",
		Inference: config.InferenceConfig{
			Enabled:     true,
			Listen:      "127.0.0.1:0",
			QueueWaitMs: 250,
			Routing: config.RoutingConfig{
				Strategy:           "sequential",
				StickySession:      boolPtr(true),
				StickyBusyFallback: boolPtr(true),
			},
		},
		Slots: []config.SlotConfig{
			{SlotID: "slot-1", EngineType: config.EngineAntigravityCLI, Models: []string{"gemini-4-hydrogen"}, MaxConcurrency: 1, Enabled: true},
			{SlotID: "slot-2", EngineType: config.EngineAntigravityCLI, Models: []string{"gemini-4-hydrogen"}, MaxConcurrency: 1, Enabled: true},
		},
	}

	holdCh := make(chan struct{})
	holdEntered := make(chan struct{}, 1)
	pool := dispatch.New(cfg, cfgPath, func(slot config.SlotConfig) engine.Engine {
		return &fakeEngine{
			slot: slot,
			inferFn: func(ctx context.Context, req *edgepb.CanonicalRequest, emit engine.EventEmitter) error {
				if req.RequestID == "hold-slot-1" {
					select {
					case holdEntered <- struct{}{}:
					default:
					}
					select {
					case <-holdCh:
					case <-ctx.Done():
						return ctx.Err()
					}
				}
				_ = emit(&edgepb.CanonicalEvent{EventType: edgepb.EventTextDelta, Text: "served-by:" + slot.SlotID})
				return emit(&edgepb.CanonicalEvent{
					EventType: edgepb.EventFinish,
					Usage:     &edgepb.UsageReceipt{UncachedInputTokens: 10, OutputTokens: 5},
				})
			},
		}
	})

	keyRes, err := pool.CreateAPIKey(dispatch.CreateAPIKeyRequest{Name: "gateway-openai"})
	if err != nil {
		t.Fatalf("CreateAPIKey failed: %v", err)
	}
	srv := NewServer(pool)
	defer srv.Close()
	ts := httptest.NewServer(srv.Handler())
	defer ts.Close()

	// 1. 首轮 /v1/responses 绑定到 slot-1
	req1, _ := http.NewRequest(http.MethodPost, ts.URL+"/v1/responses", bytes.NewReader([]byte(`{
		"model": "gemini-4-hydrogen",
		"prompt_cache_key": "sess-openai-1",
		"input": [{"role": "user", "content": "hi"}]
	}`)))
	req1.Header.Set("Authorization", "Bearer "+keyRes.APIKey)
	resp, err := http.DefaultClient.Do(req1)
	if err != nil {
		t.Fatalf("req1 failed: %v", err)
	}
	b1, _ := io.ReadAll(resp.Body)
	resp.Body.Close()
	if resp.StatusCode != http.StatusOK || !strings.Contains(string(b1), "served-by:slot-1") {
		t.Fatalf("expected req1 served by slot-1, got status=%d body=%s", resp.StatusCode, string(b1))
	}

	// 2. 其他请求占住 slot-1 超过 QueueWaitMs
	var wg sync.WaitGroup
	wg.Add(1)
	go func() {
		defer wg.Done()
		hReq, _ := http.NewRequest(http.MethodPost, ts.URL+"/v1/responses", bytes.NewReader([]byte(`{
			"model": "gemini-4-hydrogen",
			"prompt_cache_key": "sess-other",
			"input": [{"role": "user", "content": "hold"}]
		}`)))
		hReq.Header.Set("Authorization", "Bearer "+keyRes.APIKey)
		hReq.Header.Set("X-Request-Id", "hold-slot-1")
		r, _ := http.DefaultClient.Do(hReq)
		if r != nil {
			r.Body.Close()
		}
	}()
	select {
	case <-holdEntered:
	case <-time.After(time.Second):
		close(holdCh)
		wg.Wait()
		t.Fatal("timed out waiting for hold-slot-1")
	}

	// 3. 同一会话携带 function_call_output (tool_result) 发起 /v1/responses，应分流到空闲的 slot-2 而非 429
	req2, _ := http.NewRequest(http.MethodPost, ts.URL+"/v1/responses", bytes.NewReader([]byte(`{
		"model": "gemini-4-hydrogen",
		"prompt_cache_key": "sess-openai-1",
		"input": [
			{"role": "user", "content": "run tool"},
			{"type": "function_call", "call_id": "call_1", "name": "read", "arguments": "{}"},
			{"type": "function_call_output", "call_id": "call_1", "output": "ok"}
		]
	}`)))
	req2.Header.Set("Authorization", "Bearer "+keyRes.APIKey)
	resp2, err := http.DefaultClient.Do(req2)
	if err != nil {
		close(holdCh)
		wg.Wait()
		t.Fatalf("req2 failed: %v", err)
	}
	b2, _ := io.ReadAll(resp2.Body)
	resp2.Body.Close()
	close(holdCh)
	wg.Wait()

	if resp2.StatusCode != http.StatusOK || !strings.Contains(string(b2), "served-by:slot-2") {
		t.Fatalf("expected /v1/responses tool_result to fall back to slot-2 with 200, got status=%d body=%s", resp2.StatusCode, string(b2))
	}
}

func TestHTTPAPIShortCircuitSetsHeaderAndZeroUsage(t *testing.T) {
	tmpDir := t.TempDir()
	cfgPath := filepath.Join(tmpDir, "accounts.yaml")

	cfg := &config.WorkerConfig{
		WorkerID: "w-http-sc",
		Inference: config.InferenceConfig{
			Enabled:     true,
			Listen:      "127.0.0.1:0",
			QueueWaitMs: 60,
		},
		Slots: []config.SlotConfig{
			{
				SlotID:     "agy-slot-1",
				EngineType: config.EngineAntigravityCLI,
				Models:     []string{"gemini-4-hydrogen-high"},
				Enabled:    true,
			},
		},
	}

	pool := dispatch.New(cfg, cfgPath, func(slot config.SlotConfig) engine.Engine {
		return &fakeEngine{
			slot: slot,
			inferFn: func(ctx context.Context, req *edgepb.CanonicalRequest, emit engine.EventEmitter) error {
				t.Fatal("short-circuit request must not invoke upstream engine")
				return nil
			},
		}
	})
	keyRes, err := pool.CreateAPIKey(dispatch.CreateAPIKeyRequest{Name: "sc-key", RPM: 20})
	if err != nil {
		t.Fatalf("CreateAPIKey failed: %v", err)
	}
	srv := NewServer(pool)
	defer srv.Close()
	if err := srv.Reconcile(pool.GetInferenceConfig()); err != nil {
		t.Fatalf("Reconcile failed: %v", err)
	}
	ts := httptest.NewServer(srv.Handler())
	defer ts.Close()

	for _, stream := range []bool{false, true} {
		payload, _ := json.Marshal(map[string]any{
			"model":      "gemini-4-hydrogen-high",
			"stream":     stream,
			"max_tokens": 64,
			"messages": []map[string]any{
				{"role": "user", "content": "[SUGGESTION MODE: user]\nReply with ONLY the suggestion or empty."},
			},
		})
		req, _ := http.NewRequest(http.MethodPost, ts.URL+"/v1/messages", bytes.NewReader(payload))
		req.Header.Set("x-api-key", keyRes.APIKey)
		req.Header.Set("Content-Type", "application/json")
		resp, err := http.DefaultClient.Do(req)
		if err != nil {
			t.Fatalf("short-circuit stream=%v failed: %v", stream, err)
		}
		body, _ := io.ReadAll(resp.Body)
		resp.Body.Close()
		if resp.StatusCode != http.StatusOK {
			t.Fatalf("expected 200 on short-circuit stream=%v, got %d body=%s", stream, resp.StatusCode, string(body))
		}
		if resp.Header.Get("X-TokenDos-Short-Circuit") != "1" {
			t.Fatalf("expected X-TokenDos-Short-Circuit=1 on stream=%v, got %q", stream, resp.Header.Get("X-TokenDos-Short-Circuit"))
		}
	}
}

func boolPtr(v bool) *bool    { return &v }
func strPtr(s string) *string { return &s }

func TestHTTPAPIStreamZeroUsageContinuationSignaling(t *testing.T) {
	tmpDir := t.TempDir()
	cfgPath := filepath.Join(tmpDir, "accounts.yaml")

	cfg := &config.WorkerConfig{
		WorkerID: "w-http-cont",
		Slots: []config.SlotConfig{
			{
				SlotID:     "agy-slot-1",
				EngineType: config.EngineAntigravityCLI,
				Models:     []string{"gemini-4-hydrogen-high"},
				Enabled:    true,
			},
		},
	}

	var emitTextBeforeTool bool
	pool := dispatch.New(cfg, cfgPath, func(slot config.SlotConfig) engine.Engine {
		return &fakeEngine{
			slot: slot,
			inferFn: func(ctx context.Context, req *edgepb.CanonicalRequest, emit engine.EventEmitter) error {
				if emitTextBeforeTool {
					if err := emit(&edgepb.CanonicalEvent{
						RequestID: req.RequestID,
						Seq:       1,
						EventType: edgepb.EventTextDelta,
						Text:      "working",
					}); err != nil {
						return err
					}
				}
				if err := emit(&edgepb.CanonicalEvent{
					RequestID:             req.RequestID,
					Seq:                   2,
					EventType:             edgepb.EventToolCallStart,
					CallID:                "call_1",
					ToolName:              "bash",
					ZeroUsageContinuation: true,
				}); err != nil {
					return err
				}
				return emit(&edgepb.CanonicalEvent{
					RequestID:  req.RequestID,
					Seq:        3,
					EventType:  edgepb.EventFinish,
					StopReason: "tool_use",
					Usage: &edgepb.UsageReceipt{
						UsageAvailable:        false,
						ZeroUsageContinuation: true,
					},
				})
			},
		}
	})
	keyRes, err := pool.CreateAPIKey(dispatch.CreateAPIKeyRequest{Name: "cont-key", RPM: 20})
	if err != nil {
		t.Fatalf("CreateAPIKey failed: %v", err)
	}
	srv := NewServer(pool)
	defer srv.Close()
	if err := srv.Reconcile(pool.GetInferenceConfig()); err != nil {
		t.Fatalf("Reconcile failed: %v", err)
	}
	ts := httptest.NewServer(srv.Handler())
	defer ts.Close()

	sendReq := func() (*http.Response, string) {
		payload, _ := json.Marshal(map[string]any{
			"model":      "gemini-4-hydrogen-high",
			"stream":     true,
			"max_tokens": 64,
			"messages":   []map[string]any{{"role": "user", "content": "hi"}},
		})
		req, _ := http.NewRequest(http.MethodPost, ts.URL+"/v1/messages", bytes.NewReader(payload))
		req.Header.Set("x-api-key", keyRes.APIKey)
		req.Header.Set("Content-Type", "application/json")
		resp, err := http.DefaultClient.Do(req)
		if err != nil {
			t.Fatalf("stream request failed: %v", err)
		}
		defer resp.Body.Close()
		b, _ := io.ReadAll(resp.Body)
		return resp, string(b)
	}

	// Case 1: ZeroUsageContinuation 出现在首帧之前 -> 写入 HTTP 响应头 X-TokenDos-Tool-Continuation: 1
	emitTextBeforeTool = false
	resp1, body1 := sendReq()
	if resp1.StatusCode != http.StatusOK || resp1.Header.Get("X-TokenDos-Tool-Continuation") != "1" {
		t.Fatalf("expected X-TokenDos-Tool-Continuation=1 header, got status=%d header=%q body=%s",
			resp1.StatusCode, resp1.Header.Get("X-TokenDos-Tool-Continuation"), body1)
	}

	// Case 2: 已有文本帧开流后才出现 ZeroUsageContinuation -> 写入内部 SSE 注释标记
	emitTextBeforeTool = true
	resp2, body2 := sendReq()
	if resp2.StatusCode != http.StatusOK || !strings.Contains(body2, ": x-tokendos-tool-continuation: 1\n\n") {
		t.Fatalf("expected SSE continuation comment after stream started, got status=%d body=%s", resp2.StatusCode, body2)
	}
}
