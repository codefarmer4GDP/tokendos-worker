package dispatch

import (
	"context"
	"path/filepath"
	"strings"
	"testing"

	"github.com/codefarmer4GDP/tokendos-worker/internal/config"
	"github.com/codefarmer4GDP/tokendos-worker/internal/engine"
	edgepb "github.com/codefarmer4GDP/tokendos-worker/internal/proto"
)

func newSlotProbePool(t *testing.T, slot config.SlotConfig, inferFn func(context.Context, *edgepb.CanonicalRequest, engine.EventEmitter) error) *Pool {
	t.Helper()
	cfg := &config.WorkerConfig{
		WorkerID: "w-probe",
		Inference: config.InferenceConfig{
			Enabled:     true,
			QueueWaitMs: 200,
		},
		Slots: []config.SlotConfig{slot},
	}
	return New(cfg, filepath.Join(t.TempDir(), "accounts.yaml"), func(s config.SlotConfig) engine.Engine {
		return &mockEngine{slot: s, inferFn: inferFn}
	})
}

func TestTestSlotReturnsReplyAndUsage(t *testing.T) {
	pool := newSlotProbePool(t, config.SlotConfig{
		SlotID:     "acc-1",
		Name:       "测试账号",
		EngineType: config.EngineClaudeCLI,
		Models:     []string{"claude-sonnet-4-5"},
		Enabled:    true,
	}, nil)

	res := pool.TestSlot(context.Background(), "acc-1", "", "")
	if !res.OK {
		t.Fatalf("expected ok result, got error %q", res.Error)
	}
	if res.Prompt != SlotTestDefaultPrompt {
		t.Fatalf("expected default prompt %q, got %q", SlotTestDefaultPrompt, res.Prompt)
	}
	if res.Model != "claude-sonnet-4-5" {
		t.Fatalf("expected first configured model, got %q", res.Model)
	}
	if res.Reply != "ok:acc-1" {
		t.Fatalf("unexpected reply %q", res.Reply)
	}
	if res.Usage == nil || res.Usage.OutputTokens != 5 {
		t.Fatalf("expected usage receipt to be captured, got %+v", res.Usage)
	}
	if res.DisplayName != "测试账号" || res.EngineType != config.EngineClaudeCLI {
		t.Fatalf("unexpected identity fields: %+v", res)
	}
}

func TestTestSlotRequiresModel(t *testing.T) {
	pool := newSlotProbePool(t, config.SlotConfig{
		SlotID:     "acc-2",
		EngineType: config.EngineHTTPPassthrough,
		Enabled:    true,
	}, nil)

	res := pool.TestSlot(context.Background(), "acc-2", "hi", "")
	if res.OK {
		t.Fatal("expected failure when account has no model configured")
	}
	if !strings.Contains(res.Error, "未配置模型") {
		t.Fatalf("unexpected error %q", res.Error)
	}

	// 显式指定模型后应当可以发起测试
	res = pool.TestSlot(context.Background(), "acc-2", "hi", "gpt-5.3-codex")
	if !res.OK || res.Model != "gpt-5.3-codex" {
		t.Fatalf("expected explicit model to be used, got %+v", res)
	}
}

func TestTestSlotSurfacesEngineErrorEvent(t *testing.T) {
	pool := newSlotProbePool(t, config.SlotConfig{
		SlotID:     "acc-3",
		EngineType: config.EngineCodexAppServer,
		Models:     []string{"gpt-5.3-codex"},
		Enabled:    true,
	}, func(ctx context.Context, req *edgepb.CanonicalRequest, emit engine.EventEmitter) error {
		return emit(&edgepb.CanonicalEvent{
			EventType: edgepb.EventError,
			Error: &edgepb.ErrorDetail{
				Code:        "upstream_http_401",
				HTTPStatus:  401,
				Message:     "token expired",
				AuthExpired: true,
			},
		})
	})

	res := pool.TestSlot(context.Background(), "acc-3", "hi", "")
	if res.OK {
		t.Fatal("expected failed result for upstream auth error")
	}
	if res.Error != "token expired" || res.ErrorCode != "upstream_http_401" || res.HTTPStatus != 401 {
		t.Fatalf("unexpected error fields: %+v", res)
	}
}

func TestTestSlotUnknownSlot(t *testing.T) {
	pool := newSlotProbePool(t, config.SlotConfig{
		SlotID:     "acc-4",
		EngineType: config.EngineClaudeCLI,
		Models:     []string{"claude-sonnet-4-5"},
		Enabled:    true,
	}, nil)

	res := pool.TestSlot(context.Background(), "missing", "hi", "")
	if res.OK || !strings.Contains(res.Error, "未找到账号") {
		t.Fatalf("unexpected result for unknown slot: %+v", res)
	}
}

func TestResolveTestModelPrecedence(t *testing.T) {
	cfg := config.SlotConfig{Models: []string{"  ", "model-from-config"}}
	if got := ResolveTestModel(cfg, "explicit-model"); got != "explicit-model" {
		t.Fatalf("explicit model should win, got %q", got)
	}
	if got := ResolveTestModel(cfg, "   "); got != "model-from-config" {
		t.Fatalf("expected first non-empty configured model, got %q", got)
	}
	if got := ResolveTestModel(config.SlotConfig{}, ""); got != "" {
		t.Fatalf("expected empty model, got %q", got)
	}
}

type probeLifecycleEngine struct {
	*mockEngine
	onStart func()
	onClose func()
}

func (e *probeLifecycleEngine) Start(ctx context.Context) error {
	if e.onStart != nil {
		e.onStart()
	}
	return e.mockEngine.Start(ctx)
}

func (e *probeLifecycleEngine) Close() error {
	if e.onClose != nil {
		e.onClose()
	}
	return e.mockEngine.Close()
}

func TestTestSlotDisabledAccountUsesEphemeralEngine(t *testing.T) {
	var starts, closes int
	cfg := &config.WorkerConfig{
		WorkerID: "w-probe-disabled",
		Inference: config.InferenceConfig{
			Enabled:     true,
			QueueWaitMs: 200,
		},
		Slots: []config.SlotConfig{{
			SlotID:     "agy-4034c9",
			Name:       "停用账号",
			EngineType: config.EngineAntigravityCLI,
			Models:     []string{"gemini-4-hydrogen"},
			Enabled:    false,
		}},
	}
	pool := New(cfg, filepath.Join(t.TempDir(), "accounts.yaml"), func(s config.SlotConfig) engine.Engine {
		return &probeLifecycleEngine{
			mockEngine: &mockEngine{slot: s},
			onStart:    func() { starts++ },
			onClose:    func() { closes++ },
		}
	})

	pool.mu.RLock()
	ms := pool.slots["agy-4034c9"]
	pool.mu.RUnlock()
	if ms == nil || ms.Engine != nil {
		t.Fatalf("expected disabled slot without resident engine, got %+v", ms)
	}

	res := pool.TestSlot(context.Background(), "agy-4034c9", "", "")
	if !res.OK {
		t.Fatalf("expected ok result for disabled slot, got error %q", res.Error)
	}
	if res.Reply != "ok:agy-4034c9" {
		t.Fatalf("unexpected reply %q", res.Reply)
	}
	if !strings.Contains(res.Note, "停用") {
		t.Fatalf("expected disabled note, got %q", res.Note)
	}
	if starts != 1 || closes != 1 {
		t.Fatalf("expected temporary engine to be started and closed once, got starts=%d closes=%d", starts, closes)
	}

	ms.mu.RLock()
	stillDisabled := !ms.Config.Enabled && ms.Engine == nil
	ms.mu.RUnlock()
	if !stillDisabled {
		t.Fatal("expected slot to remain disabled with nil resident engine after probe")
	}
}

func TestTestSlotAfterToggleDisabled(t *testing.T) {
	var starts, closes int
	pool := New(&config.WorkerConfig{
		WorkerID: "w-probe-toggle",
		Inference: config.InferenceConfig{
			Enabled:     true,
			QueueWaitMs: 200,
		},
		Slots: []config.SlotConfig{{
			SlotID:     "acc-toggle",
			Name:       "先停用后测试",
			EngineType: config.EngineAntigravityCLI,
			Models:     []string{"gemini-4-hydrogen"},
			Enabled:    true,
		}},
	}, filepath.Join(t.TempDir(), "accounts.yaml"), func(s config.SlotConfig) engine.Engine {
		return &probeLifecycleEngine{
			mockEngine: &mockEngine{slot: s},
			onStart:    func() { starts++ },
			onClose:    func() { closes++ },
		}
	})

	disabled := false
	if _, err := pool.ToggleSlot(context.Background(), "acc-toggle", &disabled); err != nil {
		t.Fatalf("toggle disabled failed: %v", err)
	}
	if closes != 1 {
		t.Fatalf("expected resident engine closed on toggle, got closes=%d", closes)
	}

	res := pool.TestSlot(context.Background(), "acc-toggle", "hi", "")
	if !res.OK {
		t.Fatalf("expected ok result after toggling disabled, got error %q", res.Error)
	}
	if !strings.Contains(res.Note, "停用") {
		t.Fatalf("expected disabled note, got %q", res.Note)
	}
	if starts != 1 || closes != 2 {
		t.Fatalf("expected ephemeral engine start & close, got starts=%d closes=%d", starts, closes)
	}
}

func TestTestSlotAutoDisablesOn403ToSBan(t *testing.T) {
	tosMsg := "This service has been disabled in this account for violation of Terms of Service. Please submit an appeal to continue using this product. Submit Appeal: https://antigravity.google.com/appeal"
	pool := newSlotProbePool(t, config.SlotConfig{
		SlotID:     "agy-tos-test",
		Name:       "封禁自测",
		EngineType: config.EngineAntigravityCLI,
		Models:     []string{"gemini-4-hydrogen"},
		Enabled:    true,
	}, func(ctx context.Context, req *edgepb.CanonicalRequest, emit engine.EventEmitter) error {
		return emit(&edgepb.CanonicalEvent{
			EventType: edgepb.EventError,
			Error: &edgepb.ErrorDetail{
				Code:        "authentication_error",
				HTTPStatus:  403,
				Message:     tosMsg,
				AuthExpired: true,
			},
		})
	})

	res := pool.TestSlot(context.Background(), "agy-tos-test", "hi", "")
	if res.OK {
		t.Fatal("expected TestSlot to fail for ToS ban")
	}
	if !res.AutoDisabled || res.HTTPStatus != 403 {
		t.Fatalf("expected AutoDisabled=true and HTTPStatus=403, got %+v", res)
	}
	if !strings.Contains(res.Note, "自动停用") {
		t.Fatalf("expected auto-disable note, got %q", res.Note)
	}

	views := pool.ListSlotViews()
	if len(views) != 1 || views[0].Config.Enabled || views[0].Runtime.Status != "DISABLED" || views[0].Runtime.DisabledReason != tosMsg {
		t.Fatalf("expected slot auto-disabled with reason preserved, got %+v", views)
	}
}
