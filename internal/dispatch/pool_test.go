package dispatch

import (
	"context"
	"errors"
	"path/filepath"
	"sync"
	"testing"
	"time"

	"github.com/codefarmer4GDP/tokendos-worker/internal/config"
	"github.com/codefarmer4GDP/tokendos-worker/internal/engine"
	edgepb "github.com/codefarmer4GDP/tokendos-worker/internal/proto"
)

type mockEngine struct {
	slot     config.SlotConfig
	inferFn  func(ctx context.Context, req *edgepb.CanonicalRequest, emit engine.EventEmitter) error
	mu       sync.Mutex
	seenReqs []string
}

func (m *mockEngine) Start(ctx context.Context) error { return nil }
func (m *mockEngine) Close() error                    { return nil }
func (m *mockEngine) Health() engine.HealthStatus {
	return engine.HealthStatus{Healthy: true, Status: "ONLINE", UpdatedAt: time.Now()}
}
func (m *mockEngine) SlotState() engine.SlotRuntimeState {
	return engine.SlotRuntimeState{
		SlotID:         m.slot.SlotID,
		EngineType:     m.slot.EngineType,
		CapabilityTier: m.slot.CapabilityTier(),
		Models:         m.slot.Models,
		Status:         "ONLINE",
		MaxConcurrency: int32(m.slot.MaxConcurrency),
		SoftCapPercent: int32(m.slot.SoftCapPercent),
	}
}
func (m *mockEngine) Infer(ctx context.Context, req *edgepb.CanonicalRequest, emit engine.EventEmitter) error {
	m.mu.Lock()
	m.seenReqs = append(m.seenReqs, req.RequestID)
	m.mu.Unlock()
	if m.inferFn != nil {
		return m.inferFn(ctx, req, emit)
	}
	_ = emit(&edgepb.CanonicalEvent{EventType: edgepb.EventTextDelta, Text: "ok:" + m.slot.SlotID})
	return emit(&edgepb.CanonicalEvent{
		EventType: edgepb.EventFinish,
		Usage:     &edgepb.UsageReceipt{UncachedInputTokens: 10, OutputTokens: 5},
	})
}

func TestPoolSelectionAffinityBusyAndAPIKeyCRUD(t *testing.T) {
	tmpDir := t.TempDir()
	cfgPath := filepath.Join(tmpDir, "accounts.yaml")

	cfg := &config.WorkerConfig{
		WorkerID: "w-test",
		Inference: config.InferenceConfig{
			Enabled:     true,
			QueueWaitMs: 80,
		},
		Slots: []config.SlotConfig{
			{
				SlotID:         "claude-1",
				EngineType:     config.EngineClaudeCLI,
				Models:         []string{"claude-sonnet-4-5"},
				SoftCapPercent: 75,
				Enabled:        true,
			},
			{
				SlotID:         "claude-2",
				EngineType:     config.EngineClaudeCLI,
				Models:         []string{"claude-sonnet-4-5"},
				SoftCapPercent: 75,
				Enabled:        true,
			},
		},
	}

	blockCh := make(chan struct{})
	engines := map[string]*mockEngine{}
	pool := New(cfg, cfgPath, func(slot config.SlotConfig) engine.Engine {
		me := &mockEngine{slot: slot}
		if slot.SlotID == "claude-1" {
			me.inferFn = func(ctx context.Context, req *edgepb.CanonicalRequest, emit engine.EventEmitter) error {
				if req.RequestID == "hold-1" {
					<-blockCh
				}
				_ = emit(&edgepb.CanonicalEvent{EventType: edgepb.EventTextDelta, Text: "from:" + slot.SlotID})
				return emit(&edgepb.CanonicalEvent{EventType: edgepb.EventFinish, Usage: &edgepb.UsageReceipt{UncachedInputTokens: 5, OutputTokens: 2}})
			}
		}
		engines[slot.SlotID] = me
		return me
	})

	// 1. 首次请求建立亲和
	req1 := &edgepb.CanonicalRequest{RequestID: "r1", ConversationKey: "conv-abc", Model: "claude-sonnet-4-5"}
	if err := pool.Infer(context.Background(), req1, SelectionFilter{}, nil); err != nil {
		t.Fatalf("first Infer failed: %v", err)
	}
	firstSlot := req1.SlotID

	// 2. 同对话再请求命中亲和槽位
	req2 := &edgepb.CanonicalRequest{RequestID: "r2", ConversationKey: "conv-abc", Model: "claude-sonnet-4-5"}
	if err := pool.Infer(context.Background(), req2, SelectionFilter{}, nil); err != nil {
		t.Fatalf("second Infer failed: %v", err)
	}
	if req2.SlotID != firstSlot {
		t.Fatalf("expected affinity slot %s, got %s", firstSlot, req2.SlotID)
	}

	// 3. requiresL0Only 对纯 L1 池返回 ErrUnsupportedByCLIEngine
	err := pool.Infer(context.Background(), &edgepb.CanonicalRequest{RequestID: "r-l0", Model: "claude-sonnet-4-5"}, SelectionFilter{RequiresL0Only: true}, nil)
	if !errors.Is(err, ErrUnsupportedByCLIEngine) {
		t.Fatalf("expected ErrUnsupportedByCLIEngine, got %v", err)
	}

	// 4. 占满全部槽位后返回 ErrWorkerBusy
	_, _ = pool.ToggleSlot(context.Background(), "claude-2", boolPtr(false))
	var wg sync.WaitGroup
	wg.Add(1)
	go func() {
		defer wg.Done()
		_ = pool.Infer(context.Background(), &edgepb.CanonicalRequest{RequestID: "hold-1", Model: "claude-sonnet-4-5"}, SelectionFilter{}, nil)
	}()
	time.Sleep(25 * time.Millisecond)

	busyErr := pool.Infer(context.Background(), &edgepb.CanonicalRequest{RequestID: "r-busy", Model: "claude-sonnet-4-5"}, SelectionFilter{}, nil)
	close(blockCh)
	wg.Wait()
	if !errors.Is(busyErr, ErrWorkerBusy) {
		t.Fatalf("expected ErrWorkerBusy when all slots busy, got %v", busyErr)
	}

	// 5. API Key CRUD 与常量时间匹配
	created, err := pool.CreateAPIKey(CreateAPIKeyRequest{Name: "gw-1", RPM: 100})
	if err != nil {
		t.Fatalf("CreateAPIKey failed: %v", err)
	}
	if matched, ok := pool.MatchAPIKey(created.APIKey); !ok || matched.Name != "gw-1" {
		t.Fatalf("MatchAPIKey failed: ok=%v", ok)
	}
	disabled := false
	if _, err := pool.UpdateAPIKey(created.Key.ID, UpdateAPIKeyPatch{Enabled: &disabled}); err != nil {
		t.Fatalf("UpdateAPIKey failed: %v", err)
	}
	if _, ok := pool.MatchAPIKey(created.APIKey); ok {
		t.Fatalf("disabled key must not match")
	}
	if err := pool.DeleteAPIKey(created.Key.ID); err != nil {
		t.Fatalf("DeleteAPIKey failed: %v", err)
	}
}

func boolPtr(v bool) *bool { return &v }

func TestModelMatchesSlotThinkingTierCompatibility(t *testing.T) {
	// 1. 槽位声明去档位基础模型名，请求带或不带思考档位均应匹配
	slotModels := []string{"claude-opus-5-5", "gemini-4-neon", "gemini-3.8-flash", "gpt-oss-120b-medium"}
	for _, wantMatch := range []string{
		"claude-opus-5-5",
		"claude-opus-5-5-high",
		"claude-opus-5-5-medium",
		"claude-opus-5-5-low",
		"gemini-4-neon",
		"gemini-4-neon-xhigh",
		"gemini-4-neon-low",
		"gemini-3.8-flash",
		"gemini-3.8-flash-tiered",
		"gpt-oss-120b-medium",
	} {
		if !ModelMatchesSlot(slotModels, wantMatch) {
			t.Fatalf("expected ModelMatchesSlot to match %q", wantMatch)
		}
	}
	// 非 claude/gemini 模型的档位不跨值匹配
	if ModelMatchesSlot([]string{"gpt-oss-120b-medium"}, "gpt-oss-120b-high") {
		t.Fatalf("expected gpt-oss-120b-high not to match gpt-oss-120b-medium")
	}

	// 2. 存量槽位声明了带档位名称时，入站裸名也应兼容匹配
	legacySlotModels := []string{"claude-opus-5-5-high", "gemini-4-neon-high"}
	if !ModelMatchesSlot(legacySlotModels, "claude-opus-5-5") || !ModelMatchesSlot(legacySlotModels, "gemini-4-neon") {
		t.Fatalf("expected legacy tiered slot models to match bare model names")
	}
}

func TestPoolDeleteSlotRollsBackOnSaveFailure(t *testing.T) {
	// 将 cfgPath 指向一个已存在目录，触发 config.Save 失败以验证 DeleteSlot 回滚
	badCfgPath := t.TempDir()
	cfg := &config.WorkerConfig{
		WorkerID: "w-del-rollback",
		Slots: []config.SlotConfig{
			{SlotID: "s-1", EngineType: config.EngineClaudeCLI, Models: []string{"claude-sonnet-4-5"}, Enabled: true},
		},
	}
	pool := New(cfg, badCfgPath, func(slot config.SlotConfig) engine.Engine {
		return &mockEngine{slot: slot}
	})

	if err := pool.DeleteSlot(context.Background(), "s-1"); err == nil {
		t.Fatalf("expected DeleteSlot to fail when cfgPath is a directory")
	}
	views := pool.ListSlotViews()
	if len(views) != 1 || views[0].Config.SlotID != "s-1" {
		t.Fatalf("expected slot s-1 preserved on DeleteSlot save rollback, got %+v", views)
	}
}

func TestPoolInvokeSeqTracksActualCallsAndSlotRecreation(t *testing.T) {
	cfgPath := filepath.Join(t.TempDir(), "accounts.yaml")
	cfg := &config.WorkerConfig{
		WorkerID: "w-invoke-seq",
		Inference: config.InferenceConfig{
			Enabled:     true,
			QueueWaitMs: 100,
		},
		Slots: []config.SlotConfig{
			{SlotID: "slot-a", EngineType: config.EngineClaudeCLI, Models: []string{"claude-sonnet-4-5"}, Enabled: true},
			{SlotID: "slot-b", EngineType: config.EngineClaudeCLI, Models: []string{"claude-sonnet-4-5"}, Enabled: true},
		},
	}

	startedCh := make(chan struct{})
	releaseCh := make(chan struct{})
	pool := New(cfg, cfgPath, func(slot config.SlotConfig) engine.Engine {
		me := &mockEngine{slot: slot}
		if slot.SlotID == "slot-b" {
			me.inferFn = func(ctx context.Context, req *edgepb.CanonicalRequest, emit engine.EventEmitter) error {
				close(startedCh)
				<-releaseCh
				_ = emit(&edgepb.CanonicalEvent{EventType: edgepb.EventTextDelta, Text: "ok"})
				return emit(&edgepb.CanonicalEvent{EventType: edgepb.EventFinish})
			}
		}
		return me
	})

	viewMap := func() map[string]SlotView {
		m := make(map[string]SlotView)
		for _, v := range pool.ListSlotViews() {
			m[v.Config.SlotID] = v
		}
		return m
	}

	// 1. 初始与未命中选槽的失败请求都不应递增 InvokeSeq
	v0 := viewMap()
	if v0["slot-a"].InvokeSeq != 0 || v0["slot-b"].InvokeSeq != 0 {
		t.Fatalf("expected initial InvokeSeq=0, got a=%d b=%d", v0["slot-a"].InvokeSeq, v0["slot-b"].InvokeSeq)
	}
	_ = pool.Infer(context.Background(), &edgepb.CanonicalRequest{RequestID: "miss", Model: "nonexistent-model"}, SelectionFilter{}, nil)
	vMiss := viewMap()
	if vMiss["slot-a"].InvokeSeq != 0 || vMiss["slot-b"].InvokeSeq != 0 {
		t.Fatalf("expected InvokeSeq=0 after ErrNoMatchingSlot, got a=%d b=%d", vMiss["slot-a"].InvokeSeq, vMiss["slot-b"].InvokeSeq)
	}

	// 2. 指定 slot-a 调用后，仅 slot-a 的 InvokeSeq 递增
	if err := pool.Infer(context.Background(), &edgepb.CanonicalRequest{RequestID: "call-a", Model: "claude-sonnet-4-5"}, SelectionFilter{AllowedSlots: []string{"slot-a"}}, nil); err != nil {
		t.Fatalf("Infer on slot-a failed: %v", err)
	}
	v1 := viewMap()
	if v1["slot-a"].InvokeSeq == 0 || v1["slot-b"].InvokeSeq != 0 {
		t.Fatalf("expected slot-a InvokeSeq>0 and slot-b=0, got a=%d b=%d", v1["slot-a"].InvokeSeq, v1["slot-b"].InvokeSeq)
	}

	// 3. 在途长请求期间 ActiveStreams>0 且请求结束后 InvokeSeq 再次递增
	var wg sync.WaitGroup
	wg.Add(1)
	go func() {
		defer wg.Done()
		_ = pool.Infer(context.Background(), &edgepb.CanonicalRequest{RequestID: "call-b", Model: "claude-sonnet-4-5"}, SelectionFilter{AllowedSlots: []string{"slot-b"}}, nil)
	}()
	<-startedCh
	vInflight := viewMap()["slot-b"]
	if vInflight.Runtime.ActiveStreams < 1 || vInflight.InvokeSeq == 0 {
		t.Fatalf("expected slot-b inflight ActiveStreams>=1 and InvokeSeq>0, got %+v", vInflight)
	}
	close(releaseCh)
	wg.Wait()
	vAfterB := viewMap()["slot-b"]
	if vAfterB.Runtime.ActiveStreams != 0 || vAfterB.InvokeSeq <= vInflight.InvokeSeq {
		t.Fatalf("expected slot-b ActiveStreams=0 and InvokeSeq incremented on finish, before=%d after=%d", vInflight.InvokeSeq, vAfterB.InvokeSeq)
	}

	// 4. 删除并重建同名 slot-a 后，首次调用仍获得严格单调递增的新 InvokeSeq
	prevSeqA := v1["slot-a"].InvokeSeq
	if err := pool.DeleteSlot(context.Background(), "slot-a"); err != nil {
		t.Fatalf("DeleteSlot failed: %v", err)
	}
	if _, err := pool.AddSlot(context.Background(), config.SlotConfig{
		SlotID:     "slot-a",
		EngineType: config.EngineClaudeCLI,
		Models:     []string{"claude-sonnet-4-5"},
		Enabled:    true,
	}); err != nil {
		t.Fatalf("AddSlot failed: %v", err)
	}
	if viewMap()["slot-a"].InvokeSeq != 0 {
		t.Fatalf("expected recreated slot-a initial InvokeSeq=0, got %d", viewMap()["slot-a"].InvokeSeq)
	}
	if err := pool.Infer(context.Background(), &edgepb.CanonicalRequest{RequestID: "call-a2", Model: "claude-sonnet-4-5"}, SelectionFilter{AllowedSlots: []string{"slot-a"}}, nil); err != nil {
		t.Fatalf("Infer on recreated slot-a failed: %v", err)
	}
	if got := viewMap()["slot-a"].InvokeSeq; got <= prevSeqA {
		t.Fatalf("expected recreated slot-a InvokeSeq (%d) > prev (%d)", got, prevSeqA)
	}
}

