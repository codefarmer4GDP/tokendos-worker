package dispatch

import (
	"context"
	"errors"
	"fmt"
	"path/filepath"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/codefarmer4GDP/tokendos-worker/internal/config"
	"github.com/codefarmer4GDP/tokendos-worker/internal/engine"
	edgepb "github.com/codefarmer4GDP/tokendos-worker/internal/proto"
)

func TestPoolConcurrentDispatchDistributesAcrossAccounts(t *testing.T) {
	cfg := &config.WorkerConfig{
		WorkerID: "w-conc",
		Inference: config.InferenceConfig{
			Enabled:     true,
			QueueWaitMs: 300,
			Routing: config.RoutingConfig{
				Strategy: config.RoutingStrategyBalanced,
			},
		},
		Slots: []config.SlotConfig{
			{SlotID: "acc-1", Name: "Account 1", EngineType: config.EngineClaudeCLI, Models: []string{"claude-sonnet-4-5"}, Enabled: true},
			{SlotID: "acc-2", Name: "Account 2", EngineType: config.EngineClaudeCLI, Models: []string{"claude-sonnet-4-5"}, Enabled: true},
			{SlotID: "acc-3", Name: "Account 3", EngineType: config.EngineClaudeCLI, Models: []string{"claude-sonnet-4-5"}, Enabled: true},
		},
	}

	releaseCh := make(chan struct{})
	var running atomic.Int32
	var startedWg sync.WaitGroup
	startedWg.Add(3)

	pool := New(cfg, filepath.Join(t.TempDir(), "accounts.yaml"), func(slot config.SlotConfig) engine.Engine {
		return &mockEngine{
			slot: slot,
			inferFn: func(ctx context.Context, req *edgepb.CanonicalRequest, emit engine.EventEmitter) error {
				running.Add(1)
				startedWg.Done()
				select {
				case <-releaseCh:
				case <-ctx.Done():
					return ctx.Err()
				}
				_ = emit(&edgepb.CanonicalEvent{EventType: edgepb.EventTextDelta, Text: slot.SlotID})
				return emit(&edgepb.CanonicalEvent{EventType: edgepb.EventFinish})
			},
		}
	})

	usedSlots := make([]string, 3)
	var wg sync.WaitGroup
	for i := 0; i < 3; i++ {
		idx := i
		wg.Add(1)
		go func() {
			defer wg.Done()
			req := &edgepb.CanonicalRequest{
				RequestID: fmt.Sprintf("req-%d", idx),
				Model:     "claude-sonnet-4-5",
			}
			if err := pool.Infer(context.Background(), req, SelectionFilter{}, nil); err != nil {
				t.Errorf("concurrent Infer #%d failed: %v", idx, err)
				return
			}
			usedSlots[idx] = req.SlotID
		}()
	}

	// 等待 3 个请求同时到达 3 个不同的单并发账号，证明它们没有撞在同一个号上排队
	doneWait := make(chan struct{})
	go func() {
		startedWg.Wait()
		close(doneWait)
	}()
	select {
	case <-doneWait:
	case <-time.After(2 * time.Second):
		close(releaseCh)
		t.Fatalf("expected 3 concurrent requests to run simultaneously across 3 accounts, running=%d", running.Load())
	}
	close(releaseCh)
	wg.Wait()

	seen := map[string]bool{}
	for _, sid := range usedSlots {
		if sid == "" {
			t.Fatalf("empty slot id recorded: %v", usedSlots)
		}
		seen[sid] = true
	}
	if len(seen) != 3 {
		t.Fatalf("expected 3 distinct accounts used concurrently, got %v", usedSlots)
	}
}

func TestPoolStickyBusyFallbackAndStrategies(t *testing.T) {
	cfg := &config.WorkerConfig{
		WorkerID: "w-strat",
		Inference: config.InferenceConfig{
			Enabled:     true,
			QueueWaitMs: 60,
			Routing: config.RoutingConfig{
				Strategy:           config.RoutingStrategyQuotaFirst,
				StickySession:      boolPtr(true),
				StickyBusyFallback: boolPtr(true),
			},
		},
		Slots: []config.SlotConfig{
			{SlotID: "acc-low", EngineType: config.EngineClaudeCLI, Models: []string{"claude-sonnet-4-5"}, Enabled: true},
			{SlotID: "acc-high", EngineType: config.EngineClaudeCLI, Models: []string{"claude-sonnet-4-5"}, Enabled: true},
		},
	}

	holdCh := make(chan struct{})
	pool := New(cfg, filepath.Join(t.TempDir(), "accounts.yaml"), func(slot config.SlotConfig) engine.Engine {
		return &mockEngine{
			slot: slot,
			inferFn: func(ctx context.Context, req *edgepb.CanonicalRequest, emit engine.EventEmitter) error {
				if req.RequestID == "hold-sticky" {
					select {
					case <-holdCh:
					case <-ctx.Done():
						return ctx.Err()
					}
				}
				_ = emit(&edgepb.CanonicalEvent{EventType: edgepb.EventTextDelta, Text: slot.SlotID})
				return emit(&edgepb.CanonicalEvent{EventType: edgepb.EventFinish})
			},
		}
	})

	// 设置配额：acc-high 剩余 90%，acc-low 剩余 20%
	pool.ApplyQuotaSnapshot("acc-low", SlotQuotaSnapshot{
		SlotID: "acc-low",
		Source: "live",
		Windows: []QuotaWindowSnapshot{
			{Key: "claude-5h", Label: "Claude · 5h", Group: "Claude", Window: "5h", RemainingPercent: 20, UsedPercent: 80, ResetAt: time.Now().Add(2 * time.Hour).UTC().Format(time.RFC3339)},
		},
	})
	pool.ApplyQuotaSnapshot("acc-high", SlotQuotaSnapshot{
		SlotID: "acc-high",
		Source: "live",
		Windows: []QuotaWindowSnapshot{
			{Key: "claude-5h", Label: "Claude · 5h", Group: "Claude", Window: "5h", RemainingPercent: 90, UsedPercent: 10, ResetAt: time.Now().Add(2 * time.Hour).UTC().Format(time.RFC3339)},
		},
	})

	// 1. quota_first 应优先选 acc-high，并建立 conv-sticky 亲和
	r1 := &edgepb.CanonicalRequest{RequestID: "r1", ConversationKey: "conv-sticky", Model: "claude-sonnet-4-5"}
	if err := pool.Infer(context.Background(), r1, SelectionFilter{}, nil); err != nil {
		t.Fatalf("r1 failed: %v", err)
	}
	if r1.SlotID != "acc-high" {
		t.Fatalf("expected quota_first to choose acc-high, got %s", r1.SlotID)
	}

	// 2. 占住 acc-high，同会话第 2 个并发应因为 sticky_busy_fallback=true 自动分流到 acc-low
	var wg sync.WaitGroup
	wg.Add(1)
	go func() {
		defer wg.Done()
		_ = pool.Infer(context.Background(), &edgepb.CanonicalRequest{RequestID: "hold-sticky", ConversationKey: "conv-sticky", Model: "claude-sonnet-4-5"}, SelectionFilter{}, nil)
	}()
	time.Sleep(20 * time.Millisecond)

	r2 := &edgepb.CanonicalRequest{RequestID: "r2", ConversationKey: "conv-sticky", Model: "claude-sonnet-4-5"}
	if err := pool.Infer(context.Background(), r2, SelectionFilter{}, nil); err != nil {
		close(holdCh)
		wg.Wait()
		t.Fatalf("sticky busy fallback failed: %v", err)
	}
	if r2.SlotID != "acc-low" {
		close(holdCh)
		wg.Wait()
		t.Fatalf("expected fallback to acc-low while acc-high busy, got %s", r2.SlotID)
	}
	close(holdCh)
	wg.Wait()

	// 3. 测试 round_robin 轮询
	_, err := pool.UpdateInferenceConfig(InferenceConfigPatch{
		Routing: &config.RoutingConfig{
			Strategy:      config.RoutingStrategyRoundRobin,
			StickySession: boolPtr(false),
		},
	})
	if err != nil {
		t.Fatalf("UpdateInferenceConfig round_robin failed: %v", err)
	}
	var rrPicked []string
	for i := 0; i < 4; i++ {
		req := &edgepb.CanonicalRequest{RequestID: fmt.Sprintf("rr-%d", i), Model: "claude-sonnet-4-5"}
		if err := pool.Infer(context.Background(), req, SelectionFilter{}, nil); err != nil {
			t.Fatalf("rr-%d failed: %v", i, err)
		}
		rrPicked = append(rrPicked, req.SlotID)
	}
	if rrPicked[0] == rrPicked[1] || rrPicked[1] == rrPicked[2] {
		t.Fatalf("expected alternating accounts under round_robin, got %v", rrPicked)
	}
}

func TestPoolToolResumeWaitsForStickySlotAndPreservesAffinity(t *testing.T) {
	cfg := &config.WorkerConfig{
		WorkerID: "w-tool-sticky",
		Inference: config.InferenceConfig{
			Enabled:     true,
			QueueWaitMs: 600,
			Routing: config.RoutingConfig{
				Strategy:           config.RoutingStrategyQuotaFirst,
				StickySession:      boolPtr(true),
				StickyBusyFallback: boolPtr(true),
			},
		},
		Slots: []config.SlotConfig{
			{SlotID: "acc-low", EngineType: config.EngineAntigravityCLI, Models: []string{"gemini-4-neon"}, Enabled: true},
			{SlotID: "acc-high", EngineType: config.EngineAntigravityCLI, Models: []string{"gemini-4-neon"}, Enabled: true},
		},
	}

	pool := New(cfg, filepath.Join(t.TempDir(), "accounts.yaml"), func(slot config.SlotConfig) engine.Engine {
		return &mockEngine{
			slot: slot,
			inferFn: func(ctx context.Context, req *edgepb.CanonicalRequest, emit engine.EventEmitter) error {
				if req.RequestID == "aux-short" {
					time.Sleep(80 * time.Millisecond)
				}
				_ = emit(&edgepb.CanonicalEvent{EventType: edgepb.EventTextDelta, Text: slot.SlotID})
				return emit(&edgepb.CanonicalEvent{EventType: edgepb.EventFinish})
			},
		}
	})

	pool.ApplyQuotaSnapshot("acc-low", SlotQuotaSnapshot{
		SlotID:  "acc-low",
		Source:  "live",
		Windows: []QuotaWindowSnapshot{{Key: "g", Group: "Gemini", RemainingPercent: 20, UsedPercent: 80}},
	})
	pool.ApplyQuotaSnapshot("acc-high", SlotQuotaSnapshot{
		SlotID:  "acc-high",
		Source:  "live",
		Windows: []QuotaWindowSnapshot{{Key: "g", Group: "Gemini", RemainingPercent: 90, UsedPercent: 10}},
	})

	// 1. 主会话绑定到 acc-high
	r1 := &edgepb.CanonicalRequest{
		RequestID:       "main-1",
		ConversationKey: "conv-main-tool",
		Model:           "gemini-4-neon",
		Messages:        []*edgepb.CanonicalMessage{{Role: "user", Blocks: []*edgepb.ContentBlock{{Type: "text", Text: "run tool"}}}},
	}
	if err := pool.Infer(context.Background(), r1, SelectionFilter{}, nil); err != nil {
		t.Fatalf("main-1 failed: %v", err)
	}
	if r1.SlotID != "acc-high" {
		t.Fatalf("expected acc-high, got %s", r1.SlotID)
	}

	// 2. 辅助请求短暂占住 acc-high 80ms，期间主会话携带 tool_result 返回
	var wg sync.WaitGroup
	wg.Add(1)
	go func() {
		defer wg.Done()
		_ = pool.Infer(context.Background(), &edgepb.CanonicalRequest{
			RequestID:       "aux-short",
			ConversationKey: "conv-aux",
			Model:           "gemini-4-neon",
		}, SelectionFilter{}, nil)
	}()
	time.Sleep(20 * time.Millisecond)

	rToolResume := &edgepb.CanonicalRequest{
		RequestID:       "main-tool-resume",
		ConversationKey: "conv-main-tool",
		Model:           "gemini-4-neon",
		Messages: []*edgepb.CanonicalMessage{
			{Role: "user", Blocks: []*edgepb.ContentBlock{{Type: "text", Text: "run tool"}}},
			{Role: "assistant", Blocks: []*edgepb.ContentBlock{{Type: "tool_use", CallID: "call_1", ToolName: "Read"}}},
			{Role: "user", Blocks: []*edgepb.ContentBlock{{Type: "tool_result", CallID: "call_1", Text: "file content"}}},
		},
	}
	if err := pool.Infer(context.Background(), rToolResume, SelectionFilter{}, nil); err != nil {
		wg.Wait()
		t.Fatalf("tool_resume Infer failed: %v", err)
	}
	wg.Wait()

	if rToolResume.SlotID != "acc-high" {
		t.Fatalf("expected tool_result request to wait for sticky slot acc-high instead of cold fallback, got %s", rToolResume.SlotID)
	}
}

func TestPoolToolResumeFallsBackWhenStickyRemainsBusyPastBudget(t *testing.T) {
	cfg := &config.WorkerConfig{
		WorkerID: "w-tool-fallback",
		Inference: config.InferenceConfig{
			Enabled:     true,
			QueueWaitMs: 300,
			Routing: config.RoutingConfig{
				Strategy:            config.RoutingStrategyQuotaFirst,
				StickySession:       boolPtr(true),
				StickyBusyFallback:  boolPtr(true),
				MaxFailoverAttempts: 3,
			},
		},
		Slots: []config.SlotConfig{
			{SlotID: "acc-low", EngineType: config.EngineAntigravityCLI, Models: []string{"gemini-4-neon"}, MaxConcurrency: 1, Enabled: true},
			{SlotID: "acc-mid", EngineType: config.EngineAntigravityCLI, Models: []string{"gemini-4-neon"}, MaxConcurrency: 1, Enabled: true},
			{SlotID: "acc-high", EngineType: config.EngineAntigravityCLI, Models: []string{"gemini-4-neon"}, MaxConcurrency: 1, Enabled: true},
		},
	}

	holdSticky := make(chan struct{})
	stickyEntered := make(chan struct{}, 1)
	var failMidOnce atomic.Bool
	pool := New(cfg, filepath.Join(t.TempDir(), "accounts.yaml"), func(slot config.SlotConfig) engine.Engine {
		return &mockEngine{
			slot: slot,
			inferFn: func(ctx context.Context, req *edgepb.CanonicalRequest, emit engine.EventEmitter) error {
				if req.RequestID == "hold-sticky-long" {
					select {
					case stickyEntered <- struct{}{}:
					default:
					}
					select {
					case <-holdSticky:
					case <-ctx.Done():
						return ctx.Err()
					}
				}
				if slot.SlotID == "acc-mid" && failMidOnce.Load() {
					return emit(&edgepb.CanonicalEvent{
						RequestID: req.RequestID,
						EventType: edgepb.EventError,
						Error: &edgepb.ErrorDetail{
							Code:        "rate_limit_error",
							HTTPStatus:  429,
							Message:     "429 rate limit reached",
							Retryable:   true,
							RateLimited: true,
						},
					})
				}
				_ = emit(&edgepb.CanonicalEvent{EventType: edgepb.EventTextDelta, Text: slot.SlotID})
				return emit(&edgepb.CanonicalEvent{EventType: edgepb.EventFinish})
			},
		}
	})

	pool.ApplyQuotaSnapshot("acc-low", SlotQuotaSnapshot{
		SlotID:  "acc-low",
		Source:  "live",
		Windows: []QuotaWindowSnapshot{{Key: "g", Group: "Gemini", RemainingPercent: 20, UsedPercent: 80}},
	})
	pool.ApplyQuotaSnapshot("acc-mid", SlotQuotaSnapshot{
		SlotID:  "acc-mid",
		Source:  "live",
		Windows: []QuotaWindowSnapshot{{Key: "g", Group: "Gemini", RemainingPercent: 60, UsedPercent: 40}},
	})
	pool.ApplyQuotaSnapshot("acc-high", SlotQuotaSnapshot{
		SlotID:  "acc-high",
		Source:  "live",
		Windows: []QuotaWindowSnapshot{{Key: "g", Group: "Gemini", RemainingPercent: 95, UsedPercent: 5}},
	})

	// 1. 建立主会话粘滞绑定到 acc-high
	r1 := &edgepb.CanonicalRequest{
		RequestID:       "main-1",
		ConversationKey: "conv-tool-fallback",
		Model:           "gemini-4-neon",
		Messages:        []*edgepb.CanonicalMessage{{Role: "user", Blocks: []*edgepb.ContentBlock{{Type: "text", Text: "run tool"}}}},
	}
	if err := pool.Infer(context.Background(), r1, SelectionFilter{}, nil); err != nil {
		t.Fatalf("main-1 failed: %v", err)
	}
	if r1.SlotID != "acc-high" {
		t.Fatalf("expected acc-high, got %s", r1.SlotID)
	}

	// 2. 长时间占住 acc-high（远超 QueueWaitMs=300ms），模拟真实长回合未结束时并发或跨会话占用
	var wg sync.WaitGroup
	wg.Add(1)
	go func() {
		defer wg.Done()
		_ = pool.Infer(context.Background(), &edgepb.CanonicalRequest{
			RequestID:       "hold-sticky-long",
			ConversationKey: "conv-other",
			Model:           "gemini-4-neon",
		}, SelectionFilter{}, nil)
	}()
	select {
	case <-stickyEntered:
	case <-time.After(time.Second):
		close(holdSticky)
		wg.Wait()
		t.Fatal("timed out waiting for hold-sticky-long to enter acc-high")
	}

	// 3. 携带 tool_result 的续接请求应在超过粘滞等待预算后自动分流到空闲账号 acc-mid，而不是直接报 429
	rToolFallback := &edgepb.CanonicalRequest{
		RequestID:       "main-tool-fallback",
		ConversationKey: "conv-tool-fallback",
		Model:           "gemini-4-neon",
		Messages: []*edgepb.CanonicalMessage{
			{Role: "user", Blocks: []*edgepb.ContentBlock{{Type: "text", Text: "run tool"}}},
			{Role: "assistant", Blocks: []*edgepb.ContentBlock{{Type: "tool_use", CallID: "call_1", ToolName: "Read"}}},
			{Role: "user", Blocks: []*edgepb.ContentBlock{{Type: "tool_result", CallID: "call_1", Text: "file content"}}},
		},
	}
	if err := pool.Infer(context.Background(), rToolFallback, SelectionFilter{}, nil); err != nil {
		close(holdSticky)
		wg.Wait()
		t.Fatalf("expected tool_result request to fall back to idle slot when sticky slot stays busy, got err: %v", err)
	}
	if rToolFallback.SlotID != "acc-mid" {
		close(holdSticky)
		wg.Wait()
		t.Fatalf("expected fallback to highest-remaining idle slot acc-mid, got %s", rToolFallback.SlotID)
	}

	// 4. 若分流到的 acc-mid 首包前 429，切号重试应直接流向 acc-low 而不重复卡死
	failMidOnce.Store(true)
	rToolFailover := &edgepb.CanonicalRequest{
		RequestID:       "main-tool-failover",
		ConversationKey: "conv-tool-fallback",
		Model:           "gemini-4-neon",
		Messages:        rToolFallback.Messages,
	}
	if err := pool.Infer(context.Background(), rToolFailover, SelectionFilter{}, nil); err != nil {
		close(holdSticky)
		wg.Wait()
		t.Fatalf("expected failover from acc-mid to acc-low to succeed, got err: %v", err)
	}
	if rToolFailover.SlotID != "acc-low" {
		close(holdSticky)
		wg.Wait()
		t.Fatalf("expected failover to acc-low, got %s", rToolFailover.SlotID)
	}

	// 5. 释放 acc-high 后，主会话原粘滞亲和仍应保留在 acc-high
	close(holdSticky)
	wg.Wait()
	rBack := &edgepb.CanonicalRequest{
		RequestID:       "main-back-to-sticky",
		ConversationKey: "conv-tool-fallback",
		Model:           "gemini-4-neon",
	}
	if err := pool.Infer(context.Background(), rBack, SelectionFilter{}, nil); err != nil {
		t.Fatalf("follow-up request failed: %v", err)
	}
	if rBack.SlotID != "acc-high" {
		t.Fatalf("expected original sticky binding acc-high preserved after temporary busy fallback, got %s", rBack.SlotID)
	}
}

func TestPoolStickyBusyFallbackDisabledReturnsDistinctBusyError(t *testing.T) {
	cfg := &config.WorkerConfig{
		WorkerID: "w-no-fallback",
		Inference: config.InferenceConfig{
			Enabled:     true,
			QueueWaitMs: 60,
			Routing: config.RoutingConfig{
				Strategy:           config.RoutingStrategySequential,
				StickySession:      boolPtr(true),
				StickyBusyFallback: boolPtr(false),
			},
		},
		Slots: []config.SlotConfig{
			{SlotID: "acc-1", EngineType: config.EngineClaudeCLI, Models: []string{"claude-sonnet-4-5"}, MaxConcurrency: 1, Enabled: true},
			{SlotID: "acc-2", EngineType: config.EngineClaudeCLI, Models: []string{"claude-sonnet-4-5"}, MaxConcurrency: 1, Enabled: true},
		},
	}

	holdCh := make(chan struct{})
	entered := make(chan struct{}, 1)
	pool := New(cfg, filepath.Join(t.TempDir(), "accounts.yaml"), func(slot config.SlotConfig) engine.Engine {
		return &mockEngine{
			slot: slot,
			inferFn: func(ctx context.Context, req *edgepb.CanonicalRequest, emit engine.EventEmitter) error {
				if req.RequestID == "hold-acc1" {
					select {
					case entered <- struct{}{}:
					default:
					}
					select {
					case <-holdCh:
					case <-ctx.Done():
						return ctx.Err()
					}
				}
				_ = emit(&edgepb.CanonicalEvent{EventType: edgepb.EventTextDelta, Text: slot.SlotID})
				return emit(&edgepb.CanonicalEvent{EventType: edgepb.EventFinish})
			},
		}
	})

	r1 := &edgepb.CanonicalRequest{RequestID: "bind-1", ConversationKey: "conv-strict", Model: "claude-sonnet-4-5"}
	if err := pool.Infer(context.Background(), r1, SelectionFilter{}, nil); err != nil {
		t.Fatalf("bind-1 failed: %v", err)
	}

	var wg sync.WaitGroup
	wg.Add(1)
	go func() {
		defer wg.Done()
		_ = pool.Infer(context.Background(), &edgepb.CanonicalRequest{RequestID: "hold-acc1", ConversationKey: "conv-strict", Model: "claude-sonnet-4-5"}, SelectionFilter{}, nil)
	}()
	select {
	case <-entered:
	case <-time.After(time.Second):
		close(holdCh)
		wg.Wait()
		t.Fatal("timed out waiting for hold-acc1")
	}

	err := pool.Infer(context.Background(), &edgepb.CanonicalRequest{RequestID: "blocked-2", ConversationKey: "conv-strict", Model: "claude-sonnet-4-5"}, SelectionFilter{}, nil)
	close(holdCh)
	wg.Wait()
	if !errors.Is(err, ErrWorkerBusy) || !strings.Contains(err.Error(), "sticky_busy_fallback disabled") {
		t.Fatalf("expected ErrWorkerBusy explaining sticky_busy_fallback disabled, got %v", err)
	}
}

func TestPoolQuotaAutoDrainScopedAndRecovery(t *testing.T) {
	cfg := &config.WorkerConfig{
		WorkerID: "w-drain",
		Inference: config.InferenceConfig{
			Enabled:     true,
			QueueWaitMs: 60,
			Routing: config.RoutingConfig{
				Strategy:                  config.RoutingStrategyBalanced,
				AutoDrainOnQuotaExhausted: boolPtr(true),
				QuotaDrainThresholdPct:    98,
			},
		},
		Slots: []config.SlotConfig{
			{SlotID: "agy-1", EngineType: config.EngineAntigravityCLI, Models: []string{"claude-opus-5-5", "gemini-4-neon"}, Enabled: true},
			{SlotID: "agy-2", EngineType: config.EngineAntigravityCLI, Models: []string{"claude-opus-5-5", "gemini-4-neon"}, Enabled: true},
		},
	}

	pool := New(cfg, filepath.Join(t.TempDir(), "accounts.yaml"), func(slot config.SlotConfig) engine.Engine {
		return &mockEngine{slot: slot}
	})

	future := time.Now().Add(2 * time.Hour).UTC().Format(time.RFC3339)
	// agy-1 的 Claude 配额耗尽 (100% used, 0% remaining)，但 Gemini 余量充足 (80%)
	pool.ApplyQuotaSnapshot("agy-1", SlotQuotaSnapshot{
		SlotID: "agy-1",
		Source: "live",
		Windows: []QuotaWindowSnapshot{
			{Key: "claude-5h", Label: "Claude · 5h", Group: "Claude", Window: "5h", RemainingPercent: 0, UsedPercent: 100, ResetAt: future},
			{Key: "gemini-5h", Label: "Gemini · 5h", Group: "Gemini", Window: "5h", RemainingPercent: 80, UsedPercent: 20, ResetAt: future},
		},
	})
	pool.ApplyQuotaSnapshot("agy-2", SlotQuotaSnapshot{
		SlotID: "agy-2",
		Source: "live",
		Windows: []QuotaWindowSnapshot{
			{Key: "claude-5h", Label: "Claude · 5h", Group: "Claude", Window: "5h", RemainingPercent: 75, UsedPercent: 25, ResetAt: future},
			{Key: "gemini-5h", Label: "Gemini · 5h", Group: "Gemini", Window: "5h", RemainingPercent: 75, UsedPercent: 25, ResetAt: future},
		},
	})

	// 验证 PartialDrained 状态展示
	for _, v := range pool.ListSlotViews() {
		if v.Config.SlotID == "agy-1" {
			if v.Runtime.AutoDrained || !v.Runtime.PartialDrained {
				t.Fatalf("expected agy-1 to have PartialDrained=true and AutoDrained=false, got %+v", v.Runtime)
			}
		}
	}

	// 所有 Claude 模型请求只应调度到 agy-2
	for i := 0; i < 4; i++ {
		req := &edgepb.CanonicalRequest{RequestID: fmt.Sprintf("c-%d", i), Model: "claude-opus-5-5"}
		if err := pool.Infer(context.Background(), req, SelectionFilter{}, nil); err != nil {
			t.Fatalf("claude Infer failed: %v", err)
		}
		if req.SlotID != "agy-2" {
			t.Fatalf("expected Claude request routed to agy-2 when agy-1 Claude quota exhausted, got %s", req.SlotID)
		}
	}

	// agy-1 的 Gemini 仍可用
	if err := pool.Infer(context.Background(), &edgepb.CanonicalRequest{
		RequestID: "g-only-1",
		Model:     "gemini-4-neon",
	}, SelectionFilter{AllowedSlots: []string{"agy-1"}}, nil); err != nil {
		t.Fatalf("expected agy-1 Gemini to remain routable while only Claude window exhausted: %v", err)
	}

	// 配额恢复后，agy-1 自动解除 Claude 摘流
	pool.ApplyQuotaSnapshot("agy-1", SlotQuotaSnapshot{
		SlotID: "agy-1",
		Source: "live",
		Windows: []QuotaWindowSnapshot{
			{Key: "claude-5h", Label: "Claude · 5h", Group: "Claude", Window: "5h", RemainingPercent: 100, UsedPercent: 0, ResetAt: future},
			{Key: "gemini-5h", Label: "Gemini · 5h", Group: "Gemini", Window: "5h", RemainingPercent: 80, UsedPercent: 20, ResetAt: future},
		},
	})
	if err := pool.Infer(context.Background(), &edgepb.CanonicalRequest{
		RequestID: "c-recover",
		Model:     "claude-opus-5-5",
	}, SelectionFilter{AllowedSlots: []string{"agy-1"}}, nil); err != nil {
		t.Fatalf("expected agy-1 Claude to recover automatically after quota refresh: %v", err)
	}
}

func TestPoolRuntime429AutoDrainAndSeamlessFailover(t *testing.T) {
	cfg := &config.WorkerConfig{
		WorkerID: "w-failover",
		Inference: config.InferenceConfig{
			Enabled:     true,
			QueueWaitMs: 60,
			Routing: config.RoutingConfig{
				Strategy:            config.RoutingStrategyBalanced,
				MaxFailoverAttempts: 2,
			},
		},
		Slots: []config.SlotConfig{
			{SlotID: "c-bad", EngineType: config.EngineClaudeCLI, Models: []string{"claude-sonnet-4-5"}, Priority: 1, Enabled: true},
			{SlotID: "c-good", EngineType: config.EngineClaudeCLI, Models: []string{"claude-sonnet-4-5"}, Priority: 2, Enabled: true},
		},
	}

	pool := New(cfg, filepath.Join(t.TempDir(), "accounts.yaml"), func(slot config.SlotConfig) engine.Engine {
		return &mockEngine{
			slot: slot,
			inferFn: func(ctx context.Context, req *edgepb.CanonicalRequest, emit engine.EventEmitter) error {
				if slot.SlotID == "c-bad" {
					// 模拟首包前返回 429 额度耗尽错误事件
					return emit(&edgepb.CanonicalEvent{
						RequestID: req.RequestID,
						EventType: edgepb.EventError,
						Error: &edgepb.ErrorDetail{
							Code:              "rate_limit_error",
							HTTPStatus:        429,
							Message:           "429 Too Many Requests: hit your 5-hour usage limit, try again in 5 minutes",
							Retryable:         true,
							RateLimited:       true,
							RetryAfterSeconds: 300,
						},
					})
				}
				_ = emit(&edgepb.CanonicalEvent{EventType: edgepb.EventTextDelta, Text: "ok-from-good"})
				return emit(&edgepb.CanonicalEvent{EventType: edgepb.EventFinish})
			},
		}
	})

	var events []*edgepb.CanonicalEvent
	req := &edgepb.CanonicalRequest{
		RequestID:       "r-failover",
		ConversationKey: "conv-failover",
		Model:           "claude-sonnet-4-5",
	}
	err := pool.Infer(context.Background(), req, SelectionFilter{}, func(ev *edgepb.CanonicalEvent) error {
		events = append(events, ev)
		return nil
	})
	if err != nil {
		t.Fatalf("expected seamless failover to succeed, got err: %v", err)
	}
	if req.SlotID != "c-good" {
		t.Fatalf("expected failover to c-good, got %s", req.SlotID)
	}
	for _, ev := range events {
		if ev.EventType == edgepb.EventError {
			t.Fatalf("did not expect EventError to leak to client during seamless failover: %+v", ev.Error)
		}
	}

	// 验证 c-bad 已被自动摘流
	var badView *SlotView
	for _, v := range pool.ListSlotViews() {
		if v.Config.SlotID == "c-bad" {
			cp := v
			badView = &cp
		}
	}
	if badView == nil || !badView.Runtime.AutoDrained || badView.Runtime.Status != "COOLING" {
		t.Fatalf("expected c-bad to be auto_drained & COOLING after 429, got %+v", badView)
	}

	// 手动恢复接单应能立即清除自动摘流
	recovered, err := pool.SetSlotDrain(context.Background(), "c-bad", false)
	if err != nil || recovered.Runtime.AutoDrained || recovered.Runtime.Status != "ONLINE" {
		t.Fatalf("expected manual undrain to clear auto_drain, err=%v view=%+v", err, recovered.Runtime)
	}
}

func TestPoolMultiAllowedEnginesAndSlotsFilter(t *testing.T) {
	cfg := &config.WorkerConfig{
		WorkerID: "w-filter",
		Inference: config.InferenceConfig{
			Enabled:     true,
			QueueWaitMs: 60,
		},
		Slots: []config.SlotConfig{
			{SlotID: "s-claude", EngineType: config.EngineClaudeCLI, Models: []string{"*"}, Enabled: true},
			{SlotID: "s-agy-1", EngineType: config.EngineAntigravityCLI, Models: []string{"*"}, Enabled: true},
			{SlotID: "s-agy-2", EngineType: config.EngineAntigravityCLI, Models: []string{"*"}, Enabled: true},
		},
	}
	pool := New(cfg, filepath.Join(t.TempDir(), "accounts.yaml"), func(slot config.SlotConfig) engine.Engine {
		return &mockEngine{slot: slot}
	})

	// 指定允许多个引擎 + 多个账号：交集只有 s-agy-1
	req := &edgepb.CanonicalRequest{RequestID: "r-multi", Model: "claude-opus-5-5"}
	filter := SelectionFilter{
		AllowedEngines: []string{config.EngineClaudeCLI, config.EngineAntigravityCLI},
		AllowedSlots:   []string{"s-agy-1"},
	}
	if err := pool.Infer(context.Background(), req, filter, nil); err != nil {
		t.Fatalf("Infer with multi filter failed: %v", err)
	}
	if req.SlotID != "s-agy-1" {
		t.Fatalf("expected intersection s-agy-1, got %s", req.SlotID)
	}
}

func TestPoolLocalTokenEstimateDoesNotBlockSlotAndBusyReason(t *testing.T) {
	cfg := &config.WorkerConfig{
		WorkerID: "w-no-softcap-lock",
		Inference: config.InferenceConfig{
			Enabled:     true,
			QueueWaitMs: 60,
		},
		Slots: []config.SlotConfig{
			{
				SlotID:         "agy-1",
				Name:           "account-one@gmail.com",
				EngineType:     config.EngineAntigravityCLI,
				Models:         []string{"claude-opus-5-5"},
				SoftCapPercent: 75,
				Enabled:        true,
			},
		},
	}

	pool := New(cfg, filepath.Join(t.TempDir(), "accounts.yaml"), func(slot config.SlotConfig) engine.Engine {
		return &mockEngine{
			slot: slot,
			inferFn: func(ctx context.Context, req *edgepb.CanonicalRequest, emit engine.EventEmitter) error {
				_ = emit(&edgepb.CanonicalEvent{EventType: edgepb.EventTextDelta, Text: "ok"})
				return emit(&edgepb.CanonicalEvent{
					EventType: edgepb.EventFinish,
					Usage: &edgepb.UsageReceipt{
						UncachedInputTokens: 300000,
						CacheReadTokens:     900000,
						OutputTokens:        300000,
					},
				})
			},
		}
	})

	// 连续两次高 token（含远超 500k 的 CacheReadTokens 和 600k 非缓存 token）后，账号仍不得因本地估算进入 COOLING
	for i := 0; i < 2; i++ {
		req := &edgepb.CanonicalRequest{RequestID: fmt.Sprintf("r-high-%d", i), Model: "claude-opus-5-5"}
		if err := pool.Infer(context.Background(), req, SelectionFilter{}, nil); err != nil {
			t.Fatalf("Infer #%d unexpectedly failed: %v", i, err)
		}
	}

	views := pool.ListSlotViews()
	if len(views) != 1 {
		t.Fatalf("expected 1 slot view, got %d", len(views))
	}
	if views[0].Runtime.Cooling || views[0].Runtime.Status != "ONLINE" {
		t.Fatalf("expected slot to stay ONLINE and not cooling from local estimate, got status=%s cooling=%v", views[0].Runtime.Status, views[0].Runtime.Cooling)
	}

	// 第三次请求依然可正常执行
	if err := pool.Infer(context.Background(), &edgepb.CanonicalRequest{RequestID: "r-high-2", Model: "claude-opus-5-5"}, SelectionFilter{}, nil); err != nil {
		t.Fatalf("third Infer after exceeding local token budget failed: %v", err)
	}

	// 手动暂停接单后，ErrWorkerUnavailable 应包含具体原因（对外 503，不再用 429 busy）；
	// 恢复接单后立即可用
	if _, err := pool.SetSlotDrain(context.Background(), "agy-1", true); err != nil {
		t.Fatalf("SetSlotDrain(true) failed: %v", err)
	}
	busyErr := pool.Infer(context.Background(), &edgepb.CanonicalRequest{RequestID: "r-drained", Model: "claude-opus-5-5"}, SelectionFilter{}, nil)
	if !errors.Is(busyErr, ErrWorkerUnavailable) {
		t.Fatalf("expected ErrWorkerUnavailable when drained, got %v", busyErr)
	}
	if !strings.Contains(busyErr.Error(), "manual drain") || !strings.Contains(busyErr.Error(), "account-one@gmail.com") {
		t.Fatalf("expected busy error to contain concrete reason & account name, got %q", busyErr.Error())
	}

	recovered, err := pool.SetSlotDrain(context.Background(), "agy-1", false)
	if err != nil {
		t.Fatalf("SetSlotDrain(false) failed: %v", err)
	}
	if recovered.Runtime.Cooling || recovered.Runtime.Status != "ONLINE" {
		t.Fatalf("expected recovered slot ONLINE and cooling=false, got status=%s cooling=%v", recovered.Runtime.Status, recovered.Runtime.Cooling)
	}
	if err := pool.Infer(context.Background(), &edgepb.CanonicalRequest{RequestID: "r-recovered", Model: "claude-opus-5-5"}, SelectionFilter{}, nil); err != nil {
		t.Fatalf("Infer after SetSlotDrain(false) failed: %v", err)
	}
}

func TestPoolSequentialRoutingFillsFirstThenFallsBack(t *testing.T) {
	cfg := &config.WorkerConfig{
		WorkerID: "w-seq-conc",
		Inference: config.InferenceConfig{
			Enabled:     true,
			QueueWaitMs: 300,
			Routing: config.RoutingConfig{
				Strategy:      config.RoutingStrategySequential,
				StickySession: boolPtr(false),
			},
		},
		Slots: []config.SlotConfig{
			{SlotID: "acc-1", EngineType: config.EngineClaudeCLI, Models: []string{"claude-sonnet-4-5"}, MaxConcurrency: 2, Enabled: true},
			{SlotID: "acc-2", EngineType: config.EngineClaudeCLI, Models: []string{"claude-sonnet-4-5"}, MaxConcurrency: 2, Enabled: true},
			{SlotID: "acc-3", EngineType: config.EngineClaudeCLI, Models: []string{"claude-sonnet-4-5"}, MaxConcurrency: 1, Enabled: true},
		},
	}

	started := make(chan string, 10)
	releaseAcc1 := make(chan struct{})
	releaseRest := make(chan struct{})
	pool := New(cfg, filepath.Join(t.TempDir(), "accounts.yaml"), func(slot config.SlotConfig) engine.Engine {
		return &mockEngine{
			slot: slot,
			inferFn: func(ctx context.Context, req *edgepb.CanonicalRequest, emit engine.EventEmitter) error {
				started <- slot.SlotID
				if slot.SlotID == "acc-1" {
					select {
					case <-releaseAcc1:
					case <-ctx.Done():
						return ctx.Err()
					}
				} else {
					select {
					case <-releaseRest:
					case <-ctx.Done():
						return ctx.Err()
					}
				}
				_ = emit(&edgepb.CanonicalEvent{EventType: edgepb.EventTextDelta, Text: slot.SlotID})
				return emit(&edgepb.CanonicalEvent{EventType: edgepb.EventFinish})
			},
		}
	})

	errCh := make(chan error, 4)
	launchReq := func(id string) {
		go func() {
			errCh <- pool.Infer(context.Background(), &edgepb.CanonicalRequest{RequestID: id, Model: "claude-sonnet-4-5"}, SelectionFilter{}, nil)
		}()
	}

	// 前 2 个请求应全部打进 acc-1（先打满 acc-1 的并发上限 2，不均摊给 acc-2）
	launchReq("r1")
	if got := <-started; got != "acc-1" {
		t.Fatalf("req 1 expected acc-1, got %s", got)
	}
	launchReq("r2")
	if got := <-started; got != "acc-1" {
		t.Fatalf("req 2 expected acc-1 while under max_concurrency=2, got %s", got)
	}

	// 第 3 个请求时 acc-1 已满并发，应顺延切到 acc-2
	launchReq("r3")
	if got := <-started; got != "acc-2" {
		t.Fatalf("req 3 expected acc-2 once acc-1 is full, got %s", got)
	}

	// 释放 acc-1 的在途请求后，第 4 个请求应优先回到 acc-1
	close(releaseAcc1)
	for i := 0; i < 2; i++ {
		if err := <-errCh; err != nil {
			t.Fatalf("acc-1 infer failed: %v", err)
		}
	}
	close(releaseRest)
	if err := <-errCh; err != nil {
		t.Fatalf("acc-2 infer failed: %v", err)
	}

	var nextSlot string
	if err := pool.Infer(context.Background(), &edgepb.CanonicalRequest{RequestID: "r4", Model: "claude-sonnet-4-5"}, SelectionFilter{}, func(ev *edgepb.CanonicalEvent) error {
		if ev != nil && ev.EventType == edgepb.EventTextDelta {
			nextSlot = ev.Text
		}
		return nil
	}); err != nil {
		t.Fatalf("req 4 failed: %v", err)
	}
	if nextSlot != "acc-1" {
		t.Fatalf("expected req 4 to return to acc-1 once freed, got %s", nextSlot)
	}
}

func TestPoolSequentialRoutingRespectsPriorityAndAutoDrain(t *testing.T) {
	cfg := &config.WorkerConfig{
		WorkerID: "w-seq-prio",
		Inference: config.InferenceConfig{
			Enabled:     true,
			QueueWaitMs: 100,
			Routing: config.RoutingConfig{
				Strategy:            config.RoutingStrategySequential,
				StickySession:       boolPtr(false),
				MaxFailoverAttempts: 2,
			},
		},
		Slots: []config.SlotConfig{
			{SlotID: "acc-p10", EngineType: config.EngineClaudeCLI, Models: []string{"claude-sonnet-4-5"}, Priority: 10, Enabled: true},
			{SlotID: "acc-p1", EngineType: config.EngineClaudeCLI, Models: []string{"claude-sonnet-4-5"}, Priority: 1, Enabled: true},
			{SlotID: "acc-p5", EngineType: config.EngineClaudeCLI, Models: []string{"claude-sonnet-4-5"}, Priority: 5, Enabled: true},
		},
	}

	var failP1 atomic.Bool
	pool := New(cfg, filepath.Join(t.TempDir(), "accounts.yaml"), func(slot config.SlotConfig) engine.Engine {
		return &mockEngine{
			slot: slot,
			inferFn: func(ctx context.Context, req *edgepb.CanonicalRequest, emit engine.EventEmitter) error {
				if slot.SlotID == "acc-p1" && failP1.Load() {
					return errors.New("429 Too Many Requests: retry after 60s")
				}
				_ = emit(&edgepb.CanonicalEvent{EventType: edgepb.EventTextDelta, Text: slot.SlotID})
				return emit(&edgepb.CanonicalEvent{EventType: edgepb.EventFinish})
			},
		}
	})

	callAndGetSlot := func(reqID string) string {
		var got string
		err := pool.Infer(context.Background(), &edgepb.CanonicalRequest{RequestID: reqID, Model: "claude-sonnet-4-5"}, SelectionFilter{}, func(ev *edgepb.CanonicalEvent) error {
			if ev != nil && ev.EventType == edgepb.EventTextDelta {
				got = ev.Text
			}
			return nil
		})
		if err != nil {
			t.Fatalf("Infer(%s) failed: %v", reqID, err)
		}
		return got
	}

	// 1. priority 越小越优先：应一直打 acc-p1
	if got := callAndGetSlot("seq-1"); got != "acc-p1" {
		t.Fatalf("expected acc-p1 first, got %s", got)
	}
	if got := callAndGetSlot("seq-2"); got != "acc-p1" {
		t.Fatalf("expected acc-p1 again, got %s", got)
	}

	// 2. acc-p1 触发 429 自动摘流后，应切到次高优先级 acc-p5，并持续使用 acc-p5
	failP1.Store(true)
	if got := callAndGetSlot("seq-3"); got != "acc-p5" {
		t.Fatalf("expected failover to acc-p5 on acc-p1 429, got %s", got)
	}
	if got := callAndGetSlot("seq-4"); got != "acc-p5" {
		t.Fatalf("expected subsequent request to stay on acc-p5 while acc-p1 auto-drained, got %s", got)
	}

	// 3. 动态把 acc-p10 的 priority 改为 0（高于 acc-p5 的 5），新请求应立即切到 acc-p10
	zero := 0
	if _, err := pool.UpdateSlotConfig(context.Background(), "acc-p10", SlotConfigPatch{Priority: &zero}); err != nil {
		t.Fatalf("UpdateSlotConfig priority failed: %v", err)
	}
	if got := callAndGetSlot("seq-5"); got != "acc-p10" {
		t.Fatalf("expected acc-p10 after priority updated to 0, got %s", got)
	}
}

func TestPoolSingleSlotTransientOverloadedDoesNotAutoDrain(t *testing.T) {
	calls := 0
	cfg := &config.WorkerConfig{
		WorkerID: "w-single-overload",
		Inference: config.InferenceConfig{
			Enabled:     true,
			QueueWaitMs: 60,
		},
		Slots: []config.SlotConfig{
			{SlotID: "codex-1", EngineType: config.EngineCodexAppServer, Models: []string{"gpt-6.2-sol"}, MaxConcurrency: 4, Enabled: true},
		},
	}
	pool := New(cfg, filepath.Join(t.TempDir(), "accounts.yaml"), func(slot config.SlotConfig) engine.Engine {
		return &mockEngine{
			slot: slot,
			inferFn: func(ctx context.Context, req *edgepb.CanonicalRequest, emit engine.EventEmitter) error {
				calls++
				if calls == 1 {
					return emit(&edgepb.CanonicalEvent{
						EventType: edgepb.EventError,
						Error: &edgepb.ErrorDetail{
							Code:        "overloaded_error",
							HTTPStatus:  503,
							Message:     "Selected model is at capacity. Please try a different model.",
							Retryable:   true,
							RateLimited: true,
						},
					})
				}
				return emit(&edgepb.CanonicalEvent{EventType: edgepb.EventTextDelta, Text: "ok"})
			},
		}
	})

	var firstErr *edgepb.ErrorDetail
	_ = pool.Infer(context.Background(), &edgepb.CanonicalRequest{RequestID: "r-ov-1", Model: "gpt-6.2-sol"}, SelectionFilter{}, func(ev *edgepb.CanonicalEvent) error {
		if ev.EventType == edgepb.EventError {
			firstErr = ev.Error
		}
		return nil
	})
	if firstErr == nil || firstErr.HTTPStatus != 503 {
		t.Fatalf("expected 503 error event on sole slot overload, got %+v", firstErr)
	}
	// 唯一槽位遇瞬时 503/overloaded 不应进入 30s 自动摘流，后续重试或其他会话应能立即继续尝试
	views := pool.ListSlotViews()
	if len(views) != 1 || views[0].Runtime.AutoDrained || views[0].Runtime.Status == "COOLING" {
		t.Fatalf("expected sole slot not auto-drained after transient 503, got %+v", views)
	}
	if err := pool.Infer(context.Background(), &edgepb.CanonicalRequest{RequestID: "r-ov-2", Model: "gpt-6.2-sol"}, SelectionFilter{}, nil); err != nil {
		t.Fatalf("expected follow-up request on sole slot to succeed immediately, got %v", err)
	}
}

func TestPoolAntigravityFailoverOn429AndSuspendedAccount(t *testing.T) {
	cfg := &config.WorkerConfig{
		WorkerID: "w-agy-failover",
		Inference: config.InferenceConfig{
			Enabled:     true,
			QueueWaitMs: 200,
			Routing: config.RoutingConfig{
				Strategy:            config.RoutingStrategySequential,
				StickySession:       boolPtr(true),
				MaxFailoverAttempts: 3,
			},
		},
		Slots: []config.SlotConfig{
			{SlotID: "agy-1", EngineType: config.EngineAntigravityCLI, Models: []string{"gemini-4-neon"}, MaxConcurrency: 1, Enabled: true},
			{SlotID: "agy-2", EngineType: config.EngineAntigravityCLI, Models: []string{"gemini-4-neon"}, MaxConcurrency: 1, Enabled: true},
			{SlotID: "agy-3", EngineType: config.EngineAntigravityCLI, Models: []string{"gemini-4-neon"}, MaxConcurrency: 1, Enabled: true},
		},
	}

	pool := New(cfg, filepath.Join(t.TempDir(), "accounts.yaml"), func(slot config.SlotConfig) engine.Engine {
		return &mockEngine{
			slot: slot,
			inferFn: func(ctx context.Context, req *edgepb.CanonicalRequest, emit engine.EventEmitter) error {
				switch slot.SlotID {
				case "agy-1":
					// 模拟单号被暂停/封禁
					return emit(&edgepb.CanonicalEvent{
						EventType: edgepb.EventError,
						Error: &edgepb.ErrorDetail{
							Code:       "authentication_error",
							HTTPStatus: 403,
							Message:    "Your Antigravity access has been suspended",
						},
					})
				case "agy-2":
					// 模拟 429 额度耗尽
					return emit(&edgepb.CanonicalEvent{
						EventType: edgepb.EventError,
						Error: &edgepb.ErrorDetail{
							Code:              "rate_limit_error",
							HTTPStatus:        429,
							Message:           "429 RESOURCE_EXHAUSTED: your quota will reset after 1h 30m",
							RateLimited:       true,
							RetryAfterSeconds: 5400,
						},
					})
				default:
					_ = emit(&edgepb.CanonicalEvent{EventType: edgepb.EventTextDelta, Text: "served-by-" + slot.SlotID})
					return emit(&edgepb.CanonicalEvent{
						EventType: edgepb.EventFinish,
						Usage:     &edgepb.UsageReceipt{UncachedInputTokens: 1000, OutputTokens: 500},
					})
				}
			},
		}
	})

	var gotText string
	err := pool.Infer(context.Background(), &edgepb.CanonicalRequest{
		RequestID:       "req-agy-fo-1",
		ConversationKey: "conv-agy-fo",
		Model:           "gemini-4-neon",
	}, SelectionFilter{}, func(ev *edgepb.CanonicalEvent) error {
		if ev.EventType == edgepb.EventTextDelta {
			gotText += ev.Text
		}
		return nil
	})
	if err != nil {
		t.Fatalf("expected seamless failover to agy-3, got err=%v", err)
	}
	if gotText != "served-by-agy-3" {
		t.Fatalf("expected reply from agy-3, got %q", gotText)
	}

	views := pool.ListSlotViews()
	byID := map[string]SlotView{}
	for _, v := range views {
		byID[v.Config.SlotID] = v
	}
	if !byID["agy-1"].Runtime.AutoDrained || len(byID["agy-1"].Runtime.AutoDrains) == 0 || byID["agy-1"].Runtime.AutoDrains[0].Reason != "auth_error" || byID["agy-1"].Runtime.AutoDrains[0].Scope != "all" {
		t.Fatalf("expected agy-1 fully auto-drained with auth_error on scope=all, got %+v", byID["agy-1"].Runtime)
	}
	if len(byID["agy-2"].Runtime.AutoDrains) == 0 || byID["agy-2"].Runtime.AutoDrains[0].Scope != "gemini" {
		t.Fatalf("expected agy-2 auto-drained on gemini scope, got %+v", byID["agy-2"].Runtime)
	}
	if byID["agy-3"].Runtime.Window5hUsagePercent <= 0 {
		t.Fatalf("expected local 5h usage tracked on agy-3, got %+v", byID["agy-3"].Runtime)
	}
}

func TestPoolApplyQuotaSnapshotPreservesWindowsOnEmptyError(t *testing.T) {
	cfg := &config.WorkerConfig{
		WorkerID: "w-quota-err",
		Slots: []config.SlotConfig{
			{SlotID: "agy-1", EngineType: config.EngineAntigravityCLI, Models: []string{"gemini-4-neon"}, Enabled: true},
		},
	}
	pool := New(cfg, filepath.Join(t.TempDir(), "accounts.yaml"), nil)
	future := time.Now().Add(2 * time.Hour).UTC().Format(time.RFC3339)

	pool.ApplyQuotaSnapshot("agy-1", SlotQuotaSnapshot{
		SlotID: "agy-1",
		Source: "live",
		Email:  "agy@gmail.com",
		Windows: []QuotaWindowSnapshot{
			{Key: "gemini-5h", Label: "Gemini · 5h", Group: "Gemini", Window: "5h", RemainingPercent: 42, UsedPercent: 58, ResetAt: future},
		},
	})
	pool.ApplyQuotaSnapshot("agy-1", SlotQuotaSnapshot{
		SlotID: "agy-1",
		Source: "error",
	})

	pool.mu.RLock()
	ms := pool.slots["agy-1"]
	pool.mu.RUnlock()
	if ms == nil {
		t.Fatal("expected agy-1 slot in pool")
	}
	ms.mu.RLock()
	qSnap := ms.QuotaSnap
	remPct := slotScopeRemainingPercentLocked(ms, scopeGemini, time.Now().UTC())
	ms.mu.RUnlock()
	if qSnap == nil || len(qSnap.Windows) != 1 || qSnap.Windows[0].RemainingPercent != 42 {
		t.Fatalf("expected existing windows preserved on empty error snapshot, got %+v", qSnap)
	}
	if remPct != 42 {
		t.Fatalf("expected slotScopeRemainingPercentLocked=42 preserved for routing, got %v", remPct)
	}
}

func TestPoolAntigravityModelUnavailableFailoverAndScopedDrain(t *testing.T) {
	cfg := &config.WorkerConfig{
		WorkerID: "w-agy-model-fo",
		Inference: config.InferenceConfig{
			Enabled:     true,
			QueueWaitMs: 200,
			Routing: config.RoutingConfig{
				Strategy:            config.RoutingStrategySequential,
				StickySession:       boolPtr(true),
				MaxFailoverAttempts: 3,
			},
		},
		Slots: []config.SlotConfig{
			{SlotID: "agy-no-neon", EngineType: config.EngineAntigravityCLI, Models: []string{"gemini-4-neon", "gemini-4-hydrogen"}, MaxConcurrency: 1, Enabled: true},
			{SlotID: "agy-has-neon", EngineType: config.EngineAntigravityCLI, Models: []string{"gemini-4-neon", "gemini-4-hydrogen"}, MaxConcurrency: 1, Enabled: true},
		},
	}

	pool := New(cfg, filepath.Join(t.TempDir(), "accounts.yaml"), func(slot config.SlotConfig) engine.Engine {
		return &mockEngine{
			slot: slot,
			inferFn: func(ctx context.Context, req *edgepb.CanonicalRequest, emit engine.EventEmitter) error {
				if slot.SlotID == "agy-no-neon" && strings.Contains(strings.ToLower(req.Model), "neon") {
					return fmt.Errorf("antigravity: 模型 %q 在当前 ACP 账号不可用 (code=-32602: Unknown model ID: %s)", req.Model, req.Model)
				}
				_ = emit(&edgepb.CanonicalEvent{EventType: edgepb.EventTextDelta, Text: "served-by-" + slot.SlotID})
				return emit(&edgepb.CanonicalEvent{EventType: edgepb.EventFinish})
			},
		}
	})

	// 1. 请求 gemini-4-neon-xhigh：agy-no-neon 报模型在当前 ACP 账号不可用，应立即切到 agy-has-neon 成功返回
	var neonText string
	reqNeon := &edgepb.CanonicalRequest{
		RequestID:       "req-neon-1",
		ConversationKey: "conv-neon",
		Model:           "gemini-4-neon-xhigh",
	}
	if err := pool.Infer(context.Background(), reqNeon, SelectionFilter{}, func(ev *edgepb.CanonicalEvent) error {
		if ev.EventType == edgepb.EventTextDelta {
			neonText += ev.Text
		}
		return nil
	}); err != nil {
		t.Fatalf("expected failover to agy-has-neon, got err=%v", err)
	}
	if neonText != "served-by-agy-has-neon" || reqNeon.SlotID != "agy-has-neon" {
		t.Fatalf("expected agy-has-neon, got text=%q slot=%q", neonText, reqNeon.SlotID)
	}

	// 2. agy-no-neon 仅按 model:gemini-4-neon 局部摘流，不标为整号 auto_drained，也不影响同号 gemini-4-hydrogen
	views := pool.ListSlotViews()
	byID := map[string]SlotView{}
	for _, v := range views {
		byID[v.Config.SlotID] = v
	}
	noNeon := byID["agy-no-neon"].Runtime
	if noNeon.AutoDrained || !noNeon.PartialDrained || len(noNeon.AutoDrains) != 1 ||
		noNeon.AutoDrains[0].Scope != "model:gemini-4-neon" || noNeon.AutoDrains[0].Reason != "model_unavailable" {
		t.Fatalf("expected partial model:gemini-4-neon drain on agy-no-neon, got %+v", noNeon)
	}

	var hydroText string
	reqHydro := &edgepb.CanonicalRequest{
		RequestID:       "req-hydro-1",
		ConversationKey: "conv-hydro",
		Model:           "gemini-4-hydrogen-high",
	}
	if err := pool.Infer(context.Background(), reqHydro, SelectionFilter{}, func(ev *edgepb.CanonicalEvent) error {
		if ev.EventType == edgepb.EventTextDelta {
			hydroText += ev.Text
		}
		return nil
	}); err != nil {
		t.Fatalf("expected agy-no-neon to still serve gemini-4-hydrogen, got err=%v", err)
	}
	if hydroText != "served-by-agy-no-neon" || reqHydro.SlotID != "agy-no-neon" {
		t.Fatalf("expected agy-no-neon to serve gemini-4-hydrogen, got text=%q slot=%q", hydroText, reqHydro.SlotID)
	}
}

func TestPoolApplyQuotaSnapshotAutoDrainOnAuthFailureAndRecovery(t *testing.T) {
	cfg := &config.WorkerConfig{
		WorkerID: "w-quota-auth-drain",
		Inference: config.InferenceConfig{
			Enabled:     true,
			QueueWaitMs: 200,
			Routing: config.RoutingConfig{
				Strategy:                  config.RoutingStrategySequential,
				StickySession:             boolPtr(true),
				AutoDrainOnQuotaExhausted: boolPtr(false), // 即使关闭满额自动摘流，登录态失效仍必须摘流
			},
		},
		Slots: []config.SlotConfig{
			{SlotID: "agy-1", EngineType: config.EngineAntigravityCLI, Models: []string{"gemini-4-neon"}, MaxConcurrency: 1, Enabled: true},
			{SlotID: "agy-2", EngineType: config.EngineAntigravityCLI, Models: []string{"gemini-4-neon"}, MaxConcurrency: 1, Enabled: true},
		},
	}

	pool := New(cfg, filepath.Join(t.TempDir(), "accounts.yaml"), func(slot config.SlotConfig) engine.Engine {
		return &mockEngine{slot: slot}
	})
	future := time.Now().Add(2 * time.Hour).UTC().Format(time.RFC3339)

	pool.ApplyQuotaSnapshot("agy-1", SlotQuotaSnapshot{
		SlotID: "agy-1",
		Source: "live",
		Email:  "agy1@gmail.com",
		Windows: []QuotaWindowSnapshot{
			{Key: "gemini-5h", Label: "Gemini · 5h", Group: "Gemini", Window: "5h", RemainingPercent: 80, UsedPercent: 20, ResetAt: future},
		},
	})
	pool.ApplyQuotaSnapshot("agy-2", SlotQuotaSnapshot{
		SlotID: "agy-2",
		Source: "live",
		Email:  "agy2@gmail.com",
		Windows: []QuotaWindowSnapshot{
			{Key: "gemini-5h", Label: "Gemini · 5h", Group: "Gemini", Window: "5h", RemainingPercent: 55, UsedPercent: 45, ResetAt: future},
		},
	})
	pool.saveAffinity("conv-auth-1", "agy-1")

	// 1. 余量刷新报登录失效 -> agy-1 立即整号持久摘流 (auth_error, scope=all, until="")，清空旧窗口与粘滞绑定
	pool.ApplyQuotaSnapshot("agy-1", SlotQuotaSnapshot{
		SlotID:      "agy-1",
		Source:      "error",
		Error:       "agy usage 查询失败: Error: Please sign in to view account usage. Launch the CLI without arguments to sign in.",
		AuthInvalid: true,
	})

	views := pool.ListSlotViews()
	byID := map[string]SlotView{}
	for _, v := range views {
		byID[v.Config.SlotID] = v
	}
	rt1 := byID["agy-1"].Runtime
	if !rt1.AutoDrained || rt1.Status != "COOLING" || rt1.DrainUntil != "" ||
		len(rt1.AutoDrains) != 1 || rt1.AutoDrains[0].Reason != "auth_error" || rt1.AutoDrains[0].Scope != "all" {
		t.Fatalf("expected agy-1 persistently auto-drained with auth_error, got %+v", rt1)
	}
	if pool.lookupAffinity("conv-auth-1") != "" {
		t.Fatalf("expected affinity for conv-auth-1 cleared when agy-1 auth failed")
	}

	pool.mu.RLock()
	q1 := pool.slots["agy-1"].QuotaSnap
	pool.mu.RUnlock()
	if q1 == nil || len(q1.Windows) != 0 || q1.Email != "agy1@gmail.com" {
		t.Fatalf("expected stale windows cleared and email preserved on auth failure, got %+v", q1)
	}

	// 2. 瞬时超时错误不触发摘流，保留 agy-2 原有窗口
	pool.ApplyQuotaSnapshot("agy-2", SlotQuotaSnapshot{
		SlotID: "agy-2",
		Source: "error",
		Error:  "agy usage 查询超时（耗时 25s）",
	})
	var gotText string
	req := &edgepb.CanonicalRequest{
		RequestID:       "req-auth-route-1",
		ConversationKey: "conv-auth-1",
		Model:           "gemini-4-neon",
	}
	if err := pool.Infer(context.Background(), req, SelectionFilter{}, func(ev *edgepb.CanonicalEvent) error {
		if ev.EventType == edgepb.EventTextDelta {
			gotText += ev.Text
		}
		return nil
	}); err != nil {
		t.Fatalf("expected request routed to healthy agy-2, got err=%v", err)
	}
	if gotText != "ok:agy-2" || req.SlotID != "agy-2" {
		t.Fatalf("expected agy-2 to serve request, got text=%q slot=%q", gotText, req.SlotID)
	}

	// 3. 重新登录后后续余量刷新恢复 live -> 自动解除 auth_error 摘流
	pool.ApplyQuotaSnapshot("agy-1", SlotQuotaSnapshot{
		SlotID: "agy-1",
		Source: "live",
		Email:  "agy1@gmail.com",
		Windows: []QuotaWindowSnapshot{
			{Key: "gemini-5h", Label: "Gemini · 5h", Group: "Gemini", Window: "5h", RemainingPercent: 90, UsedPercent: 10, ResetAt: future},
		},
	})
	views = pool.ListSlotViews()
	for _, v := range views {
		if v.Config.SlotID == "agy-1" {
			if v.Runtime.AutoDrained || len(v.Runtime.AutoDrains) != 0 || v.Runtime.Status != "ONLINE" {
				t.Fatalf("expected agy-1 auto-recovered to ONLINE after live quota refresh, got %+v", v.Runtime)
			}
		}
	}
}

func TestPoolRuntimeWeeklyQuotaDrainNotClearedByHealthy5hSnapshot(t *testing.T) {
	cfg := &config.WorkerConfig{
		WorkerID: "w-weekly-drain",
		Inference: config.InferenceConfig{
			Enabled:     true,
			QueueWaitMs: 60,
			Routing: config.RoutingConfig{
				Strategy:                  config.RoutingStrategySequential,
				AutoDrainOnQuotaExhausted: boolPtr(true),
				QuotaDrainThresholdPct:    98,
				MaxFailoverAttempts:       2,
			},
		},
		Slots: []config.SlotConfig{
			{SlotID: "agy-weekly-hit", EngineType: config.EngineAntigravityCLI, Models: []string{"claude-sonnet-4-5", "gemini-4-neon"}, Priority: 1, Enabled: true},
			{SlotID: "agy-healthy", EngineType: config.EngineAntigravityCLI, Models: []string{"claude-sonnet-4-5", "gemini-4-neon"}, Priority: 2, Enabled: true},
		},
	}

	var pool *Pool
	pool = New(cfg, filepath.Join(t.TempDir(), "accounts.yaml"), func(slot config.SlotConfig) engine.Engine {
		return &mockEngine{
			slot: slot,
			inferFn: func(ctx context.Context, req *edgepb.CanonicalRequest, emit engine.EventEmitter) error {
				if slot.SlotID == "agy-weekly-hit" {
					return emit(&edgepb.CanonicalEvent{
						RequestID: req.RequestID,
						EventType: edgepb.EventError,
						Error: &edgepb.ErrorDetail{
							Code:              "rate_limit_error",
							HTTPStatus:        429,
							Message:           "Individual quota reached. Please upgrade your subscription to increase your limits. Resets in 17h12m20s.",
							Retryable:         true,
							RateLimited:       true,
							RetryAfterSeconds: 17*3600 + 12*60 + 20,
						},
					})
				}
				_ = emit(&edgepb.CanonicalEvent{EventType: edgepb.EventTextDelta, Text: "ok-" + slot.SlotID})
				return emit(&edgepb.CanonicalEvent{EventType: edgepb.EventFinish})
			},
		}
	})

	// 模拟触发 429 后立即执行的配额快照刷新：5h 窗口仍有 85% 余量（周额度到了但 5h 没到）
	snapshotApplied := make(chan struct{}, 1)
	future5h := time.Now().Add(4 * time.Hour).UTC().Format(time.RFC3339)
	pool.SetOnSlotRateLimited(func(slotID string) {
		pool.ApplyQuotaSnapshot(slotID, SlotQuotaSnapshot{
			SlotID: slotID,
			Source: "live",
			Windows: []QuotaWindowSnapshot{
				{Key: "claude-5h", Label: "Claude · 5h", Group: "Claude", Window: "5h", RemainingPercent: 85, UsedPercent: 15, ResetAt: future5h},
				{Key: "gemini-5h", Label: "Gemini · 5h", Group: "Gemini", Window: "5h", RemainingPercent: 90, UsedPercent: 10, ResetAt: future5h},
			},
		})
		select {
		case snapshotApplied <- struct{}{}:
		default:
		}
	})

	req := &edgepb.CanonicalRequest{RequestID: "req-weekly-1", Model: "claude-sonnet-4-5"}
	if err := pool.Infer(context.Background(), req, SelectionFilter{}, nil); err != nil {
		t.Fatalf("expected seamless failover to agy-healthy, got %v", err)
	}
	if req.SlotID != "agy-healthy" {
		t.Fatalf("expected failover to agy-healthy, got %s", req.SlotID)
	}

	select {
	case <-snapshotApplied:
	case <-time.After(2 * time.Second):
		t.Fatal("timed out waiting for SetOnSlotRateLimited callback")
	}

	// 验证 agy-weekly-hit 的 claude 运行时摘流未被健康 5h 快照误删，且冷却时长保留约 17h12m20s
	views := pool.ListSlotViews()
	var weeklyRt *engine.SlotRuntimeState
	for _, v := range views {
		if v.Config.SlotID == "agy-weekly-hit" {
			cp := v.Runtime
			weeklyRt = &cp
		}
	}
	if weeklyRt == nil || !weeklyRt.PartialDrained || len(weeklyRt.AutoDrains) != 1 {
		t.Fatalf("expected agy-weekly-hit claude scope to remain auto-drained after healthy 5h snapshot, got %+v", weeklyRt)
	}
	if weeklyRt.AutoDrains[0].Scope != "claude" || weeklyRt.AutoDrains[0].Reason != "quota_exhausted" {
		t.Fatalf("unexpected auto_drain entry: %+v", weeklyRt.AutoDrains[0])
	}
	until, err := time.Parse(time.RFC3339, weeklyRt.AutoDrains[0].Until)
	if err != nil || time.Until(until) < 17*time.Hour {
		t.Fatalf("expected weekly drain until ~17h12m20s in future, got %q (err=%v)", weeklyRt.AutoDrains[0].Until, err)
	}

	// 如果后续 5h 快照显示 5h 也耗尽（4h 重置），不得缩短原有更长的 17h 周额度摘流时长
	pool.ApplyQuotaSnapshot("agy-weekly-hit", SlotQuotaSnapshot{
		SlotID: "agy-weekly-hit",
		Source: "live",
		Windows: []QuotaWindowSnapshot{
			{Key: "claude-5h", Label: "Claude · 5h", Group: "Claude", Window: "5h", RemainingPercent: 0, UsedPercent: 100, ResetAt: future5h},
		},
	})
	for _, v := range pool.ListSlotViews() {
		if v.Config.SlotID == "agy-weekly-hit" {
			u2, _ := time.Parse(time.RFC3339, v.Runtime.AutoDrains[0].Until)
			if time.Until(u2) < 17*time.Hour {
				t.Fatalf("expected longer runtime weekly reset preserved over 4h 5h-snapshot, got %q", v.Runtime.AutoDrains[0].Until)
			}
		}
	}

	// 同账号未受影响的 Gemini 仍可正常调度
	gReq := &edgepb.CanonicalRequest{RequestID: "req-weekly-g", Model: "gemini-4-neon"}
	if err := pool.Infer(context.Background(), gReq, SelectionFilter{AllowedSlots: []string{"agy-weekly-hit"}}, nil); err != nil {
		t.Fatalf("expected unaffected gemini scope to remain routable, got %v", err)
	}

	// 若单窗口返回 Status="disabled" 且无剩余百分比，也应触发摘流
	pool.ApplyQuotaSnapshot("agy-weekly-hit", SlotQuotaSnapshot{
		SlotID: "agy-weekly-hit",
		Source: "live",
		Windows: []QuotaWindowSnapshot{
			{Key: "gemini-weekly", Label: "Gemini · Weekly", Group: "Gemini", Window: "weekly", RemainingPercent: 0, UsedPercent: 100, Status: "disabled", ResetAt: future5h},
		},
	})
	for _, v := range pool.ListSlotViews() {
		if v.Config.SlotID == "agy-weekly-hit" && !v.Runtime.AutoDrained {
			t.Fatalf("expected slot auto_drained when both claude and gemini are drained, got %+v", v.Runtime)
		}
	}
}

func TestPoolAutoDisablesSlotOn403ToSBanAndPersistsReason(t *testing.T) {
	cfgPath := filepath.Join(t.TempDir(), "accounts.yaml")
	tosMsg := "This service has been disabled in this account for violation of Terms of Service. Please submit an appeal to continue using this product. Submit Appeal: https://antigravity.google.com/appeal"

	cfg := &config.WorkerConfig{
		WorkerID: "w-tos-disable",
		Inference: config.InferenceConfig{
			Enabled:     true,
			QueueWaitMs: 200,
			Routing: config.RoutingConfig{
				Strategy:            config.RoutingStrategySequential,
				StickySession:       boolPtr(true),
				MaxFailoverAttempts: 2,
			},
		},
		Slots: []config.SlotConfig{
			{SlotID: "agy-banned", EngineType: config.EngineAntigravityCLI, Models: []string{"gemini-4-neon"}, MaxConcurrency: 1, Enabled: true},
			{SlotID: "agy-ok", EngineType: config.EngineAntigravityCLI, Models: []string{"gemini-4-neon"}, MaxConcurrency: 1, Enabled: true},
		},
	}

	pool := New(cfg, cfgPath, func(slot config.SlotConfig) engine.Engine {
		return &mockEngine{
			slot: slot,
			inferFn: func(ctx context.Context, req *edgepb.CanonicalRequest, emit engine.EventEmitter) error {
				if slot.SlotID == "agy-banned" {
					return emit(&edgepb.CanonicalEvent{
						EventType: edgepb.EventError,
						Error: &edgepb.ErrorDetail{
							Code:        "authentication_error",
							HTTPStatus:  403,
							Message:     tosMsg,
							AuthExpired: true,
						},
					})
				}
				_ = emit(&edgepb.CanonicalEvent{EventType: edgepb.EventTextDelta, Text: "ok-from-" + slot.SlotID})
				return emit(&edgepb.CanonicalEvent{EventType: edgepb.EventFinish})
			},
		}
	})
	pool.saveAffinity("conv-tos", "agy-banned")

	var gotText string
	err := pool.Infer(context.Background(), &edgepb.CanonicalRequest{
		RequestID:       "req-tos-1",
		ConversationKey: "conv-tos",
		Model:           "gemini-4-neon",
	}, SelectionFilter{}, func(ev *edgepb.CanonicalEvent) error {
		if ev.EventType == edgepb.EventTextDelta {
			gotText += ev.Text
		}
		return nil
	})
	if err != nil {
		t.Fatalf("expected failover to agy-ok, got err=%v", err)
	}
	if gotText != "ok-from-agy-ok" {
		t.Fatalf("expected reply from agy-ok, got %q", gotText)
	}
	if got := pool.lookupAffinity("conv-tos"); got != "agy-ok" {
		t.Fatalf("expected affinity moved to agy-ok, got %q", got)
	}

	views := pool.ListSlotViews()
	var bannedView *SlotView
	for i := range views {
		if views[i].Config.SlotID == "agy-banned" {
			bannedView = &views[i]
			break
		}
	}
	if bannedView == nil {
		t.Fatal("agy-banned missing from slot views")
	}
	if bannedView.Config.Enabled || bannedView.Runtime.Status != "DISABLED" {
		t.Fatalf("expected agy-banned auto-disabled, got enabled=%v status=%q", bannedView.Config.Enabled, bannedView.Runtime.Status)
	}
	if bannedView.Config.DisabledReason != tosMsg || bannedView.Runtime.DisabledReason != tosMsg {
		t.Fatalf("expected disabled_reason preserved, got cfg=%q rt=%q", bannedView.Config.DisabledReason, bannedView.Runtime.DisabledReason)
	}
	if !bannedView.Runtime.AutoDrained || len(bannedView.Runtime.AutoDrains) == 0 || bannedView.Runtime.AutoDrains[0].Until != "" {
		t.Fatalf("expected persistent auth_error drain entry, got %+v", bannedView.Runtime)
	}

	// 重启从 accounts.yaml 重建 Pool 后仍保持停用与停用原因
	reloadedCfg, err := config.Load(cfgPath)
	if err != nil {
		t.Fatalf("config.Load failed: %v", err)
	}
	reloadedPool := New(reloadedCfg, cfgPath, nil)
	for _, v := range reloadedPool.ListSlotViews() {
		if v.Config.SlotID == "agy-banned" {
			if v.Config.Enabled || v.Runtime.DisabledReason != tosMsg {
				t.Fatalf("expected disabled state & reason persisted across restart, got %+v", v)
			}
		}
	}

	// 手动重新启用后，disabled_reason 与 auto_drains 应被清除
	enabled := true
	reEnabled, err := pool.ToggleSlot(context.Background(), "agy-banned", &enabled)
	if err != nil {
		t.Fatalf("ToggleSlot enable failed: %v", err)
	}
	if !reEnabled.Config.Enabled || reEnabled.Config.DisabledReason != "" || reEnabled.Runtime.DisabledReason != "" || reEnabled.Runtime.AutoDrained {
		t.Fatalf("expected disabled_reason and auto_drains cleared on re-enable, got %+v", reEnabled)
	}
}
