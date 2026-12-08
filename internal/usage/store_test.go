package usage

import (
	"context"
	"path/filepath"
	"testing"
	"time"
)

func TestStorePersistenceAggregationTrendAndPrune(t *testing.T) {
	dbPath := filepath.Join(t.TempDir(), "nested", "tokendos-worker-usage.db")
	store, err := Open(dbPath, 90)
	if err != nil {
		t.Fatalf("Open failed: %v", err)
	}

	loc := time.FixedZone("UTC+8", 8*3600)
	now := time.Now().In(loc)
	todayHour := time.Date(now.Year(), now.Month(), now.Day(), now.Hour(), 10, 0, 0, loc)
	yesterday := todayHour.Add(-24 * time.Hour)
	oldTime := now.AddDate(0, 0, -100)

	records := []Record{
		{
			RequestID:           "req-1",
			CreatedAt:           now.Add(-2 * time.Minute),
			APIKeyID:            "key_1",
			APIKeyName:          "Prod Key",
			SlotID:              "claude-01",
			SlotName:            "alice@example.com",
			EngineType:          "CLAUDE_CLI",
			IngressProtocol:     "ANTHROPIC_MESSAGES",
			RequestedModel:      "claude-sonnet-4-5",
			UpstreamModel:       "claude-sonnet-4-5",
			Stream:              true,
			Status:              StatusSuccess,
			HTTPStatus:          200,
			DurationMs:          1200,
			TTFTMs:              300,
			InputTokens:         100,
			OutputTokens:        50,
			CacheCreationTokens: 200,
			CacheReadTokens:     300,
			ReasoningTokens:     10,
			UsageAvailable:      true,
		},
		{
			RequestID:           "req-2",
			CreatedAt:           now.Add(-1 * time.Minute),
			APIKeyID:            "key_1",
			APIKeyName:          "Prod Key",
			SlotID:              "codex-01",
			SlotName:            "bob@example.com",
			EngineType:          "CODEX_APP_SERVER",
			IngressProtocol:     "OPENAI_RESPONSES",
			RequestedModel:      "gpt-5.3-codex",
			UpstreamModel:       "gpt-5.3-codex",
			Stream:              false,
			Status:              StatusError,
			HTTPStatus:          502,
			ErrorCode:           "upstream_error",
			ErrorMessage:        "upstream timeout",
			DurationMs:          600,
			InputTokens:         0,
			OutputTokens:        0,
			FailoverCount:       1,
		},
		{
			RequestID:           "req-3",
			CreatedAt:           yesterday,
			APIKeyID:            "key_2",
			APIKeyName:          "Dev Key",
			SlotID:              "claude-01",
			SlotName:            "alice@example.com",
			EngineType:          "CLAUDE_CLI",
			IngressProtocol:     "ANTHROPIC_MESSAGES",
			RequestedModel:      "claude-sonnet-4-5",
			UpstreamModel:       "claude-sonnet-4-5",
			Stream:              true,
			Status:              StatusSuccess,
			HTTPStatus:          200,
			DurationMs:          900,
			TTFTMs:              200,
			InputTokens:         400,
			OutputTokens:        100,
			CacheReadTokens:     500,
			UsageAvailable:      true,
		},
		{
			RequestID:       "req-sc",
			CreatedAt:       now.Add(-30 * time.Second),
			APIKeyID:        "key_1",
			APIKeyName:      "Prod Key",
			EngineType:      "SHORT_CIRCUIT",
			IngressProtocol: "ANTHROPIC_MESSAGES",
			RequestedModel:  "claude-haiku-4-5",
			Status:          StatusShortCircuit,
			HTTPStatus:      200,
			DurationMs:      1,
		},
		{
			RequestID:       "req-old",
			CreatedAt:       oldTime,
			APIKeyID:        "key_2",
			APIKeyName:      "Dev Key",
			SlotID:          "claude-01",
			EngineType:      "CLAUDE_CLI",
			IngressProtocol: "ANTHROPIC_MESSAGES",
			RequestedModel:  "claude-sonnet-4-5",
			Status:          StatusSuccess,
			HTTPStatus:      200,
			DurationMs:      500,
			InputTokens:     50,
			OutputTokens:    50,
		},
	}

	for _, r := range records {
		store.Record(r)
	}
	if err := store.Close(); err != nil {
		t.Fatalf("Close failed: %v", err)
	}

	// 验证超过 90 天的 req-old 在 Open 时已被自动清理，其余记录关闭重开后依然持久化存在
	reopened, err := Open(dbPath, 90)
	if err != nil {
		t.Fatalf("Reopen failed: %v", err)
	}
	defer reopened.Close()

	ctx := context.Background()
	start := time.Date(yesterday.Year(), yesterday.Month(), yesterday.Day(), 0, 0, 0, 0, loc)
	end := time.Date(now.Year(), now.Month(), now.Day(), 0, 0, 0, 0, loc).Add(24 * time.Hour)

	snap, err := reopened.QueryDashboardSnapshot(ctx, QueryFilters{
		StartTime:   start,
		EndTime:     end,
		Granularity: "day",
		Location:    loc,
	})
	if err != nil {
		t.Fatalf("QueryDashboardSnapshot failed: %v", err)
	}

	if snap.Persistence.TotalRecords != 4 {
		t.Fatalf("expected 4 records remaining after 90d prune (3 real + 1 short_circuit), got %d", snap.Persistence.TotalRecords)
	}
	if !snap.Persistence.Enabled || snap.Persistence.DBPath != dbPath || snap.Persistence.DBSizeBytes <= 0 {
		t.Fatalf("unexpected persistence info: %+v", snap.Persistence)
	}
	if snap.Stats.TotalRequests != 3 || snap.Stats.SuccessRequests != 2 || snap.Stats.ErrorRequests != 1 || snap.Stats.ShortCircuitRequests != 1 {
		t.Fatalf("unexpected total stats: %+v", snap.Stats)
	}
	if snap.Stats.TotalTokens != 1650 { // (100+50+200+300) + (400+100+500) = 650 + 1000
		t.Fatalf("expected total tokens=1650, got %d", snap.Stats.TotalTokens)
	}
	if snap.Stats.TodayRequests != 2 || snap.Stats.TodayTokens != 650 {
		t.Fatalf("unexpected today stats: req=%d tok=%d", snap.Stats.TodayRequests, snap.Stats.TodayTokens)
	}
	if snap.Stats.Rpm <= 0 || snap.Stats.Tpm <= 0 {
		t.Fatalf("expected positive rpm/tpm for recent 5min calls, got rpm=%v tpm=%d", snap.Stats.Rpm, snap.Stats.Tpm)
	}
	if len(snap.Trend) != 2 {
		t.Fatalf("expected 2 daily trend buckets, got %d (%+v)", len(snap.Trend), snap.Trend)
	}
	if len(snap.Models) != 2 || snap.Models[0].Model != "claude-sonnet-4-5" || snap.Models[0].TotalTokens != 1650 {
		t.Fatalf("unexpected model stats: %+v", snap.Models)
	}
	if len(snap.Slots) != 2 || snap.Slots[0].SlotID != "claude-01" {
		t.Fatalf("unexpected slot stats: %+v", snap.Slots)
	}
	if len(snap.APIKeys) != 2 {
		t.Fatalf("unexpected api key stats: %+v", snap.APIKeys)
	}

	// 按小时粒度 + model 筛选测试
	hourSnap, err := reopened.QueryDashboardSnapshot(ctx, QueryFilters{
		StartTime:   now.Add(-3 * time.Hour),
		EndTime:     now.Add(1 * time.Hour),
		Granularity: "hour",
		Location:    loc,
		Model:       "claude-sonnet-4-5",
	})
	if err != nil {
		t.Fatalf("QueryDashboardSnapshot hour filtered failed: %v", err)
	}
	if hourSnap.Stats.RangeRequests != 1 || hourSnap.Stats.RangeTokens != 650 {
		t.Fatalf("expected filtered range req=1 tok=650, got %+v", hourSnap.Stats)
	}
	if len(hourSnap.Trend) < 3 {
		t.Fatalf("expected gap-filled hourly trend buckets >= 3, got %d", len(hourSnap.Trend))
	}

	// 日志分页 + 状态过滤
	logsRes, err := reopened.QueryLogs(ctx, LogsQuery{
		QueryFilters: QueryFilters{Status: StatusError, Location: loc},
		Page:         1,
		PageSize:     10,
	})
	if err != nil {
		t.Fatalf("QueryLogs failed: %v", err)
	}
	if logsRes.Total != 1 || len(logsRes.Items) != 1 || logsRes.Items[0].RequestID != "req-2" {
		t.Fatalf("unexpected error logs query result: %+v", logsRes)
	}

	// 配额快照持久化 + 近 5h 样本回填测试（需排除 short_circuit）
	if err := reopened.SaveQuotaSnapshot(ctx, "claude-01", []byte(`{"slot_id":"claude-01","source":"live","windows":[{"key":"claude-5h","remaining_percent":82}]}`)); err != nil {
		t.Fatalf("SaveQuotaSnapshot failed: %v", err)
	}
	snapsMap, err := reopened.LoadQuotaSnapshots(ctx)
	if err != nil || len(snapsMap) != 1 || len(snapsMap["claude-01"]) == 0 {
		t.Fatalf("LoadQuotaSnapshots unexpected: err=%v map=%+v", err, snapsMap)
	}

	samples, err := reopened.LoadRecentSlotTokenSamples(ctx, now.Add(-5*time.Hour))
	if err != nil {
		t.Fatalf("LoadRecentSlotTokenSamples failed: %v", err)
	}
	if len(samples) != 2 {
		t.Fatalf("expected 2 recent non-short-circuit samples, got %d (%+v)", len(samples), samples)
	}
	if samples[0].SlotID != "claude-01" || samples[0].BillableTokens != 350 || samples[0].TotalTokens != 650 {
		t.Fatalf("unexpected first token sample: %+v", samples[0])
	}

	if err := reopened.DeleteQuotaSnapshot(ctx, "claude-01"); err != nil {
		t.Fatalf("DeleteQuotaSnapshot failed: %v", err)
	}
	afterDel, _ := reopened.LoadQuotaSnapshots(ctx)
	if len(afterDel) != 0 {
		t.Fatalf("expected quota snapshot deleted, got %+v", afterDel)
	}
}
