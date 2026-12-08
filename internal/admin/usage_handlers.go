package admin

import (
	"context"
	"encoding/json"
	"fmt"
	"net/http"
	"strconv"
	"strings"
	"time"

	"github.com/codefarmer4GDP/tokendos-worker/internal/usage"
)

func (s *Server) handleDashboardSnapshot(w http.ResponseWriter, r *http.Request) {
	if r.Method != http.MethodGet {
		w.WriteHeader(http.StatusMethodNotAllowed)
		return
	}

	filters, err := parseUsageQueryFilters(r)
	if err != nil {
		writeJSON(w, http.StatusBadRequest, map[string]any{"error": err.Error()})
		return
	}

	store := s.pool.UsageStore()
	if store == nil {
		loc := filters.Location
		if loc == nil {
			loc = time.Local
		}
		cfgView := s.pool.GetConfigView()
		writeJSON(w, http.StatusOK, &usage.DashboardSnapshot{
			GeneratedAt: time.Now().UTC().Format(time.RFC3339),
			StartDate:   filters.StartTime.In(loc).Format("2006-01-02"),
			EndDate:     filters.EndTime.Add(-time.Millisecond).In(loc).Format("2006-01-02"),
			Granularity: filters.Granularity,
			Persistence: usage.PersistenceInfo{
				Enabled:       false,
				DBPath:        cfgView.UsageDBPath,
				RetentionDays: cfgView.Usage.EffectiveRetentionDays(),
			},
			Trend:   []usage.TrendDataPoint{},
			Models:  []usage.ModelStat{},
			Slots:   []usage.SlotStat{},
			APIKeys: []usage.APIKeyStat{},
		})
		return
	}

	snap, err := store.QueryDashboardSnapshot(r.Context(), filters)
	if err != nil {
		writeJSON(w, http.StatusInternalServerError, map[string]any{"error": "查询仪表盘统计失败: " + err.Error()})
		return
	}

	// 用实时内存中的账号与 Key 名称补齐展示名称
	slotNames := make(map[string]string)
	for _, sv := range s.pool.ListSlotViews() {
		enriched := s.enrichSlotView(sv)
		slotNames[sv.Config.SlotID] = enriched.DisplayName
	}
	for i := range snap.Slots {
		if disp, ok := slotNames[snap.Slots[i].SlotID]; ok && disp != "" {
			snap.Slots[i].SlotName = disp
		}
	}

	keyNames := make(map[string]string)
	for _, k := range s.pool.ListAPIKeys() {
		keyNames[k.ID] = k.Name
	}
	for i := range snap.APIKeys {
		if kn, ok := keyNames[snap.APIKeys[i].APIKeyID]; ok && kn != "" {
			snap.APIKeys[i].APIKeyName = kn
		}
	}

	writeJSON(w, http.StatusOK, snap)
}

func (s *Server) handleUsageLogs(w http.ResponseWriter, r *http.Request) {
	if r.Method != http.MethodGet {
		w.WriteHeader(http.StatusMethodNotAllowed)
		return
	}

	q := r.URL.Query()
	filters, err := parseUsageQueryFilters(r)
	if err != nil {
		writeJSON(w, http.StatusBadRequest, map[string]any{"error": err.Error()})
		return
	}
	// 日志接口未传任何日期参数时允许查询全量最新记录
	if strings.TrimSpace(q.Get("start_date")) == "" && strings.TrimSpace(q.Get("end_date")) == "" && strings.TrimSpace(q.Get("range")) == "" {
		filters.StartTime = time.Time{}
		filters.EndTime = time.Time{}
	}

	page := 1
	if raw := strings.TrimSpace(q.Get("page")); raw != "" {
		v, err := strconv.Atoi(raw)
		if err != nil || v <= 0 {
			writeJSON(w, http.StatusBadRequest, map[string]any{"error": "page 必须为正整数"})
			return
		}
		page = v
	}
	pageSize := 20
	if raw := strings.TrimSpace(q.Get("page_size")); raw != "" {
		v, err := strconv.Atoi(raw)
		if err != nil || v <= 0 {
			writeJSON(w, http.StatusBadRequest, map[string]any{"error": "page_size 必须为正整数"})
			return
		}
		pageSize = v
	}

	store := s.pool.UsageStore()
	if store == nil {
		writeJSON(w, http.StatusOK, &usage.LogsResult{
			Items:      []usage.Record{},
			Total:      0,
			Page:       page,
			PageSize:   pageSize,
			TotalPages: 1,
		})
		return
	}

	res, err := store.QueryLogs(r.Context(), usage.LogsQuery{
		QueryFilters: filters,
		Search:       strings.TrimSpace(q.Get("search")),
		Page:         page,
		PageSize:     pageSize,
	})
	if err != nil {
		writeJSON(w, http.StatusInternalServerError, map[string]any{"error": "查询调用明细失败: " + err.Error()})
		return
	}

	slotNames := make(map[string]string)
	for _, sv := range s.pool.ListSlotViews() {
		enriched := s.enrichSlotView(sv)
		slotNames[sv.Config.SlotID] = enriched.DisplayName
	}
	for i := range res.Items {
		if disp, ok := slotNames[res.Items[i].SlotID]; ok && disp != "" && res.Items[i].SlotName == "" {
			res.Items[i].SlotName = disp
		}
	}

	writeJSON(w, http.StatusOK, res)
}

func (s *Server) handleUsagePrune(w http.ResponseWriter, r *http.Request) {
	if r.Method != http.MethodPost {
		w.WriteHeader(http.StatusMethodNotAllowed)
		return
	}
	store := s.pool.UsageStore()
	if store == nil {
		writeJSON(w, http.StatusBadRequest, map[string]any{"error": "本地调用统计 SQLite 未启用"})
		return
	}
	days := store.RetentionDays()
	if r.ContentLength > 0 {
		var body struct {
			RetentionDays *int `json:"retention_days"`
		}
		if err := json.NewDecoder(r.Body).Decode(&body); err != nil {
			writeJSON(w, http.StatusBadRequest, map[string]any{"error": "解析 JSON 失败: " + err.Error()})
			return
		}
		if body.RetentionDays != nil {
			days = *body.RetentionDays
		}
	}
	if days <= 0 {
		writeJSON(w, http.StatusBadRequest, map[string]any{"error": "请提供大于 0 的保留天数"})
		return
	}
	deleted, err := store.Prune(r.Context(), days)
	if err != nil {
		writeJSON(w, http.StatusInternalServerError, map[string]any{"error": "清理过期记录失败: " + err.Error()})
		return
	}
	writeJSON(w, http.StatusOK, map[string]any{
		"ok":             true,
		"deleted":        deleted,
		"retention_days": days,
		"persistence":    store.PersistenceStatus(r.Context()),
	})
}

func parseUsageQueryFilters(r *http.Request) (usage.QueryFilters, error) {
	q := r.URL.Query()
	loc := time.Local
	if tzRaw := strings.TrimSpace(q.Get("tz_offset")); tzRaw != "" {
		mins, err := strconv.Atoi(tzRaw)
		if err != nil || mins < -720 || mins > 840 {
			return usage.QueryFilters{}, fmt.Errorf("无效的 tz_offset 参数")
		}
		loc = time.FixedZone(fmt.Sprintf("UTC%+d", mins/60), mins*60)
	} else if tzName := strings.TrimSpace(q.Get("timezone")); tzName != "" {
		if loaded, err := time.LoadLocation(tzName); err == nil {
			loc = loaded
		}
	}

	now := time.Now().In(loc)
	rangePreset := strings.ToLower(strings.TrimSpace(q.Get("range")))
	startStr := strings.TrimSpace(q.Get("start_date"))
	endStr := strings.TrimSpace(q.Get("end_date"))
	granularity := strings.ToLower(strings.TrimSpace(q.Get("granularity")))

	var startTime, endTime time.Time
	if startStr != "" || endStr != "" {
		if startStr != "" {
			parsed, err := time.ParseInLocation("2006-01-02", startStr, loc)
			if err != nil {
				return usage.QueryFilters{}, fmt.Errorf("start_date 格式无效，应为 YYYY-MM-DD")
			}
			startTime = parsed
		} else {
			startTime = time.Date(now.Year(), now.Month(), now.Day(), 0, 0, 0, 0, loc)
		}
		if endStr != "" {
			parsed, err := time.ParseInLocation("2006-01-02", endStr, loc)
			if err != nil {
				return usage.QueryFilters{}, fmt.Errorf("end_date 格式无效，应为 YYYY-MM-DD")
			}
			endTime = parsed.Add(24 * time.Hour)
		} else {
			endTime = time.Date(now.Year(), now.Month(), now.Day(), 0, 0, 0, 0, loc).Add(24 * time.Hour)
		}
		if !endTime.After(startTime) {
			return usage.QueryFilters{}, fmt.Errorf("end_date 不能早于 start_date")
		}
	} else {
		switch rangePreset {
		case "today":
			startTime = time.Date(now.Year(), now.Month(), now.Day(), 0, 0, 0, 0, loc)
			endTime = startTime.Add(24 * time.Hour)
			if granularity == "" {
				granularity = "hour"
			}
		case "7d":
			endTime = time.Date(now.Year(), now.Month(), now.Day(), 0, 0, 0, 0, loc).Add(24 * time.Hour)
			startTime = endTime.AddDate(0, 0, -7)
			if granularity == "" {
				granularity = "day"
			}
		case "30d":
			endTime = time.Date(now.Year(), now.Month(), now.Day(), 0, 0, 0, 0, loc).Add(24 * time.Hour)
			startTime = endTime.AddDate(0, 0, -30)
			if granularity == "" {
				granularity = "day"
			}
		default: // "24h" 或默认近 24 小时
			endTime = now.Truncate(time.Hour).Add(time.Hour)
			startTime = endTime.Add(-24 * time.Hour)
			if granularity == "" {
				granularity = "hour"
			}
		}
	}

	if granularity != "hour" && granularity != "day" {
		if endTime.Sub(startTime) <= 48*time.Hour {
			granularity = "hour"
		} else {
			granularity = "day"
		}
	}

	var streamPtr *bool
	if rawStream := strings.TrimSpace(q.Get("stream")); rawStream != "" {
		v, err := strconv.ParseBool(rawStream)
		if err != nil {
			return usage.QueryFilters{}, fmt.Errorf("stream 参数必须为 true 或 false")
		}
		streamPtr = &v
	}

	modelSource := strings.ToLower(strings.TrimSpace(q.Get("model_source")))
	if modelSource != "upstream" {
		modelSource = "requested"
	}

	return usage.QueryFilters{
		StartTime:   startTime,
		EndTime:     endTime,
		Granularity: granularity,
		Location:    loc,
		Model:       strings.TrimSpace(q.Get("model")),
		ModelSource: modelSource,
		SlotID:      strings.TrimSpace(q.Get("slot_id")),
		APIKeyID:    strings.TrimSpace(q.Get("api_key_id")),
		EngineType:  strings.ToUpper(strings.TrimSpace(q.Get("engine_type"))),
		Status:      strings.ToLower(strings.TrimSpace(q.Get("status"))),
		Stream:      streamPtr,
	}, nil
}

func appendUsagePrometheusMetrics(ctx context.Context, sb *strings.Builder, workerID string, store *usage.Store) {
	if store == nil || sb == nil {
		return
	}
	qCtx, cancel := context.WithTimeout(ctx, 2*time.Second)
	defer cancel()
	st, err := store.QueryGlobalStats(qCtx)
	if err != nil {
		return
	}
	sb.WriteString("# HELP tokendos_worker_usage_requests_total Total persisted inference requests by status.\n")
	sb.WriteString("# TYPE tokendos_worker_usage_requests_total counter\n")
	sb.WriteString(fmt.Sprintf("tokendos_worker_usage_requests_total{worker_id=%q,status=\"success\"} %d\n", workerID, st.SuccessRequests))
	sb.WriteString(fmt.Sprintf("tokendos_worker_usage_requests_total{worker_id=%q,status=\"error\"} %d\n", workerID, st.ErrorRequests))
	sb.WriteString(fmt.Sprintf("tokendos_worker_usage_requests_total{worker_id=%q,status=\"short_circuit\"} %d\n", workerID, st.ShortCircuitRequests))

	sb.WriteString("# HELP tokendos_worker_usage_tokens_total Total persisted tokens by category.\n")
	sb.WriteString("# TYPE tokendos_worker_usage_tokens_total counter\n")
	sb.WriteString(fmt.Sprintf("tokendos_worker_usage_tokens_total{worker_id=%q,type=\"input\"} %d\n", workerID, st.TotalInputTokens))
	sb.WriteString(fmt.Sprintf("tokendos_worker_usage_tokens_total{worker_id=%q,type=\"output\"} %d\n", workerID, st.TotalOutputTokens))
	sb.WriteString(fmt.Sprintf("tokendos_worker_usage_tokens_total{worker_id=%q,type=\"cache_creation\"} %d\n", workerID, st.TotalCacheCreationTokens))
	sb.WriteString(fmt.Sprintf("tokendos_worker_usage_tokens_total{worker_id=%q,type=\"cache_read\"} %d\n", workerID, st.TotalCacheReadTokens))
	sb.WriteString(fmt.Sprintf("tokendos_worker_usage_tokens_total{worker_id=%q,type=\"reasoning\"} %d\n", workerID, st.TotalReasoningTokens))
}
