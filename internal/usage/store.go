package usage

import (
	"context"
	"database/sql"
	"errors"
	"fmt"
	"log"
	"math"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	_ "modernc.org/sqlite"
)

const (
	writeQueueCapacity   = 4096
	writeBatchMax        = 64
	maxTrendHourBuckets  = 24 * 31
	maxTrendDayBuckets   = 366
	defaultCleanupPeriod = 6 * time.Hour
	maxErrorMsgBytes     = 1024
)

type writeCommand struct {
	rec   *Record
	flush chan struct{}
}

// Store 基于纯 Go SQLite (modernc.org/sqlite) 的本地调用记录与统计存储引擎
type Store struct {
	db            *sql.DB
	dbPath        string
	retentionDays atomic.Int64

	writeCh   chan writeCommand
	closeOnce sync.Once
	doneCh    chan struct{}
	closed    atomic.Bool
	stopBg    context.CancelFunc
	dropped   atomic.Int64
}

// Open 打开或初始化 SQLite 调用统计库，并启动异步写入与周期清理协程。
// dbPath 为 ":memory:" 时仅使用内存数据库，方便测试。
func Open(dbPath string, retentionDays int) (*Store, error) {
	cleanPath := strings.TrimSpace(dbPath)
	if cleanPath == "" {
		return nil, errors.New("usage: db_path 不能为空")
	}
	if cleanPath != ":memory:" && !strings.HasPrefix(cleanPath, "file:") {
		if err := os.MkdirAll(filepath.Dir(cleanPath), 0o755); err != nil {
			return nil, fmt.Errorf("usage: 创建数据目录失败: %w", err)
		}
	}

	db, err := sql.Open("sqlite", cleanPath)
	if err != nil {
		return nil, fmt.Errorf("usage: 打开 SQLite 失败: %w", err)
	}
	// 单写连接避免并发写锁争用，配合 WAL 模式保证读写流畅
	db.SetMaxOpenConns(1)
	db.SetMaxIdleConns(1)

	if err := initSchema(db, cleanPath == ":memory:"); err != nil {
		_ = db.Close()
		return nil, err
	}

	if retentionDays < 0 {
		retentionDays = 0
	}

	bgCtx, stopBg := context.WithCancel(context.Background())
	s := &Store{
		db:      db,
		dbPath:  cleanPath,
		writeCh: make(chan writeCommand, writeQueueCapacity),
		doneCh:  make(chan struct{}),
		stopBg:  stopBg,
	}
	s.retentionDays.Store(int64(retentionDays))

	go s.writeLoop()
	if retentionDays > 0 {
		_, _ = s.Prune(context.Background(), retentionDays)
	}
	go s.cleanupLoop(bgCtx)

	return s, nil
}

func initSchema(db *sql.DB, inMemory bool) error {
	pragmas := []string{
		"PRAGMA busy_timeout = 5000;",
		"PRAGMA synchronous = NORMAL;",
	}
	if !inMemory {
		pragmas = append([]string{"PRAGMA journal_mode = WAL;"}, pragmas...)
	}
	for _, p := range pragmas {
		if _, err := db.Exec(p); err != nil {
			return fmt.Errorf("usage: 设置 PRAGMA (%s) 失败: %w", p, err)
		}
	}

	const ddl = `
CREATE TABLE IF NOT EXISTS usage_logs (
	id INTEGER PRIMARY KEY AUTOINCREMENT,
	request_id TEXT NOT NULL,
	created_at_ms INTEGER NOT NULL,
	api_key_id TEXT NOT NULL DEFAULT '',
	api_key_name TEXT NOT NULL DEFAULT '',
	slot_id TEXT NOT NULL DEFAULT '',
	slot_name TEXT NOT NULL DEFAULT '',
	engine_type TEXT NOT NULL DEFAULT '',
	ingress_protocol TEXT NOT NULL DEFAULT '',
	requested_model TEXT NOT NULL DEFAULT '',
	upstream_model TEXT NOT NULL DEFAULT '',
	stream INTEGER NOT NULL DEFAULT 0,
	status TEXT NOT NULL DEFAULT 'success',
	http_status INTEGER NOT NULL DEFAULT 200,
	error_code TEXT NOT NULL DEFAULT '',
	error_message TEXT NOT NULL DEFAULT '',
	duration_ms INTEGER NOT NULL DEFAULT 0,
	ttft_ms INTEGER NOT NULL DEFAULT 0,
	input_tokens INTEGER NOT NULL DEFAULT 0,
	output_tokens INTEGER NOT NULL DEFAULT 0,
	cache_creation_tokens INTEGER NOT NULL DEFAULT 0,
	cache_read_tokens INTEGER NOT NULL DEFAULT 0,
	reasoning_tokens INTEGER NOT NULL DEFAULT 0,
	total_tokens INTEGER NOT NULL DEFAULT 0,
	usage_available INTEGER NOT NULL DEFAULT 0,
	failover_count INTEGER NOT NULL DEFAULT 0
);
CREATE INDEX IF NOT EXISTS idx_usage_logs_created_at ON usage_logs(created_at_ms);
CREATE INDEX IF NOT EXISTS idx_usage_logs_model_time ON usage_logs(requested_model, created_at_ms);
CREATE INDEX IF NOT EXISTS idx_usage_logs_slot_time ON usage_logs(slot_id, created_at_ms);
CREATE INDEX IF NOT EXISTS idx_usage_logs_key_time ON usage_logs(api_key_id, created_at_ms);
CREATE TABLE IF NOT EXISTS slot_quota_snapshots (
	slot_id TEXT PRIMARY KEY,
	snapshot_json TEXT NOT NULL,
	updated_at_ms INTEGER NOT NULL
);
`
	if _, err := db.Exec(ddl); err != nil {
		return fmt.Errorf("usage: 初始化数据库表结构失败: %w", err)
	}
	return nil
}

// DBPath 返回当前打开的 SQLite 数据库文件路径
func (s *Store) DBPath() string {
	if s == nil {
		return ""
	}
	return s.dbPath
}

// RetentionDays 返回当前生效的保留天数（0 表示永久保留）
func (s *Store) RetentionDays() int {
	if s == nil {
		return 0
	}
	return int(s.retentionDays.Load())
}

// SetRetentionDays 在配置热重载时更新保留天数策略
func (s *Store) SetRetentionDays(days int) {
	if s == nil {
		return
	}
	if days < 0 {
		days = 0
	}
	s.retentionDays.Store(int64(days))
}

// Record 将调用记录非阻塞投入写入队列（绝不卡住推理主链路）
func (s *Store) Record(rec Record) {
	if s == nil || s.closed.Load() {
		return
	}
	norm := normalizeRecord(rec)
	select {
	case s.writeCh <- writeCommand{rec: &norm}:
	default:
		n := s.dropped.Add(1)
		if n == 1 || n%100 == 0 {
			log.Printf("[usage] 写入队列已满，累计丢弃 %d 条调用记录", n)
		}
	}
}

// Flush 等待在此次调用前已入队的全部记录持久化完成
func (s *Store) Flush(ctx context.Context) error {
	if s == nil {
		return nil
	}
	if s.closed.Load() {
		<-s.doneCh
		return nil
	}
	ch := make(chan struct{})
	cmd := writeCommand{flush: ch}
	select {
	case s.writeCh <- cmd:
	case <-ctx.Done():
		return ctx.Err()
	case <-s.doneCh:
		return nil
	}
	select {
	case <-ch:
		return nil
	case <-ctx.Done():
		return ctx.Err()
	case <-s.doneCh:
		return nil
	}
}

// Close 排空剩余写入队列并关闭 SQLite 连接
func (s *Store) Close() error {
	if s == nil {
		return nil
	}
	var closeErr error
	s.closeOnce.Do(func() {
		s.closed.Store(true)
		if s.stopBg != nil {
			s.stopBg()
		}
		close(s.writeCh)
		<-s.doneCh
		if s.db != nil {
			closeErr = s.db.Close()
		}
	})
	return closeErr
}

func (s *Store) writeLoop() {
	defer close(s.doneCh)

	batch := make([]*Record, 0, writeBatchMax)
	var barriers []chan struct{}

	flushBatch := func() {
		if len(batch) > 0 {
			if err := s.insertBatch(batch); err != nil {
				log.Printf("[usage] 批量写入 SQLite 失败 (%d 条): %v", len(batch), err)
			}
			batch = batch[:0]
		}
		for _, ch := range barriers {
			close(ch)
		}
		barriers = barriers[:0]
	}

	for cmd := range s.writeCh {
		if cmd.rec != nil {
			batch = append(batch, cmd.rec)
		}
		if cmd.flush != nil {
			barriers = append(barriers, cmd.flush)
		}

		// 尽可能合并当前缓冲通道内已就绪的其他写入请求为一个事务
	drainLoop:
		for len(batch) < writeBatchMax {
			select {
			case next, ok := <-s.writeCh:
				if !ok {
					break drainLoop
				}
				if next.rec != nil {
					batch = append(batch, next.rec)
				}
				if next.flush != nil {
					barriers = append(barriers, next.flush)
				}
			default:
				break drainLoop
			}
		}

		flushBatch()
	}
	flushBatch()
}

func (s *Store) insertBatch(records []*Record) error {
	if len(records) == 0 || s.db == nil {
		return nil
	}
	tx, err := s.db.Begin()
	if err != nil {
		return err
	}
	defer func() {
		if err != nil {
			_ = tx.Rollback()
		}
	}()

	const insertSQL = `
INSERT INTO usage_logs (
	request_id, created_at_ms, api_key_id, api_key_name,
	slot_id, slot_name, engine_type, ingress_protocol,
	requested_model, upstream_model, stream, status, http_status,
	error_code, error_message, duration_ms, ttft_ms,
	input_tokens, output_tokens, cache_creation_tokens, cache_read_tokens,
	reasoning_tokens, total_tokens, usage_available, failover_count
) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)`

	stmt, err := tx.Prepare(insertSQL)
	if err != nil {
		return err
	}
	defer stmt.Close()

	for _, r := range records {
		if _, err = stmt.Exec(
			r.RequestID,
			r.CreatedAt.UTC().UnixMilli(),
			r.APIKeyID,
			r.APIKeyName,
			r.SlotID,
			r.SlotName,
			r.EngineType,
			r.IngressProtocol,
			r.RequestedModel,
			r.UpstreamModel,
			boolToInt(r.Stream),
			r.Status,
			r.HTTPStatus,
			r.ErrorCode,
			r.ErrorMessage,
			r.DurationMs,
			r.TTFTMs,
			r.InputTokens,
			r.OutputTokens,
			r.CacheCreationTokens,
			r.CacheReadTokens,
			r.ReasoningTokens,
			r.TotalTokens,
			boolToInt(r.UsageAvailable),
			r.FailoverCount,
		); err != nil {
			return err
		}
	}
	err = tx.Commit()
	return err
}

func (s *Store) cleanupLoop(ctx context.Context) {
	ticker := time.NewTicker(defaultCleanupPeriod)
	defer ticker.Stop()
	for {
		select {
		case <-ctx.Done():
			return
		case <-ticker.C:
			days := s.RetentionDays()
			if days > 0 {
				_, _ = s.Prune(ctx, days)
			}
		}
	}
}

// Prune 删除早于 retentionDays 天的历史日志，返回被清理的条数
func (s *Store) Prune(ctx context.Context, retentionDays int) (int64, error) {
	if s == nil || s.db == nil || retentionDays <= 0 {
		return 0, nil
	}
	if err := s.Flush(ctx); err != nil {
		return 0, err
	}
	cutoffMs := time.Now().UTC().AddDate(0, 0, -retentionDays).UnixMilli()
	res, err := s.db.ExecContext(ctx, `DELETE FROM usage_logs WHERE created_at_ms < ?`, cutoffMs)
	if err != nil {
		return 0, err
	}
	affected, _ := res.RowsAffected()
	return affected, nil
}

// SaveQuotaSnapshot 持久化保存指定账号最近一次获取到的真实配额快照 JSON（重启后恢复使用）
func (s *Store) SaveQuotaSnapshot(ctx context.Context, slotID string, snapshotJSON []byte) error {
	if s == nil || s.db == nil || s.closed.Load() {
		return nil
	}
	sid := strings.TrimSpace(slotID)
	trimmed := strings.TrimSpace(string(snapshotJSON))
	if sid == "" || trimmed == "" {
		return nil
	}
	nowMs := time.Now().UTC().UnixMilli()
	_, err := s.db.ExecContext(ctx, `
INSERT INTO slot_quota_snapshots (slot_id, snapshot_json, updated_at_ms)
VALUES (?, ?, ?)
ON CONFLICT(slot_id) DO UPDATE SET
	snapshot_json = excluded.snapshot_json,
	updated_at_ms = excluded.updated_at_ms`, sid, trimmed, nowMs)
	return err
}

// DeleteQuotaSnapshot 移除指定账号已持久化的配额快照
func (s *Store) DeleteQuotaSnapshot(ctx context.Context, slotID string) error {
	if s == nil || s.db == nil || s.closed.Load() {
		return nil
	}
	sid := strings.TrimSpace(slotID)
	if sid == "" {
		return nil
	}
	_, err := s.db.ExecContext(ctx, `DELETE FROM slot_quota_snapshots WHERE slot_id = ?`, sid)
	return err
}

// LoadQuotaSnapshots 读取全部已持久化的账号配额快照 JSON（key 为 slot_id）
func (s *Store) LoadQuotaSnapshots(ctx context.Context) (map[string][]byte, error) {
	if s == nil || s.db == nil {
		return nil, nil
	}
	rows, err := s.db.QueryContext(ctx, `SELECT slot_id, snapshot_json FROM slot_quota_snapshots`)
	if err != nil {
		return nil, err
	}
	defer rows.Close()

	out := make(map[string][]byte)
	for rows.Next() {
		var sid, raw string
		if err := rows.Scan(&sid, &raw); err != nil {
			return nil, err
		}
		sid = strings.TrimSpace(sid)
		if sid != "" && strings.TrimSpace(raw) != "" {
			out[sid] = []byte(raw)
		}
	}
	return out, rows.Err()
}

// LoadRecentSlotTokenSamples 查询自 since 起非探针请求的账号消耗样本，用于重启后回填近 5h 统计窗口
func (s *Store) LoadRecentSlotTokenSamples(ctx context.Context, since time.Time) ([]SlotTokenSample, error) {
	if s == nil || s.db == nil {
		return nil, nil
	}
	if err := s.Flush(ctx); err != nil {
		return nil, err
	}
	sinceMs := since.UTC().UnixMilli()
	rows, err := s.db.QueryContext(ctx, `
SELECT slot_id, created_at_ms, input_tokens, cache_creation_tokens, cache_read_tokens, output_tokens, total_tokens
FROM usage_logs
WHERE created_at_ms >= ? AND status != ? AND TRIM(slot_id) != ''
ORDER BY created_at_ms ASC`, sinceMs, StatusShortCircuit)
	if err != nil {
		return nil, err
	}
	defer rows.Close()

	var out []SlotTokenSample
	for rows.Next() {
		var sid string
		var createdMs, inTok, cwTok, crTok, outTok, totalTok int64
		if err := rows.Scan(&sid, &createdMs, &inTok, &cwTok, &crTok, &outTok, &totalTok); err != nil {
			return nil, err
		}
		billable := inTok + cwTok + outTok
		if totalTok <= 0 {
			totalTok = billable + crTok
		}
		if totalTok < billable {
			totalTok = billable
		}
		out = append(out, SlotTokenSample{
			SlotID:         strings.TrimSpace(sid),
			CreatedAt:      time.UnixMilli(createdMs).UTC(),
			BillableTokens: billable,
			TotalTokens:    totalTok,
		})
	}
	return out, rows.Err()
}

// PersistenceStatus 返回当前 SQLite 持久化元信息与记录总数
func (s *Store) PersistenceStatus(ctx context.Context) PersistenceInfo {
	if s == nil {
		return PersistenceInfo{Enabled: false}
	}
	_ = s.Flush(ctx)
	info := PersistenceInfo{
		Enabled:       true,
		DBPath:        s.dbPath,
		RetentionDays: s.RetentionDays(),
	}
	if s.db != nil {
		_ = s.db.QueryRowContext(ctx, `SELECT COUNT(*) FROM usage_logs`).Scan(&info.TotalRecords)
	}
	if s.dbPath != "" && s.dbPath != ":memory:" && !strings.HasPrefix(s.dbPath, "file:") {
		if st, err := os.Stat(s.dbPath); err == nil {
			info.DBSizeBytes = st.Size()
		}
		if walSt, err := os.Stat(s.dbPath + "-wal"); err == nil {
			info.DBSizeBytes += walSt.Size()
		}
	}
	return info
}

// QueryDashboardSnapshot 一次性聚合出仪表盘核心指标、趋势折线、模型分布及账号/Key 排行
func (s *Store) QueryDashboardSnapshot(ctx context.Context, filters QueryFilters) (*DashboardSnapshot, error) {
	if s == nil || s.db == nil {
		return nil, errors.New("usage: store 未初始化")
	}
	if err := s.Flush(ctx); err != nil {
		return nil, err
	}

	loc := filters.Location
	if loc == nil {
		loc = time.Local
	}
	now := time.Now().In(loc)
	start, end := normalizeTimeRange(filters.StartTime, filters.EndTime, now, loc)
	granularity := strings.ToLower(strings.TrimSpace(filters.Granularity))
	if granularity != "hour" && granularity != "day" {
		if end.Sub(start) <= 48*time.Hour {
			granularity = "hour"
		} else {
			granularity = "day"
		}
	}
	filters.StartTime = start
	filters.EndTime = end
	filters.Granularity = granularity
	filters.Location = loc

	stats, err := s.queryDashboardStats(ctx, filters, now, loc)
	if err != nil {
		return nil, err
	}
	trend, err := s.queryTrend(ctx, filters, now, loc)
	if err != nil {
		return nil, err
	}
	models, err := s.queryModelStats(ctx, filters)
	if err != nil {
		return nil, err
	}
	slots, err := s.querySlotStats(ctx, filters)
	if err != nil {
		return nil, err
	}
	keys, err := s.queryAPIKeyStats(ctx, filters)
	if err != nil {
		return nil, err
	}

	endDisplay := end.Add(-time.Millisecond).In(loc).Format("2006-01-02")
	return &DashboardSnapshot{
		GeneratedAt: time.Now().UTC().Format(time.RFC3339),
		StartDate:   start.In(loc).Format("2006-01-02"),
		EndDate:     endDisplay,
		Granularity: granularity,
		Persistence: s.PersistenceStatus(ctx),
		Stats:       stats,
		Trend:       trend,
		Models:      models,
		Slots:       slots,
		APIKeys:     keys,
	}, nil
}

// QueryLogs 分页查询明细调用日志
func (s *Store) QueryLogs(ctx context.Context, q LogsQuery) (*LogsResult, error) {
	if s == nil || s.db == nil {
		return nil, errors.New("usage: store 未初始化")
	}
	if err := s.Flush(ctx); err != nil {
		return nil, err
	}

	loc := q.Location
	if loc == nil {
		loc = time.Local
	}
	q.Location = loc
	now := time.Now().In(loc)
	if !q.StartTime.IsZero() || !q.EndTime.IsZero() {
		q.StartTime, q.EndTime = normalizeTimeRange(q.StartTime, q.EndTime, now, loc)
	}

	page := q.Page
	if page <= 0 {
		page = 1
	}
	pageSize := q.PageSize
	if pageSize <= 0 {
		pageSize = 20
	} else if pageSize > 200 {
		pageSize = 200
	}

	whereSQL, args := buildWhereClause(q.QueryFilters, !q.StartTime.IsZero() && !q.EndTime.IsZero(), true)
	if search := strings.TrimSpace(q.Search); search != "" {
		like := "%" + search + "%"
		whereSQL += ` AND (request_id LIKE ? OR requested_model LIKE ? OR upstream_model LIKE ? OR slot_id LIKE ? OR slot_name LIKE ? OR api_key_name LIKE ? OR error_message LIKE ?)`
		args = append(args, like, like, like, like, like, like, like)
	}

	var total int64
	if err := s.db.QueryRowContext(ctx, `SELECT COUNT(*) FROM usage_logs WHERE `+whereSQL, args...).Scan(&total); err != nil {
		return nil, err
	}

	offset := (page - 1) * pageSize
	listArgs := append(append([]any(nil), args...), pageSize, offset)
	rows, err := s.db.QueryContext(ctx, `
SELECT
	id, request_id, created_at_ms, api_key_id, api_key_name,
	slot_id, slot_name, engine_type, ingress_protocol,
	requested_model, upstream_model, stream, status, http_status,
	error_code, error_message, duration_ms, ttft_ms,
	input_tokens, output_tokens, cache_creation_tokens, cache_read_tokens,
	reasoning_tokens, total_tokens, usage_available, failover_count
FROM usage_logs
WHERE `+whereSQL+`
ORDER BY created_at_ms DESC, id DESC
LIMIT ? OFFSET ?`, listArgs...)
	if err != nil {
		return nil, err
	}
	defer rows.Close()

	items := make([]Record, 0, pageSize)
	for rows.Next() {
		var r Record
		var createdMs int64
		var streamInt, usageAvailInt int
		if err := rows.Scan(
			&r.ID, &r.RequestID, &createdMs, &r.APIKeyID, &r.APIKeyName,
			&r.SlotID, &r.SlotName, &r.EngineType, &r.IngressProtocol,
			&r.RequestedModel, &r.UpstreamModel, &streamInt, &r.Status, &r.HTTPStatus,
			&r.ErrorCode, &r.ErrorMessage, &r.DurationMs, &r.TTFTMs,
			&r.InputTokens, &r.OutputTokens, &r.CacheCreationTokens, &r.CacheReadTokens,
			&r.ReasoningTokens, &r.TotalTokens, &usageAvailInt, &r.FailoverCount,
		); err != nil {
			return nil, err
		}
		r.CreatedAt = time.UnixMilli(createdMs).In(loc)
		r.Stream = streamInt != 0
		r.UsageAvailable = usageAvailInt != 0
		items = append(items, r)
	}
	if err := rows.Err(); err != nil {
		return nil, err
	}

	totalPages := int((total + int64(pageSize) - 1) / int64(pageSize))
	if totalPages == 0 {
		totalPages = 1
	}

	return &LogsResult{
		Items:      items,
		Total:      total,
		Page:       page,
		PageSize:   pageSize,
		TotalPages: totalPages,
	}, nil
}

func (s *Store) queryDashboardStats(ctx context.Context, filters QueryFilters, now time.Time, loc *time.Location) (DashboardStats, error) {
	st, err := s.queryGlobalStats(ctx, now, loc)
	if err != nil {
		return st, err
	}

	// 2. 当前时间范围与维度的过滤汇总
	whereSQL, rangeArgs := buildWhereClause(filters, true, false)
	var rangeDurMs, rangeTTFTMs, rangeTTFTCount int64
	rangeSQL := `
SELECT
	COALESCE(COUNT(*), 0),
	COALESCE(SUM(CASE WHEN status = 'success' THEN 1 ELSE 0 END), 0),
	COALESCE(SUM(CASE WHEN status = 'error' THEN 1 ELSE 0 END), 0),
	COALESCE(SUM(input_tokens), 0),
	COALESCE(SUM(output_tokens), 0),
	COALESCE(SUM(cache_creation_tokens), 0),
	COALESCE(SUM(cache_read_tokens), 0),
	COALESCE(SUM(reasoning_tokens), 0),
	COALESCE(SUM(total_tokens), 0),
	COALESCE(SUM(duration_ms), 0),
	COALESCE(SUM(CASE WHEN ttft_ms > 0 THEN ttft_ms ELSE 0 END), 0),
	COALESCE(SUM(CASE WHEN ttft_ms > 0 THEN 1 ELSE 0 END), 0)
FROM usage_logs
WHERE ` + whereSQL + ` AND status != 'short_circuit'`
	if err := s.db.QueryRowContext(ctx, rangeSQL, rangeArgs...).Scan(
		&st.RangeRequests,
		&st.RangeSuccessRequests,
		&st.RangeErrorRequests,
		&st.RangeInputTokens,
		&st.RangeOutputTokens,
		&st.RangeCacheCreationTokens,
		&st.RangeCacheReadTokens,
		&st.RangeReasoningTokens,
		&st.RangeTokens,
		&rangeDurMs,
		&rangeTTFTMs,
		&rangeTTFTCount,
	); err != nil {
		return st, err
	}
	if st.RangeRequests > 0 {
		st.RangeSuccessRate = roundTo2(float64(st.RangeSuccessRequests) * 100 / float64(st.RangeRequests))
		st.RangeAvgDurationMs = roundTo2(float64(rangeDurMs) / float64(st.RangeRequests))
	}
	if rangeTTFTCount > 0 {
		st.RangeAvgTTFTMs = roundTo2(float64(rangeTTFTMs) / float64(rangeTTFTCount))
	}
	promptTotal := st.RangeInputTokens + st.RangeCacheCreationTokens + st.RangeCacheReadTokens
	if promptTotal > 0 {
		st.RangeCacheHitRate = roundTo2(float64(st.RangeCacheReadTokens) * 100 / float64(promptTotal))
	}
	return st, nil
}

// QueryGlobalStats 查询全历史累计、今日及近 5 分钟 RPM/TPM（轻量单行查询，供 /metrics 等复用）
func (s *Store) QueryGlobalStats(ctx context.Context) (DashboardStats, error) {
	if s == nil || s.db == nil {
		return DashboardStats{}, errors.New("usage: store 未初始化")
	}
	if err := s.Flush(ctx); err != nil {
		return DashboardStats{}, err
	}
	return s.queryGlobalStats(ctx, time.Now(), time.Local)
}

func (s *Store) queryGlobalStats(ctx context.Context, now time.Time, loc *time.Location) (DashboardStats, error) {
	var st DashboardStats
	if loc == nil {
		loc = time.Local
	}
	now = now.In(loc)

	// 1. 全历史汇总 + 近 5 分钟实时 RPM/TPM
	fiveMinAgoMs := now.Add(-5 * time.Minute).UTC().UnixMilli()
	todayStart := time.Date(now.Year(), now.Month(), now.Day(), 0, 0, 0, 0, loc)
	todayEnd := todayStart.Add(24 * time.Hour)
	todayStartMs := todayStart.UTC().UnixMilli()
	todayEndMs := todayEnd.UTC().UnixMilli()

	var totalDurMs, totalTTFTMs, ttftCount int64
	var rpm5MinCount, tpm5MinTokens int64
	const globalSQL = `
SELECT
	COALESCE(SUM(CASE WHEN status != 'short_circuit' THEN 1 ELSE 0 END), 0),
	COALESCE(SUM(CASE WHEN status = 'success' THEN 1 ELSE 0 END), 0),
	COALESCE(SUM(CASE WHEN status = 'error' THEN 1 ELSE 0 END), 0),
	COALESCE(SUM(CASE WHEN status = 'short_circuit' THEN 1 ELSE 0 END), 0),
	COALESCE(SUM(CASE WHEN status != 'short_circuit' THEN input_tokens ELSE 0 END), 0),
	COALESCE(SUM(CASE WHEN status != 'short_circuit' THEN output_tokens ELSE 0 END), 0),
	COALESCE(SUM(CASE WHEN status != 'short_circuit' THEN cache_creation_tokens ELSE 0 END), 0),
	COALESCE(SUM(CASE WHEN status != 'short_circuit' THEN cache_read_tokens ELSE 0 END), 0),
	COALESCE(SUM(CASE WHEN status != 'short_circuit' THEN reasoning_tokens ELSE 0 END), 0),
	COALESCE(SUM(CASE WHEN status != 'short_circuit' THEN total_tokens ELSE 0 END), 0),
	COALESCE(SUM(CASE WHEN status != 'short_circuit' THEN duration_ms ELSE 0 END), 0),
	COALESCE(SUM(CASE WHEN status != 'short_circuit' AND ttft_ms > 0 THEN ttft_ms ELSE 0 END), 0),
	COALESCE(SUM(CASE WHEN status != 'short_circuit' AND ttft_ms > 0 THEN 1 ELSE 0 END), 0),
	COALESCE(SUM(CASE WHEN status != 'short_circuit' AND created_at_ms >= ? AND created_at_ms < ? THEN 1 ELSE 0 END), 0),
	COALESCE(SUM(CASE WHEN status = 'success' AND created_at_ms >= ? AND created_at_ms < ? THEN 1 ELSE 0 END), 0),
	COALESCE(SUM(CASE WHEN status = 'error' AND created_at_ms >= ? AND created_at_ms < ? THEN 1 ELSE 0 END), 0),
	COALESCE(SUM(CASE WHEN status != 'short_circuit' AND created_at_ms >= ? AND created_at_ms < ? THEN input_tokens ELSE 0 END), 0),
	COALESCE(SUM(CASE WHEN status != 'short_circuit' AND created_at_ms >= ? AND created_at_ms < ? THEN output_tokens ELSE 0 END), 0),
	COALESCE(SUM(CASE WHEN status != 'short_circuit' AND created_at_ms >= ? AND created_at_ms < ? THEN cache_creation_tokens ELSE 0 END), 0),
	COALESCE(SUM(CASE WHEN status != 'short_circuit' AND created_at_ms >= ? AND created_at_ms < ? THEN cache_read_tokens ELSE 0 END), 0),
	COALESCE(SUM(CASE WHEN status != 'short_circuit' AND created_at_ms >= ? AND created_at_ms < ? THEN reasoning_tokens ELSE 0 END), 0),
	COALESCE(SUM(CASE WHEN status != 'short_circuit' AND created_at_ms >= ? AND created_at_ms < ? THEN total_tokens ELSE 0 END), 0),
	COALESCE(SUM(CASE WHEN status != 'short_circuit' AND created_at_ms >= ? THEN 1 ELSE 0 END), 0),
	COALESCE(SUM(CASE WHEN status != 'short_circuit' AND created_at_ms >= ? THEN total_tokens ELSE 0 END), 0)
FROM usage_logs`
	args := []any{
		todayStartMs, todayEndMs,
		todayStartMs, todayEndMs,
		todayStartMs, todayEndMs,
		todayStartMs, todayEndMs,
		todayStartMs, todayEndMs,
		todayStartMs, todayEndMs,
		todayStartMs, todayEndMs,
		todayStartMs, todayEndMs,
		todayStartMs, todayEndMs,
		fiveMinAgoMs,
		fiveMinAgoMs,
	}
	if err := s.db.QueryRowContext(ctx, globalSQL, args...).Scan(
		&st.TotalRequests,
		&st.SuccessRequests,
		&st.ErrorRequests,
		&st.ShortCircuitRequests,
		&st.TotalInputTokens,
		&st.TotalOutputTokens,
		&st.TotalCacheCreationTokens,
		&st.TotalCacheReadTokens,
		&st.TotalReasoningTokens,
		&st.TotalTokens,
		&totalDurMs,
		&totalTTFTMs,
		&ttftCount,
		&st.TodayRequests,
		&st.TodaySuccessRequests,
		&st.TodayErrorRequests,
		&st.TodayInputTokens,
		&st.TodayOutputTokens,
		&st.TodayCacheCreationTokens,
		&st.TodayCacheReadTokens,
		&st.TodayReasoningTokens,
		&st.TodayTokens,
		&rpm5MinCount,
		&tpm5MinTokens,
	); err != nil {
		return st, err
	}
	if st.TotalRequests > 0 {
		st.SuccessRate = roundTo2(float64(st.SuccessRequests) * 100 / float64(st.TotalRequests))
		st.AverageDurationMs = roundTo2(float64(totalDurMs) / float64(st.TotalRequests))
	}
	if ttftCount > 0 {
		st.AverageTTFTMs = roundTo2(float64(totalTTFTMs) / float64(ttftCount))
	}
	st.Rpm = roundTo1(float64(rpm5MinCount) / 5.0)
	st.Tpm = tpm5MinTokens / 5
	return st, nil
}

func (s *Store) queryTrend(ctx context.Context, filters QueryFilters, now time.Time, loc *time.Location) ([]TrendDataPoint, error) {
	whereSQL, whereArgs := buildWhereClause(filters, true, false)
	_, offsetSec := now.In(loc).Zone()

	fmtStr := "%Y-%m-%d"
	if filters.Granularity == "hour" {
		fmtStr = "%Y-%m-%d %H:00"
	}

	query := fmt.Sprintf(`
SELECT
	strftime('%s', (created_at_ms / 1000) + ?, 'unixepoch') AS bucket,
	COUNT(*) AS requests,
	COALESCE(SUM(CASE WHEN status = 'success' THEN 1 ELSE 0 END), 0) AS success_requests,
	COALESCE(SUM(CASE WHEN status = 'error' THEN 1 ELSE 0 END), 0) AS error_requests,
	COALESCE(SUM(input_tokens), 0) AS input_tokens,
	COALESCE(SUM(output_tokens), 0) AS output_tokens,
	COALESCE(SUM(cache_creation_tokens), 0) AS cache_creation_tokens,
	COALESCE(SUM(cache_read_tokens), 0) AS cache_read_tokens,
	COALESCE(SUM(reasoning_tokens), 0) AS reasoning_tokens,
	COALESCE(SUM(total_tokens), 0) AS total_tokens,
	COALESCE(AVG(duration_ms), 0) AS avg_duration_ms
FROM usage_logs
WHERE %s AND status != 'short_circuit'
GROUP BY bucket
ORDER BY bucket ASC`, fmtStr, whereSQL)

	args := append([]any{offsetSec}, whereArgs...)
	rows, err := s.db.QueryContext(ctx, query, args...)
	if err != nil {
		return nil, err
	}
	defer rows.Close()

	byBucket := make(map[string]TrendDataPoint)
	var sortedRaw []TrendDataPoint
	for rows.Next() {
		var pt TrendDataPoint
		if err := rows.Scan(
			&pt.Date,
			&pt.Requests,
			&pt.SuccessRequests,
			&pt.ErrorRequests,
			&pt.InputTokens,
			&pt.OutputTokens,
			&pt.CacheCreationTokens,
			&pt.CacheReadTokens,
			&pt.ReasoningTokens,
			&pt.TotalTokens,
			&pt.AvgDurationMs,
		); err != nil {
			return nil, err
		}
		pt.AvgDurationMs = roundTo2(pt.AvgDurationMs)
		byBucket[pt.Date] = pt
		sortedRaw = append(sortedRaw, pt)
	}
	if err := rows.Err(); err != nil {
		return nil, err
	}

	return fillTrendBuckets(filters.StartTime, filters.EndTime, now, filters.Granularity, loc, byBucket, sortedRaw), nil
}

func fillTrendBuckets(start, end, now time.Time, granularity string, loc *time.Location, byBucket map[string]TrendDataPoint, fallback []TrendDataPoint) []TrendDataPoint {
	startLoc := start.In(loc)
	endLoc := end.In(loc)
	nowLoc := now.In(loc)

	// 截断未来的空桶（保留到当前时间所在桶为止）
	if endLoc.After(nowLoc) {
		if granularity == "hour" {
			endLoc = nowLoc.Truncate(time.Hour).Add(time.Hour)
		} else {
			endLoc = time.Date(nowLoc.Year(), nowLoc.Month(), nowLoc.Day(), 0, 0, 0, 0, loc).Add(24 * time.Hour)
		}
		if !endLoc.After(startLoc) {
			if granularity == "hour" {
				endLoc = startLoc.Truncate(time.Hour).Add(time.Hour)
			} else {
				endLoc = startLoc.Add(24 * time.Hour)
			}
		}
	}

	if granularity == "hour" {
		cur := startLoc.Truncate(time.Hour)
		if endLoc.Sub(cur) > maxTrendHourBuckets*time.Hour {
			return fallback
		}
		out := make([]TrendDataPoint, 0, int(endLoc.Sub(cur)/time.Hour)+1)
		for cur.Before(endLoc) {
			key := cur.Format("2006-01-02 15:00")
			if pt, ok := byBucket[key]; ok {
				out = append(out, pt)
			} else {
				out = append(out, TrendDataPoint{Date: key})
			}
			cur = cur.Add(time.Hour)
		}
		return out
	}

	cur := time.Date(startLoc.Year(), startLoc.Month(), startLoc.Day(), 0, 0, 0, 0, loc)
	if endLoc.Sub(cur) > maxTrendDayBuckets*24*time.Hour {
		return fallback
	}
	out := make([]TrendDataPoint, 0, int(endLoc.Sub(cur)/(24*time.Hour))+1)
	for cur.Before(endLoc) {
		key := cur.Format("2006-01-02")
		if pt, ok := byBucket[key]; ok {
			out = append(out, pt)
		} else {
			out = append(out, TrendDataPoint{Date: key})
		}
		cur = cur.AddDate(0, 0, 1)
	}
	return out
}

func (s *Store) queryModelStats(ctx context.Context, filters QueryFilters) ([]ModelStat, error) {
	whereSQL, args := buildWhereClause(filters, true, false)
	modelExpr := "COALESCE(NULLIF(TRIM(requested_model), ''), NULLIF(TRIM(upstream_model), ''), 'unknown')"
	if strings.EqualFold(strings.TrimSpace(filters.ModelSource), "upstream") {
		modelExpr = "COALESCE(NULLIF(TRIM(upstream_model), ''), NULLIF(TRIM(requested_model), ''), 'unknown')"
	}

	query := fmt.Sprintf(`
SELECT
	%s AS model_name,
	COUNT(*) AS requests,
	COALESCE(SUM(CASE WHEN status = 'success' THEN 1 ELSE 0 END), 0) AS success_requests,
	COALESCE(SUM(CASE WHEN status = 'error' THEN 1 ELSE 0 END), 0) AS error_requests,
	COALESCE(SUM(input_tokens), 0) AS input_tokens,
	COALESCE(SUM(output_tokens), 0) AS output_tokens,
	COALESCE(SUM(cache_creation_tokens), 0) AS cache_creation_tokens,
	COALESCE(SUM(cache_read_tokens), 0) AS cache_read_tokens,
	COALESCE(SUM(reasoning_tokens), 0) AS reasoning_tokens,
	COALESCE(SUM(total_tokens), 0) AS total_tokens,
	COALESCE(AVG(duration_ms), 0) AS avg_duration_ms
FROM usage_logs
WHERE %s AND status != 'short_circuit'
GROUP BY model_name
ORDER BY total_tokens DESC, requests DESC`, modelExpr, whereSQL)

	rows, err := s.db.QueryContext(ctx, query, args...)
	if err != nil {
		return nil, err
	}
	defer rows.Close()

	out := make([]ModelStat, 0)
	for rows.Next() {
		var m ModelStat
		if err := rows.Scan(
			&m.Model,
			&m.Requests,
			&m.SuccessRequests,
			&m.ErrorRequests,
			&m.InputTokens,
			&m.OutputTokens,
			&m.CacheCreationTokens,
			&m.CacheReadTokens,
			&m.ReasoningTokens,
			&m.TotalTokens,
			&m.AvgDurationMs,
		); err != nil {
			return nil, err
		}
		m.AvgDurationMs = roundTo2(m.AvgDurationMs)
		out = append(out, m)
	}
	return out, rows.Err()
}

func (s *Store) querySlotStats(ctx context.Context, filters QueryFilters) ([]SlotStat, error) {
	whereSQL, args := buildWhereClause(filters, true, false)
	query := fmt.Sprintf(`
SELECT
	COALESCE(NULLIF(TRIM(slot_id), ''), 'unassigned') AS sid,
	MAX(COALESCE(NULLIF(TRIM(slot_name), ''), NULLIF(TRIM(slot_id), ''), '未分配账号')) AS sname,
	MAX(engine_type) AS eng,
	COUNT(*) AS requests,
	COALESCE(SUM(CASE WHEN status = 'success' THEN 1 ELSE 0 END), 0) AS success_requests,
	COALESCE(SUM(CASE WHEN status = 'error' THEN 1 ELSE 0 END), 0) AS error_requests,
	COALESCE(SUM(input_tokens), 0) AS input_tokens,
	COALESCE(SUM(output_tokens), 0) AS output_tokens,
	COALESCE(SUM(total_tokens), 0) AS total_tokens,
	COALESCE(AVG(duration_ms), 0) AS avg_duration_ms
FROM usage_logs
WHERE %s AND status != 'short_circuit'
GROUP BY sid
ORDER BY total_tokens DESC, requests DESC`, whereSQL)

	rows, err := s.db.QueryContext(ctx, query, args...)
	if err != nil {
		return nil, err
	}
	defer rows.Close()

	out := make([]SlotStat, 0)
	for rows.Next() {
		var item SlotStat
		if err := rows.Scan(
			&item.SlotID,
			&item.SlotName,
			&item.EngineType,
			&item.Requests,
			&item.SuccessRequests,
			&item.ErrorRequests,
			&item.InputTokens,
			&item.OutputTokens,
			&item.TotalTokens,
			&item.AvgDurationMs,
		); err != nil {
			return nil, err
		}
		item.AvgDurationMs = roundTo2(item.AvgDurationMs)
		out = append(out, item)
	}
	return out, rows.Err()
}

func (s *Store) queryAPIKeyStats(ctx context.Context, filters QueryFilters) ([]APIKeyStat, error) {
	whereSQL, args := buildWhereClause(filters, true, false)
	query := fmt.Sprintf(`
SELECT
	COALESCE(NULLIF(TRIM(api_key_id), ''), 'unknown') AS kid,
	MAX(COALESCE(NULLIF(TRIM(api_key_name), ''), NULLIF(TRIM(api_key_id), ''), '未知密钥')) AS kname,
	COUNT(*) AS requests,
	COALESCE(SUM(CASE WHEN status = 'success' THEN 1 ELSE 0 END), 0) AS success_requests,
	COALESCE(SUM(CASE WHEN status = 'error' THEN 1 ELSE 0 END), 0) AS error_requests,
	COALESCE(SUM(input_tokens), 0) AS input_tokens,
	COALESCE(SUM(output_tokens), 0) AS output_tokens,
	COALESCE(SUM(total_tokens), 0) AS total_tokens,
	COALESCE(AVG(duration_ms), 0) AS avg_duration_ms
FROM usage_logs
WHERE %s AND status != 'short_circuit'
GROUP BY kid
ORDER BY total_tokens DESC, requests DESC`, whereSQL)

	rows, err := s.db.QueryContext(ctx, query, args...)
	if err != nil {
		return nil, err
	}
	defer rows.Close()

	out := make([]APIKeyStat, 0)
	for rows.Next() {
		var item APIKeyStat
		if err := rows.Scan(
			&item.APIKeyID,
			&item.APIKeyName,
			&item.Requests,
			&item.SuccessRequests,
			&item.ErrorRequests,
			&item.InputTokens,
			&item.OutputTokens,
			&item.TotalTokens,
			&item.AvgDurationMs,
		); err != nil {
			return nil, err
		}
		item.AvgDurationMs = roundTo2(item.AvgDurationMs)
		out = append(out, item)
	}
	return out, rows.Err()
}

func buildWhereClause(filters QueryFilters, includeTime, includeStatus bool) (string, []any) {
	clauses := []string{"1=1"}
	var args []any

	if includeTime && !filters.StartTime.IsZero() && !filters.EndTime.IsZero() {
		clauses = append(clauses, "created_at_ms >= ?", "created_at_ms < ?")
		args = append(args, filters.StartTime.UTC().UnixMilli(), filters.EndTime.UTC().UnixMilli())
	}
	if model := strings.TrimSpace(filters.Model); model != "" {
		if strings.EqualFold(strings.TrimSpace(filters.ModelSource), "upstream") {
			clauses = append(clauses, "COALESCE(NULLIF(TRIM(upstream_model), ''), requested_model) = ?")
		} else {
			clauses = append(clauses, "requested_model = ?")
		}
		args = append(args, model)
	}
	if slotID := strings.TrimSpace(filters.SlotID); slotID != "" {
		clauses = append(clauses, "slot_id = ?")
		args = append(args, slotID)
	}
	if keyID := strings.TrimSpace(filters.APIKeyID); keyID != "" {
		clauses = append(clauses, "api_key_id = ?")
		args = append(args, keyID)
	}
	if eng := strings.ToUpper(strings.TrimSpace(filters.EngineType)); eng != "" {
		clauses = append(clauses, "UPPER(engine_type) = ?")
		args = append(args, eng)
	}
	if includeStatus {
		if st := strings.ToLower(strings.TrimSpace(filters.Status)); st != "" {
			clauses = append(clauses, "status = ?")
			args = append(args, st)
		}
	}
	if filters.Stream != nil {
		clauses = append(clauses, "stream = ?")
		args = append(args, boolToInt(*filters.Stream))
	}
	return strings.Join(clauses, " AND "), args
}

func normalizeTimeRange(start, end, now time.Time, loc *time.Location) (time.Time, time.Time) {
	if loc == nil {
		loc = time.Local
	}
	if start.IsZero() && end.IsZero() {
		// 默认展示近 24 小时
		end = now.In(loc).Truncate(time.Hour).Add(time.Hour)
		start = end.Add(-24 * time.Hour)
		return start, end
	}
	if start.IsZero() {
		start = end.In(loc).Add(-24 * time.Hour)
	} else {
		start = start.In(loc)
	}
	if end.IsZero() {
		end = now.In(loc).Truncate(time.Hour).Add(time.Hour)
	} else {
		end = end.In(loc)
	}
	if !end.After(start) {
		end = start.Add(24 * time.Hour)
	}
	return start, end
}

func normalizeRecord(r Record) Record {
	if r.CreatedAt.IsZero() {
		r.CreatedAt = time.Now().UTC()
	} else {
		r.CreatedAt = r.CreatedAt.UTC()
	}
	r.RequestID = strings.TrimSpace(r.RequestID)
	r.APIKeyID = strings.TrimSpace(r.APIKeyID)
	r.APIKeyName = strings.TrimSpace(r.APIKeyName)
	r.SlotID = strings.TrimSpace(r.SlotID)
	r.SlotName = strings.TrimSpace(r.SlotName)
	r.EngineType = strings.ToUpper(strings.TrimSpace(r.EngineType))
	r.IngressProtocol = strings.TrimSpace(r.IngressProtocol)
	r.RequestedModel = strings.TrimSpace(r.RequestedModel)
	r.UpstreamModel = strings.TrimSpace(r.UpstreamModel)
	r.ErrorCode = strings.TrimSpace(r.ErrorCode)
	r.ErrorMessage = truncateUTF8(strings.TrimSpace(r.ErrorMessage), maxErrorMsgBytes)
	switch strings.ToLower(strings.TrimSpace(r.Status)) {
	case StatusSuccess, StatusError, StatusCanceled, StatusShortCircuit:
		r.Status = strings.ToLower(strings.TrimSpace(r.Status))
	default:
		if r.HTTPStatus >= 400 || r.ErrorCode != "" || r.ErrorMessage != "" {
			r.Status = StatusError
		} else {
			r.Status = StatusSuccess
		}
	}
	if r.DurationMs < 0 {
		r.DurationMs = 0
	}
	if r.TTFTMs < 0 {
		r.TTFTMs = 0
	}
	if r.InputTokens < 0 {
		r.InputTokens = 0
	}
	if r.OutputTokens < 0 {
		r.OutputTokens = 0
	}
	if r.CacheCreationTokens < 0 {
		r.CacheCreationTokens = 0
	}
	if r.CacheReadTokens < 0 {
		r.CacheReadTokens = 0
	}
	if r.ReasoningTokens < 0 {
		r.ReasoningTokens = 0
	}
	if r.TotalTokens <= 0 {
		r.TotalTokens = r.InputTokens + r.OutputTokens + r.CacheCreationTokens + r.CacheReadTokens
	}
	return r
}

func truncateUTF8(s string, maxBytes int) string {
	if maxBytes <= 0 || len(s) <= maxBytes {
		return s
	}
	cut := maxBytes
	for cut > 0 && (s[cut]&0xc0) == 0x80 {
		cut--
	}
	return s[:cut]
}

func boolToInt(v bool) int {
	if v {
		return 1
	}
	return 0
}

func roundTo1(v float64) float64 {
	return math.Round(v*10) / 10
}

func roundTo2(v float64) float64 {
	return math.Round(v*100) / 100
}
