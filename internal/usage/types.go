package usage

import "time"

const (
	StatusSuccess      = "success"
	StatusError        = "error"
	StatusCanceled     = "canceled"
	StatusShortCircuit = "short_circuit"
)

// SlotTokenSample 用于启动恢复近 5 小时窗口消耗统计的历史样本
type SlotTokenSample struct {
	SlotID         string
	CreatedAt      time.Time
	BillableTokens int64
	TotalTokens    int64
}

// Record 表示一条持久化的请求调用与 Token 用量记录
type Record struct {
	ID                  int64     `json:"id"`
	RequestID           string    `json:"request_id"`
	CreatedAt           time.Time `json:"created_at"`
	APIKeyID            string    `json:"api_key_id"`
	APIKeyName          string    `json:"api_key_name"`
	SlotID              string    `json:"slot_id"`
	SlotName            string    `json:"slot_name"`
	EngineType          string    `json:"engine_type"`
	IngressProtocol     string    `json:"ingress_protocol"`
	RequestedModel      string    `json:"requested_model"`
	UpstreamModel       string    `json:"upstream_model"`
	Stream              bool      `json:"stream"`
	Status              string    `json:"status"`
	HTTPStatus          int       `json:"http_status"`
	ErrorCode           string    `json:"error_code,omitempty"`
	ErrorMessage        string    `json:"error_message,omitempty"`
	DurationMs          int64     `json:"duration_ms"`
	TTFTMs              int64     `json:"ttft_ms"`
	InputTokens         int64     `json:"input_tokens"`
	OutputTokens        int64     `json:"output_tokens"`
	CacheCreationTokens int64     `json:"cache_creation_tokens"`
	CacheReadTokens     int64     `json:"cache_read_tokens"`
	ReasoningTokens     int64     `json:"reasoning_tokens"`
	TotalTokens         int64     `json:"total_tokens"`
	UsageAvailable      bool      `json:"usage_available"`
	FailoverCount       int       `json:"failover_count"`
}

// PersistenceInfo 反映本地 SQLite 统计库的挂载与存储状态
type PersistenceInfo struct {
	Enabled       bool   `json:"enabled"`
	DBPath        string `json:"db_path,omitempty"`
	RetentionDays int    `json:"retention_days"`
	TotalRecords  int64  `json:"total_records"`
	DBSizeBytes   int64  `json:"db_size_bytes"`
}

// DashboardStats 仪表盘核心调用汇总统计（参考 sub2api DashboardStats）
type DashboardStats struct {
	// 全量累计（排除零消耗 short_circuit 探针；short_circuit 单独统计）
	TotalRequests            int64   `json:"total_requests"`
	SuccessRequests          int64   `json:"success_requests"`
	ErrorRequests            int64   `json:"error_requests"`
	ShortCircuitRequests     int64   `json:"short_circuit_requests"`
	SuccessRate              float64 `json:"success_rate"`
	TotalInputTokens         int64   `json:"total_input_tokens"`
	TotalOutputTokens        int64   `json:"total_output_tokens"`
	TotalCacheCreationTokens int64   `json:"total_cache_creation_tokens"`
	TotalCacheReadTokens     int64   `json:"total_cache_read_tokens"`
	TotalReasoningTokens     int64   `json:"total_reasoning_tokens"`
	TotalTokens              int64   `json:"total_tokens"`

	// 今日统计
	TodayRequests            int64   `json:"today_requests"`
	TodaySuccessRequests     int64   `json:"today_success_requests"`
	TodayErrorRequests       int64   `json:"today_error_requests"`
	TodayInputTokens         int64   `json:"today_input_tokens"`
	TodayOutputTokens        int64   `json:"today_output_tokens"`
	TodayCacheCreationTokens int64   `json:"today_cache_creation_tokens"`
	TodayCacheReadTokens     int64   `json:"today_cache_read_tokens"`
	TodayReasoningTokens     int64   `json:"today_reasoning_tokens"`
	TodayTokens              int64   `json:"today_tokens"`

	// 当前选定筛选区间统计
	RangeRequests            int64   `json:"range_requests"`
	RangeSuccessRequests     int64   `json:"range_success_requests"`
	RangeErrorRequests       int64   `json:"range_error_requests"`
	RangeSuccessRate         float64 `json:"range_success_rate"`
	RangeInputTokens         int64   `json:"range_input_tokens"`
	RangeOutputTokens        int64   `json:"range_output_tokens"`
	RangeCacheCreationTokens int64   `json:"range_cache_creation_tokens"`
	RangeCacheReadTokens     int64   `json:"range_cache_read_tokens"`
	RangeReasoningTokens     int64   `json:"range_reasoning_tokens"`
	RangeTokens              int64   `json:"range_tokens"`
	RangeCacheHitRate        float64 `json:"range_cache_hit_rate"`
	RangeAvgDurationMs       float64 `json:"range_avg_duration_ms"`
	RangeAvgTTFTMs           float64 `json:"range_avg_ttft_ms"`

	// 平均耗时与近 5 分钟吞吐
	AverageDurationMs float64 `json:"average_duration_ms"`
	AverageTTFTMs     float64 `json:"average_ttft_ms"`
	Rpm               float64 `json:"rpm"`
	Tpm               int64   `json:"tpm"`
}

// TrendDataPoint 使用趋势时间桶数据点（按小时或按天）
type TrendDataPoint struct {
	Date                string  `json:"date"`
	Requests            int64   `json:"requests"`
	SuccessRequests     int64   `json:"success_requests"`
	ErrorRequests       int64   `json:"error_requests"`
	InputTokens         int64   `json:"input_tokens"`
	OutputTokens        int64   `json:"output_tokens"`
	CacheCreationTokens int64   `json:"cache_creation_tokens"`
	CacheReadTokens     int64   `json:"cache_read_tokens"`
	ReasoningTokens     int64   `json:"reasoning_tokens"`
	TotalTokens         int64   `json:"total_tokens"`
	AvgDurationMs       float64 `json:"avg_duration_ms"`
}

// ModelStat 模型维度聚合统计
type ModelStat struct {
	Model               string  `json:"model"`
	Requests            int64   `json:"requests"`
	SuccessRequests     int64   `json:"success_requests"`
	ErrorRequests       int64   `json:"error_requests"`
	InputTokens         int64   `json:"input_tokens"`
	OutputTokens        int64   `json:"output_tokens"`
	CacheCreationTokens int64   `json:"cache_creation_tokens"`
	CacheReadTokens     int64   `json:"cache_read_tokens"`
	ReasoningTokens     int64   `json:"reasoning_tokens"`
	TotalTokens         int64   `json:"total_tokens"`
	AvgDurationMs       float64 `json:"avg_duration_ms"`
}

// SlotStat 账号槽位维度调用统计
type SlotStat struct {
	SlotID          string  `json:"slot_id"`
	SlotName        string  `json:"slot_name"`
	EngineType      string  `json:"engine_type"`
	Requests        int64   `json:"requests"`
	SuccessRequests int64   `json:"success_requests"`
	ErrorRequests   int64   `json:"error_requests"`
	InputTokens     int64   `json:"input_tokens"`
	OutputTokens    int64   `json:"output_tokens"`
	TotalTokens     int64   `json:"total_tokens"`
	AvgDurationMs   float64 `json:"avg_duration_ms"`
}

// APIKeyStat 本地 API Key 维度调用统计
type APIKeyStat struct {
	APIKeyID        string  `json:"api_key_id"`
	APIKeyName      string  `json:"api_key_name"`
	Requests        int64   `json:"requests"`
	SuccessRequests int64   `json:"success_requests"`
	ErrorRequests   int64   `json:"error_requests"`
	InputTokens     int64   `json:"input_tokens"`
	OutputTokens    int64   `json:"output_tokens"`
	TotalTokens     int64   `json:"total_tokens"`
	AvgDurationMs   float64 `json:"avg_duration_ms"`
}

// QueryFilters 仪表盘报表与日志查询筛选条件
type QueryFilters struct {
	StartTime   time.Time
	EndTime     time.Time
	Granularity string // "hour" | "day"
	Location    *time.Location
	Model       string
	ModelSource string // "requested" | "upstream"
	SlotID      string
	APIKeyID    string
	EngineType  string
	Status      string
	Stream      *bool
}

// DashboardSnapshot 管理台仪表盘单次聚合响应
type DashboardSnapshot struct {
	GeneratedAt string           `json:"generated_at"`
	StartDate   string           `json:"start_date"`
	EndDate     string           `json:"end_date"`
	Granularity string           `json:"granularity"`
	Persistence PersistenceInfo  `json:"persistence"`
	Stats       DashboardStats   `json:"stats"`
	Trend       []TrendDataPoint `json:"trend"`
	Models      []ModelStat      `json:"models"`
	Slots       []SlotStat       `json:"slots"`
	APIKeys     []APIKeyStat     `json:"api_keys"`
}

// LogsQuery 明细分页查询参数
type LogsQuery struct {
	QueryFilters
	Search   string
	Page     int
	PageSize int
}

// LogsResult 明细分页查询结果
type LogsResult struct {
	Items      []Record `json:"items"`
	Total      int64    `json:"total"`
	Page       int      `json:"page"`
	PageSize   int      `json:"page_size"`
	TotalPages int      `json:"total_pages"`
}
