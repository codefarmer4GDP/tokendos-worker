package edgepb

const (
	IngressAnthropicMessages = "ANTHROPIC_MESSAGES"
	IngressOpenAIChat        = "OPENAI_CHAT"
	IngressOpenAIResponses   = "OPENAI_RESPONSES"

	PolicyNaturalize = "NATURALIZE"
	PolicyStrict     = "STRICT"
)

// EventType 归一化推理流事件类型
type EventType int32

const (
	EventUnspecified       EventType = 0
	EventTextDelta         EventType = 1
	EventThinkingDelta     EventType = 2
	EventToolCallStart     EventType = 3
	EventToolCallArgsDelta EventType = 4
	EventToolCallEnd       EventType = 5
	EventFinish            EventType = 6
	EventError             EventType = 7

	// 兼容原有常量命名
	EVENT_UNSPECIFIED    EventType = 0
	TEXT_DELTA           EventType = 1
	THINKING_DELTA       EventType = 2
	TOOL_CALL_START      EventType = 3
	TOOL_CALL_ARGS_DELTA EventType = 4
	TOOL_CALL_END        EventType = 5
	FINISH               EventType = 6
	ERROR                EventType = 7
)

func (e EventType) String() string {
	switch e {
	case EventTextDelta:
		return "TEXT_DELTA"
	case EventThinkingDelta:
		return "THINKING_DELTA"
	case EventToolCallStart:
		return "TOOL_CALL_START"
	case EventToolCallArgsDelta:
		return "TOOL_CALL_ARGS_DELTA"
	case EventToolCallEnd:
		return "TOOL_CALL_END"
	case EventFinish:
		return "FINISH"
	case EventError:
		return "ERROR"
	default:
		return "EVENT_UNSPECIFIED"
	}
}

// ContentBlock 统一内容块
type ContentBlock struct {
	Type          string `json:"type"` // text | image | thinking | tool_use | tool_result
	Text          string `json:"text"`
	MediaType     string `json:"media_type"`
	DataOrURL     string `json:"data_or_url"`
	CallID        string `json:"call_id"`
	ToolName      string `json:"tool_name"`
	ArgumentsJSON string `json:"arguments_json"`
	IsError       bool   `json:"is_error"`
	Signature     string `json:"signature"`
}

// CanonicalMessage 统一对话消息
type CanonicalMessage struct {
	Role   string          `json:"role"` // user | assistant | tool
	Blocks []*ContentBlock `json:"blocks"`
}

// ToolDef 客户端工具定义
type ToolDef struct {
	Name            string `json:"name"`
	Description     string `json:"description"`
	InputSchemaJSON string `json:"input_schema_json"`
	ToolType        string `json:"tool_type"` // function | custom | namespace
	NamespaceName   string `json:"namespace_name"`
	Strict          bool   `json:"strict"`
}

// ToolChoice 工具选择策略
type ToolChoice struct {
	Mode         string `json:"mode"`
	SpecificName string `json:"specific_name"`
}

// ReasoningConfig 思考/推理强度配置
type ReasoningConfig struct {
	Enabled      bool   `json:"enabled"`
	Effort       string `json:"effort"`
	BudgetTokens int32  `json:"budget_tokens"`
}

// StructuredOutput 结构化输出配置
type StructuredOutput struct {
	Enabled    bool   `json:"enabled"`
	Name       string `json:"name"`
	JSONSchema string `json:"json_schema"`
	Strict     bool   `json:"strict"`
}

// SamplingParams 采样与停止词参数
type SamplingParams struct {
	MaxTokens      int32    `json:"max_tokens"`
	HasTemperature bool     `json:"has_temperature"`
	Temperature    float64  `json:"temperature"`
	HasTopP        bool     `json:"has_top_p"`
	TopP           float64  `json:"top_p"`
	StopSequences  []string `json:"stop_sequences"`
}

// CanonicalRequest 统一推理请求 IR
type CanonicalRequest struct {
	RequestID           string              `json:"request_id"`
	SlotID              string              `json:"slot_id"`
	ConversationKey     string              `json:"conversation_key"`
	Model               string              `json:"model"`
	IngressProtocol     string              `json:"ingress_protocol"`
	Stream              bool                `json:"stream"`
	SystemBlocks        []*ContentBlock     `json:"system_blocks"`
	Messages            []*CanonicalMessage `json:"messages"`
	Tools               []*ToolDef          `json:"tools"`
	ToolChoice          *ToolChoice         `json:"tool_choice"`
	Reasoning           *ReasoningConfig    `json:"reasoning"`
	OutputSchema        *StructuredOutput   `json:"output_schema"`
	Sampling            *SamplingParams     `json:"sampling"`
	DegradationPolicy   string              `json:"degradation_policy"`
	ClientWorkspaceHint string              `json:"client_workspace_hint"`
}

// UsageReceipt 5 字段非重叠用量回执
type UsageReceipt struct {
	UncachedInputTokens int32  `json:"uncached_input_tokens"`
	CacheReadTokens     int32  `json:"cache_read_tokens"`
	CacheWrite5mTokens  int32  `json:"cache_write_5m_tokens"`
	CacheWrite1hTokens  int32  `json:"cache_write_1h_tokens"`
	OutputTokens        int32  `json:"output_tokens"`
	ReasoningTokens     int32  `json:"reasoning_tokens"`
	EngineType          string `json:"engine_type"`
	UpstreamModel       string `json:"upstream_model"`
	IsSuspendedToolTurn   bool   `json:"is_suspended_tool_turn"`
	UsageAvailable        bool   `json:"usage_available"`
	ZeroUsageContinuation bool   `json:"zero_usage_continuation,omitempty"`
}

// ErrorDetail 错误详情
type ErrorDetail struct {
	Code              string `json:"code"`
	HTTPStatus        int32  `json:"http_status"`
	Message           string `json:"message"`
	Retryable         bool   `json:"retryable"`
	AuthExpired       bool   `json:"auth_expired"`
	RateLimited       bool   `json:"rate_limited"`
	RetryAfterSeconds int32  `json:"retry_after_seconds"`
}

// CanonicalEvent 统一流式推理事件
type CanonicalEvent struct {
	RequestID     string        `json:"request_id"`
	Seq           uint64        `json:"seq"`
	EventType     EventType     `json:"event_type"`
	Text          string        `json:"text"`
	Signature     string        `json:"signature"`
	Summary       string        `json:"summary"`
	CallID        string        `json:"call_id"`
	ToolName      string        `json:"tool_name"`
	ToolNamespace string        `json:"tool_namespace"`
	ArgsJSONChunk string        `json:"args_json_chunk"`
	StopReason            string        `json:"stop_reason"`
	Usage                 *UsageReceipt `json:"usage"`
	Error                 *ErrorDetail  `json:"error"`
	ZeroUsageContinuation bool          `json:"zero_usage_continuation,omitempty"`
}
