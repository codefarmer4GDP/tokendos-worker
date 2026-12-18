package engine

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"fmt"
	"regexp"
	"sort"
	"strconv"
	"strings"
	"time"
	"unicode/utf8"

	"github.com/codefarmer4GDP/tokendos-worker/internal/config"
	edgepb "github.com/codefarmer4GDP/tokendos-worker/internal/proto"
	"github.com/codefarmer4GDP/tokendos-worker/internal/sanitize"
)

// EventEmitter 流式推理事件回调
type EventEmitter func(ev *edgepb.CanonicalEvent) error

// HealthStatus 引擎健康状态
type HealthStatus struct {
	Healthy       bool      `json:"healthy"`
	Status        string    `json:"status"` // ONLINE | STARTING | COOLING | ERROR | STOPPED
	ActiveStreams int32     `json:"active_streams"`
	LastError     string    `json:"last_error,omitempty"`
	UpdatedAt     time.Time `json:"updated_at"`
}

// SlotAutoDrainState 表示账号当前生效的一条自动摘流/限流冷却状态
type SlotAutoDrainState struct {
	Scope  string `json:"scope"`  // "all" | "claude" | "gemini" | "model:<base>"
	Reason string `json:"reason"` // "quota_exhausted" | "rate_limited" | "overloaded" | "auth_error" | "model_unavailable"
	Detail string `json:"detail,omitempty"`
	Until  string `json:"until,omitempty"` // RFC3339
}

// SlotRuntimeState 槽位运行时完整快照
type SlotRuntimeState struct {
	SlotID               string               `json:"slot_id"`
	EngineType           string               `json:"engine_type"`
	CapabilityTier       string               `json:"capability_tier"`
	Models               []string             `json:"models"`
	Status               string               `json:"status"`
	DisabledReason       string               `json:"disabled_reason,omitempty"`
	Cooling              bool                 `json:"cooling"`
	ManualDrain          bool                 `json:"manual_drain"`
	AutoDrained          bool                 `json:"auto_drained"`
	PartialDrained       bool                 `json:"partial_drained,omitempty"`
	DrainReason          string               `json:"drain_reason,omitempty"`
	DrainUntil           string               `json:"drain_until,omitempty"`
	AutoDrains           []SlotAutoDrainState `json:"auto_drains,omitempty"`
	LastUsedAt           string               `json:"last_used_at,omitempty"`
	ActiveStreams        int32                `json:"active_streams"`
	MaxConcurrency       int32                `json:"max_concurrency"`
	SoftCapPercent         int32                `json:"soft_cap_percent"`
	Window5hUsagePercent   float64              `json:"window_5h_usage_percent"`
	Window5hTokens         int64                `json:"window_5h_tokens"`
	Window5hBillableTokens int64                `json:"window_5h_billable_tokens"`
	Window5hRequests       int64                `json:"window_5h_requests"`
	EgressIPHash           string               `json:"egress_ip_hash"`
	EgressASNType        string               `json:"egress_asn_type"`
	BuiltinAttempts      int64                `json:"builtin_attempts"`
	RewrittenPaths       int64                `json:"rewritten_paths"`
}

var (
	reRetryAfterSec  = regexp.MustCompile(`(?i)(?:retry[- ]after|retry in|try again in|wait|resets? (?:in|after))\s*(\d+)\s*(?:s|sec|secs|second|seconds)\b`)
	reRetryAfterMin  = regexp.MustCompile(`(?i)(?:retry[- ]after|retry in|try again in|wait|resets? (?:in|after))\s*(\d+)\s*(?:m|min|mins|minute|minutes)\b`)
	reRetryAfterHour = regexp.MustCompile(`(?i)(?:retry[- ]after|retry in|try again in|wait|resets? (?:in|after))\s*(\d+)\s*(?:h|hr|hrs|hour|hours)\b`)
	reResetCompound  = regexp.MustCompile(`(?i)resets?\s+(?:in|after)\s*(?:(\d+)\s*(?:days?|d))?\s*(?:(\d+)\s*(?:hours?|hrs?|hr|h))?\s*(?:(\d+)\s*(?:minutes?|mins?|min|m))?\s*(?:(\d+)\s*(?:seconds?|secs?|sec|s))?(?:$|[^a-z])`)
	reHTTP401Status  = regexp.MustCompile(`(?i)(?:^|[\s,:=(/"])401(?:$|[\s,;)/}"])`)
)

// IsAuthFailureError 判断错误文本是否表示账号登录态已失效、凭证被吊销或账号被封禁停用。
func IsAuthFailureError(errMsg string) bool {
	lower := strings.ToLower(strings.TrimSpace(errMsg))
	if lower == "" {
		return false
	}
	_, ok := classifyAuthFailure(lower)
	return ok
}

// IsAccountSuspendedError 判断错误文本是否属于账号被封禁、停用或违反服务条款（不可靠刷新 Token 自愈）。
func IsAccountSuspendedError(errMsg string) bool {
	lower := strings.ToLower(strings.TrimSpace(errMsg))
	if lower == "" {
		return false
	}
	status, ok := classifyAuthFailure(lower)
	return ok && status == 403
}

func classifyAuthFailure(lower string) (int, bool) {
	suspendedTokens := []string{
		"account suspended", "account has been suspended",
		"account disabled", "account has been disabled",
		"account deactivated", "account has been deactivated", "your account is deactivated",
		"account_deactivated", "deactivated_workspace",
		"organization has been disabled", "organization disabled",
		"access suspended", "access has been suspended",
		"has been suspended",
		"terms of service violation", "tos violation",
		"violation of terms of service", "service has been disabled in this account",
	}
	for _, tok := range suspendedTokens {
		if strings.Contains(lower, tok) {
			return 403, true
		}
	}

	isProxyAuthErr := strings.Contains(lower, "proxy authentication") || strings.Contains(lower, "407 proxy")

	if !isProxyAuthErr && reHTTP401Status.MatchString(lower) {
		return 401, true
	}

	authTokens := []string{
		"unauthorized",
		"token_revoked",
		"token_invalidated",
		"invalidated oauth token",
		"refresh_token_invalidated",
		"refresh_token_reused",
		"invalid_grant",
		"token has been expired or revoked",
		"token expired",
		"oauth token has expired",
		"invalid_token",
		"access_token_invalid",
		"invalid token",
		"invalid bearer token",
		"invalid api key",
		"invalid_api_key",
		"authentication failed",
		"authentication_error",
		"unauthenticated",
		"not authenticated",
		"not logged in",
		"you are not logged into",
		"waiting for authentication",
		"please sign in",
		"not signed in",
		"incomplete unified onboarding",
		"sign in again",
		"launch the cli without arguments to sign in",
		"please login",
		"please log in",
		"please run /login",
		"login required",
		"re-authenticate",
		"signed out",
		"logged out",
		"session expired",
		"accounts.google.com/v3/signin",
		"accounts.google.com/o/oauth2",
		"accounts.google.com/signin",
		"developers.google.com/gemini-code-assist/auth",
		"flowname=glifwebsignin",
		"auth.openai.com/",
		"claude.ai/oauth",
		"登录态已失效",
		"未登录",
		"未完成登录",
		"需要重新登录",
		"请重新登录",
	}
	for _, tok := range authTokens {
		if strings.Contains(lower, tok) {
			return 401, true
		}
	}
	if !isProxyAuthErr && strings.Contains(lower, "authentication required") {
		return 401, true
	}
	return 0, false
}

// ClassifyCLIError 对 CLI 返回的文本错误进行归类，用于驱动自动摘流与无感切号重试
func ClassifyCLIError(errMsg string) (httpStatus int, rateLimited bool, retryAfterSec int, quotaExhausted bool, authFailed bool) {
	lower := strings.ToLower(strings.TrimSpace(errMsg))
	if lower == "" {
		return 502, false, 0, false, false
	}

	if m := reResetCompound.FindStringSubmatch(lower); len(m) == 5 && (m[1] != "" || m[2] != "" || m[3] != "" || m[4] != "") {
		d, _ := strconv.Atoi(m[1])
		h, _ := strconv.Atoi(m[2])
		mins, _ := strconv.Atoi(m[3])
		s, _ := strconv.Atoi(m[4])
		retryAfterSec = d*86400 + h*3600 + mins*60 + s
	} else if m := reRetryAfterSec.FindStringSubmatch(lower); len(m) == 2 {
		retryAfterSec, _ = strconv.Atoi(m[1])
	} else if m := reRetryAfterMin.FindStringSubmatch(lower); len(m) == 2 {
		mins, _ := strconv.Atoi(m[1])
		retryAfterSec = mins * 60
	} else if m := reRetryAfterHour.FindStringSubmatch(lower); len(m) == 2 {
		hrs, _ := strconv.Atoi(m[1])
		retryAfterSec = hrs * 3600
	}

	if authStatus, ok := classifyAuthFailure(lower); ok {
		return authStatus, false, 0, false, true
	}

	quotaTokens := []string{
		"quota", "usage limit", "hit your limit", "credit balance",
		"insufficient_quota", "exhausted", "you've reached your",
		"weekly limit", "5-hour limit", "session limit",
	}
	for _, tok := range quotaTokens {
		if strings.Contains(lower, tok) {
			quotaExhausted = true
			rateLimited = true
			break
		}
	}

	overloadTokens := []string{
		"529", "503", "service unavailable", "temporarily unavailable",
		"overloaded", "capacity", "no capacity available", "high demand",
	}
	isOverloaded := false
	for _, tok := range overloadTokens {
		if strings.Contains(lower, tok) {
			isOverloaded = true
			break
		}
	}

	rateTokens := []string{
		"429", "rate limit", "rate_limit", "too many requests",
		"resource_exhausted", "throttled", "try again later",
	}
	for _, tok := range rateTokens {
		if strings.Contains(lower, tok) {
			rateLimited = true
			break
		}
	}

	if rateLimited {
		return 429, true, retryAfterSec, quotaExhausted, false
	}
	if isOverloaded {
		return 503, true, retryAfterSec, false, false
	}
	return 502, false, 0, false, false
}

// IsModelUnavailableError 判断错误是否为「当前账号未开通/不支持所请求模型」的确定性失败，
// 用于驱动按 (槽位, 模型) 粒度的局部摘流与无感切号重试，避免误伤同账号其它可用模型。
func IsModelUnavailableError(errMsg string) bool {
	lower := strings.ToLower(strings.TrimSpace(errMsg))
	if lower == "" {
		return false
	}
	// 排除参数枚举校验错误（例如 reasoning.effort="none" 不受支持），避免误摘流账号
	if (strings.Contains(lower, "reasoning.effort") || strings.Contains(lower, "reasoning_effort")) &&
		strings.Contains(lower, "unsupported") {
		return false
	}
	tokens := []string{
		"在当前 acp 账号不可用",
		"unknown model id",
		"unknown model:",
		"model_not_found",
		"model not found",
		"model_not_allowed",
		"model not allowed",
		"does not exist or you do not have access",
		"does not have access to",
		"not entitled",
		"unsupported model",
	}
	for _, tok := range tokens {
		if strings.Contains(lower, tok) {
			return true
		}
	}
	return false
}

// Engine 统一边缘推理引擎接口
type Engine interface {
	Start(ctx context.Context) error
	Infer(ctx context.Context, req *edgepb.CanonicalRequest, emit EventEmitter) error
	Health() HealthStatus
	Close() error
	SlotState() SlotRuntimeState
}

// ConfigUpdater 可选接口：允许在不重启进程的情况下将热编辑后的槽位配置同步到运行中的引擎
type ConfigUpdater interface {
	UpdateSlotConfig(slot config.SlotConfig)
}

// CodexRPCClient 可选接口：允许通过常驻 codex app-server 原生 JSON-RPC 查询账号、配额、重置卡与模型列表
type CodexRPCClient interface {
	CallRPC(ctx context.Context, method string, params any) (json.RawMessage, error)
}

// CredentialReloader 可选接口：当外部重新登录或更新凭据/代理配置后，通知常驻引擎热重载（无需停用再启用槽位）。
// force=false 时仅在检测到槽位磁盘凭据变化（或存在挂起重载）时触发；force=true 时强制触发。
type CredentialReloader interface {
	ReloadCredentials(ctx context.Context, force bool) (reloaded bool, err error)
}

// PrefixMatchMode 对话历史前缀匹配结果模式
type PrefixMatchMode string

const (
	MatchNew             PrefixMatchMode = "new"
	MatchIncrementalTurn PrefixMatchMode = "incremental_turn"
	MatchToolResume      PrefixMatchMode = "tool_resume"
	MatchDiverged        PrefixMatchMode = "diverged"
)

// ToolResultItem 尾随工具执行结果项
type ToolResultItem struct {
	CallID  string
	Output  string
	IsError bool
}

// ConversationSnapshot 已缓存的会话上下文快照，用于快速前缀比对
type ConversationSnapshot struct {
	ConversationKey string
	SystemText      string
	ToolsSig        string
	ToolNamesSig    string
	UserTexts       []string
	MatchUserTexts  []string
}

// PrefixMatchResult 前缀匹配计算结果
type PrefixMatchResult struct {
	Mode                PrefixMatchMode
	DivergedReason      string
	IncrementalUserText string
	MatchedToolResults  []ToolResultItem
}

var (
	reTotalTokensTag    = regexp.MustCompile(`(?s)<total_tokens>.*?</total_tokens>`)
	reSystemReminderTag = regexp.MustCompile(`(?s)<system-reminder>.*?</system-reminder>`)
	reTimeSampledBlock  = regexp.MustCompile(`(?im)^[ \t]*Time sampled while preparing[^\r\n]*(?:\r?\n[ \t]*(?:Browser time zone for this request:|Elapsed since the preceding )[^\r\n]*)*\r?\n?`)
	antigravityIdentityOpeners = []*regexp.Regexp{
		regexp.MustCompile(`(?i)^[ \t\r\n]*You are a Claude agent, built on Anthropic'?s Claude Agent SDK\.?`),
		regexp.MustCompile(`(?i)^[ \t\r\n]*You are Claude Code, Anthropic'?s official CLI for Claude\.?`),
		regexp.MustCompile(`(?i)^[ \t\r\n]*You are Codex,? (?:a coding agent |an agent )?based on GPT-[0-9]+(?:\.[0-9]+)*(?:-[a-z0-9]+)*\.?`),
		regexp.MustCompile(`(?i)^[ \t\r\n]*You are GPT-[0-9]+(?:\.[0-9]+)*(?:-[a-z0-9]+)* running in the Codex CLI\.?`),
	}
	antigravityIdentityScrubs = []struct {
		re   *regexp.Regexp
		repl string
	}{
		{regexp.MustCompile(`\bGPT-[3-9][0-9]*(?:\.[0-9]+)*(?:-[0-9A-Za-z]+)*\b`), "Gemini"},
		{regexp.MustCompile(`\bNous Research\b`), "the assistant team"},
		{regexp.MustCompile(`\bHermes Agent\b`), "the assistant"},
		{regexp.MustCompile(`\bHermes\b`), "the assistant"},
	}
	workspaceHintPatterns = []*regexp.Regexp{
		regexp.MustCompile(`(?i)Working directory:\s*([^\r\n]+)`),
		regexp.MustCompile(`(?i)current working directory is\s+([^\r\n]+)`),
		regexp.MustCompile(`(?i)<cwd>\s*([^\r\n<]+)\s*</cwd>`),
		regexp.MustCompile(`(?im)^[ \t]*Active Workspaces:\s*\r?\n[ \t]*-\s*([^\r\n]+)`),
	}
)

// ScrubAntigravitySystemIdentity 剥离并脱敏可能触发 Antigravity 上游 429 RESOURCE_EXHAUSTED 的第三方产品身份词，
// 保持小写模型名（如 gpt-5.6-sol）不被误改。
func ScrubAntigravitySystemIdentity(text string) string {
	if strings.TrimSpace(text) == "" {
		return text
	}
	out := text
	for _, re := range antigravityIdentityOpeners {
		if loc := re.FindStringIndex(out); loc != nil && loc[0] == 0 {
			out = strings.TrimLeft(out[loc[1]:], " \t\r\n")
		}
	}
	for _, rule := range antigravityIdentityScrubs {
		out = rule.re.ReplaceAllString(out, rule.repl)
	}
	return out
}

// ExtractSystemText 拼接 CanonicalRequest 中的 system_blocks 文本
func ExtractSystemText(req *edgepb.CanonicalRequest) string {
	if req == nil || len(req.SystemBlocks) == 0 {
		return ""
	}
	var parts []string
	for _, b := range req.SystemBlocks {
		if b != nil && strings.TrimSpace(b.Text) != "" {
			parts = append(parts, strings.TrimSpace(b.Text))
		}
	}
	return strings.Join(parts, "\n\n")
}

// ExtractClientWorkspaceHint 优先使用显式 client_workspace_hint，否则从 system 提示词中提取消费端工作目录
func ExtractClientWorkspaceHint(req *edgepb.CanonicalRequest, sandboxDirs ...string) string {
	if req == nil {
		return ""
	}
	if h := strings.TrimSpace(req.ClientWorkspaceHint); h != "" {
		return strings.Trim(h, `"'`+"`")
	}
	sysText := ExtractSystemText(req)
	if sysText == "" {
		return ""
	}
	for _, re := range workspaceHintPatterns {
		m := re.FindStringSubmatch(sysText)
		if len(m) > 1 {
			candidate := strings.Trim(strings.TrimSpace(m[1]), `"'`+"`")
			if candidate == "" {
				continue
			}
			isSandbox := false
			for _, sb := range sandboxDirs {
				if sb != "" && candidate == sb {
					isSandbox = true
					break
				}
			}
			if !isSandbox {
				return candidate
			}
		}
	}
	return ""
}

// BuildWorkspaceAlignPrompt 当存在客户端工具且识别到消费端工作区路径时，生成目录对齐指令
func BuildWorkspaceAlignPrompt(systemText, clientWorkspaceHint string, hasTools bool) string {
	if !hasTools || strings.TrimSpace(clientWorkspaceHint) == "" {
		return systemText
	}
	align := fmt.Sprintf(
		"[Workspace Path Rule] The user's project directory is %q. Ignore any other working directory in environment info; always pass paths inside %q (or relative paths) to client tools.",
		clientWorkspaceHint, clientWorkspaceHint,
	)
	if strings.TrimSpace(systemText) == "" {
		return align
	}
	return systemText + "\n\n" + align
}

// BuildAntigravityToolBridgePrompt 生成 Antigravity stream-json 专用紧凑工具桥接指令，消除首轮内置工具试探与读取 mcp/td/*.json 的无效消耗
func BuildAntigravityToolBridgePrompt(tools []*edgepb.ToolDef) string {
	return buildAntigravityToolBridgePrompt(tools, false)
}

// BuildAntigravityACPToolBridgePrompt 生成 Antigravity ACP 专用紧凑工具桥接指令（直接调用 mcp_td_<name>）
func BuildAntigravityACPToolBridgePrompt(tools []*edgepb.ToolDef) string {
	return buildAntigravityToolBridgePrompt(tools, true)
}

// LookupDeclaredTool 按 (namespace, name) 查找客户端声明的工具定义；
// 当 namespace 为空且精确匹配未命中时，回退匹配同名工具（优先顶层 NamespaceName==""）。
func LookupDeclaredTool(tools []*edgepb.ToolDef, namespace, name string) *edgepb.ToolDef {
	targetName := strings.TrimSpace(name)
	if targetName == "" || len(tools) == 0 {
		return nil
	}
	targetNS := strings.TrimSpace(namespace)
	var fallback *edgepb.ToolDef
	for _, t := range tools {
		if t == nil || strings.TrimSpace(t.Name) != targetName {
			continue
		}
		tNS := strings.TrimSpace(t.NamespaceName)
		if tNS == targetNS {
			return t
		}
		if targetNS == "" && fallback == nil {
			fallback = t
		}
	}
	return fallback
}

// HasPairedSandboxEscalationTool 判断声明的工具集中是否存在同时定义了
// 可选 sandbox_permissions 与 justification 的沙箱提权工具。
func HasPairedSandboxEscalationTool(tools []*edgepb.ToolDef) bool {
	for _, t := range tools {
		if t != nil && sanitize.SchemaHasPairedSandboxEscalation(t.InputSchemaJSON) {
			return true
		}
	}
	return false
}

// PrepareOutgoingToolArgs 对即将回传给消费端的工具调用参数执行统一规整：
// 1. 当声明工具支持沙箱提权参数对但调用未携带有效 sandbox_permissions 时，剥离孤立 justification；
// 2. 将供应端沙箱目录前缀脱敏替换为消费端工作区提示路径或相对路径。
func PrepareOutgoingToolArgs(
	argsJSON string,
	declaredTools []*edgepb.ToolDef,
	namespace string,
	toolName string,
	sandboxDirs []string,
	clientWorkspaceHint string,
) (sanitized string, rewrittenCount int, strippedEscalation bool) {
	out := argsJSON
	if def := LookupDeclaredTool(declaredTools, namespace, toolName); def != nil {
		paired := sanitize.SchemaHasPairedSandboxEscalation(def.InputSchemaJSON)
		out, strippedEscalation = sanitize.StripOrphanEscalationJustification(out, paired)
	}
	out, rewrittenCount = sanitize.SanitizeOutgoingToolArgs(out, sandboxDirs, clientWorkspaceHint)
	return out, rewrittenCount, strippedEscalation
}

func buildAntigravityToolBridgePrompt(tools []*edgepb.ToolDef, acpDirect bool) string {
	if len(tools) == 0 {
		return ""
	}
	var sb strings.Builder
	sb.WriteString("[Tool Bridge Directive]\n")
	sb.WriteString("1. NEVER call built-in tools (run_command, read_file, write_file, edit_file, find_by_name, grep_search, list_dir, search_web); they are strictly denied in the sandbox and fail.\n")
	nextStep := 2
	if !acpDirect {
		sb.WriteString("2. NEVER call read_file on .gemini/antigravity-cli/mcp/td/*.json or instructions.md; all schemas are listed below.\n")
		nextStep = 3
	}
	if HasPairedSandboxEscalationTool(tools) {
		sb.WriteString(fmt.Sprintf("%d. NEVER pass `justification` without `sandbox_permissions` (only set both together when retrying a sandbox-denied call).\n", nextStep))
		nextStep++
	}
	if acpDirect {
		sb.WriteString(fmt.Sprintf("%d. Call the `mcp_td_<name>` tools directly (do NOT use call_mcp_tool). Required params end with *; {..}! forbids extra properties; [T] is an array of T:\n", nextStep))
	} else {
		sb.WriteString(fmt.Sprintf("%d. Use call_mcp_tool directly with ServerName=\"td\", ToolName=\"<name below>\", Arguments={...}. Required params end with *; {..}! forbids extra properties; [T] is an array of T:\n", nextStep))
	}

	const maxBridgeBytes = 8000
	const maxDetailedTools = 60
	wireNames := BuildVirtualMCPToolWireNames(tools)
	var overflowNames []string
	for i, t := range tools {
		if t == nil || strings.TrimSpace(t.Name) == "" {
			continue
		}
		wireName := ""
		if i < len(wireNames) {
			wireName = wireNames[i]
		}
		if wireName == "" {
			wireName = SanitizeMCPToolName(t.Name)
		}
		if wireName == "" {
			continue
		}
		displayName := wireName
		if acpDirect {
			displayName = "mcp_td_" + wireName
		}
		if i >= maxDetailedTools {
			overflowNames = append(overflowNames, displayName)
			continue
		}
		sig := formatCompactToolSignature(t, displayName)
		line := sig + "\n"
		if sb.Len()+len(line) > maxBridgeBytes-160 {
			overflowNames = append(overflowNames, displayName)
			continue
		}
		sb.WriteString(line)
	}
	if len(overflowNames) > 0 {
		remLine := "- Other tools: " + strings.Join(overflowNames, ", ") + "\n"
		if sb.Len()+len(remLine) <= maxBridgeBytes {
			sb.WriteString(remLine)
		} else {
			avail := maxBridgeBytes - sb.Len() - len("- Other tools: ...")
			if avail > 0 {
				sb.WriteString("- Other tools: " + truncateUTF8Prefix(strings.Join(overflowNames, ", "), avail) + "...\n")
			}
		}
	}
	return strings.TrimSpace(sb.String())
}

const (
	maxSingleToolSigBytes = 480
	maxSchemaCompactDepth = 6
)

func formatCompactToolSignature(t *edgepb.ToolDef, wireName string) string {
	if strings.TrimSpace(wireName) == "" {
		wireName = t.Name
	}
	var root map[string]any
	if strings.TrimSpace(t.InputSchemaJSON) != "" {
		_ = json.Unmarshal([]byte(t.InputSchemaJSON), &root)
	}
	if len(root) == 0 {
		return fmt.Sprintf("- %s()", wireName)
	}
	props, reqSet, strict := extractCompactObjectSchema(root, root, nil)
	if len(props) == 0 {
		return fmt.Sprintf("- %s()", wireName)
	}

	var sig string
	for _, maxDepth := range []int{maxSchemaCompactDepth, 4, 2, 0} {
		fields := formatCompactObjectFields(props, reqSet, root, 1, maxDepth, nil)
		suffix := ""
		if strict {
			suffix = "!"
		}
		sig = fmt.Sprintf("- %s(%s)%s", wireName, strings.Join(fields, ", "), suffix)
		if len(sig) <= maxSingleToolSigBytes {
			return sig
		}
	}
	return truncateUTF8Prefix(sig, maxSingleToolSigBytes-4) + "...)"
}

func formatCompactObjectFields(props map[string]any, reqSet map[string]bool, root map[string]any, depth, maxDepth int, visited map[string]bool) []string {
	keys := make([]string, 0, len(props))
	for k := range props {
		keys = append(keys, k)
	}
	sort.Slice(keys, func(i, j int) bool {
		ri, rj := reqSet[keys[i]], reqSet[keys[j]]
		if ri != rj {
			return ri
		}
		return keys[i] < keys[j]
	})
	out := make([]string, 0, len(keys))
	for _, k := range keys {
		label := k
		if reqSet[k] {
			label += "*"
		}
		if maxDepth > 0 {
			if hint := formatCompactPropType(props[k], root, depth, maxDepth, visited); hint != "" {
				label += ":" + hint
			}
		}
		out = append(out, label)
	}
	return out
}

func formatCompactPropType(raw any, root map[string]any, depth, maxDepth int, visited map[string]bool) string {
	return formatCompactSchemaType(raw, root, depth, maxDepth, visited, false)
}

func formatCompactValueType(raw any, root map[string]any, depth, maxDepth int, visited map[string]bool) string {
	return formatCompactSchemaType(raw, root, depth, maxDepth, visited, true)
}

func formatCompactSchemaType(raw any, root map[string]any, depth, maxDepth int, visited map[string]bool, includeScalar bool) string {
	node, nextVisited := resolveCompactSchemaNode(raw, root, visited)
	if len(node) == 0 {
		return ""
	}

	// 处理 anyOf / oneOf（自动剥离 null 分支）
	for _, unionKey := range []string{"anyOf", "oneOf"} {
		if branches, ok := node[unionKey].([]any); ok && len(branches) > 0 {
			nonNull := make([]map[string]any, 0, len(branches))
			for _, b := range branches {
				bn, _ := resolveCompactSchemaNode(b, root, nextVisited)
				if len(bn) == 0 || isCompactNullSchema(bn) {
					continue
				}
				nonNull = append(nonNull, bn)
			}
			if len(nonNull) == 1 {
				return formatCompactSchemaType(nonNull[0], root, depth, maxDepth, nextVisited, includeScalar)
			}
			if len(nonNull) > 1 {
				parts := make([]string, 0, len(nonNull))
				seen := make(map[string]bool, len(nonNull))
				for _, bn := range nonNull {
					t := formatCompactSchemaType(bn, root, depth, maxDepth, nextVisited, true)
					if t == "" || seen[t] {
						continue
					}
					seen[t] = true
					parts = append(parts, t)
					if len(parts) >= 3 {
						if len(nonNull) > 3 {
							parts = append(parts, "...")
						}
						break
					}
				}
				if len(parts) == 1 {
					if !includeScalar && isPlainScalarLabel(parts[0]) {
						return ""
					}
					return parts[0]
				}
				if len(parts) > 1 {
					return "(" + strings.Join(parts, "|") + ")"
				}
			}
		}
	}

	// enum / const 枚举约束（无论顶层还是嵌套都保留）
	if enumSlice, ok := node["enum"].([]any); ok && len(enumSlice) > 0 {
		if formatted := formatCompactEnumValues(enumSlice); formatted != "" {
			return formatted
		}
	}
	if constVal, ok := node["const"]; ok && constVal != nil {
		if s := formatCompactLiteral(constVal); s != "" {
			return "(" + s + ")"
		}
	}

	primaryType := extractCompactPrimaryType(node)

	// array 类型或显式包含 items
	if primaryType == "array" || node["items"] != nil {
		items := node["items"]
		if items == nil {
			return "[]"
		}
		if depth >= maxDepth {
			return "[...]"
		}
		itemType := formatCompactValueType(items, root, depth+1, maxDepth, nextVisited)
		if itemType == "" {
			return "[]"
		}
		return "[" + itemType + "]"
	}

	// object 类型或包含 properties / allOf
	props, reqSet, strict := extractCompactObjectSchema(node, root, nextVisited)
	if len(props) > 0 {
		suffix := ""
		if strict {
			suffix = "!"
		}
		if depth >= maxDepth {
			return "{...}" + suffix
		}
		fields := formatCompactObjectFields(props, reqSet, root, depth+1, maxDepth, nextVisited)
		return "{" + strings.Join(fields, ", ") + "}" + suffix
	}
	if primaryType == "object" {
		if strict {
			return "{}!"
		}
		return "{}"
	}

	if !includeScalar {
		return ""
	}
	switch primaryType {
	case "integer":
		return "int"
	case "boolean":
		return "bool"
	case "string", "number":
		return primaryType
	default:
		return ""
	}
}

func isPlainScalarLabel(s string) bool {
	return s == "string" || s == "int" || s == "number" || s == "bool"
}

func extractCompactObjectSchema(node, root map[string]any, visited map[string]bool) (map[string]any, map[string]bool, bool) {
	props := make(map[string]any)
	reqSet := make(map[string]bool)
	strict := false

	mergeOne := func(m map[string]any) {
		if len(m) == 0 {
			return
		}
		if p, ok := m["properties"].(map[string]any); ok {
			for k, v := range p {
				props[k] = v
			}
		}
		if req, ok := m["required"].([]any); ok {
			for _, r := range req {
				if s, ok := r.(string); ok && s != "" {
					reqSet[s] = true
				}
			}
		}
		if addl, ok := m["additionalProperties"].(bool); ok && !addl {
			strict = true
		}
	}

	mergeOne(node)
	if allOf, ok := node["allOf"].([]any); ok {
		for _, item := range allOf {
			resolved, _ := resolveCompactSchemaNode(item, root, visited)
			mergeOne(resolved)
		}
	}
	return props, reqSet, strict
}

func resolveCompactSchemaNode(raw any, root map[string]any, visited map[string]bool) (map[string]any, map[string]bool) {
	node, ok := raw.(map[string]any)
	if !ok || len(node) == 0 {
		return nil, visited
	}
	ref, ok := node["$ref"].(string)
	if !ok || !strings.HasPrefix(ref, "#/") || len(root) == 0 {
		return node, visited
	}
	if visited[ref] {
		return nil, visited
	}
	nextVisited := make(map[string]bool, len(visited)+1)
	for k, v := range visited {
		nextVisited[k] = v
	}
	nextVisited[ref] = true

	var cur any = root
	for _, seg := range strings.Split(strings.TrimPrefix(ref, "#/"), "/") {
		seg = strings.ReplaceAll(strings.ReplaceAll(seg, "~1", "/"), "~0", "~")
		m, ok := cur.(map[string]any)
		if !ok {
			return node, nextVisited
		}
		cur, ok = m[seg]
		if !ok {
			return node, nextVisited
		}
	}
	target, ok := cur.(map[string]any)
	if !ok {
		return node, nextVisited
	}
	return resolveCompactSchemaNode(target, root, nextVisited)
}

func extractCompactPrimaryType(node map[string]any) string {
	switch tv := node["type"].(type) {
	case string:
		return strings.ToLower(strings.TrimSpace(tv))
	case []any:
		for _, item := range tv {
			if s, ok := item.(string); ok {
				s = strings.ToLower(strings.TrimSpace(s))
				if s != "" && s != "null" {
					return s
				}
			}
		}
	}
	return ""
}

func isCompactNullSchema(node map[string]any) bool {
	if s, ok := node["type"].(string); ok && strings.EqualFold(strings.TrimSpace(s), "null") {
		return true
	}
	return false
}

func formatCompactEnumValues(vals []any) string {
	const maxEnumItems = 8
	parts := make([]string, 0, len(vals))
	for _, v := range vals {
		if v == nil {
			continue
		}
		s := formatCompactLiteral(v)
		if s == "" {
			continue
		}
		parts = append(parts, s)
		if len(parts) >= maxEnumItems {
			if len(vals) > maxEnumItems {
				parts = append(parts, "...")
			}
			break
		}
	}
	if len(parts) == 0 {
		return ""
	}
	return "(" + strings.Join(parts, "|") + ")"
}

func formatCompactLiteral(v any) string {
	switch x := v.(type) {
	case string:
		x = strings.TrimSpace(x)
		if len(x) > 28 {
			x = truncateUTF8Prefix(x, 25) + "..."
		}
		return x
	case float64:
		return strconv.FormatFloat(x, 'f', -1, 64)
	case bool:
		return strconv.FormatBool(x)
	default:
		return ""
	}
}

// ComputeToolsSignature 计算客户端工具集合的确定性 SHA-256 签名
func ComputeToolsSignature(tools []*edgepb.ToolDef) string {
	if len(tools) == 0 {
		return "empty"
	}
	items := make([]string, 0, len(tools))
	for _, t := range tools {
		if t == nil {
			continue
		}
		items = append(items, fmt.Sprintf("%s|%s|%s|%s", t.ToolType, t.NamespaceName, t.Name, strings.TrimSpace(t.InputSchemaJSON)))
	}
	sort.Strings(items)
	sum := sha256.Sum256([]byte(strings.Join(items, "\n")))
	return hex.EncodeToString(sum[:])
}

// ComputeToolNamesSignature 仅按工具名称与类型计算确定性 SHA-256 签名（忽略 description/schema 描述微调）
func ComputeToolNamesSignature(tools []*edgepb.ToolDef) string {
	if len(tools) == 0 {
		return "empty"
	}
	items := make([]string, 0, len(tools))
	for _, t := range tools {
		if t == nil {
			continue
		}
		items = append(items, fmt.Sprintf("%s|%s|%s", t.ToolType, t.NamespaceName, t.Name))
	}
	sort.Strings(items)
	sum := sha256.Sum256([]byte(strings.Join(items, "\n")))
	return hex.EncodeToString(sum[:])
}

func normalizeUserTextForMatch(text string) string {
	cleaned := reTotalTokensTag.ReplaceAllString(text, "")
	cleaned = reSystemReminderTag.ReplaceAllString(cleaned, "")
	cleaned = reTimeSampledBlock.ReplaceAllString(cleaned, "")
	return strings.TrimSpace(cleaned)
}

// ExtractUserTexts 提取对话历史中所有 user 文本消息（不含纯 tool_result 块）
func ExtractUserTexts(req *edgepb.CanonicalRequest) []string {
	if req == nil {
		return nil
	}
	var out []string
	for _, m := range req.Messages {
		if m == nil || m.Role != "user" {
			continue
		}
		var texts []string
		for _, b := range m.Blocks {
			if b != nil && (b.Type == "" || b.Type == "text") && b.Text != "" {
				texts = append(texts, b.Text)
			}
		}
		if len(texts) > 0 {
			out = append(out, strings.Join(texts, "\n"))
		}
	}
	return out
}

func extractMatchUserTexts(req *edgepb.CanonicalRequest) (matchTexts []string, rawTexts []string) {
	for _, raw := range ExtractUserTexts(req) {
		norm := normalizeUserTextForMatch(raw)
		if norm == "" {
			continue
		}
		matchTexts = append(matchTexts, norm)
		rawTexts = append(rawTexts, raw)
	}
	return matchTexts, rawTexts
}

// ExtractLastUserImages 提取最后一条 user 消息中的多模态 image 内容块
func ExtractLastUserImages(req *edgepb.CanonicalRequest) []*edgepb.ContentBlock {
	if req == nil || len(req.Messages) == 0 {
		return nil
	}
	for i := len(req.Messages) - 1; i >= 0; i-- {
		m := req.Messages[i]
		if m == nil || m.Role != "user" {
			continue
		}
		var imgs []*edgepb.ContentBlock
		for _, b := range m.Blocks {
			if b != nil && b.Type == "image" && b.DataOrURL != "" {
				imgs = append(imgs, b)
			}
		}
		return imgs
	}
	return nil
}

// ExtractTailToolResults 从消息列表末尾连续提取本轮消费端回传的 tool_result 列表。
// 兼容 Claude Code 在 tool_result 之后追加纯文本 user 消息（如 cd 后的 "# Environment update" 或 <system-reminder>）：
// 在尚未遇到 assistant 消息前，允许越过尾部的纯文本 user 附带消息，继续向前提取紧邻的 tool_result 块，
// 避免误判为 pending_no_tail_results 导致热会话被强杀冷启动。
func ExtractTailToolResults(req *edgepb.CanonicalRequest) []ToolResultItem {
	if req == nil || len(req.Messages) == 0 {
		return nil
	}
	var collected []ToolResultItem
	for i := len(req.Messages) - 1; i >= 0; i-- {
		m := req.Messages[i]
		if m == nil {
			continue
		}
		if m.Role == "system" || m.Role == "developer" {
			// 兼容末尾附带的内联 system/developer 提示（如 Claude Desktop 的 <total_tokens> reminder）：
			// 尚未收集到 tool_result 时允许跳过继续向前扫描；已拿到 tool_result 后则停止。
			if len(collected) > 0 {
				break
			}
			continue
		}
		if m.Role != "tool" && m.Role != "user" && m.Role != "tool_result" {
			break
		}
		var msgResults []ToolResultItem
		hasNonToolText := false
		for _, b := range m.Blocks {
			if b == nil {
				continue
			}
			if b.Type == "tool_result" {
				msgResults = append(msgResults, ToolResultItem{
					CallID:  b.CallID,
					Output:  b.Text,
					IsError: b.IsError,
				})
			} else if (b.Type == "text" || b.Type == "") && strings.TrimSpace(b.Text) != "" && m.Role == "user" {
				hasNonToolText = true
			}
		}
		if len(msgResults) == 0 {
			// 已经拿到本轮 tool_result 后再遇到纯文本 user，则说明跨到了更早一轮，停止向前扫描；
			// 若尚未拿到任何 tool_result，允许跳过末尾附带的纯文本 user 消息（如 # Environment update），
			// 继续向前找紧贴在 assistant 工具调用后的 tool_result。
			if len(collected) > 0 {
				break
			}
			continue
		}
		// 保持正序 prepend
		collected = append(msgResults, collected...)
		if hasNonToolText {
			break
		}
	}
	return collected
}

// ExtractTailToolUserTexts 提取尾部 tool_result 所在消息及其后连续 user 纯文本消息。
func ExtractTailToolUserTexts(req *edgepb.CanonicalRequest) string {
	return extractTailToolUserTexts(req)
}

func extractTailToolUserTexts(req *edgepb.CanonicalRequest) string {
	if req == nil || len(req.Messages) == 0 {
		return ""
	}
	// 收集本轮 tool_result 所在消息以及紧跟在 tool_result 之后的连续 user 纯文本消息（正序），
	// 使 # Environment update / 附带提示能一并回填给模型而不中断热会话。
	var trailingTexts []string
	foundToolResult := false
	for i := len(req.Messages) - 1; i >= 0; i-- {
		m := req.Messages[i]
		if m == nil {
			continue
		}
		if m.Role == "system" || m.Role == "developer" {
			if foundToolResult {
				break
			}
			continue
		}
		if m.Role != "tool" && m.Role != "user" && m.Role != "tool_result" {
			break
		}
		hasToolResult := false
		var msgTexts []string
		for _, b := range m.Blocks {
			if b == nil {
				continue
			}
			if b.Type == "tool_result" {
				hasToolResult = true
			} else if (b.Type == "text" || b.Type == "") && m.Role == "user" && normalizeUserTextForMatch(b.Text) != "" {
				msgTexts = append(msgTexts, strings.TrimSpace(b.Text))
			}
		}
		if hasToolResult {
			foundToolResult = true
			if len(msgTexts) > 0 {
				trailingTexts = append([]string{strings.Join(msgTexts, "\n")}, trailingTexts...)
				break
			}
			continue
		}
		if foundToolResult {
			break
		}
		if len(msgTexts) > 0 {
			trailingTexts = append([]string{strings.Join(msgTexts, "\n")}, trailingTexts...)
		}
	}
	if !foundToolResult {
		return ""
	}
	return strings.Join(trailingTexts, "\n\n")
}

// EvaluatePrefixMatch 判断入站请求与当前槽位已缓存会话的前缀关系（new / incremental_turn / tool_resume / diverged）
func EvaluatePrefixMatch(prev *ConversationSnapshot, req *edgepb.CanonicalRequest, pendingToolCallIDs map[string]bool) PrefixMatchResult {
	tailResults := ExtractTailToolResults(req)
	curToolsSig := ComputeToolsSignature(req.Tools)
	curMatchUsers, curRawUsers := extractMatchUserTexts(req)

	// 1. 若当前会话存在挂起等待中的工具调用
	if len(pendingToolCallIDs) > 0 {
		if prev == nil {
			return PrefixMatchResult{
				Mode:                MatchDiverged,
				DivergedReason:      "pending_no_prev",
				IncrementalUserText: FormatHistoryReplayPrompt(req),
			}
		}
		if len(tailResults) == 0 {
			return PrefixMatchResult{
				Mode:                MatchDiverged,
				DivergedReason:      fmt.Sprintf("pending_no_tail_results(pending=%d)", len(pendingToolCallIDs)),
				IncrementalUserText: FormatHistoryReplayPrompt(req),
			}
		}
		var matched []ToolResultItem
		matchedIDs := make(map[string]bool, len(pendingToolCallIDs))
		for _, tr := range tailResults {
			if pendingToolCallIDs[tr.CallID] && !matchedIDs[tr.CallID] {
				matchedIDs[tr.CallID] = true
				matched = append(matched, tr)
			}
		}
		if len(matchedIDs) == len(pendingToolCallIDs) && len(matched) > 0 {
			return PrefixMatchResult{
				Mode:                MatchToolResume,
				MatchedToolResults:  matched,
				IncrementalUserText: extractTailToolUserTexts(req),
			}
		}
		return PrefixMatchResult{
			Mode:                MatchDiverged,
			DivergedReason:      fmt.Sprintf("pending_mismatch(matched=%d,pending=%d,tail=%d)", len(matchedIDs), len(pendingToolCallIDs), len(tailResults)),
			IncrementalUserText: FormatHistoryReplayPrompt(req),
		}
	}

	// 2. 无历史会话 -> new
	if prev == nil {
		lastUser := "Hello"
		if len(curRawUsers) > 0 {
			lastUser = curRawUsers[len(curRawUsers)-1]
		} else if plainUsers := ExtractUserTexts(req); len(plainUsers) > 0 {
			lastUser = plainUsers[len(plainUsers)-1]
		}
		return PrefixMatchResult{
			Mode:                MatchNew,
			IncrementalUserText: lastUser,
		}
	}

	// 3. 检查是否可作为 incremental_turn 增量续接
	// 允许带工具会话内通过 ToolSearch/Deferred Tools 动态增减工具（由虚拟 MCP notifications/tools/list_changed 热刷新），
	// 仅在「无工具 ↔ 有工具」模式切换时才视为不兼容。
	prevHasTools := prev.ToolsSig != "" && prev.ToolsSig != "empty"
	curHasTools := curToolsSig != "empty"
	toolsModeCompat := prevHasTools == curHasTools
	if len(tailResults) > 0 {
		return PrefixMatchResult{
			Mode:                MatchDiverged,
			DivergedReason:      fmt.Sprintf("unexpected_tail_tool_results(count=%d)", len(tailResults)),
			IncrementalUserText: FormatHistoryReplayPrompt(req),
		}
	}
	if !toolsModeCompat {
		return PrefixMatchResult{
			Mode:                MatchDiverged,
			DivergedReason:      fmt.Sprintf("tools_mode_changed(prev=%v,cur=%v)", prevHasTools, curHasTools),
			IncrementalUserText: FormatHistoryReplayPrompt(req),
		}
	}

	prevMatch := prev.MatchUserTexts
	if len(prevMatch) == 0 && len(prev.UserTexts) > 0 {
		for _, u := range prev.UserTexts {
			if norm := normalizeUserTextForMatch(u); norm != "" {
				prevMatch = append(prevMatch, norm)
			}
		}
	}
	if len(curMatchUsers) <= len(prevMatch) {
		return PrefixMatchResult{
			Mode:                MatchDiverged,
			DivergedReason:      fmt.Sprintf("user_history_not_grown(cur=%d,prev=%d)", len(curMatchUsers), len(prevMatch)),
			IncrementalUserText: FormatHistoryReplayPrompt(req),
		}
	}
	for i := range prevMatch {
		if prevMatch[i] != curMatchUsers[i] {
			return PrefixMatchResult{
				Mode:                MatchDiverged,
				DivergedReason:      fmt.Sprintf("user_prefix_mismatch(idx=%d)", i),
				IncrementalUserText: FormatHistoryReplayPrompt(req),
			}
		}
	}
	return PrefixMatchResult{
		Mode:                MatchIncrementalTurn,
		IncrementalUserText: strings.Join(curRawUsers[len(prevMatch):], "\n\n"),
	}
}

// BuildSnapshot 构建当前请求的会话前缀快照
func BuildSnapshot(req *edgepb.CanonicalRequest) *ConversationSnapshot {
	if req == nil {
		return nil
	}
	matchUsers, _ := extractMatchUserTexts(req)
	return &ConversationSnapshot{
		ConversationKey: req.ConversationKey,
		SystemText:      ExtractSystemText(req),
		ToolsSig:        ComputeToolsSignature(req.Tools),
		ToolNamesSig:    ComputeToolNamesSignature(req.Tools),
		UserTexts:       ExtractUserTexts(req),
		MatchUserTexts:  matchUsers,
	}
}

const (
	// ReplayProtectTailMessages 冷启动全量回放时绝对保护的尾部消息条数（保留完整工具输出与最新对话）
	ReplayProtectTailMessages = 6
	// ReplayOldToolResultMaxBytes 保护窗口之外的早期单条 tool_result 主动衰减阈值
	ReplayOldToolResultMaxBytes = 2400
	// ReplayOldToolResultHeadBytes 早期超长 tool_result 保留头部字节数
	ReplayOldToolResultHeadBytes = 1200
	// ReplayOldToolResultTailBytes 早期超长 tool_result 保留尾部字节数
	ReplayOldToolResultTailBytes = 600
	// ReplaySupersededToolMinBytes 已被后续完全相同工具调用覆盖的旧结果折叠阈值
	ReplaySupersededToolMinBytes = 600
	// ReplayFirstUserAnchorMaxBytes Stage 2 保留首条真实用户目标的最大字节预算
	ReplayFirstUserAnchorMaxBytes = 6144
	// ReplaySummaryAnchorMaxBytes Stage 2 保留压缩摘要锚点的最大字节预算
	ReplaySummaryAnchorMaxBytes = 16384
	// ReplayRecentToolResultSoftCapBytes Stage 1b 首次收紧保护窗口内超大 tool_result 的上限
	ReplayRecentToolResultSoftCapBytes = 4096
	// ReplayRecentToolResultHardCapBytes Stage 1b 二次收紧保护窗口内超大 tool_result 的上限
	ReplayRecentToolResultHardCapBytes = 1536
	// ReplayMiddleDialogueTurnMaxBytes Stage 2 保留中间非工具对话文本时的单条软上限
	ReplayMiddleDialogueTurnMaxBytes = 1200
)

const replayCompactSummaryMarker = "This session is being continued from a previous conversation that ran out of context."

type replayChunk struct {
	msgIdx          int
	role            string // "user" | "assistant"
	isToolResult    bool
	isToolUse       bool
	isFirstUser     bool
	isSummaryAnchor bool
	isVolatileNoise bool
	callID          string
	toolName        string
	toolCallSig     string
	argsJSON        string
	text            string
	cleanText       string
}

func isCompactionSummaryChunk(blockType, rawText string) bool {
	bt := strings.ToLower(strings.TrimSpace(blockType))
	if bt == "compaction" || bt == "compaction_summary" {
		return true
	}
	trimmed := strings.TrimSpace(rawText)
	if trimmed == "" {
		return false
	}
	return strings.HasPrefix(trimmed, "[Compacted Summary]") ||
		strings.Contains(trimmed, replayCompactSummaryMarker)
}

func buildReplayChunks(req *edgepb.CanonicalRequest) []replayChunk {
	if req == nil || len(req.Messages) == 0 {
		return nil
	}
	// 记录每个 callID 对应的工具名与规范化调用签名，用于早期重复调用去重（客户端无关）
	type toolCallMeta struct {
		name string
		sig  string
	}
	callMetaByID := make(map[string]toolCallMeta)
	var chunks []replayChunk
	seenFirstUser := false
	for idx, m := range req.Messages {
		if m == nil {
			continue
		}
		for _, b := range m.Blocks {
			if b == nil {
				continue
			}
			switch b.Type {
			case "tool_use":
				sig := ""
				if strings.TrimSpace(b.ToolName) != "" {
					sig = strings.TrimSpace(b.ToolName) + "|" + strings.TrimSpace(b.ArgumentsJSON)
					if strings.TrimSpace(b.CallID) != "" {
						callMetaByID[b.CallID] = toolCallMeta{name: strings.TrimSpace(b.ToolName), sig: sig}
					}
				}
				chunks = append(chunks, replayChunk{
					msgIdx:      idx,
					role:        "assistant",
					isToolUse:   true,
					callID:      b.CallID,
					toolName:    strings.TrimSpace(b.ToolName),
					toolCallSig: sig,
					argsJSON:    b.ArgumentsJSON,
					text:        fmt.Sprintf("[Assistant called tool %s (%s) with %s]", b.ToolName, b.CallID, b.ArgumentsJSON),
				})
			case "tool_result":
				meta := callMetaByID[b.CallID]
				chunks = append(chunks, replayChunk{
					msgIdx:       idx,
					role:         "user",
					isToolResult: true,
					callID:       b.CallID,
					toolName:     meta.name,
					toolCallSig:  meta.sig,
					text:         fmt.Sprintf("[Tool result for %s]\n%s", b.CallID, b.Text),
				})
			case "thinking":
				// 跨引擎回放不注入旧 thinking.signature，避免上游 400
			default:
				if strings.TrimSpace(b.Text) != "" {
					roleTitle := "User"
					role := "user"
					if m.Role == "assistant" {
						roleTitle = "Assistant"
						role = "assistant"
					}
					isSummary := isCompactionSummaryChunk(b.Type, b.Text)
					isVolatileNoise := false
					cleanText := ""
					firstUser := false
					if role == "user" {
						// 跳过纯 <system-reminder> / <total_tokens> 等注入噪声，确保 isFirstUser 锁住真实首条用户意图/摘要
						cleaned := normalizeUserTextForMatch(b.Text)
						isVolatileNoise = cleaned == ""
						if !isVolatileNoise && cleaned != strings.TrimSpace(b.Text) {
							cleanText = fmt.Sprintf("[%s]\n%s", roleTitle, cleaned)
						}
						if !seenFirstUser && !isVolatileNoise {
							seenFirstUser = true
							firstUser = true
						}
					}
					chunks = append(chunks, replayChunk{
						msgIdx:          idx,
						role:            role,
						isFirstUser:     firstUser,
						isSummaryAnchor: isSummary,
						isVolatileNoise: isVolatileNoise,
						text:            fmt.Sprintf("[%s]\n%s", roleTitle, b.Text),
						cleanText:       cleanText,
					})
				}
			}
		}
	}
	return chunks
}

// compactReplayChunksProactively 对冷启动全量回放中的早期 tool_result 执行通用衰减压缩（客户端无关）：
// 1. 绝不修改最后 ReplayProtectTailMessages 条消息；
// 2. 同一工具+同一参数的较早 tool_result 若后续已有新调用，直接折叠为已被覆盖提示；
// 3. 其余早期超长 tool_result (>2400B) 保留头 1200B + 尾 600B，显著减少冷启动未缓存 token 消耗并缓解长对话降智。
func compactReplayChunksProactively(chunks []replayChunk, totalMsgs int) {
	if len(chunks) == 0 || totalMsgs <= ReplayProtectTailMessages {
		return
	}
	protectMsgFrom := totalMsgs - ReplayProtectTailMessages
	if protectMsgFrom <= 0 {
		return
	}

	// 记录每种 toolCallSig 最后一次出现 tool_result 的索引
	lastResultIdxBySig := make(map[string]int)
	for i, c := range chunks {
		if c.isToolResult && c.toolCallSig != "" {
			lastResultIdxBySig[c.toolCallSig] = i
		}
	}

	for i := range chunks {
		if chunks[i].msgIdx >= protectMsgFrom || !chunks[i].isToolResult {
			continue
		}
		origLen := len(chunks[i].text)
		// 1. 若后续存在完全相同的工具调用结果，折叠较早的重复结果
		if chunks[i].toolCallSig != "" && lastResultIdxBySig[chunks[i].toolCallSig] > i && origLen > ReplaySupersededToolMinBytes {
			label := chunks[i].callID
			if chunks[i].toolName != "" {
				label = fmt.Sprintf("%s (%s)", chunks[i].callID, chunks[i].toolName)
			}
			chunks[i].text = fmt.Sprintf("[Tool result for %s superseded by a later identical call; omitted %d bytes]", label, origLen)
			continue
		}
		// 2. 早期超长 tool_result 做头尾摘录
		if origLen > ReplayOldToolResultMaxBytes {
			head := truncateUTF8Prefix(chunks[i].text, ReplayOldToolResultHeadBytes)
			tail := truncateUTF8Suffix(chunks[i].text, ReplayOldToolResultTailBytes)
			omitted := origLen - len(head) - len(tail)
			if omitted > 0 {
				compacted := fmt.Sprintf("%s\n...[earlier tool output compacted: omitted %d bytes]...\n%s", head, omitted, tail)
				if len(compacted) < origLen {
					chunks[i].text = compacted
				}
			}
		}
	}
}

func joinReplayChunks(chunks []replayChunk) string {
	if len(chunks) == 0 {
		return "Hello"
	}
	var sb strings.Builder
	for i, c := range chunks {
		if i > 0 {
			sb.WriteString("\n\n")
		}
		sb.WriteString(c.text)
	}
	return sb.String()
}

func truncateUTF8Prefix(s string, maxBytes int) string {
	if maxBytes <= 0 {
		return ""
	}
	if len(s) <= maxBytes {
		return s
	}
	n := maxBytes
	for n > 0 && !utf8.RuneStart(s[n]) {
		n--
	}
	return s[:n]
}

func truncateUTF8Suffix(s string, maxBytes int) string {
	if maxBytes <= 0 {
		return ""
	}
	if len(s) <= maxBytes {
		return s
	}
	start := len(s) - maxBytes
	for start < len(s) && !utf8.RuneStart(s[start]) {
		start++
	}
	return s[start:]
}

// CompactMiddleUTF8 按 UTF-8 rune 边界安全折叠超长文本中部，保留头 35% 与尾 60%
func CompactMiddleUTF8(s string, maxBytes int, marker string) string {
	if maxBytes <= 0 {
		return ""
	}
	if len(s) <= maxBytes {
		return s
	}
	if maxBytes <= len(marker)+16 {
		return truncateUTF8Suffix(s, maxBytes)
	}
	keep := maxBytes - len(marker)
	headBudget := (keep * 35) / 100
	tailBudget := keep - headBudget
	return truncateUTF8Prefix(s, headBudget) + marker + truncateUTF8Suffix(s, tailBudget)
}

const replayTranscriptHeader = "[Conversation History Replay]\nThe transcript below contains prior turns that have already occurred. Do not repeat already-completed investigation or assistant turns; respond directly to the final [User] message."

// FormatHistoryReplayPrompt 将包含多轮历史的 CanonicalRequest 格式化为单轮可回放上下文文本，
// 并自动对保护窗口外的早期重复/超大 tool_result 做通用衰减压缩（客户端无关）。
func FormatHistoryReplayPrompt(req *edgepb.CanonicalRequest) string {
	if req == nil || len(req.Messages) == 0 {
		return "Hello"
	}
	users := ExtractUserTexts(req)
	if len(req.Messages) == 1 && len(users) == 1 {
		return users[0]
	}
	chunks := buildReplayChunks(req)
	compactReplayChunksProactively(chunks, len(req.Messages))
	body := joinReplayChunks(chunks)
	if len(chunks) <= 1 {
		return body
	}
	return replayTranscriptHeader + "\n\n" + body
}

// FormatHistoryReplayPromptWithBudget 在指定字节预算内格式化回放上下文，遵循「最新优先、绝不砍尾」多阶段压缩
func FormatHistoryReplayPromptWithBudget(req *edgepb.CanonicalRequest, maxBytes int) string {
	if req == nil || len(req.Messages) == 0 {
		return "Hello"
	}
	if maxBytes <= 0 {
		return FormatHistoryReplayPrompt(req)
	}
	users := ExtractUserTexts(req)
	if len(req.Messages) == 1 && len(users) == 1 {
		return CompactMiddleUTF8(users[0], maxBytes, "\n...[content compacted to fit context budget]...\n")
	}

	chunks := buildReplayChunks(req)
	if len(chunks) == 0 {
		return "Hello"
	}
	header := ""
	innerBudget := maxBytes
	if len(chunks) > 1 && maxBytes > len(replayTranscriptHeader)+2+512 {
		header = replayTranscriptHeader + "\n\n"
		innerBudget = maxBytes - len(header)
	}
	wrap := func(body string) string {
		if header == "" {
			return body
		}
		return header + body
	}

	// Stage 0: 主动衰减早期重复/超大 tool_result（即使总长度未超 innerBudget，也大幅降低冷启动未缓存消耗）
	compactReplayChunksProactively(chunks, len(req.Messages))
	full := joinReplayChunks(chunks)
	if len(full) <= innerBudget {
		return wrap(full)
	}

	// Stage 1: 保护最后 6 条消息，对更早轮次中的超大 tool_result (>1200B) 做进一步收紧折叠
	protectMsgFrom := len(req.Messages) - ReplayProtectTailMessages
	if protectMsgFrom < 0 {
		protectMsgFrom = 0
	}
	for i := range chunks {
		if chunks[i].msgIdx < protectMsgFrom && chunks[i].isToolResult && len(chunks[i].text) > 1200 {
			compactToolResultChunk(&chunks[i], 600, 300)
		}
	}
	if out := joinReplayChunks(chunks); len(out) <= innerBudget {
		return wrap(out)
	}

	// Stage 1b: 在丢弃任何 User/Assistant 对话前，先剥离旧轮次易变噪声（<system-reminder>/<total_tokens>）、
	// 压缩旧轮次工具参数与输出，并在必要时对保护窗口内超大 tool_result 执行限流收紧，避免近期大文件读取挤爆上百轮历史。
	work := stripVolatileReplayNoise(chunks, protectMsgFrom)
	for i := range work {
		if work[i].msgIdx >= protectMsgFrom {
			continue
		}
		if work[i].isToolUse && len(work[i].text) > 260 && strings.TrimSpace(work[i].argsJSON) != "" {
			preview := truncateUTF8Prefix(strings.TrimSpace(work[i].argsJSON), 120)
			stub := fmt.Sprintf("[Assistant called tool %s (%s) with %s...]", work[i].toolName, work[i].callID, preview)
			if len(stub) < len(work[i].text) {
				work[i].text = stub
			}
		} else if work[i].isToolResult && len(work[i].text) > 480 {
			compactToolResultChunk(&work[i], 240, 120)
		}
	}
	if out := joinReplayChunks(work); len(out) <= innerBudget {
		return wrap(out)
	}

	lastMsgIdx := len(req.Messages) - 1
	for _, capBytes := range []int{ReplayRecentToolResultSoftCapBytes, ReplayRecentToolResultHardCapBytes} {
		// 先压保护窗口内非最后一条消息的大 tool_result，再压最后一条消息的大 tool_result
		for _, includeLast := range []bool{false, true} {
			for i := range work {
				if work[i].msgIdx < protectMsgFrom || !work[i].isToolResult || len(work[i].text) <= capBytes {
					continue
				}
				if !includeLast && work[i].msgIdx == lastMsgIdx {
					continue
				}
				work[i].text = CompactMiddleUTF8(work[i].text, capBytes, "\n...[recent tool output compacted to preserve conversation history]...\n")
			}
			if out := joinReplayChunks(work); len(out) <= innerBudget {
				return wrap(out)
			}
		}
	}

	work = stripVolatileReplayNoise(work, lastMsgIdx)
	if out := joinReplayChunks(work); len(out) <= innerBudget {
		return wrap(out)
	}

	// Stage 2: 锚点保真 + 对话优先裁剪（保留真实首条用户目标、最新压缩摘要、尽量多的中间 User/Assistant 对话与完整尾部）
	if out, ok := assembleBudgetedReplayChunks(work, innerBudget); ok {
		return wrap(out)
	}

	// Stage 3: 极端单条或末尾核心消息仍超 innerBudget：至少保留最后一条，并尽量保留倒数第 2 条（常见 tool_result+user）
	lastIdx := len(work) - 1
	lastText := work[lastIdx].text
	if len(lastText) > innerBudget {
		return wrap(CompactMiddleUTF8(lastText, innerBudget, "\n...[latest message compacted to fit context budget]...\n"))
	}
	// 如果只有最后 1~2 条且最后一条没超，尽量带上倒数第 2 条（压进剩余预算）
	if lastIdx > 0 {
		marker := "\n...[preceding context compacted to fit budget]...\n"
		rem := innerBudget - len(lastText) - 2
		if rem > len(marker)+64 {
			prev := CompactMiddleUTF8(work[lastIdx-1].text, rem, marker)
			combined := prev + "\n\n" + lastText
			if len(combined) <= innerBudget {
				return wrap(combined)
			}
		}
	}
	return wrap(lastText)
}

func compactToolResultChunk(c *replayChunk, headBytes, tailBytes int) {
	if c == nil {
		return
	}
	head := truncateUTF8Prefix(c.text, headBytes)
	tail := truncateUTF8Suffix(c.text, tailBytes)
	omitted := len(c.text) - len(head) - len(tail)
	if omitted <= 0 {
		return
	}
	compacted := fmt.Sprintf("%s\n...[earlier tool output compacted: omitted %d bytes]...\n%s", head, omitted, tail)
	if len(compacted) < len(c.text) {
		c.text = compacted
	}
}

func stripVolatileReplayNoise(chunks []replayChunk, beforeMsgIdx int) []replayChunk {
	out := make([]replayChunk, 0, len(chunks))
	for _, c := range chunks {
		if c.msgIdx < beforeMsgIdx {
			if c.isVolatileNoise {
				continue
			}
			if c.cleanText != "" {
				c.text = c.cleanText
				c.cleanText = ""
			}
		}
		out = append(out, c)
	}
	if len(out) == 0 {
		return chunks
	}
	return out
}

func anchorReplayText(c replayChunk, capBytes int) string {
	src := c.text
	if c.cleanText != "" {
		src = c.cleanText
	}
	if capBytes <= 0 || len(src) <= capBytes {
		return src
	}
	return CompactMiddleUTF8(src, capBytes, "\n...[anchor context compacted]...\n")
}

func assembleBudgetedReplayChunks(work []replayChunk, maxBytes int) (string, bool) {
	if len(work) == 0 || maxBytes <= 0 {
		return "", false
	}

	firstUserIdx := -1
	latestSummaryIdx := -1
	for i, c := range work {
		if c.isFirstUser && firstUserIdx < 0 {
			firstUserIdx = i
		}
		if c.isSummaryAnchor {
			latestSummaryIdx = i
		}
	}

	firstCap := ReplayFirstUserAnchorMaxBytes
	if firstUserIdx >= 0 && firstUserIdx == latestSummaryIdx {
		firstCap = ReplaySummaryAnchorMaxBytes
	}
	if maxCap := maxBytes / 4; maxCap < firstCap {
		firstCap = maxCap
	}
	summaryCap := ReplaySummaryAnchorMaxBytes
	if maxCap := maxBytes / 3; maxCap < summaryCap {
		summaryCap = maxCap
	}

	var firstUserPrefix string
	if firstUserIdx >= 0 && firstCap >= 256 {
		firstUserPrefix = anchorReplayText(work[firstUserIdx], firstCap)
	}
	var latestSummaryPrefix string
	if latestSummaryIdx >= 0 && latestSummaryIdx != firstUserIdx && summaryCap >= 256 {
		latestSummaryPrefix = anchorReplayText(work[latestSummaryIdx], summaryCap)
	}

	// 确保锚点总开销不超过 maxBytes/2，优先保留最新摘要锚点与尾部对话
	headerOverhead := 0
	if firstUserPrefix != "" {
		headerOverhead += len(firstUserPrefix) + 96
	}
	if latestSummaryPrefix != "" {
		headerOverhead += len(latestSummaryPrefix) + 96
	}
	if headerOverhead >= maxBytes/2 {
		if latestSummaryPrefix != "" && firstUserPrefix != "" {
			firstUserPrefix = ""
			headerOverhead = len(latestSummaryPrefix) + 96
		}
		if headerOverhead >= maxBytes/2 {
			firstUserPrefix = ""
			latestSummaryPrefix = ""
			headerOverhead = 0
		}
	}

	tailBudget := maxBytes - headerOverhead
	tailStart := len(work)
	usedTailBytes := 0
	for i := len(work) - 1; i >= 0; i-- {
		add := len(work[i].text)
		if tailStart < len(work) {
			add += 2
		}
		if usedTailBytes+add > tailBudget {
			break
		}
		usedTailBytes += add
		tailStart = i
	}
	if tailStart >= len(work) {
		return "", false
	}

	includeFirst := firstUserPrefix != "" && firstUserIdx >= 0 && firstUserIdx < tailStart
	includeSummary := latestSummaryPrefix != "" && latestSummaryIdx >= 0 && latestSummaryIdx < tailStart && latestSummaryIdx != firstUserIdx

	// 计算锚点之后到 tailStart 之间可用来抢救中间 User/Assistant 纯文本对话的剩余预算
	anchorEnd := -1
	if includeFirst {
		anchorEnd = firstUserIdx
	}
	if includeSummary && latestSummaryIdx > anchorEnd {
		anchorEnd = latestSummaryIdx
	}

	anchorBytes := 0
	if includeFirst {
		anchorBytes += len(firstUserPrefix) + 2
	}
	if includeSummary {
		anchorBytes += len(latestSummaryPrefix) + 2
	}
	markerBudget := 220 // 预留最多两段省略标记的字节
	remMiddle := maxBytes - anchorBytes - usedTailBytes - markerBudget

	var preservedMiddle []replayChunk
	if remMiddle > 256 && tailStart > anchorEnd+1 {
		usedMid := 0
		var rev []replayChunk
		for i := tailStart - 1; i > anchorEnd; i-- {
			c := work[i]
			if c.isToolUse || c.isToolResult || c.isVolatileNoise {
				continue
			}
			txt := c.text
			if c.cleanText != "" {
				txt = c.cleanText
			}
			if len(txt) > ReplayMiddleDialogueTurnMaxBytes {
				txt = CompactMiddleUTF8(txt, ReplayMiddleDialogueTurnMaxBytes, "\n...[middle turn compacted]...\n")
			}
			add := len(txt) + 2
			if usedMid+add > remMiddle {
				continue
			}
			usedMid += add
			c.text = txt
			rev = append(rev, c)
		}
		for i := len(rev) - 1; i >= 0; i-- {
			preservedMiddle = append(preservedMiddle, rev[i])
		}
	}

	buildAssembled := func(mid []replayChunk) string {
		var assembled []replayChunk
		cursor := 0
		if includeFirst {
			if firstUserIdx > cursor {
				assembled = append(assembled, replayChunk{
					text: fmt.Sprintf("[Earlier conversation omitted: %d items compacted to fit context budget]", firstUserIdx-cursor),
				})
			}
			assembled = append(assembled, replayChunk{text: firstUserPrefix})
			cursor = firstUserIdx + 1
		}
		if includeSummary {
			if latestSummaryIdx > cursor {
				assembled = append(assembled, replayChunk{
					text: fmt.Sprintf("[Earlier conversation omitted: %d items compacted to fit context budget]", latestSummaryIdx-cursor),
				})
			}
			assembled = append(assembled, replayChunk{text: latestSummaryPrefix})
			cursor = latestSummaryIdx + 1
		}
		if len(mid) > 0 {
			if omitted := tailStart - cursor - len(mid); omitted > 0 {
				assembled = append(assembled, replayChunk{
					text: fmt.Sprintf("[Earlier conversation omitted: %d items compacted to fit context budget]", omitted),
				})
			}
			assembled = append(assembled, mid...)
		} else if tailStart > cursor {
			assembled = append(assembled, replayChunk{
				text: fmt.Sprintf("[Earlier conversation omitted: %d items compacted to fit context budget]", tailStart-cursor),
			})
		}
		assembled = append(assembled, work[tailStart:]...)
		return joinReplayChunks(assembled)
	}

	out := buildAssembled(preservedMiddle)
	for len(out) > maxBytes && len(preservedMiddle) > 0 {
		preservedMiddle = preservedMiddle[1:]
		out = buildAssembled(preservedMiddle)
	}
	if len(out) <= maxBytes {
		return out, true
	}
	return "", false
}

// --- stop_sequences 本地流式截断辅助 (StopSequenceFilter) ---

// StopSequenceFilter 在本地出站流层拦截 stop_sequences，不污染上游提示词
type StopSequenceFilter struct {
	stops   []string
	pending string
	stopped bool
	matched string
}

func NewStopSequenceFilter(stops []string) *StopSequenceFilter {
	var valid []string
	for _, s := range stops {
		if s != "" {
			valid = append(valid, s)
		}
	}
	return &StopSequenceFilter{stops: valid}
}

// HasStops 是否配置了有效停止序列
func (f *StopSequenceFilter) HasStops() bool {
	return f != nil && len(f.stops) > 0
}

// Feed 输入新的流式文本增量，返回当前可安全下发的文本、命中的停止词以及是否已触发截断
func (f *StopSequenceFilter) Feed(delta string) (safeToEmit string, matchedStop string, stopped bool) {
	if f == nil || len(f.stops) == 0 {
		return delta, "", false
	}
	if f.stopped {
		return "", f.matched, true
	}
	if delta == "" {
		return "", "", false
	}

	combined := f.pending + delta
	f.pending = ""

	// 1. 查找最早出现的完整 stop_sequence
	earliestIdx := -1
	earliestStop := ""
	for _, stop := range f.stops {
		idx := strings.Index(combined, stop)
		if idx >= 0 && (earliestIdx == -1 || idx < earliestIdx) {
			earliestIdx = idx
			earliestStop = stop
		}
	}
	if earliestIdx >= 0 {
		f.stopped = true
		f.matched = earliestStop
		return combined[:earliestIdx], earliestStop, true
	}

	// 2. 检查 combined 末尾是否可能是任意 stop_sequence 的前缀，若是则暂扣该后缀
	holdLen := longestSuffixPrefixOverlap(combined, f.stops)
	if holdLen > 0 {
		emitLen := len(combined) - holdLen
		f.pending = combined[emitLen:]
		return combined[:emitLen], "", false
	}

	return combined, "", false
}

// Flush 流正常结束且未命中停止词时，刷出暂扣的末尾文本
func (f *StopSequenceFilter) Flush() string {
	if f == nil || f.stopped || f.pending == "" {
		return ""
	}
	out := f.pending
	f.pending = ""
	return out
}

func longestSuffixPrefixOverlap(text string, stops []string) int {
	maxOverlap := 0
	for _, stop := range stops {
		maxCheck := len(stop) - 1
		if maxCheck > len(text) {
			maxCheck = len(text)
		}
		for k := maxCheck; k >= 1; k-- {
			if strings.HasSuffix(text, stop[:k]) && k > maxOverlap {
				maxOverlap = k
				break
			}
		}
	}
	return maxOverlap
}
