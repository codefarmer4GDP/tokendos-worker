package engine

import (
	"fmt"
	"regexp"
	"strings"

	edgepb "github.com/codefarmer4GDP/tokendos-worker/internal/proto"
)

const (
	// SidecarMaxTranscriptHeadBytes 旁路大块/对话回放裁剪时保留的开头（原始目标）字节上限
	SidecarMaxTranscriptHeadBytes = 1500
	// SidecarMaxTranscriptTailBytes 旁路大块/对话回放裁剪时保留的结尾（最近动作/待判上下文）字节上限
	SidecarMaxTranscriptTailBytes = 8000
	// SidecarMaxSystemBytes 旁路请求系统指令软上限
	SidecarMaxSystemBytes = 12000

	// SidecarSummaryMinTotalBytes 触发无工具多轮摘要压缩的最小总输入字节阈值
	SidecarSummaryMinTotalBytes = 8000
	// SidecarSummaryMaxSystemBytes 多轮短输出摘要请求的 system 软上限
	SidecarSummaryMaxSystemBytes = 4000
	// SidecarSummaryMaxTaskBytes 多轮摘要保留初始任务目标字节上限
	SidecarSummaryMaxTaskBytes = 800
	// SidecarSummaryMaxRecentSteps 多轮摘要保留最近工具步数
	SidecarSummaryMaxRecentSteps = 6
	// SidecarSummaryMaxStepArgBytes 多轮摘要单步参数摘要上限
	SidecarSummaryMaxStepArgBytes = 160
	// SidecarSummaryMaxRecentTexts 多轮摘要保留最近非工具对话文本条数
	SidecarSummaryMaxRecentTexts = 2
	// SidecarSummaryMaxRecentTextBytes 多轮摘要单条最近对话文本上限
	SidecarSummaryMaxRecentTextBytes = 800

	// SidecarLargeMinTotalBytes 触发大块无工具旁路压窗的最小输入字节阈值
	SidecarLargeMinTotalBytes = 16000
	// SidecarLargeTagMinInnerBytes 结构化回放标签内部触发折叠的最小字节数
	SidecarLargeTagMinInnerBytes = 10000
	// SidecarSmallMaxTokensLimit 通用短输出摘要/标题/标签任务的 max_tokens 阈值
	SidecarSmallMaxTokensLimit = 512
	// SidecarClassifierMaxTokensLimit 通用分类/审核/路由任务的 max_tokens 阈值
	SidecarClassifierMaxTokensLimit = 1024

	// 兼容旧常量命名
	SecurityMonitorMaxTranscriptHeadBytes = SidecarMaxTranscriptHeadBytes
	SecurityMonitorMaxTranscriptTailBytes = SidecarMaxTranscriptTailBytes
	SecurityMonitorMaxSystemBytes         = SidecarMaxSystemBytes
	AgentSummaryMaxTaskBytes              = SidecarSummaryMaxTaskBytes
	AgentSummaryMaxRecentSteps            = SidecarSummaryMaxRecentSteps
	AgentSummaryMaxStepArgBytes           = SidecarSummaryMaxStepArgBytes
)

var (
	// reVolatileSystemHeaderLine 剥离各客户端/SDK 注入的逐轮易变元数据头行（无推理价值，白耗 token 且破坏缓存前缀）
	reVolatileSystemHeaderLine = regexp.MustCompile(`(?im)^\s*(?:x-anthropic-billing-header|x-request-id|request-id|x-trace-id|trace-id):[^\n]*\n?`)
	reVolatileTimeSampledBlock = regexp.MustCompile(`(?im)^[ \t]*Time sampled while preparing[^\r\n]*(?:\r?\n[ \t]*(?:Browser time zone for this request:|Elapsed since the preceding )[^\r\n]*)*\r?\n?`)
	reExcessNewlines           = regexp.MustCompile(`\n{3,}`)

	// structuredTranscriptTags 各类 Agent 客户端常用于包裹对话回放/审核上下文的 XML 风格标签
	structuredTranscriptTags = []string{
		"transcript",
		"conversation",
		"chat_history",
		"history",
		"session_transcript",
		"agent_transcript",
	}
)

// StripVolatileSystemLines 从下发给上游引擎的系统提示词中剥离跨轮易变元数据头行与冗余空行（全客户端通用）。
func StripVolatileSystemLines(sysText string) string {
	if strings.TrimSpace(sysText) == "" {
		return ""
	}
	cleaned := reVolatileSystemHeaderLine.ReplaceAllString(sysText, "")
	cleaned = reVolatileTimeSampledBlock.ReplaceAllString(cleaned, "")
	cleaned = reExcessNewlines.ReplaceAllString(cleaned, "\n\n")
	return strings.TrimSpace(cleaned)
}

// StripVolatileBillingHeaders 保留兼容别名，内部委托通用的 StripVolatileSystemLines。
func StripVolatileBillingHeaders(sysText string) string {
	return StripVolatileSystemLines(sysText)
}

// ── Layer 4: 极薄声明式零消耗短路规则表 ──

// ShortCircuitResult 命中零消耗本地短路时的返回结果
type ShortCircuitResult struct {
	RuleName   string
	StopReason string
}

// ShortCircuitRule 声明式零消耗短路规则（仅用于客户端明确允许空响应的纯 UI 装饰探针）
type ShortCircuitRule struct {
	Name       string
	StopReason string
	Match      func(req *edgepb.CanonicalRequest) bool
}

var defaultShortCircuitRules = []ShortCircuitRule{
	{
		Name:       "claude_prompt_suggestion",
		StopReason: "end_turn",
		Match:      IsClaudePromptSuggestion,
	},
}

// MatchShortCircuit 按声明式规则表检查请求是否可安全零消耗短路返回空响应。
func MatchShortCircuit(req *edgepb.CanonicalRequest) (ShortCircuitResult, bool) {
	if req == nil {
		return ShortCircuitResult{}, false
	}
	for _, rule := range defaultShortCircuitRules {
		if rule.Match != nil && rule.Match(req) {
			stopReason := rule.StopReason
			if stopReason == "" {
				stopReason = "end_turn"
			}
			return ShortCircuitResult{
				RuleName:   rule.Name,
				StopReason: stopReason,
			}, true
		}
	}
	return ShortCircuitResult{}, false
}

// IsClaudePromptSuggestion 检测 Claude Code 在每轮结束后自动附带的输入框联想请求。
// 模板明确允许空回复，本地直接返回空响应可彻底避免消耗上游额度并防止污染主会话历史。
func IsClaudePromptSuggestion(req *edgepb.CanonicalRequest) bool {
	if req == nil || len(req.Messages) == 0 {
		return false
	}
	last := req.Messages[len(req.Messages)-1]
	if last == nil || last.Role != "user" {
		return false
	}
	lastText := lastTextBlock(last)
	if lastText == "" {
		return false
	}
	trimmed := strings.TrimSpace(lastText)
	return strings.HasPrefix(trimmed, "[SUGGESTION MODE:") &&
		strings.Contains(trimmed, "Reply with ONLY the suggestion")
}

// IsClaudeSecurityMonitor 保留兼容检测函数（已被通用结构化旁路识别覆盖）。
func IsClaudeSecurityMonitor(req *edgepb.CanonicalRequest) bool {
	if !isNoToolsRequest(req) {
		return false
	}
	sys := strings.ToLower(ExtractSystemText(req))
	return strings.Contains(sys, "you are a security monitor for autonomous ai coding agents")
}

// IsClaudeAgentSummary 保留兼容检测函数（已被通用多轮短输出摘要识别覆盖）。
func IsClaudeAgentSummary(req *edgepb.CanonicalRequest) bool {
	if req == nil || len(req.Messages) == 0 {
		return false
	}
	last := req.Messages[len(req.Messages)-1]
	if last == nil || last.Role != "user" {
		return false
	}
	lastText := strings.TrimSpace(lastTextBlock(last))
	if lastText == "" {
		return false
	}
	return (strings.HasPrefix(lastText, "Describe your most recent action in 3-5 words") ||
		strings.HasPrefix(lastText, "Describe the agent's most recent action in 3-5 words") ||
		(strings.HasPrefix(lastText, "Describe your ") && strings.Contains(lastText, " in 3-5 words"))) &&
		(strings.Contains(lastText, "Do not use tools") || isNoToolsRequest(req))
}

// ── Layer 3: 客户端无关的通用结构化旁路请求识别与压缩 ──

// isNoToolsRequest 判断请求是否处于无工具模式（未传 tools 或显式 tool_choice=NONE）
func isNoToolsRequest(req *edgepb.CanonicalRequest) bool {
	if req == nil {
		return false
	}
	if len(req.Tools) == 0 {
		return true
	}
	return req.ToolChoice != nil && strings.EqualFold(strings.TrimSpace(req.ToolChoice.Mode), "NONE")
}

func requestMaxTokens(req *edgepb.CanonicalRequest) int32 {
	if req == nil || req.Sampling == nil {
		return 0
	}
	return req.Sampling.MaxTokens
}

func isSmallMaxTokens(req *edgepb.CanonicalRequest, limit int32) bool {
	mt := requestMaxTokens(req)
	return mt > 0 && mt <= limit
}

type requestStructuralProfile struct {
	noTools              bool
	totalBytes           int
	msgCount             int
	hasToolHistory       bool
	hasLargeReplayTag    bool
	lastUserText         string
	maxTokens            int32
	isExplicitBriefLabel bool
}

func analyzeRequestStructure(req *edgepb.CanonicalRequest) requestStructuralProfile {
	var p requestStructuralProfile
	if req == nil {
		return p
	}
	p.noTools = isNoToolsRequest(req)
	p.msgCount = len(req.Messages)
	p.maxTokens = requestMaxTokens(req)
	p.totalBytes = len(ExtractSystemText(req))
	p.isExplicitBriefLabel = IsClaudeAgentSummary(req)

	for idx, m := range req.Messages {
		if m == nil {
			continue
		}
		for _, b := range m.Blocks {
			if b == nil {
				continue
			}
			p.totalBytes += len(b.Text) + len(b.ArgumentsJSON)
			if b.Type == "tool_use" || b.Type == "tool_result" {
				p.hasToolHistory = true
			}
			if (b.Type == "" || b.Type == "text") && len(b.Text) > SidecarLargeTagMinInnerBytes {
				if _, _, _, ok := findLargestReplayTag(b.Text, SidecarLargeTagMinInnerBytes); ok {
					p.hasLargeReplayTag = true
				}
			}
		}
		if idx == len(req.Messages)-1 && m.Role == "user" {
			p.lastUserText = strings.TrimSpace(lastTextBlock(m))
		}
	}
	return p
}

// isGenericShortSummaryTail 判断多轮无工具请求末尾是否为通用短摘要/标题/标签指令（不依赖特定客户端文案）
func isGenericShortSummaryTail(p requestStructuralProfile) bool {
	if p.isExplicitBriefLabel {
		return true
	}
	if p.maxTokens > 0 && p.maxTokens <= SidecarSmallMaxTokensLimit {
		return true
	}
	// 当历史包含工具轨迹、总上下文很长但最后一条 user 非常短且显式禁止工具或请求短标题/短标签时，判定为摘要旁路
	if p.hasToolHistory && p.totalBytes >= SidecarLargeMinTotalBytes && len(p.lastUserText) > 0 && len(p.lastUserText) <= 360 {
		lower := strings.ToLower(p.lastUserText)
		if strings.Contains(lower, "do not use tools") ||
			strings.Contains(lower, "without using tools") ||
			strings.Contains(lower, "in 3-5 words") ||
			strings.Contains(lower, "short title") ||
			strings.Contains(lower, "concise title") ||
			strings.Contains(lower, "conversation title") ||
			strings.Contains(lower, "session title") {
			return true
		}
	}
	return false
}

// BuildOptimizedAuxiliaryPrompt 基于通用请求结构特征（客户端无关）识别高开销无工具旁路请求，
// 并生成大幅瘦身但保留核心决策上下文的精简 Prompt，显著降低冷启动未缓存 token 消耗：
//   - 模式 1 (ephemeral_history_summary)：多轮对话/工具历史突然切到无工具短输出总结/标题/进度标签请求；
//   - 模式 2 (ephemeral_large_sidecar)：无工具超大上下文旁路分析（含 <transcript>/<conversation>/<history> 大块，或小 max_tokens 分类/审核）。
//
// 正常带工具主会话、或无工具但无短输出限制且无回放标签的普通长文档分析请求绝不拦截。
func BuildOptimizedAuxiliaryPrompt(req *edgepb.CanonicalRequest) (prompt string, kind string, origBytes int, matched bool) {
	if req == nil {
		return "", "", 0, false
	}
	prof := analyzeRequestStructure(req)

	// 兼容入口：显式极简 3-5 词进度标签（即便字节数偏小也可安全瘦身，避免重复发送大段 system + 工具输出）
	if prof.isExplicitBriefLabel {
		p, orig := buildCompactedHistorySummaryPrompt(req, prof)
		return p, "ephemeral_history_summary", orig, true
	}

	if !prof.noTools {
		return "", "", 0, false
	}

	// 模式 1：多轮历史 -> 无工具短输出摘要/标题/标签（覆盖各客户端标题生成、子代理摘要、commit 总结等）
	if prof.msgCount >= 3 && prof.totalBytes >= SidecarSummaryMinTotalBytes && isGenericShortSummaryTail(prof) {
		p, orig := buildCompactedHistorySummaryPrompt(req, prof)
		return p, "ephemeral_history_summary", orig, true
	}

	// 模式 2：无工具巨型旁路分析（含结构化回放标签，或小 max_tokens 分类/审核，或安全监控）
	if (prof.hasLargeReplayTag && prof.totalBytes >= SidecarLargeMinTotalBytes) ||
		(isSmallMaxTokens(req, SidecarClassifierMaxTokensLimit) && prof.totalBytes >= SidecarLargeMinTotalBytes) ||
		IsClaudeSecurityMonitor(req) {
		p, orig := buildCompactedLargeSidecarPrompt(req)
		return p, "ephemeral_large_sidecar", orig, true
	}

	return "", "", 0, false
}

func buildCompactedLargeSidecarPrompt(req *edgepb.CanonicalRequest) (string, int) {
	rawSys := ExtractSystemText(req)
	sys := StripVolatileSystemLines(rawSys)
	if len(sys) > SidecarMaxSystemBytes {
		sys = CompactMiddleUTF8(sys, SidecarMaxSystemBytes, "\n...[system rules middle compacted]...\n")
	}

	origBytes := len(rawSys)
	var msgParts []string
	for _, m := range req.Messages {
		if m == nil {
			continue
		}
		roleTitle := "User"
		if m.Role == "assistant" {
			roleTitle = "Assistant"
		}
		for _, b := range m.Blocks {
			if b == nil {
				continue
			}
			text := strings.TrimSpace(b.Text)
			if text == "" {
				continue
			}
			origBytes += len(text)
			compacted := compactStructuredReplayBlock(text)
			msgParts = append(msgParts, fmt.Sprintf("[%s]\n%s", roleTitle, compacted))
		}
	}

	body := strings.Join(msgParts, "\n\n")
	if strings.TrimSpace(body) == "" {
		body = "Please evaluate the provided context and respond concisely."
	}
	if sys != "" {
		return "[System Instructions]\n" + sys + "\n\n" + body, origBytes
	}
	return body, origBytes
}

// findLargestReplayTag 在文本中定位体积最大的结构化回放包裹标签（如 <transcript> / <conversation> / <history>）。
func findLargestReplayTag(text string, minInnerBytes int) (tag string, openIdx int, closeIdx int, ok bool) {
	bestLen := minInnerBytes
	for _, candidate := range structuredTranscriptTags {
		openTag := "<" + candidate + ">"
		closeTag := "</" + candidate + ">"
		oi := strings.Index(text, openTag)
		if oi < 0 {
			continue
		}
		ci := strings.LastIndex(text, closeTag)
		innerStart := oi + len(openTag)
		if ci <= innerStart {
			continue
		}
		innerLen := ci - innerStart
		if innerLen > bestLen {
			bestLen = innerLen
			tag = candidate
			openIdx = oi
			closeIdx = ci
			ok = true
		}
	}
	return tag, openIdx, closeIdx, ok
}

// compactStructuredReplayBlock 对结构化回放标签内部（或超长单块）做首尾保真行对齐裁剪：
// 保留开头原始目标 + 末尾最近上下文与当前待评估动作，折叠中间巨量历史文件内容与旧日志。
func compactStructuredReplayBlock(text string) string {
	maxInner := SidecarMaxTranscriptHeadBytes + SidecarMaxTranscriptTailBytes + 256
	if tag, openIdx, closeIdx, ok := findLargestReplayTag(text, maxInner); ok {
		openTag := "<" + tag + ">"
		prefix := text[:openIdx+len(openTag)]
		inner := text[openIdx+len(openTag) : closeIdx]
		suffix := text[closeIdx:]

		head := truncateUTF8Prefix(inner, SidecarMaxTranscriptHeadBytes)
		tail := truncateUTF8Suffix(inner, SidecarMaxTranscriptTailBytes)
		if nl := strings.IndexByte(tail, '\n'); nl > 0 && nl < 240 {
			tail = tail[nl+1:]
		}
		omitted := len(inner) - len(head) - len(tail)
		if omitted < 0 {
			omitted = 0
		}
		marker := fmt.Sprintf("\n\n[... earlier %s omitted (%d bytes) for quota efficiency; initial goal above and latest context below ...]\n\n", tag, omitted)
		return prefix + "\n" + strings.TrimSpace(head) + marker + strings.TrimSpace(tail) + "\n" + suffix
	}

	// 兜底：无显式标签但单块依然超过阈值时，做首尾保留行对齐压缩
	const fallbackMax = SidecarMaxTranscriptHeadBytes + SidecarMaxTranscriptTailBytes
	if len(text) > fallbackMax {
		head := truncateUTF8Prefix(text, SidecarMaxTranscriptHeadBytes)
		tail := truncateUTF8Suffix(text, SidecarMaxTranscriptTailBytes)
		if nl := strings.IndexByte(tail, '\n'); nl > 0 && nl < 240 {
			tail = tail[nl+1:]
		}
		omitted := len(text) - len(head) - len(tail)
		if omitted < 0 {
			omitted = 0
		}
		return strings.TrimSpace(head) + fmt.Sprintf("\n\n[... middle omitted (%d bytes) ...]\n\n", omitted) + strings.TrimSpace(tail)
	}
	return text
}

func buildCompactedHistorySummaryPrompt(req *edgepb.CanonicalRequest, prof requestStructuralProfile) (string, int) {
	rawSys := ExtractSystemText(req)
	origBytes := len(rawSys)
	task := ""
	type stepNote struct {
		name string
		arg  string
	}
	type textNote struct {
		role string
		text string
	}
	var steps []stepNote
	var recentTexts []textNote
	var lastAsk string

	lastIdx := len(req.Messages) - 1
	for idx, m := range req.Messages {
		if m == nil {
			continue
		}
		for _, b := range m.Blocks {
			if b == nil {
				continue
			}
			origBytes += len(b.Text) + len(b.ArgumentsJSON)
			switch b.Type {
			case "tool_use":
				if m.Role == "assistant" && strings.TrimSpace(b.ToolName) != "" {
					arg := strings.TrimSpace(b.ArgumentsJSON)
					if len(arg) > SidecarSummaryMaxStepArgBytes {
						arg = truncateUTF8Prefix(arg, SidecarSummaryMaxStepArgBytes) + "…"
					}
					steps = append(steps, stepNote{name: b.ToolName, arg: arg})
				}
			case "", "text":
				cleaned := strings.TrimSpace(b.Text)
				if cleaned == "" {
					continue
				}
				if idx == lastIdx && m.Role == "user" {
					lastAsk = cleaned
					continue
				}
				norm := normalizeUserTextForMatch(cleaned)
				if norm == "" {
					continue
				}
				if m.Role == "user" && task == "" {
					task = truncateUTF8Prefix(norm, SidecarSummaryMaxTaskBytes)
				} else {
					roleTitle := "User"
					if m.Role == "assistant" {
						roleTitle = "Assistant"
					}
					snippet := norm
					if len(snippet) > SidecarSummaryMaxRecentTextBytes {
						snippet = CompactMiddleUTF8(snippet, SidecarSummaryMaxRecentTextBytes, " ... ")
					}
					recentTexts = append(recentTexts, textNote{role: roleTitle, text: snippet})
				}
			}
		}
	}

	if len(steps) > SidecarSummaryMaxRecentSteps {
		steps = steps[len(steps)-SidecarSummaryMaxRecentSteps:]
	}
	if len(recentTexts) > SidecarSummaryMaxRecentTexts {
		recentTexts = recentTexts[len(recentTexts)-SidecarSummaryMaxRecentTexts:]
	}
	if lastAsk == "" {
		lastAsk = "Summarize concisely without using tools."
	}

	var sb strings.Builder
	sb.WriteString("[System Instructions]\n")
	if prof.isExplicitBriefLabel {
		sb.WriteString("You write a concise 3-5 word progress label for a coding agent's most recent action. Do not use any tools. Reply with the short label only on one line.\n\n")
	} else {
		sys := StripVolatileSystemLines(rawSys)
		if len(sys) > SidecarSummaryMaxSystemBytes {
			sys = CompactMiddleUTF8(sys, SidecarSummaryMaxSystemBytes, "\n...[system instructions compacted]...\n")
		}
		if sys != "" {
			sb.WriteString(sys)
			sb.WriteString("\n\n")
		} else {
			sb.WriteString("Respond concisely in plain text without calling tools.\n\n")
		}
	}

	if task != "" {
		sb.WriteString("<task>\n")
		sb.WriteString(task)
		sb.WriteString("\n</task>\n\n")
	}
	if len(steps) > 0 {
		sb.WriteString("<recent_steps>\n")
		for _, st := range steps {
			if st.arg != "" {
				sb.WriteString(fmt.Sprintf("- %s %s\n", st.name, st.arg))
			} else {
				sb.WriteString(fmt.Sprintf("- %s\n", st.name))
			}
		}
		sb.WriteString("</recent_steps>\n\n")
	}
	if len(recentTexts) > 0 {
		sb.WriteString("<recent_messages>\n")
		for _, rt := range recentTexts {
			sb.WriteString(fmt.Sprintf("[%s] %s\n", rt.role, rt.text))
		}
		sb.WriteString("</recent_messages>\n\n")
	}
	sb.WriteString("[User]\n")
	sb.WriteString(lastAsk)
	return sb.String(), origBytes
}

func lastTextBlock(m *edgepb.CanonicalMessage) string {
	if m == nil {
		return ""
	}
	for i := len(m.Blocks) - 1; i >= 0; i-- {
		b := m.Blocks[i]
		if b != nil && (b.Type == "" || b.Type == "text") && strings.TrimSpace(b.Text) != "" {
			return b.Text
		}
	}
	return ""
}
