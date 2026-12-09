package classify

import (
	"bytes"
	"encoding/json"
	"net/http"
	"strings"

	edgepb "github.com/codefarmer4GDP/tokendos-worker/internal/proto"
)

const (
	HeaderStrict        = "X-TokenDos-Strict"
	HeaderIgnoredParams = "X-TokenDos-Ignored-Params"
)

var clientToolTypes = map[string]bool{
	"":          true,
	"function":  true,
	"custom":    true,
	"namespace": true,
}

var serverBuiltinToolPrefixes = []string{
	"web_search",
	"computer_",
	"computer_use",
	"code_interpreter",
	"file_search",
	"text_editor_",
	"bash_202",
	"mcp",
}

var titleKeywords = []string{
	"generate a title", "create a title", "short title", "concise title",
	"conversation title", "chat title", "3-5 words", "4-5 words", "few words title",
	"总结标题", "生成标题", "简短标题", "对话标题", "会话标题",
}

// ClassificationResult 入站请求参数分级与场景识别结果
type ClassificationResult struct {
	RequiresL0Only        bool     `json:"requires_l0_only"`
	L0OnlyReasons         []string `json:"l0_only_reasons"`
	IgnoredParams         []string `json:"ignored_params"`
	StopSequences         []string `json:"stop_sequences"`
	ShortTitleLikeRequest bool     `json:"short_title_like_request"`
	DegradationPolicy     string   `json:"degradation_policy"`
}

// IgnoredParamsHeaderValue 生成 X-TokenDos-Ignored-Params 响应头值
func (c ClassificationResult) IgnoredParamsHeaderValue() string {
	if len(c.IgnoredParams) == 0 {
		return ""
	}
	return strings.Join(c.IgnoredParams, ",")
}

// Classify 从原始请求体与请求头中识别强特征、被忽略参数与停止词
func Classify(requestBody []byte, headers http.Header, strictConfig bool) ClassificationResult {
	var root map[string]any
	trimmed := bytes.TrimSpace(requestBody)
	if len(trimmed) > 0 {
		dec := json.NewDecoder(bytes.NewReader(trimmed))
		dec.UseNumber()
		var parsed any
		if err := dec.Decode(&parsed); err == nil {
			if obj, ok := parsed.(map[string]any); ok {
				root = obj
			}
		}
	}
	return ClassifyMap(root, headers, strictConfig)
}

// ClassifyMap 对已解析的请求 JSON 对象执行分级
func ClassifyMap(root map[string]any, headers http.Header, strictConfig bool) ClassificationResult {
	var reasons []string
	ignoredSet := make(map[string]bool)
	var ignoredOrder []string
	addIgnored := func(name string) {
		if !ignoredSet[name] {
			ignoredSet[name] = true
			ignoredOrder = append(ignoredOrder, name)
		}
	}
	var stops []string
	stopSet := make(map[string]bool)
	addStop := func(s string) {
		if s != "" && !stopSet[s] {
			stopSet[s] = true
			stops = append(stops, s)
		}
	}

	strictHeader := isStrictHeader(headers)
	strictMode := strictHeader || strictConfig
	if strictHeader {
		reasons = append(reasons, "header:X-TokenDos-Strict=true")
	}

	if root != nil {
		// 1. A 类强特征参数检测
		if v, ok := root["logprobs"]; ok && v != nil {
			if b, ok := v.(bool); ok && b {
				reasons = append(reasons, "param:logprobs")
			} else if num, ok := asFloat(v); ok && num > 0 {
				reasons = append(reasons, "param:logprobs")
			}
		}
		if v, ok := root["top_logprobs"]; ok && v != nil {
			if num, ok := asFloat(v); ok && num > 0 {
				reasons = append(reasons, "param:top_logprobs")
			}
		}
		if v, ok := root["n"]; ok && v != nil {
			if num, ok := asFloat(v); ok && num > 1 {
				reasons = append(reasons, "param:n>1")
			}
		}
		if v, ok := root["seed"]; ok && v != nil {
			reasons = append(reasons, "param:seed")
		}

		builtinLabels, builtinNames, clientNames, hasClientTool := inspectTools(root["tools"])
		forcedToolChoice, tcTarget := inspectForcedToolChoice(root["tool_choice"])
		forcedBuiltinOnly := false
		if forcedToolChoice {
			if tcTarget != "" {
				forcedBuiltinOnly = builtinNames[tcTarget] || (!clientNames[tcTarget] && IsServerBuiltinToolName(tcTarget))
			} else {
				forcedBuiltinOnly = len(builtinLabels) > 0 && !hasClientTool
			}
		}
		if forcedToolChoice {
			if strictMode || !forcedBuiltinOnly {
				reasons = append(reasons, "param:tool_choice_forced")
			} else {
				addIgnored("tool_choice")
			}
		}

		if strictMode {
			for _, label := range builtinLabels {
				reasons = append(reasons, "tool:"+label)
			}
		}

		// 2. B 类常规附属参数收集
		if hasNonNull(root, "temperature") {
			addIgnored("temperature")
		}
		if hasNonNull(root, "top_p") {
			addIgnored("top_p")
		}
		if hasNonNull(root, "top_k") {
			addIgnored("top_k")
		}
		if hasNonNull(root, "max_tokens") || hasNonNull(root, "max_completion_tokens") || hasNonNull(root, "max_output_tokens") {
			addIgnored("max_tokens")
		}
		if hasNonNull(root, "presence_penalty") {
			addIgnored("presence_penalty")
		}
		if hasNonNull(root, "frequency_penalty") {
			addIgnored("frequency_penalty")
		}

		extractStopSequences(root["stop"], addStop)
		extractStopSequences(root["stop_sequences"], addStop)
		if len(stops) > 0 {
			addIgnored("stop")
		}

		// 服务端内置工具（web_search/code_interpreter 等）在 canonical 层不会下发给任何引擎，
		// NATURALIZE 模式降级为忽略参数，通过 X-TokenDos-Ignored-Params 告知客户端，不再强制 L0
		if !strictMode {
			for _, label := range builtinLabels {
				addIgnored("tool:" + label)
			}
		}

		if strictMode && len(ignoredOrder) > 0 && !strictHeader {
			reasons = append(reasons, "policy:STRICT_with_sampling_params")
		}
	}

	policy := edgepb.PolicyNaturalize
	if strictMode {
		policy = edgepb.PolicyStrict
	}

	return ClassificationResult{
		RequiresL0Only:        len(reasons) > 0,
		L0OnlyReasons:         reasons,
		IgnoredParams:         ignoredOrder,
		StopSequences:         stops,
		ShortTitleLikeRequest: isShortTitleLikeRequest(root),
		DegradationPolicy:     policy,
	}
}

func isStrictHeader(headers http.Header) bool {
	if headers == nil {
		return false
	}
	v := strings.TrimSpace(headers.Get(HeaderStrict))
	return strings.EqualFold(v, "true") || v == "1"
}

func hasNonNull(root map[string]any, field string) bool {
	v, ok := root[field]
	return ok && v != nil
}

func inspectForcedToolChoice(tc any) (bool, string) {
	if tc == nil {
		return false, ""
	}
	if s, ok := tc.(string); ok {
		mode := strings.ToLower(strings.TrimSpace(s))
		return mode == "required" || mode == "any", ""
	}
	if obj, ok := tc.(map[string]any); ok {
		typ := strings.ToLower(strings.TrimSpace(asString(obj["type"])))
		var specific string
		if fn, ok := obj["function"].(map[string]any); ok {
			specific = strings.ToLower(strings.TrimSpace(asString(fn["name"])))
		}
		if specific == "" {
			specific = strings.ToLower(strings.TrimSpace(asString(obj["name"])))
		}
		if specific != "" {
			return true, specific
		}
		if typ == "any" || typ == "required" || typ == "tool" {
			return true, ""
		}
	}
	return false, ""
}

// IsServerBuiltinToolName 判断工具名称是否匹配已知服务端内置工具前缀。
func IsServerBuiltinToolName(name string) bool {
	name = strings.ToLower(strings.TrimSpace(name))
	if name == "" {
		return false
	}
	for _, prefix := range serverBuiltinToolPrefixes {
		if name == prefix || (strings.HasSuffix(prefix, "_") && strings.HasPrefix(name, prefix)) {
			return true
		}
	}
	return false
}

// DetectServerBuiltinTool 判断单个工具定义是否为服务端内置工具（如 web_search_20250305、code_interpreter 等）。
func DetectServerBuiltinTool(tool map[string]any) (label string, name string, ok bool) {
	if tool == nil {
		return "", "", false
	}
	typ := strings.ToLower(strings.TrimSpace(asString(tool["type"])))
	name = strings.ToLower(strings.TrimSpace(asString(tool["name"])))
	if name == "" {
		if fn, isMap := tool["function"].(map[string]any); isMap {
			name = strings.ToLower(strings.TrimSpace(asString(fn["name"])))
		}
	}

	_, hasInputSchema := tool["input_schema"]
	_, hasFunction := tool["function"]
	_, hasParams := tool["parameters"]

	if typ != "" && !clientToolTypes[typ] {
		for _, prefix := range serverBuiltinToolPrefixes {
			if strings.HasPrefix(typ, prefix) {
				return typ, name, true
			}
		}
		if !hasInputSchema && !hasFunction && !hasParams {
			return typ, name, true
		}
	}

	var fnHasParams bool
	if fn, isMap := tool["function"].(map[string]any); isMap {
		_, fnHasParams = fn["parameters"]
	}
	if IsServerBuiltinToolName(name) && !hasInputSchema && !fnHasParams && !hasParams {
		return name, name, true
	}
	return "", "", false
}

func inspectTools(toolsRaw any) (builtinLabels []string, builtinNames map[string]bool, clientNames map[string]bool, hasClientTool bool) {
	builtinNames = make(map[string]bool)
	clientNames = make(map[string]bool)
	arr, ok := toolsRaw.([]any)
	if !ok {
		return nil, builtinNames, clientNames, false
	}
	seenLabel := make(map[string]bool)
	for _, item := range arr {
		tool, ok := item.(map[string]any)
		if !ok || tool == nil {
			continue
		}
		if label, name, isBuiltin := DetectServerBuiltinTool(tool); isBuiltin {
			if !seenLabel[label] {
				seenLabel[label] = true
				builtinLabels = append(builtinLabels, label)
			}
			builtinNames[label] = true
			if name != "" {
				builtinNames[name] = true
			}
			continue
		}
		hasClientTool = true
		cName := strings.ToLower(strings.TrimSpace(asString(tool["name"])))
		if cName == "" {
			if fn, ok := tool["function"].(map[string]any); ok {
				cName = strings.ToLower(strings.TrimSpace(asString(fn["name"])))
			}
		}
		if cName != "" {
			clientNames[cName] = true
		}
	}
	return builtinLabels, builtinNames, clientNames, hasClientTool
}

func extractStopSequences(node any, add func(string)) {
	if node == nil {
		return
	}
	switch v := node.(type) {
	case string:
		add(v)
	case []any:
		for _, item := range v {
			if s, ok := item.(string); ok {
				add(s)
			}
		}
	}
}

func isShortTitleLikeRequest(root map[string]any) bool {
	if root == nil {
		return false
	}
	if tools, ok := root["tools"].([]any); ok && len(tools) > 0 {
		return false
	}

	var allText strings.Builder
	appendText(&allText, root["system"])
	appendText(&allText, root["instructions"])

	nonSystemTurns := 0
	hasToolHistory := false

	if msgs, ok := root["messages"].([]any); ok {
		for _, item := range msgs {
			m, ok := item.(map[string]any)
			if !ok {
				continue
			}
			role := strings.ToLower(strings.TrimSpace(asString(m["role"])))
			if role == "tool" {
				hasToolHistory = true
			} else if role != "system" && role != "developer" {
				nonSystemTurns++
			}
			if contentArr, ok := m["content"].([]any); ok {
				for _, blk := range contentArr {
					if b, ok := blk.(map[string]any); ok {
						bt := asString(b["type"])
						if bt == "tool_use" || bt == "tool_result" {
							hasToolHistory = true
						}
					}
				}
			}
			appendText(&allText, m["content"])
		}
	}

	if input := root["input"]; input != nil {
		switch iv := input.(type) {
		case string:
			nonSystemTurns++
			if allText.Len() > 0 {
				allText.WriteByte('\n')
			}
			allText.WriteString(iv)
		case []any:
			for _, item := range iv {
				obj, ok := item.(map[string]any)
				if !ok {
					continue
				}
				typ := asString(obj["type"])
				if strings.Contains(typ, "function_call") || strings.Contains(typ, "tool_call") {
					hasToolHistory = true
				}
				role := strings.ToLower(strings.TrimSpace(asString(obj["role"])))
				if role == "" {
					role = "user"
				}
				if role != "system" && role != "developer" {
					nonSystemTurns++
				}
				if c, has := obj["content"]; has {
					appendText(&allText, c)
				} else {
					appendText(&allText, obj)
				}
			}
		}
	}

	if hasToolHistory || nonSystemTurns == 0 || nonSystemTurns > 2 {
		return false
	}

	textLower := strings.ToLower(allText.String())
	for _, kw := range titleKeywords {
		if strings.Contains(textLower, kw) {
			return len(textLower) <= 2000
		}
	}
	return nonSystemTurns == 1 && len(textLower) > 0 && len(textLower) <= 200
}

func appendText(sb *strings.Builder, node any) {
	if node == nil {
		return
	}
	switch v := node.(type) {
	case string:
		if sb.Len() > 0 {
			sb.WriteByte('\n')
		}
		sb.WriteString(v)
	case []any:
		for _, child := range v {
			appendText(sb, child)
		}
	case map[string]any:
		if t, has := v["text"]; has {
			appendText(sb, t)
		} else if c, has := v["content"]; has {
			appendText(sb, c)
		}
	}
}

func asString(v any) string {
	if s, ok := v.(string); ok {
		return s
	}
	return ""
}

func asFloat(v any) (float64, bool) {
	switch n := v.(type) {
	case json.Number:
		f, err := n.Float64()
		return f, err == nil
	case float64:
		return n, true
	case int:
		return float64(n), true
	case int64:
		return float64(n), true
	default:
		return 0, false
	}
}
