package ingress

import (
	"bytes"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"net/http"
	"regexp"
	"strings"
	"unicode"

	"github.com/codefarmer4GDP/tokendos-worker/internal/classify"
	edgepb "github.com/codefarmer4GDP/tokendos-worker/internal/proto"
)

const (
	compactSummaryMarker    = "This session is being continued from a previous conversation that ran out of context."
	customToolDefaultSchema = `{"type":"object","properties":{"input":{"type":"string"}},"required":["input"]}`
)

var explicitSessionHeaders = []string{
	"X-Session-Id",
	"X-Conversation-Id",
	"x-claude-code-session-id",
	"session_id",
	"session-id",
	"X-TokenDos-Conversation",
}

// ToCanonicalRequest 将 Anthropic Messages / OpenAI Chat / OpenAI Responses 请求体转为 CanonicalRequest
func ToCanonicalRequest(rawBody []byte,
	ingressProtocol string,
	requestID string,
	keyScope string,
	headers http.Header,
	cls *classify.ClassificationResult) (*edgepb.CanonicalRequest, error) {

	var root map[string]any
	trimmed := bytes.TrimSpace(rawBody)
	if len(trimmed) == 0 {
		root = map[string]any{}
	} else {
		dec := json.NewDecoder(bytes.NewReader(trimmed))
		dec.UseNumber()
		var parsed any
		if err := dec.Decode(&parsed); err != nil {
			return nil, errors.New("Invalid JSON request body: " + err.Error())
		}
		obj, ok := parsed.(map[string]any)
		if !ok || obj == nil {
			return nil, errors.New("Request JSON must be an object")
		}
		root = obj
	}

	var effCls classify.ClassificationResult
	if cls != nil {
		effCls = *cls
	} else {
		effCls = classify.ClassifyMap(root, headers, false)
	}

	normalizedIngress := NormalizeIngressProtocol(ingressProtocol)
	model := strings.TrimSpace(strVal(root["model"]))
	stream := boolVal(root["stream"], false)

	var systemBlocks []*edgepb.ContentBlock
	var prefixSystemBlocks []*edgepb.ContentBlock
	var messages []*edgepb.CanonicalMessage
	var tools []*edgepb.ToolDef

	switch normalizedIngress {
	case edgepb.IngressAnthropicMessages:
		parseAnthropicSystem(root["system"], &systemBlocks)
		prefixSystemBlocks = append(prefixSystemBlocks, systemBlocks...)
		parseAnthropicMessages(root["messages"], &systemBlocks, &prefixSystemBlocks, &messages)
		parseAnthropicTools(root["tools"], &tools)
	case edgepb.IngressOpenAIResponses:
		parseResponsesSystemAndInput(root, &systemBlocks, &prefixSystemBlocks, &messages)
		parseResponsesTools(root["tools"], &tools)
	default:
		parseOpenAIChatMessages(root["messages"], &systemBlocks, &prefixSystemBlocks, &messages)
		parseOpenAIChatTools(root["tools"], &tools)
	}

	policy := effCls.DegradationPolicy
	if policy == "" {
		policy = edgepb.PolicyNaturalize
	}

	toolChoice := parseToolChoice(root["tool_choice"])
	if policy != edgepb.PolicyStrict {
		toolChoice = normalizeToolChoiceForNaturalize(toolChoice, root["tools"], tools)
	}
	reasoning := parseReasoningConfig(root)
	outputSchema := parseStructuredOutput(root)
	sampling := parseSamplingParams(root, effCls.StopSequences)
	convKey := BuildConversationKey(root, headers, keyScope, model, prefixSystemBlocks, messages, tools)

	workspaceHint := extractHeaderIgnoreCase(headers, "X-Workspace-Hint")
	if workspaceHint == "" {
		if cm := mapVal(root["client_metadata"]); cm != nil {
			workspaceHint = strVal(cm["workspace"])
		}
	}

	return &edgepb.CanonicalRequest{
		RequestID:           requestID,
		SlotID:              "",
		ConversationKey:     convKey,
		Model:               model,
		IngressProtocol:     normalizedIngress,
		Stream:              stream,
		SystemBlocks:        systemBlocks,
		Messages:            messages,
		Tools:               tools,
		ToolChoice:          toolChoice,
		Reasoning:           reasoning,
		OutputSchema:        outputSchema,
		Sampling:            sampling,
		DegradationPolicy:   policy,
		ClientWorkspaceHint: workspaceHint,
	}, nil
}

// ── Anthropic Messages 解析 ──

func parseAnthropicSystem(sysNode any, systemBlocks *[]*edgepb.ContentBlock) {
	if sysNode == nil {
		return
	}
	switch v := sysNode.(type) {
	case string:
		if v != "" {
			*systemBlocks = append(*systemBlocks, &edgepb.ContentBlock{Type: "text", Text: v})
		}
	case []any:
		for _, item := range v {
			switch iv := item.(type) {
			case string:
				if iv != "" {
					*systemBlocks = append(*systemBlocks, &edgepb.ContentBlock{Type: "text", Text: iv})
				}
			case map[string]any:
				if t := strVal(iv["text"]); t != "" {
					*systemBlocks = append(*systemBlocks, &edgepb.ContentBlock{Type: "text", Text: t})
				}
			}
		}
	}
}

func parseAnthropicMessages(msgsNode any, systemBlocks *[]*edgepb.ContentBlock, prefixSystemBlocks *[]*edgepb.ContentBlock, out *[]*edgepb.CanonicalMessage) {
	arr, ok := msgsNode.([]any)
	if !ok {
		return
	}
	for _, item := range arr {
		msg, ok := item.(map[string]any)
		if !ok || msg == nil {
			continue
		}
		role := strings.ToLower(strings.TrimSpace(strVal(msg["role"])))
		if role == "" {
			role = "user"
		}
		// 兼容 Claude Desktop (Claude Agent SDK) 在 Anthropic messages[] 中内联注入 role=system/developer
		// （例如首轮 # Environment 与每轮 tool_result 尾部的 <total_tokens> reminder）：
		// 与 OpenAI Chat / Responses 解析保持一致，上提到 systemBlocks 而不留在 messages[] 末尾，
		// 避免阻断 ExtractTailToolResults 导致每轮误判 pending_no_tail_results 强杀热会话。
		if role == "system" || role == "developer" {
			if systemBlocks != nil {
				if sysText := extractContentText(msg["content"]); sysText != "" {
					blk := &edgepb.ContentBlock{Type: "text", Text: sysText}
					*systemBlocks = append(*systemBlocks, blk)
					if prefixSystemBlocks != nil && len(*out) == 0 {
						*prefixSystemBlocks = append(*prefixSystemBlocks, blk)
					}
				}
			}
			continue
		}
		content := msg["content"]
		var blocks []*edgepb.ContentBlock
		if s, ok := content.(string); ok {
			blocks = append(blocks, &edgepb.ContentBlock{Type: "text", Text: s})
		} else if cArr, ok := content.([]any); ok {
			for _, rawB := range cArr {
				b, ok := rawB.(map[string]any)
				if !ok || b == nil {
					continue
				}
				typ := strings.TrimSpace(strVal(b["type"]))
				if typ == "" {
					typ = "text"
				}
				switch typ {
				case "text":
					blocks = append(blocks, &edgepb.ContentBlock{Type: "text", Text: strVal(b["text"])})
				case "thinking":
					// 剥离仅 Anthropic 同家族有效的 signature
					thinkingText := firstNonEmptyRaw(strVal(b["thinking"]), strVal(b["text"]))
					blocks = append(blocks, &edgepb.ContentBlock{Type: "thinking", Text: thinkingText, Signature: ""})
				case "redacted_thinking":
					// 跨引擎不可重放，静默剥离
				case "image":
					if img := parseAnthropicImageBlock(b); img != nil {
						blocks = append(blocks, img)
					}
				case "tool_use":
					id := NormalizeExternalCallID(strVal(b["id"]))
					name := strVal(b["name"])
					argsJSON := extractJSONStringOrDefault(b["input"], "{}")
					blocks = append(blocks, &edgepb.ContentBlock{
						Type:          "tool_use",
						CallID:        id,
						ToolName:      name,
						ArgumentsJSON: argsJSON,
					})
				case "tool_result":
					rawID := firstNonEmptyRaw(strVal(b["tool_use_id"]), strVal(b["call_id"]))
					id := NormalizeExternalCallID(rawID)
					isErr := boolVal(b["is_error"], false)
					resultText := extractToolResultText(b["content"])
					blocks = append(blocks, &edgepb.ContentBlock{
						Type:    "tool_result",
						CallID:  id,
						Text:    resultText,
						IsError: isErr,
					})
				case "compaction", "compaction_summary":
					// 兼容 Anthropic 服务端 compaction 压缩块：正文通常位于 content（可能为 string 或块数组），而非 text
					if summaryText := extractCompactionSummaryText(b); summaryText != "" {
						blocks = append(blocks, &edgepb.ContentBlock{
							Type: "text",
							Text: formatCompactionSummaryBlockText(summaryText),
						})
					}
				default:
					if _, has := b["text"]; has {
						blocks = append(blocks, &edgepb.ContentBlock{Type: "text", Text: strVal(b["text"])})
					}
				}
			}
		}
		if len(blocks) > 0 {
			appendOrMergeToolResultMessage(out, role, blocks)
		}
	}
}

func parseAnthropicImageBlock(b map[string]any) *edgepb.ContentBlock {
	source := mapVal(b["source"])
	if source == nil {
		return nil
	}
	srcType := strVal(source["type"])
	if srcType == "" {
		srcType = "base64"
	}
	mediaType := cleanMediaType(firstNonEmptyRaw(strVal(source["media_type"]), "image/png"))
	if strings.EqualFold(srcType, "url") {
		u := strVal(source["url"])
		if u == "" {
			return nil
		}
		return &edgepb.ContentBlock{Type: "image", MediaType: mediaType, DataOrURL: u}
	}
	data := strVal(source["data"])
	if data == "" {
		return nil
	}
	return &edgepb.ContentBlock{Type: "image", MediaType: mediaType, DataOrURL: data}
}

func parseAnthropicTools(toolsNode any, tools *[]*edgepb.ToolDef) {
	arr, ok := toolsNode.([]any)
	if !ok {
		return
	}
	for _, item := range arr {
		t, ok := item.(map[string]any)
		if !ok || t == nil {
			continue
		}
		if _, _, isBuiltin := classify.DetectServerBuiltinTool(t); isBuiltin {
			continue
		}
		name := strings.TrimSpace(strVal(t["name"]))
		if name == "" {
			continue
		}
		schemaNode, has := t["input_schema"]
		if !has {
			schemaNode = t["parameters"]
		}
		schemaJSON := `{"type":"object","properties":{}}`
		if schemaNode != nil {
			schemaJSON = toJSONString(schemaNode)
		}
		*tools = append(*tools, &edgepb.ToolDef{
			Name:            name,
			Description:     strVal(t["description"]),
			InputSchemaJSON: schemaJSON,
			ToolType:        "function",
			NamespaceName:   "",
			Strict:          boolVal(t["strict"], false),
		})
	}
}

// ── OpenAI Chat Completions 解析 ──

func parseOpenAIChatMessages(msgsNode any, systemBlocks *[]*edgepb.ContentBlock, prefixSystemBlocks *[]*edgepb.ContentBlock, out *[]*edgepb.CanonicalMessage) {
	arr, ok := msgsNode.([]any)
	if !ok {
		return
	}
	for _, item := range arr {
		msg, ok := item.(map[string]any)
		if !ok || msg == nil {
			continue
		}
		role := strings.ToLower(strings.TrimSpace(strVal(msg["role"])))
		if role == "" {
			role = "user"
		}
		if role == "system" || role == "developer" {
			if sysText := extractContentText(msg["content"]); sysText != "" {
				blk := &edgepb.ContentBlock{Type: "text", Text: sysText}
				*systemBlocks = append(*systemBlocks, blk)
				if prefixSystemBlocks != nil && len(*out) == 0 {
					*prefixSystemBlocks = append(*prefixSystemBlocks, blk)
				}
			}
			continue
		}
		if role == "tool" || role == "function" {
			callID := NormalizeExternalCallID(firstNonEmptyRaw(strVal(msg["tool_call_id"]), strVal(msg["name"])))
			text := extractContentText(msg["content"])
			tr := &edgepb.ContentBlock{
				Type:   "tool_result",
				CallID: callID,
				Text:   text,
			}
			appendOrMergeToolResultMessage(out, "user", []*edgepb.ContentBlock{tr})
			continue
		}

		var blocks []*edgepb.ContentBlock
		if role == "assistant" {
			reasoning := firstNonEmptyRaw(strVal(msg["reasoning_content"]), strVal(msg["thinking"]))
			if reasoning != "" {
				blocks = append(blocks, &edgepb.ContentBlock{Type: "thinking", Text: reasoning})
			}
		}

		parseOpenAIContentParts(msg["content"], &blocks)

		if role == "assistant" {
			if tcArr, ok := msg["tool_calls"].([]any); ok {
				for _, rawTC := range tcArr {
					tc, ok := rawTC.(map[string]any)
					if !ok || tc == nil {
						continue
					}
					id := NormalizeExternalCallID(strVal(tc["id"]))
					fn := mapVal(tc["function"])
					var name string
					var argsNode any
					if fn != nil {
						name = strVal(fn["name"])
						argsNode = fn["arguments"]
					}
					if name == "" {
						name = strVal(tc["name"])
					}
					argsJSON := extractJSONStringOrDefault(argsNode, "{}")
					blocks = append(blocks, &edgepb.ContentBlock{
						Type:          "tool_use",
						CallID:        id,
						ToolName:      name,
						ArgumentsJSON: argsJSON,
					})
				}
			}
		}

		if len(blocks) > 0 {
			mappedRole := "user"
			if role == "assistant" {
				mappedRole = "assistant"
			}
			*out = append(*out, &edgepb.CanonicalMessage{
				Role:   mappedRole,
				Blocks: blocks,
			})
		}
	}
}

func parseOpenAIContentParts(content any, blocks *[]*edgepb.ContentBlock) {
	if content == nil {
		return
	}
	if s, ok := content.(string); ok {
		if s != "" {
			*blocks = append(*blocks, &edgepb.ContentBlock{Type: "text", Text: s})
		}
		return
	}
	arr, ok := content.([]any)
	if !ok {
		return
	}
	for _, rawPart := range arr {
		if rawPart == nil {
			continue
		}
		if s, ok := rawPart.(string); ok {
			if s != "" {
				*blocks = append(*blocks, &edgepb.ContentBlock{Type: "text", Text: s})
			}
			continue
		}
		part, ok := rawPart.(map[string]any)
		if !ok {
			continue
		}
		typ := strings.TrimSpace(strVal(part["type"]))
		if typ == "" {
			typ = "text"
		}
		switch typ {
		case "text", "input_text", "output_text":
			if t := strVal(part["text"]); t != "" {
				*blocks = append(*blocks, &edgepb.ContentBlock{Type: "text", Text: t})
			}
		case "image_url", "input_image":
			if img := parseOpenAIImagePart(part); img != nil {
				*blocks = append(*blocks, img)
			}
		case "thinking":
			t := firstNonEmptyRaw(strVal(part["thinking"]), strVal(part["text"]))
			if t != "" {
				*blocks = append(*blocks, &edgepb.ContentBlock{Type: "thinking", Text: t})
			}
		case "compaction", "compaction_summary":
			if summaryText := extractCompactionSummaryText(part); summaryText != "" {
				*blocks = append(*blocks, &edgepb.ContentBlock{
					Type: "text",
					Text: formatCompactionSummaryBlockText(summaryText),
				})
			}
		default:
			if _, has := part["text"]; has {
				*blocks = append(*blocks, &edgepb.ContentBlock{Type: "text", Text: strVal(part["text"])})
			}
		}
	}
}

func parseOpenAIImagePart(part map[string]any) *edgepb.ContentBlock {
	var urlStr string
	switch imgNode := part["image_url"].(type) {
	case string:
		urlStr = imgNode
	case map[string]any:
		urlStr = strVal(imgNode["url"])
	default:
		if u, ok := part["url"].(string); ok {
			urlStr = u
		}
	}
	if urlStr == "" {
		return nil
	}
	trimmed := strings.TrimSpace(urlStr)
	if len(trimmed) >= 5 && strings.EqualFold(trimmed[:5], "data:") {
		comma := strings.IndexByte(trimmed, ',')
		if comma > 5 {
			header := trimmed[5:comma]
			semi := strings.IndexByte(header, ';')
			mediaType := "image/png"
			if semi > 0 {
				mediaType = cleanMediaType(header[:semi])
			} else if strings.TrimSpace(header) != "" {
				mediaType = cleanMediaType(header)
			}
			// 仅当明确包含 ;base64 时剥离头部；非 base64 data URI 保留完整原文以便下游明确报错
			if strings.Contains(strings.ToLower(header), ";base64") {
				return &edgepb.ContentBlock{
					Type:      "image",
					MediaType: mediaType,
					DataOrURL: strings.TrimSpace(trimmed[comma+1:]),
				}
			}
			return &edgepb.ContentBlock{Type: "image", MediaType: mediaType, DataOrURL: trimmed}
		}
		return &edgepb.ContentBlock{Type: "image", MediaType: "image/png", DataOrURL: trimmed}
	}
	mt := cleanMediaType(firstNonEmptyRaw(strVal(part["media_type"]), "image/png"))
	return &edgepb.ContentBlock{Type: "image", MediaType: mt, DataOrURL: trimmed}
}

func parseOpenAIChatTools(toolsNode any, tools *[]*edgepb.ToolDef) {
	arr, ok := toolsNode.([]any)
	if !ok {
		return
	}
	for _, item := range arr {
		t, ok := item.(map[string]any)
		if !ok || t == nil {
			continue
		}
		if _, _, isBuiltin := classify.DetectServerBuiltinTool(t); isBuiltin {
			continue
		}
		typ := strings.TrimSpace(strVal(t["type"]))
		if typ == "" {
			typ = "function"
		}
		fn := mapVal(t["function"])
		if fn == nil {
			fn = t
		}
		name := strings.TrimSpace(strVal(fn["name"]))
		if name == "" {
			continue
		}
		params := fn["parameters"]
		if params == nil {
			params = fn["input_schema"]
		}
		schemaJSON := `{"type":"object","properties":{}}`
		if params != nil {
			schemaJSON = toJSONString(params)
		}
		strict := boolVal(fn["strict"], boolVal(t["strict"], false))
		*tools = append(*tools, &edgepb.ToolDef{
			Name:            name,
			Description:     strVal(fn["description"]),
			InputSchemaJSON: schemaJSON,
			ToolType:        typ,
			NamespaceName:   strVal(t["namespace"]),
			Strict:          strict,
		})
	}
}

// ── OpenAI Responses 解析 ──

func parseResponsesSystemAndInput(root map[string]any, systemBlocks *[]*edgepb.ContentBlock, prefixSystemBlocks *[]*edgepb.ContentBlock, out *[]*edgepb.CanonicalMessage) {
	if instr, ok := root["instructions"].(string); ok && instr != "" {
		blk := &edgepb.ContentBlock{Type: "text", Text: instr}
		*systemBlocks = append(*systemBlocks, blk)
		if prefixSystemBlocks != nil {
			*prefixSystemBlocks = append(*prefixSystemBlocks, blk)
		}
	}
	input, hasInput := root["input"]
	if !hasInput || input == nil {
		if msgs, has := root["messages"]; has {
			parseOpenAIChatMessages(msgs, systemBlocks, prefixSystemBlocks, out)
		}
		return
	}
	if s, ok := input.(string); ok {
		*out = append(*out, &edgepb.CanonicalMessage{
			Role:   "user",
			Blocks: []*edgepb.ContentBlock{{Type: "text", Text: s}},
		})
		return
	}
	arr, ok := input.([]any)
	if !ok {
		return
	}
	for _, rawItem := range arr {
		item, ok := rawItem.(map[string]any)
		if !ok || item == nil {
			continue
		}
		typ := strings.TrimSpace(strVal(item["type"]))
		role := strings.ToLower(strings.TrimSpace(strVal(item["role"])))

		if typ == "function_call" || typ == "custom_tool_call" {
			callID := NormalizeExternalCallID(firstNonEmptyRaw(strVal(item["call_id"]), strVal(item["id"])))
			name := strVal(item["name"])
			var argsJSON string
			if typ == "custom_tool_call" {
				rawIn := firstNonEmptyRaw(strVal(item["input"]), strVal(item["arguments"]))
				argsJSON = toCustomToolArgsJSON(rawIn)
			} else {
				argsJSON = extractJSONStringOrDefault(item["arguments"], "{}")
			}
			appendToAssistantMessage(out, &edgepb.ContentBlock{
				Type:          "tool_use",
				CallID:        callID,
				ToolName:      name,
				ArgumentsJSON: argsJSON,
			})
			continue
		}

		if typ == "function_call_output" || typ == "custom_tool_call_output" {
			callID := NormalizeExternalCallID(strVal(item["call_id"]))
			outText := extractToolResultText(item["output"])
			appendOrMergeToolResultMessage(out, "user", []*edgepb.ContentBlock{{
				Type:   "tool_result",
				CallID: callID,
				Text:   outText,
			}})
			continue
		}

		if typ == "reasoning" {
			if summaryText := extractContentText(item["summary"]); summaryText != "" {
				appendToAssistantMessage(out, &edgepb.ContentBlock{Type: "thinking", Text: summaryText})
			}
			continue
		}

		if typ == "compaction" || typ == "compaction_summary" {
			if summaryText := extractCompactionSummaryText(item); summaryText != "" {
				mappedRole := "user"
				if role == "assistant" {
					mappedRole = "assistant"
				}
				*out = append(*out, &edgepb.CanonicalMessage{
					Role: mappedRole,
					Blocks: []*edgepb.ContentBlock{{
						Type: "text",
						Text: formatCompactionSummaryBlockText(summaryText),
					}},
				})
			}
			continue
		}

		if role == "system" || role == "developer" {
			if sysText := extractContentText(item["content"]); sysText != "" {
				blk := &edgepb.ContentBlock{Type: "text", Text: sysText}
				*systemBlocks = append(*systemBlocks, blk)
				if prefixSystemBlocks != nil && len(*out) == 0 {
					*prefixSystemBlocks = append(*prefixSystemBlocks, blk)
				}
			}
			continue
		}

		var blocks []*edgepb.ContentBlock
		parseOpenAIContentParts(item["content"], &blocks)
		if len(blocks) > 0 {
			mappedRole := "user"
			if role == "assistant" {
				mappedRole = "assistant"
			}
			*out = append(*out, &edgepb.CanonicalMessage{
				Role:   mappedRole,
				Blocks: blocks,
			})
		}
	}
}

func parseResponsesTools(toolsNode any, tools *[]*edgepb.ToolDef) {
	arr, ok := toolsNode.([]any)
	if !ok {
		return
	}
	for _, item := range arr {
		t, ok := item.(map[string]any)
		if !ok || t == nil {
			continue
		}
		if _, _, isBuiltin := classify.DetectServerBuiltinTool(t); isBuiltin {
			continue
		}
		typ := strings.TrimSpace(strVal(t["type"]))
		if typ == "" {
			typ = "function"
		}
		if typ == "namespace" {
			nsName := strings.TrimSpace(strVal(t["name"]))
			if subTools, ok := t["tools"].([]any); ok && len(subTools) > 0 {
				for _, rawSub := range subTools {
					sub, ok := rawSub.(map[string]any)
					if !ok || sub == nil {
						continue
					}
					name := strings.TrimSpace(strVal(sub["name"]))
					if name == "" {
						continue
					}
					subType := strings.TrimSpace(strVal(sub["type"]))
					if subType == "custom" {
						*tools = append(*tools, &edgepb.ToolDef{
							Name:            name,
							Description:     strVal(sub["description"]),
							InputSchemaJSON: customToolDefaultSchema,
							ToolType:        "custom",
							NamespaceName:   nsName,
							Strict:          boolVal(sub["strict"], false),
						})
						continue
					}
					params := sub["parameters"]
					if params == nil {
						params = sub["input_schema"]
					}
					schemaJSON := `{"type":"object","properties":{}}`
					if params != nil {
						schemaJSON = toJSONString(params)
					}
					*tools = append(*tools, &edgepb.ToolDef{
						Name:            name,
						Description:     strVal(sub["description"]),
						InputSchemaJSON: schemaJSON,
						ToolType:        "function",
						NamespaceName:   nsName,
						Strict:          boolVal(sub["strict"], false),
					})
				}
			} else if nsName != "" {
				params := t["parameters"]
				if params == nil {
					params = t["input_schema"]
				}
				schemaJSON := `{"type":"object","properties":{}}`
				if params != nil {
					schemaJSON = toJSONString(params)
				}
				*tools = append(*tools, &edgepb.ToolDef{
					Name:            nsName,
					Description:     strVal(t["description"]),
					InputSchemaJSON: schemaJSON,
					ToolType:        "namespace",
					NamespaceName:   firstNonEmptyRaw(strVal(t["namespace"]), nsName),
					Strict:          boolVal(t["strict"], false),
				})
			}
			continue
		}
		if typ == "custom" {
			name := strings.TrimSpace(strVal(t["name"]))
			if name == "" {
				continue
			}
			*tools = append(*tools, &edgepb.ToolDef{
				Name:            name,
				Description:     strVal(t["description"]),
				InputSchemaJSON: customToolDefaultSchema,
				ToolType:        "custom",
			})
			continue
		}
		if typ == "function" {
			fn := mapVal(t["function"])
			if fn == nil {
				fn = t
			}
			name := strings.TrimSpace(strVal(fn["name"]))
			if name == "" {
				continue
			}
			params := fn["parameters"]
			if params == nil {
				params = fn["input_schema"]
			}
			schemaJSON := `{"type":"object","properties":{}}`
			if params != nil {
				schemaJSON = toJSONString(params)
			}
			*tools = append(*tools, &edgepb.ToolDef{
				Name:            name,
				Description:     strVal(fn["description"]),
				InputSchemaJSON: schemaJSON,
				ToolType:        "function",
				NamespaceName:   strVal(t["namespace"]),
				Strict:          boolVal(fn["strict"], boolVal(t["strict"], false)),
			})
		}
	}
}

// ── ToolChoice / Reasoning / StructuredOutput / Sampling ──

func parseToolChoice(tc any) *edgepb.ToolChoice {
	if tc == nil {
		return &edgepb.ToolChoice{Mode: "AUTO"}
	}
	if s, ok := tc.(string); ok {
		switch strings.ToLower(strings.TrimSpace(s)) {
		case "none":
			return &edgepb.ToolChoice{Mode: "NONE"}
		case "required", "any":
			return &edgepb.ToolChoice{Mode: "ANY_REQUIRED"}
		default:
			return &edgepb.ToolChoice{Mode: "AUTO"}
		}
	}
	if obj, ok := tc.(map[string]any); ok {
		typ := strings.ToLower(strings.TrimSpace(strVal(obj["type"])))
		if typ == "" {
			typ = "auto"
		}
		if typ == "none" {
			return &edgepb.ToolChoice{Mode: "NONE"}
		}
		var specific string
		if fn := mapVal(obj["function"]); fn != nil {
			specific = strings.TrimSpace(strVal(fn["name"]))
		}
		if specific == "" {
			specific = strings.TrimSpace(strVal(obj["name"]))
		}
		if specific != "" {
			return &edgepb.ToolChoice{Mode: "SPECIFIC", SpecificName: specific}
		}
		if typ == "any" || typ == "required" {
			return &edgepb.ToolChoice{Mode: "ANY_REQUIRED"}
		}
	}
	return &edgepb.ToolChoice{Mode: "AUTO"}
}

func normalizeToolChoiceForNaturalize(tc *edgepb.ToolChoice, rawTools any, parsedTools []*edgepb.ToolDef) *edgepb.ToolChoice {
	if tc == nil {
		return nil
	}
	if strings.EqualFold(tc.Mode, "ANY_REQUIRED") && len(parsedTools) == 0 {
		return &edgepb.ToolChoice{Mode: "AUTO"}
	}
	if !strings.EqualFold(tc.Mode, "SPECIFIC") || strings.TrimSpace(tc.SpecificName) == "" {
		return tc
	}
	target := strings.ToLower(strings.TrimSpace(tc.SpecificName))
	for _, pt := range parsedTools {
		if pt != nil && strings.EqualFold(strings.TrimSpace(pt.Name), target) {
			return tc
		}
	}
	if classify.IsServerBuiltinToolName(target) {
		return &edgepb.ToolChoice{Mode: "AUTO"}
	}
	if arr, ok := rawTools.([]any); ok {
		for _, item := range arr {
			t, ok := item.(map[string]any)
			if !ok || t == nil {
				continue
			}
			if label, name, isBuiltin := classify.DetectServerBuiltinTool(t); isBuiltin {
				if target == label || (name != "" && target == name) {
					return &edgepb.ToolChoice{Mode: "AUTO"}
				}
			}
		}
	}
	return tc
}

func parseReasoningConfig(root map[string]any) *edgepb.ReasoningConfig {
	var effort string
	var budgetTokens int32
	enabled := false

	if v, ok := root["reasoning_effort"].(string); ok {
		effort = strings.TrimSpace(v)
		enabled = effort != "" && !strings.EqualFold(effort, "none")
	}
	if v, ok := root["effort"].(string); ok && effort == "" {
		effort = strings.TrimSpace(v)
		enabled = effort != "" && !strings.EqualFold(effort, "none")
	}
	if r := mapVal(root["reasoning"]); r != nil {
		if re := strings.TrimSpace(strVal(r["effort"])); re != "" {
			effort = re
			enabled = !strings.EqualFold(re, "none")
		}
	}
	if oc := mapVal(root["output_config"]); oc != nil {
		if oce := strings.TrimSpace(strVal(oc["effort"])); oce != "" {
			effort = oce
			enabled = !strings.EqualFold(oce, "none")
		}
	}
	if th := mapVal(root["thinking"]); th != nil {
		tType := strings.ToLower(strings.TrimSpace(strVal(th["type"])))
		budgetTokens = int32(intVal(th["budget_tokens"], 0))
		if tType == "enabled" || tType == "adaptive" || budgetTokens > 0 {
			enabled = true
			if effort == "" {
				effort = budgetToEffort(budgetTokens)
			}
		} else if tType == "disabled" {
			enabled = false
		}
	}
	if budgetTokens < 0 {
		budgetTokens = 0
	}
	return &edgepb.ReasoningConfig{
		Enabled:      enabled,
		Effort:       normalizeEffort(effort),
		BudgetTokens: budgetTokens,
	}
}

func budgetToEffort(budgetTokens int32) string {
	switch {
	case budgetTokens >= 32000:
		return "xhigh"
	case budgetTokens >= 16000:
		return "high"
	case budgetTokens >= 4000:
		return "medium"
	case budgetTokens > 0:
		return "low"
	default:
		return "medium"
	}
}

func normalizeEffort(effort string) string {
	if strings.TrimSpace(effort) == "" {
		return ""
	}
	lower := strings.ToLower(strings.TrimSpace(effort))
	switch lower {
	case "low", "minimal":
		return "low"
	case "medium":
		return "medium"
	case "high":
		return "high"
	case "xhigh", "extra_high":
		return "xhigh"
	case "max":
		return "max"
	default:
		return lower
	}
}

func parseStructuredOutput(root map[string]any) *edgepb.StructuredOutput {
	// 1. OpenAI Chat: response_format
	if rf := mapVal(root["response_format"]); rf != nil && strVal(rf["type"]) == "json_schema" {
		js := mapVal(rf["json_schema"])
		var schema any
		var name string
		var strict bool
		if js != nil {
			schema = js["schema"]
			name = strVal(js["name"])
			strict = boolVal(js["strict"], false)
		}
		if schema == nil {
			schema = rf["schema"]
		}
		if name == "" {
			name = firstNonEmptyRaw(strVal(rf["name"]), "response")
		}
		if !strict {
			strict = boolVal(rf["strict"], false)
		}
		schemaJSON := "{}"
		if schema != nil {
			schemaJSON = toJSONString(schema)
		}
		return &edgepb.StructuredOutput{Enabled: true, Name: name, JSONSchema: schemaJSON, Strict: strict}
	}

	// 2. OpenAI Responses: text.format
	if txt := mapVal(root["text"]); txt != nil {
		if tf := mapVal(txt["format"]); tf != nil && strVal(tf["type"]) == "json_schema" {
			schemaJSON := "{}"
			if tf["schema"] != nil {
				schemaJSON = toJSONString(tf["schema"])
			}
			return &edgepb.StructuredOutput{
				Enabled:    true,
				Name:       firstNonEmptyRaw(strVal(tf["name"]), "response"),
				JSONSchema: schemaJSON,
				Strict:     boolVal(tf["strict"], false),
			}
		}
	}

	// 3. Anthropic: output_format or output_config.format
	of := mapVal(root["output_format"])
	if of == nil {
		if oc := mapVal(root["output_config"]); oc != nil {
			of = mapVal(oc["format"])
		}
	}
	if of != nil && strVal(of["type"]) == "json_schema" {
		schema := of["schema"]
		if schema == nil {
			if js := mapVal(of["json_schema"]); js != nil {
				schema = js["schema"]
			}
		}
		schemaJSON := "{}"
		if schema != nil {
			schemaJSON = toJSONString(schema)
		}
		return &edgepb.StructuredOutput{
			Enabled:    true,
			Name:       firstNonEmptyRaw(strVal(of["name"]), "response"),
			JSONSchema: schemaJSON,
			Strict:     boolVal(of["strict"], false),
		}
	}

	return &edgepb.StructuredOutput{}
}

func parseSamplingParams(root map[string]any, stopSequences []string) *edgepb.SamplingParams {
	maxTokens := intVal(root["max_tokens"], intVal(root["max_completion_tokens"], intVal(root["max_output_tokens"], 0)))
	if maxTokens < 0 {
		maxTokens = 0
	}
	tempVal, hasTemp := floatVal(root["temperature"])
	topPVal, hasTopP := floatVal(root["top_p"])
	stops := append([]string(nil), stopSequences...)
	if stops == nil {
		stops = []string{}
	}
	return &edgepb.SamplingParams{
		MaxTokens:      int32(maxTokens),
		HasTemperature: hasTemp,
		Temperature:    tempVal,
		HasTopP:        hasTopP,
		TopP:           topPVal,
		StopSequences:  stops,
	}
}

var (
	reVolatileSystemReminder = regexp.MustCompile(`(?s)<system-reminder>.*?</system-reminder>`)
	reVolatileTotalTokens    = regexp.MustCompile(`(?s)<total_tokens>.*?</total_tokens>`)
	reVolatileTimeSampled    = regexp.MustCompile(`(?im)^[ \t]*Time sampled while preparing[^\r\n]*(?:\r?\n[ \t]*(?:Browser time zone for this request:|Elapsed since the preceding )[^\r\n]*)*\r?\n?`)
)

func stripVolatileSystemLines(text string) string {
	if text == "" {
		return ""
	}
	cleaned := reVolatileSystemReminder.ReplaceAllString(text, "")
	cleaned = reVolatileTotalTokens.ReplaceAllString(cleaned, "")
	cleaned = reVolatileTimeSampled.ReplaceAllString(cleaned, "")
	lines := strings.Split(cleaned, "\n")
	kept := make([]string, 0, len(lines))
	for _, line := range lines {
		trimmed := strings.TrimSpace(line)
		lower := strings.ToLower(trimmed)
		if strings.HasPrefix(lower, "x-anthropic-billing-header:") || strings.HasPrefix(lower, "today's date is ") {
			continue
		}
		kept = append(kept, line)
	}
	return strings.TrimSpace(strings.Join(kept, "\n"))
}

func extractStableSystemChannelFingerprint(systemBlocks []*edgepb.ContentBlock) string {
	for _, b := range systemBlocks {
		if b == nil || b.Text == "" {
			continue
		}
		cleaned := stripVolatileSystemLines(b.Text)
		if cleaned == "" {
			continue
		}
		// 仅取首条非空身份行（截断至 160B）作为渠道指纹：既能隔离共享同 user_id/session_id 的
		// 主会话/子 Agent/安全分类器，又避免后续段落中的动态特性开关（如 Agent Teams、技能/MCP 列表变更）
		// 引起 convKey 漂移而丢弃热会话。
		for _, line := range strings.Split(cleaned, "\n") {
			trimmed := strings.TrimSpace(line)
			if trimmed == "" {
				continue
			}
			if len(trimmed) > 160 {
				trimmed = trimmed[:160]
			}
			return Sha256Hex(trimmed)[:16]
		}
	}
	return "empty"
}

// BuildConversationKey 生成粘滞会话键（显式头/字段优先，自动前缀指纹兜底）
func BuildConversationKey(root map[string]any,
	headers http.Header,
	keyScope string,
	model string,
	systemBlocks []*edgepb.ContentBlock,
	messages []*edgepb.CanonicalMessage,
	tools []*edgepb.ToolDef) string {

	scope := strings.TrimSpace(keyScope)
	if scope == "" {
		scope = "0"
	}
	normModel := strings.ToLower(strings.TrimSpace(model))
	toolsMode := "notools"
	if len(tools) > 0 {
		toolsMode = "tools"
	}
	channelSig := toolsMode + "|" + extractStableSystemChannelFingerprint(systemBlocks)

	for _, h := range explicitSessionHeaders {
		if val := extractHeaderIgnoreCase(headers, h); val != "" {
			return Sha256Hex(scope + "|" + normModel + "|header:" + val + "|" + channelSig)
		}
	}

	if root != nil {
		cm := mapVal(root["client_metadata"])
		md := mapVal(root["metadata"])
		// 注意：不取 previous_response_id，因为它在 Responses API 中每轮都会递增变化，
		// 用它做会话键会导致每轮 convKey 漂移、缓存命中清零并触发冷启动重放。
		explicitField := firstNonBlankTrimmed(
			strVal(root["prompt_cache_key"]),
			strVal(root["session_id"]),
			strVal(root["conversation_id"]),
			strVal(root["thread_id"]),
			mapStr(cm, "thread_id"),
			mapStr(cm, "session_id"),
			mapStr(md, "session_id"),
			mapStr(md, "conversation_id"),
			mapStr(md, "thread_id"),
			mapStr(md, "user_id"),
		)
		if explicitField != "" {
			return Sha256Hex(scope + "|" + normModel + "|field:" + explicitField + "|" + channelSig)
		}
	}

	var sysText strings.Builder
	for _, b := range systemBlocks {
		if b != nil && b.Text != "" {
			if cleaned := stripVolatileSystemLines(b.Text); cleaned != "" {
				if sysText.Len() > 0 {
					sysText.WriteByte('\n')
				}
				sysText.WriteString(cleaned)
			}
		}
	}

	firstUserText := ""
	for _, m := range messages {
		if m != nil && strings.EqualFold(m.Role, "user") && len(m.Blocks) > 0 {
			var ub strings.Builder
			for _, b := range m.Blocks {
				if b != nil && b.Type == "text" && b.Text != "" {
					if cleaned := stripVolatileSystemLines(b.Text); cleaned != "" {
						if ub.Len() > 0 {
							ub.WriteByte('\n')
						}
						ub.WriteString(cleaned)
					}
				}
			}
			if ub.Len() > 0 {
				firstUserText = normalizeFirstUserText(ub.String())
				break
			}
		}
	}

	// 兜底指纹仅区分 tools/notools 模式与系统首行渠道身份（有首轮用户文本时不再对全量 system 文本做哈希，
	// 避免会话中途 Agent Teams / CLAUDE.md / 技能列表等系统段落微调导致 convKey 漂移触发冷启动重放）。
	sysSeed := extractStableSystemChannelFingerprint(systemBlocks)
	if firstUserText == "" {
		sysSeed = Sha256Hex(sysText.String())
	}
	rawSeed := scope + "|" + normModel + "|" +
		sysSeed + "|" +
		Sha256Hex(firstUserText) + "|" +
		toolsMode
	return Sha256Hex(rawSeed)
}

func normalizeFirstUserText(text string) string {
	trimmed := strings.TrimLeftFunc(text, unicode.IsSpace)
	if strings.HasPrefix(trimmed, compactSummaryMarker) {
		return compactSummaryMarker
	}
	return trimmed
}

// NormalizeIngressProtocol 归一化入站协议标识
func NormalizeIngressProtocol(protocol string) string {
	upper := strings.ToUpper(strings.TrimSpace(protocol))
	if upper == "" {
		return edgepb.IngressOpenAIChat
	}
	if strings.Contains(upper, "ANTHROPIC") || strings.Contains(upper, "MESSAGES") {
		return edgepb.IngressAnthropicMessages
	}
	if strings.Contains(upper, "RESPONSES") {
		return edgepb.IngressOpenAIResponses
	}
	return edgepb.IngressOpenAIChat
}

// NormalizeExternalCallID 确保对外/跨协议的 tool call ID 符合 ^[a-zA-Z0-9_-]+$
func NormalizeExternalCallID(rawCallID string) string {
	trimmed := strings.TrimSpace(rawCallID)
	if trimmed == "" {
		return "call_td_0"
	}
	valid := true
	for i := 0; i < len(trimmed); i++ {
		c := trimmed[i]
		if !((c >= 'a' && c <= 'z') || (c >= 'A' && c <= 'Z') || (c >= '0' && c <= '9') || c == '_' || c == '-') {
			valid = false
			break
		}
	}
	if valid {
		return trimmed
	}
	var sb strings.Builder
	sb.WriteString("call_")
	for i := 0; i < len(trimmed); i++ {
		c := trimmed[i]
		if (c >= 'a' && c <= 'z') || (c >= 'A' && c <= 'Z') || (c >= '0' && c <= '9') || c == '_' || c == '-' {
			sb.WriteByte(c)
		} else {
			sb.WriteByte('_')
		}
	}
	return sb.String()
}

// Sha256Hex 计算字符串的 lowercase hex SHA-256 摘要
func Sha256Hex(input string) string {
	sum := sha256.Sum256([]byte(input))
	return hex.EncodeToString(sum[:])
}

func appendOrMergeToolResultMessage(out *[]*edgepb.CanonicalMessage, role string, blocks []*edgepb.ContentBlock) {
	allToolResults := len(blocks) > 0
	for _, b := range blocks {
		if b == nil || b.Type != "tool_result" {
			allToolResults = false
			break
		}
	}
	if allToolResults && len(*out) > 0 {
		last := (*out)[len(*out)-1]
		lastAllTR := last.Role == "user" && len(last.Blocks) > 0
		for _, b := range last.Blocks {
			if b == nil || b.Type != "tool_result" {
				lastAllTR = false
				break
			}
		}
		if lastAllTR {
			last.Blocks = append(last.Blocks, blocks...)
			return
		}
	}
	*out = append(*out, &edgepb.CanonicalMessage{
		Role:   role,
		Blocks: append([]*edgepb.ContentBlock(nil), blocks...),
	})
}

func appendToAssistantMessage(out *[]*edgepb.CanonicalMessage, block *edgepb.ContentBlock) {
	if len(*out) > 0 {
		last := (*out)[len(*out)-1]
		if last.Role == "assistant" {
			last.Blocks = append(last.Blocks, block)
			return
		}
	}
	*out = append(*out, &edgepb.CanonicalMessage{
		Role:   "assistant",
		Blocks: []*edgepb.ContentBlock{block},
	})
}

func extractToolResultText(content any) string {
	if content == nil {
		return ""
	}
	if s, ok := content.(string); ok {
		return s
	}
	if arr, ok := content.([]any); ok {
		var sb strings.Builder
		for _, item := range arr {
			if s, ok := item.(string); ok {
				if sb.Len() > 0 {
					sb.WriteByte('\n')
				}
				sb.WriteString(s)
			} else if obj, ok := item.(map[string]any); ok {
				t := firstNonEmptyRaw(strVal(obj["text"]), strVal(obj["content"]))
				if t != "" {
					if sb.Len() > 0 {
						sb.WriteByte('\n')
					}
					sb.WriteString(t)
				}
			}
		}
		return sb.String()
	}
	return toJSONString(content)
}

func extractCompactionSummaryText(b map[string]any) string {
	if b == nil {
		return ""
	}
	raw := firstNonEmptyRaw(extractContentText(b["content"]), strVal(b["text"]), strVal(b["summary"]))
	return strings.TrimSpace(raw)
}

func formatCompactionSummaryBlockText(summary string) string {
	trimmed := strings.TrimSpace(summary)
	if trimmed == "" {
		return ""
	}
	if strings.HasPrefix(trimmed, "[Compacted Summary]") || strings.HasPrefix(trimmed, compactSummaryMarker) {
		return trimmed
	}
	return "[Compacted Summary]\n" + trimmed
}

func extractContentText(content any) string {
	if content == nil {
		return ""
	}
	if s, ok := content.(string); ok {
		return s
	}
	if arr, ok := content.([]any); ok {
		var sb strings.Builder
		for _, part := range arr {
			if s, ok := part.(string); ok {
				if sb.Len() > 0 {
					sb.WriteByte('\n')
				}
				sb.WriteString(s)
			} else if obj, ok := part.(map[string]any); ok {
				if t := strVal(obj["text"]); t != "" {
					if sb.Len() > 0 {
						sb.WriteByte('\n')
					}
					sb.WriteString(t)
				}
			}
		}
		return sb.String()
	}
	return ""
}

func toCustomToolArgsJSON(rawInput string) string {
	if rawInput == "" {
		return `{"input":""}`
	}
	trimmed := strings.TrimSpace(rawInput)
	if strings.HasPrefix(trimmed, "{") && strings.HasSuffix(trimmed, "}") {
		return trimmed
	}
	b, err := json.Marshal(map[string]string{"input": rawInput})
	if err != nil {
		return `{"input":""}`
	}
	return string(b)
}

func extractJSONStringOrDefault(node any, def string) string {
	if node == nil {
		return def
	}
	if s, ok := node.(string); ok {
		return s
	}
	return toJSONString(node)
}

func toJSONString(node any) string {
	b, err := json.Marshal(node)
	if err != nil {
		return "{}"
	}
	return string(b)
}

func cleanMediaType(raw string) string {
	lower := strings.ToLower(strings.TrimSpace(raw))
	if lower == "" {
		return "image/png"
	}
	if semi := strings.IndexByte(lower, ';'); semi > 0 {
		lower = strings.TrimSpace(lower[:semi])
	}
	switch lower {
	case "image/jpg":
		return "image/jpeg"
	case "image/jpeg", "image/png", "image/gif", "image/webp", "image/heic", "image/heif":
		return lower
	default:
		// 保留非空未知 MIME（如 application/pdf）以便下游多模态校验显式报错，而不是静默伪装成 image/png
		return lower
	}
}

func extractHeaderIgnoreCase(headers http.Header, name string) string {
	if headers == nil || name == "" {
		return ""
	}
	if v := strings.TrimSpace(headers.Get(name)); v != "" {
		return v
	}
	for k, vals := range headers {
		if strings.EqualFold(strings.TrimSpace(k), name) && len(vals) > 0 {
			if v := strings.TrimSpace(vals[0]); v != "" {
				return v
			}
		}
	}
	return ""
}

func strVal(v any) string {
	if s, ok := v.(string); ok {
		return s
	}
	return ""
}

func boolVal(v any, def bool) bool {
	if b, ok := v.(bool); ok {
		return b
	}
	return def
}

func intVal(v any, def int) int {
	switch n := v.(type) {
	case json.Number:
		if i, err := n.Int64(); err == nil {
			return int(i)
		}
		if f, err := n.Float64(); err == nil {
			return int(f)
		}
	case float64:
		return int(n)
	case int:
		return n
	case int64:
		return int(n)
	}
	return def
}

func floatVal(v any) (float64, bool) {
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

func mapVal(v any) map[string]any {
	if m, ok := v.(map[string]any); ok {
		return m
	}
	return nil
}

func mapStr(m map[string]any, key string) string {
	if m == nil {
		return ""
	}
	return strVal(m[key])
}

func firstNonEmptyRaw(vals ...string) string {
	for _, v := range vals {
		if v != "" {
			return v
		}
	}
	return ""
}

func firstNonBlankTrimmed(vals ...string) string {
	for _, v := range vals {
		if strings.TrimSpace(v) != "" {
			return strings.TrimSpace(v)
		}
	}
	return ""
}
