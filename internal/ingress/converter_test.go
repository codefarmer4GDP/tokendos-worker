package ingress

import (
	"net/http"
	"strings"
	"testing"

	"github.com/codefarmer4GDP/tokendos-worker/internal/classify"
	edgepb "github.com/codefarmer4GDP/tokendos-worker/internal/proto"
)

func TestAnthropicConversionAndThinkingSignatureStripping(t *testing.T) {
	body := []byte(`{
		"model": "claude-sonnet-4-5",
		"stream": true,
		"system": [{"type":"text","text":"Sys A"}],
		"thinking": {"type": "enabled", "budget_tokens": 16000},
		"messages": [
			{"role":"user","content":"Read main.go"},
			{"role":"assistant","content":[
				{"type":"thinking","thinking":"need to check","signature":"sig_ant_xyz"},
				{"type":"redacted_thinking","data":"encrypted"},
				{"type":"tool_use","id":"call:weird/1","name":"read","input":{"path":"main.go"}}
			]},
			{"role":"user","content":[
				{"type":"tool_result","tool_use_id":"call:weird/1","content":[{"type":"text","text":"package main"}]}
			]}
		],
		"tools": [{"name":"read","description":"read file","input_schema":{"type":"object","properties":{"path":{"type":"string"}}}}]
	}`)
	req, err := ToCanonicalRequest(body, edgepb.IngressAnthropicMessages, "req-1", "key:k1", nil, nil)
	if err != nil {
		t.Fatalf("ToCanonicalRequest failed: %v", err)
	}
	if req.Model != "claude-sonnet-4-5" || !req.Stream {
		t.Fatalf("unexpected header fields: %+v", req)
	}
	if len(req.SystemBlocks) != 1 || req.SystemBlocks[0].Text != "Sys A" {
		t.Fatalf("unexpected system blocks: %+v", req.SystemBlocks)
	}
	if req.Reasoning == nil || !req.Reasoning.Enabled || req.Reasoning.Effort != "high" {
		t.Fatalf("expected reasoning effort=high, got %+v", req.Reasoning)
	}
	if len(req.Messages) != 3 {
		t.Fatalf("expected 3 messages, got %d", len(req.Messages))
	}
	asst := req.Messages[1]
	if len(asst.Blocks) != 2 || asst.Blocks[0].Type != "thinking" || asst.Blocks[0].Signature != "" {
		t.Fatalf("expected thinking signature stripped and redacted_thinking removed, got %+v", asst.Blocks)
	}
	if asst.Blocks[1].CallID != "call_call_weird_1" {
		t.Fatalf("unexpected normalized call id: %s", asst.Blocks[1].CallID)
	}
}

func TestOpenAIChatToolMergingAndResponsesCustomTools(t *testing.T) {
	chatBody := []byte(`{
		"model": "gpt-6.2-sol",
		"messages": [
			{"role":"system","content":"be concise"},
			{"role":"user","content":"hi"},
			{"role":"tool","tool_call_id":"c1","content":"r1"},
			{"role":"tool","tool_call_id":"c2","content":"r2"}
		]
	}`)
	chatReq, err := ToCanonicalRequest(chatBody, edgepb.IngressOpenAIChat, "req-2", "key:1", nil, nil)
	if err != nil {
		t.Fatalf("openAIChat failed: %v", err)
	}
	if len(chatReq.SystemBlocks) != 1 || len(chatReq.Messages) != 2 || len(chatReq.Messages[1].Blocks) != 2 {
		t.Fatalf("expected merged tool_result blocks, got sys=%d msgs=%+v", len(chatReq.SystemBlocks), chatReq.Messages)
	}

	respBody := []byte(`{
		"model": "gpt-5.3-codex",
		"instructions": "sys inst",
		"reasoning": {"effort": "xhigh"},
		"text": {"format": {"type":"json_schema","name":"ans","strict":true,"schema":{"type":"object"}}},
		"input": [
			{"type":"message","role":"user","content":[{"type":"input_text","text":"run patch"}]},
			{"type":"custom_tool_call","call_id":"ct_1","name":"apply_patch","input":"*** Begin Patch"},
			{"type":"custom_tool_call_output","call_id":"ct_1","output":"ok"}
		],
		"tools": [{"type":"custom","name":"apply_patch"}]
	}`)
	cls := classify.Classify(respBody, http.Header{}, false)
	respReq, err := ToCanonicalRequest(respBody, edgepb.IngressOpenAIResponses, "req-3", "key:1", nil, &cls)
	if err != nil {
		t.Fatalf("responses failed: %v", err)
	}
	if respReq.Reasoning.Effort != "xhigh" || !respReq.OutputSchema.Enabled || respReq.OutputSchema.Name != "ans" {
		t.Fatalf("unexpected responses reasoning/schema: %+v %+v", respReq.Reasoning, respReq.OutputSchema)
	}
	if len(respReq.Tools) != 1 || respReq.Tools[0].ToolType != "custom" {
		t.Fatalf("expected custom tool, got %+v", respReq.Tools)
	}
	if respReq.ConversationKey == "" {
		t.Fatalf("expected non-empty conversation key")
	}
}

func TestBuildConversationKeyIsolatesAuxiliaryChannelsAndBillingHeader(t *testing.T) {
	mainHeaders := http.Header{}
	mainSys1 := []*edgepb.ContentBlock{{
		Type: "text",
		Text: "x-anthropic-billing-header: cc_version=2.1.332.cf6; cc_entrypoint=cli;\nToday's date is 2026-11-27.\n\nYou are Claude Code, Anthropic's official CLI for Claude.\n<system-reminder>dynamic 1</system-reminder>",
	}}
	mainSys2 := []*edgepb.ContentBlock{{
		Type: "text",
		Text: "x-anthropic-billing-header: cc_version=2.1.332.9ab; cc_entrypoint=cli;\nToday's date is 2026-11-28.\n\nYou are Claude Code, Anthropic's official CLI for Claude.\n<system-reminder>dynamic 2</system-reminder>",
	}}
	guardSys := []*edgepb.ContentBlock{{
		Type: "text",
		Text: "x-anthropic-billing-header: cc_version=2.1.332.68a; cc_entrypoint=cli;\n\nYou are a security monitor for autonomous AI coding agents.",
	}}

	tools := []*edgepb.ToolDef{{Name: "Read", ToolType: "function", InputSchemaJSON: "{}"}}
	msgs1 := []*edgepb.CanonicalMessage{{Role: "user", Blocks: []*edgepb.ContentBlock{{Type: "text", Text: "Check main.go"}}}}
	msgs2 := append(msgs1,
		&edgepb.CanonicalMessage{Role: "assistant", Blocks: []*edgepb.ContentBlock{{Type: "text", Text: "OK"}}},
		&edgepb.CanonicalMessage{Role: "user", Blocks: []*edgepb.ContentBlock{{Type: "text", Text: "Next step"}}},
	)

	// 1. 显式 metadata.user_id 相同、模型相同：主会话跨轮 billing header 变更，convKey 必须保持一致
	rootMain1 := map[string]any{"metadata": map[string]any{"user_id": "u_same_1"}}
	rootMain2 := map[string]any{"metadata": map[string]any{"user_id": "u_same_1"}}
	rootGuard := map[string]any{"metadata": map[string]any{"user_id": "u_same_1"}}

	kMain1 := BuildConversationKey(rootMain1, mainHeaders, "k1", "claude-opus-5-5-high", mainSys1, msgs1, tools)
	kMain2 := BuildConversationKey(rootMain2, mainHeaders, "k1", "claude-opus-5-5-high", mainSys2, msgs2, tools)
	if kMain1 != kMain2 {
		t.Fatalf("expected stable main convKey across billing header/date drift, got %s vs %s", kMain1, kMain2)
	}

	// 2. 同 user_id + 同模型下的安全分类器（无 tools + 不同 system 核心）必须隔离成不同 convKey
	kGuard := BuildConversationKey(rootGuard, mainHeaders, "k1", "claude-opus-5-5-high", guardSys, msgs1, nil)
	if kGuard == kMain1 {
		t.Fatalf("expected security monitor convKey to differ from main session convKey, both got %s", kGuard)
	}

	// 3. 无显式会话字段走 fallback 指纹时，billing header 变更也不得漂移
	kFallback1 := BuildConversationKey(map[string]any{}, mainHeaders, "k1", "claude-opus-5-5-high", mainSys1, msgs1, tools)
	kFallback2 := BuildConversationKey(map[string]any{}, mainHeaders, "k1", "claude-opus-5-5-high", mainSys2, msgs2, tools)
	if kFallback1 != kFallback2 {
		t.Fatalf("expected stable fallback convKey across billing header drift, got %s vs %s", kFallback1, kFallback2)
	}
}

func TestResponsesNamespaceSubToolsPreserveType(t *testing.T) {
	respBody := []byte(`{
		"model": "gpt-5.3-codex",
		"input": [{"type":"message","role":"user","content":[{"type":"input_text","text":"what time is it?"}]}],
		"tools": [
			{
				"type": "namespace",
				"name": "clock",
				"description": "Clock",
				"tools": [
					{"type": "function", "name": "now", "parameters": {"type": "object", "properties": {}}},
					{"type": "custom", "name": "alarm"}
				]
			}
		]
	}`)
	cls := classify.Classify(respBody, http.Header{}, false)
	req, err := ToCanonicalRequest(respBody, edgepb.IngressOpenAIResponses, "req-ns-1", "key:1", nil, &cls)
	if err != nil {
		t.Fatalf("responses namespace conversion failed: %v", err)
	}
	if len(req.Tools) != 2 {
		t.Fatalf("expected 2 parsed sub-tools, got %+v", req.Tools)
	}
	if req.Tools[0].Name != "now" || req.Tools[0].NamespaceName != "clock" || req.Tools[0].ToolType != "function" {
		t.Fatalf("expected function sub-tool now in clock, got %+v", req.Tools[0])
	}
	if req.Tools[1].Name != "alarm" || req.Tools[1].NamespaceName != "clock" || req.Tools[1].ToolType != "custom" {
		t.Fatalf("expected custom sub-tool alarm in clock, got %+v", req.Tools[1])
	}
}

func TestAnthropicAndChatBuiltinToolStrippedAndToolChoiceNormalized(t *testing.T) {
	anthropicMixed := []byte(`{
		"model": "gemini-4-hydrogen",
		"messages": [{"role": "user", "content": "search news"}],
		"tools": [
			{"type": "web_search_20250305", "name": "web_search", "max_uses": 8},
			{"name": "read", "input_schema": {"type": "object", "properties": {"path": {"type": "string"}}}}
		],
		"tool_choice": {"type": "tool", "name": "web_search"}
	}`)
	cls := classify.Classify(anthropicMixed, http.Header{}, false)
	req, err := ToCanonicalRequest(anthropicMixed, edgepb.IngressAnthropicMessages, "req-ws-1", "key:1", nil, &cls)
	if err != nil {
		t.Fatalf("ToCanonicalRequest failed: %v", err)
	}
	if len(req.Tools) != 1 || req.Tools[0].Name != "read" {
		t.Fatalf("expected only client tool 'read' kept, got %+v", req.Tools)
	}
	if req.ToolChoice == nil || req.ToolChoice.Mode != "AUTO" {
		t.Fatalf("expected tool_choice normalized to AUTO, got %+v", req.ToolChoice)
	}

	chatOnlyBuiltin := []byte(`{
		"model": "gemini-4-hydrogen",
		"messages": [{"role": "user", "content": "search"}],
		"tools": [{"type": "web_search_preview", "name": "web_search"}],
		"tool_choice": {"type": "function", "function": {"name": "web_search"}}
	}`)
	chatCls := classify.Classify(chatOnlyBuiltin, http.Header{}, false)
	chatReq, err := ToCanonicalRequest(chatOnlyBuiltin, edgepb.IngressOpenAIChat, "req-ws-2", "key:1", nil, &chatCls)
	if err != nil {
		t.Fatalf("ToCanonicalRequest chat failed: %v", err)
	}
	if len(chatReq.Tools) != 0 {
		t.Fatalf("expected 0 tools after stripping builtin tool, got %+v", chatReq.Tools)
	}
	if chatReq.ToolChoice == nil || chatReq.ToolChoice.Mode != "AUTO" {
		t.Fatalf("expected chat tool_choice normalized to AUTO, got %+v", chatReq.ToolChoice)
	}
}

func TestOpenAIImagePartAndCleanMediaTypeBoundaries(t *testing.T) {
	// 1. 首尾空白 + 大写 DATA: + image/jpg 归一化 + ;base64 后带换行
	blk1 := parseOpenAIImagePart(map[string]any{
		"type": "image_url",
		"image_url": map[string]any{
			"url": "  DATA:image/jpg;base64,iVBOR\nAA==  ",
		},
	})
	if blk1 == nil || blk1.MediaType != "image/jpeg" || blk1.DataOrURL != "iVBOR\nAA==" {
		t.Fatalf("unexpected parsed data URI image block: %+v", blk1)
	}

	// 2. 非 base64 data URI 保留完整原文，不误切文本当 base64
	blk2 := parseOpenAIImagePart(map[string]any{
		"type": "input_image",
		"url":  "data:image/png,raw-not-base64",
	})
	if blk2 == nil || blk2.MediaType != "image/png" || blk2.DataOrURL != "data:image/png,raw-not-base64" {
		t.Fatalf("expected non-base64 data URI preserved verbatim, got %+v", blk2)
	}

	// 3. heic 保留真实类型，application/pdf 不被伪装为 image/png
	if got := cleanMediaType("image/heic"); got != "image/heic" {
		t.Fatalf("expected image/heic preserved, got %q", got)
	}
	if got := cleanMediaType("application/pdf"); got != "application/pdf" {
		t.Fatalf("expected application/pdf preserved for downstream validation, got %q", got)
	}
}

func TestAnthropicInlineSystemMessagesHoistedAndStableConvKey(t *testing.T) {
	turn1 := []byte(`{
		"model": "gemini-4-hydrogen-high",
		"stream": true,
		"metadata": {"user_id": "{\"device_id\":\"dev1\",\"session_id\":\"sess-cd-1\"}"},
		"system": [
			{"type":"text","text":"x-anthropic-billing-header: cc_version=2.1.334.fac; cc_entrypoint=claude-desktop-3p;"},
			{"type":"text","text":"You are Claude Code, Anthropic's official CLI for Claude."}
		],
		"tools": [{"name":"Bash","description":"Run shell","input_schema":{"type":"object","properties":{}}}],
		"messages": [
			{"role":"user","content":[{"type":"text","text":"inspect repo"}]},
			{"role":"system","content":"<system-reminder>\n# Environment\n - Primary working directory: /Users/dev/project\n</system-reminder>"}
		]
	}`)
	turn2 := []byte(`{
		"model": "gemini-4-hydrogen-high",
		"stream": true,
		"metadata": {"user_id": "{\"device_id\":\"dev1\",\"session_id\":\"sess-cd-1\"}"},
		"system": [
			{"type":"text","text":"x-anthropic-billing-header: cc_version=2.1.334.fac; cc_entrypoint=claude-desktop-3p;"},
			{"type":"text","text":"You are Claude Code, Anthropic's official CLI for Claude."}
		],
		"tools": [{"name":"Bash","description":"Run shell","input_schema":{"type":"object","properties":{}}}],
		"messages": [
			{"role":"user","content":[{"type":"text","text":"inspect repo"}]},
			{"role":"system","content":"<system-reminder>\n# Environment\n - Primary working directory: /Users/dev/project\n</system-reminder>"},
			{"role":"assistant","content":[{"type":"tool_use","id":"agy_call_abc_1","name":"Bash","input":{"command":"ls"}}]},
			{"role":"user","content":[{"type":"tool_result","tool_use_id":"agy_call_abc_1","content":"README.md"}]},
			{"role":"system","content":"<system-reminder>\n<total_tokens>14962462 tokens left</total_tokens>\n</system-reminder>"}
		]
	}`)

	cls1 := classify.Classify(turn1, http.Header{}, false)
	req1, err := ToCanonicalRequest(turn1, edgepb.IngressAnthropicMessages, "req-cd-1", "key:1", nil, &cls1)
	if err != nil {
		t.Fatalf("turn1 conversion failed: %v", err)
	}
	cls2 := classify.Classify(turn2, http.Header{}, false)
	req2, err := ToCanonicalRequest(turn2, edgepb.IngressAnthropicMessages, "req-cd-2", "key:1", nil, &cls2)
	if err != nil {
		t.Fatalf("turn2 conversion failed: %v", err)
	}

	if req1.ConversationKey != req2.ConversationKey {
		t.Fatalf("expected identical convKey across Claude Desktop turns, got %q vs %q", req1.ConversationKey, req2.ConversationKey)
	}
	for i, m := range req2.Messages {
		if m.Role == "system" || m.Role == "developer" {
			t.Fatalf("expected inline system message hoisted out of Messages[%d], got %+v", i, m)
		}
	}
	if len(req2.Messages) != 3 {
		t.Fatalf("expected 3 canonical messages (user, assistant, user tool_result), got %d", len(req2.Messages))
	}
	last := req2.Messages[len(req2.Messages)-1]
	if last.Role != "user" || len(last.Blocks) != 1 || last.Blocks[0].Type != "tool_result" || last.Blocks[0].CallID != "agy_call_abc_1" {
		t.Fatalf("expected last message to be tool_result for agy_call_abc_1, got %+v", last)
	}
	if len(req1.SystemBlocks) != 3 {
		t.Fatalf("expected inline # Environment system hoisted into SystemBlocks (3 total), got %d", len(req1.SystemBlocks))
	}

	// 无显式 metadata.user_id 兜底路径同样应保持 convKey 稳定
	turn1NoMeta := []byte(`{
		"model": "gemini-4-hydrogen-high",
		"system": [{"type":"text","text":"You are Claude Code."}],
		"tools": [{"name":"Bash","input_schema":{"type":"object","properties":{}}}],
		"messages": [
			{"role":"user","content":"inspect repo"},
			{"role":"system","content":"<system-reminder>\n# Environment\n</system-reminder>"}
		]
	}`)
	turn2NoMeta := []byte(`{
		"model": "gemini-4-hydrogen-high",
		"system": [{"type":"text","text":"You are Claude Code."}],
		"tools": [{"name":"Bash","input_schema":{"type":"object","properties":{}}}],
		"messages": [
			{"role":"user","content":"inspect repo"},
			{"role":"system","content":"<system-reminder>\n# Environment\n</system-reminder>"},
			{"role":"assistant","content":[{"type":"tool_use","id":"agy_call_abc_1","name":"Bash","input":{}}]},
			{"role":"user","content":[{"type":"tool_result","tool_use_id":"agy_call_abc_1","content":"ok"}]},
			{"role":"system","content":"<system-reminder>\n<total_tokens>14960000 tokens left</total_tokens>\n</system-reminder>"}
		]
	}`)
	r1, err := ToCanonicalRequest(turn1NoMeta, edgepb.IngressAnthropicMessages, "req-nm-1", "key:1", nil, nil)
	if err != nil {
		t.Fatalf("turn1NoMeta failed: %v", err)
	}
	r2, err := ToCanonicalRequest(turn2NoMeta, edgepb.IngressAnthropicMessages, "req-nm-2", "key:1", nil, nil)
	if err != nil {
		t.Fatalf("turn2NoMeta failed: %v", err)
	}
	if r1.ConversationKey != r2.ConversationKey {
		t.Fatalf("expected identical fallback convKey with trailing total_tokens system reminder, got %q vs %q", r1.ConversationKey, r2.ConversationKey)
	}
}

func TestAnthropicCompactionBlocksPreserved(t *testing.T) {
	body := []byte(`{
		"model": "claude-opus-4-6",
		"stream": true,
		"messages": [
			{"role":"user","content":"Start long task"},
			{"role":"assistant","content":[
				{"type":"compaction","content":"Task summary: step 1 and 2 done, step 3 pending.","encrypted_content":"enc_blob"},
				{"type":"text","text":"Continuing step 3."}
			]},
			{"role":"user","content":[
				{"type":"compaction_summary","content":[{"type":"text","text":"User-side summary anchor"}]},
				{"type":"text","text":"Proceed with step 3"}
			]}
		]
	}`)
	req, err := ToCanonicalRequest(body, edgepb.IngressAnthropicMessages, "req-comp-1", "key:1", nil, nil)
	if err != nil {
		t.Fatalf("ToCanonicalRequest failed: %v", err)
	}
	if len(req.Messages) != 3 {
		t.Fatalf("expected 3 messages, got %d", len(req.Messages))
	}
	if len(req.Messages[1].Blocks) != 2 || !strings.Contains(req.Messages[1].Blocks[0].Text, "[Compacted Summary]") || !strings.Contains(req.Messages[1].Blocks[0].Text, "step 1 and 2 done") {
		t.Fatalf("expected assistant compaction block preserved as [Compacted Summary], got %+v", req.Messages[1].Blocks)
	}
	if len(req.Messages[2].Blocks) != 2 || !strings.Contains(req.Messages[2].Blocks[0].Text, "User-side summary anchor") {
		t.Fatalf("expected user compaction_summary block preserved, got %+v", req.Messages[2].Blocks)
	}
}

func TestBuildConversationKeyIgnoresVolatilePreviousResponseID(t *testing.T) {
	sys := []*edgepb.ContentBlock{{Type: "text", Text: "You are a helpful coding assistant."}}
	msgs1 := []*edgepb.CanonicalMessage{
		{Role: "user", Blocks: []*edgepb.ContentBlock{{Type: "text", Text: "排查 5027833"}}},
	}
	msgs2 := []*edgepb.CanonicalMessage{
		{Role: "user", Blocks: []*edgepb.ContentBlock{{Type: "text", Text: "排查 5027833"}}},
		{Role: "assistant", Blocks: []*edgepb.ContentBlock{{Type: "text", Text: "已查到两处代码问题"}}},
		{Role: "user", Blocks: []*edgepb.ContentBlock{{Type: "text", Text: "修复"}}},
	}

	root1 := map[string]any{"previous_response_id": "resp_turn_001"}
	root2 := map[string]any{"previous_response_id": "resp_turn_002"}

	k1 := BuildConversationKey(root1, http.Header{}, "key:1", "gpt-5.3-codex", sys, msgs1, nil)
	k2 := BuildConversationKey(root2, http.Header{}, "key:1", "gpt-5.3-codex", sys, msgs2, nil)
	if k1 != k2 {
		t.Fatalf("expected BuildConversationKey to ignore volatile previous_response_id, got %s vs %s", k1, k2)
	}
}

func TestResponsesCompactionItemPreserved(t *testing.T) {
	body := []byte(`{
		"model": "gpt-5.3-codex",
		"stream": true,
		"input": [
			{"type":"compaction_summary","summary":"Earlier turns diagnosed 5027833 and 1004159."},
			{"type":"message","role":"user","content":[{"type":"input_text","text":"修复"}]}
		]
	}`)
	req, err := ToCanonicalRequest(body, edgepb.IngressOpenAIResponses, "req-resp-comp-1", "key:1", nil, nil)
	if err != nil {
		t.Fatalf("ToCanonicalRequest failed: %v", err)
	}
	if len(req.Messages) != 2 {
		t.Fatalf("expected 2 messages (compaction summary + user), got %d", len(req.Messages))
	}
	if !strings.Contains(req.Messages[0].Blocks[0].Text, "[Compacted Summary]") ||
		!strings.Contains(req.Messages[0].Blocks[0].Text, "Earlier turns diagnosed 5027833") {
		t.Fatalf("expected Responses compaction_summary preserved, got %+v", req.Messages[0].Blocks)
	}
}

func TestToCanonicalRequestKeepsConversationKeyAcrossMidSystemAndTimeSampled(t *testing.T) {
	body1 := []byte(`{
		"model": "gemini-4-hydrogen",
		"stream": true,
		"messages": [
			{"role": "system", "content": "Base system prompt"},
			{"role": "user", "content": "Time sampled while preparing turn 1, step 1: 2026-12-07T17:01:09+08:00\nBrowser time zone for this request: Asia/Shanghai.\n排查 5027833"}
		]
	}`)
	body2 := []byte(`{
		"model": "gemini-4-hydrogen",
		"stream": true,
		"messages": [
			{"role": "system", "content": "Base system prompt"},
			{"role": "user", "content": "排查 5027833"},
			{"role": "assistant", "content": "已排查完成"},
			{"role": "system", "content": "<total_tokens>1000</total_tokens> mid-turn reminder"},
			{"role": "user", "content": "修复"},
			{"role": "user", "content": "Time sampled while preparing turn 2, step 1: 2026-12-07T17:09:00+08:00"}
		]
	}`)
	req1, err := ToCanonicalRequest(body1, edgepb.IngressOpenAIChat, "r1", "key:1", nil, nil)
	if err != nil {
		t.Fatalf("req1 failed: %v", err)
	}
	req2, err := ToCanonicalRequest(body2, edgepb.IngressOpenAIChat, "r2", "key:1", nil, nil)
	if err != nil {
		t.Fatalf("req2 failed: %v", err)
	}
	if req1.ConversationKey != req2.ConversationKey {
		t.Fatalf("expected identical ConversationKey across mid-turn system & time-sampled lines, got %s vs %s", req1.ConversationKey, req2.ConversationKey)
	}
}

func TestBuildConversationKeyStableAcrossMidSessionSystemFeatureToggle(t *testing.T) {
	sysTurn1 := []*edgepb.ContentBlock{{
		Type: "text",
		Text: "You are an AI agent powered by DeepSeek Harness.\n\nYou are a coding agent powered by the gemini-4-hydrogen model.\n\nAgent Teams is available in this session.\n\nThe Team Lead and all teammates share the same working directory.",
	}}
	sysTurn2 := []*edgepb.ContentBlock{{
		Type: "text",
		Text: "You are an AI agent powered by DeepSeek Harness.\n\nYou are a coding agent powered by the gemini-4-hydrogen model.\n\nTokens prefixed with @ are paths the user explicitly referenced.",
	}}
	subagentSys := []*edgepb.ContentBlock{{
		Type: "text",
		Text: "You are a file search specialist for DeepSeek Harness.\n\nTokens prefixed with @ are paths.",
	}}
	tools := []*edgepb.ToolDef{{Name: "read", ToolType: "function", InputSchemaJSON: "{}"}}
	msgs1 := []*edgepb.CanonicalMessage{{Role: "user", Blocks: []*edgepb.ContentBlock{{Type: "text", Text: "5027833看看这个线上消费日志id"}}}}
	msgs2 := []*edgepb.CanonicalMessage{
		{Role: "user", Blocks: []*edgepb.ContentBlock{{Type: "text", Text: "5027833看看这个线上消费日志id"}}},
		{Role: "assistant", Blocks: []*edgepb.ContentBlock{{Type: "text", Text: "已排查完成"}}},
		{Role: "user", Blocks: []*edgepb.ContentBlock{{Type: "text", Text: "修复"}}},
	}

	// 1. 显式 session_id 路径：动态系统段落（Agent Teams 开关）变化不得导致 convKey 漂移
	root := map[string]any{"metadata": map[string]any{"session_id": "sess-ds-1"}}
	k1 := BuildConversationKey(root, http.Header{}, "key:1", "gemini-4-hydrogen-high", sysTurn1, msgs1, tools)
	k2 := BuildConversationKey(root, http.Header{}, "key:1", "gemini-4-hydrogen-high", sysTurn2, msgs2, tools)
	if k1 != k2 {
		t.Fatalf("expected stable explicit convKey when Agent Teams section toggles, got %s vs %s", k1, k2)
	}
	// 不同首行身份的子 Agent 仍应隔离
	kSub := BuildConversationKey(root, http.Header{}, "key:1", "gemini-4-hydrogen-high", subagentSys, msgs1, tools)
	if kSub == k1 {
		t.Fatalf("expected subagent channel with distinct first system line to stay isolated, got same %s", kSub)
	}

	// 2. 无显式 session_id 的兜底路径：同样应保持 convKey 稳定，命中热会话
	kf1 := BuildConversationKey(map[string]any{}, http.Header{}, "key:1", "gemini-4-hydrogen-high", sysTurn1, msgs1, tools)
	kf2 := BuildConversationKey(map[string]any{}, http.Header{}, "key:1", "gemini-4-hydrogen-high", sysTurn2, msgs2, tools)
	if kf1 != kf2 {
		t.Fatalf("expected stable fallback convKey when Agent Teams section toggles, got %s vs %s", kf1, kf2)
	}
}
