package engine

import (
	"strings"
	"testing"

	edgepb "github.com/codefarmer4GDP/tokendos-worker/internal/proto"
)

func TestEvaluatePrefixMatch(t *testing.T) {
	tools := []*edgepb.ToolDef{{Name: "read", ToolType: "function", InputSchemaJSON: "{}"}}

	// Round 1: new
	req1 := &edgepb.CanonicalRequest{
		ConversationKey: "conv-1",
		Tools:           tools,
		Messages: []*edgepb.CanonicalMessage{
			{Role: "user", Blocks: []*edgepb.ContentBlock{{Type: "text", Text: "Remember code X1"}}},
		},
	}
	res1 := EvaluatePrefixMatch(nil, req1, nil)
	if res1.Mode != MatchNew || res1.IncrementalUserText != "Remember code X1" {
		t.Fatalf("expected MatchNew, got %+v", res1)
	}
	snap1 := BuildSnapshot(req1)

	// Round 2: incremental_turn
	req2 := &edgepb.CanonicalRequest{
		ConversationKey: "conv-1",
		Tools:           tools,
		Messages: []*edgepb.CanonicalMessage{
			{Role: "user", Blocks: []*edgepb.ContentBlock{{Type: "text", Text: "Remember code X1"}}},
			{Role: "assistant", Blocks: []*edgepb.ContentBlock{{Type: "text", Text: "OK"}}},
			{Role: "user", Blocks: []*edgepb.ContentBlock{{Type: "text", Text: "What was the code?"}}},
		},
	}
	res2 := EvaluatePrefixMatch(snap1, req2, nil)
	if res2.Mode != MatchIncrementalTurn || res2.IncrementalUserText != "What was the code?" {
		t.Fatalf("expected MatchIncrementalTurn, got %+v", res2)
	}
	snap2 := BuildSnapshot(req2)

	// Round 3: tool_resume
	req3 := &edgepb.CanonicalRequest{
		ConversationKey: "conv-1",
		Tools:           tools,
		Messages: []*edgepb.CanonicalMessage{
			{Role: "user", Blocks: []*edgepb.ContentBlock{{Type: "text", Text: "Remember code X1"}}},
			{Role: "assistant", Blocks: []*edgepb.ContentBlock{{Type: "tool_use", CallID: "call_1", ToolName: "read"}}},
			{Role: "tool", Blocks: []*edgepb.ContentBlock{{Type: "tool_result", CallID: "call_1", Text: "hello world"}}},
		},
	}
	res3 := EvaluatePrefixMatch(snap2, req3, map[string]bool{"call_1": true})
	if res3.Mode != MatchToolResume || len(res3.MatchedToolResults) != 1 || res3.MatchedToolResults[0].Output != "hello world" {
		t.Fatalf("expected MatchToolResume, got %+v", res3)
	}

	// Round 4: diverged (pending tool call not answered)
	res4 := EvaluatePrefixMatch(snap2, req2, map[string]bool{"call_999": true})
	if res4.Mode != MatchDiverged {
		t.Fatalf("expected MatchDiverged when pending tool call mismatched, got %+v", res4)
	}
}

func TestStopSequenceFilterAcrossChunks(t *testing.T) {
	filter := NewStopSequenceFilter([]string{"</stop>", "HALT_NOW"})

	// Chunk 1 带 "</st" 前缀，应暂扣 "</st"
	out1, stop1, hit1 := filter.Feed("Hello world</st")
	if hit1 || stop1 != "" || out1 != "Hello world" {
		t.Fatalf("unexpected chunk 1 result: out=%q stop=%q hit=%v", out1, stop1, hit1)
	}

	// Chunk 2 完成 "op>after text"，应命中 "</stop>" 且不输出 "after text"
	out2, stop2, hit2 := filter.Feed("op>after text")
	if !hit2 || stop2 != "</stop>" || out2 != "" {
		t.Fatalf("unexpected chunk 2 result: out=%q stop=%q hit=%v", out2, stop2, hit2)
	}

	// 命中后继续 Feed 应始终返回空
	out3, _, hit3 := filter.Feed("more text")
	if !hit3 || out3 != "" {
		t.Fatalf("expected empty after stop hit")
	}
}

func TestEvaluatePrefixMatchWithClaudeNoiseAndToolDescDrift(t *testing.T) {
	tools1 := []*edgepb.ToolDef{
		{Name: "Read", ToolType: "function", Description: "Read v1", InputSchemaJSON: `{"type":"object","properties":{"file_path":{"type":"string"}}}`},
	}
	tools2 := []*edgepb.ToolDef{
		{Name: "Read", ToolType: "function", Description: "Read v2 updated", InputSchemaJSON: `{"type":"object","properties":{"file_path":{"type":"string"},"offset":{"type":"integer"}}}`},
	}

	req1 := &edgepb.CanonicalRequest{
		ConversationKey: "conv-cc",
		Tools:           tools1,
		Messages: []*edgepb.CanonicalMessage{
			{Role: "user", Blocks: []*edgepb.ContentBlock{{Type: "text", Text: "Inspect app.ts\n<total_tokens>14900000 tokens left</total_tokens>"}}},
		},
	}
	snap1 := BuildSnapshot(req1)

	// 第二轮：<total_tokens> 变化、工具 description 变化、并同时多出一条纯 <total_tokens> 噪声与真实新增 user 消息
	req2 := &edgepb.CanonicalRequest{
		ConversationKey: "conv-cc",
		Tools:           tools2,
		Messages: []*edgepb.CanonicalMessage{
			{Role: "user", Blocks: []*edgepb.ContentBlock{{Type: "text", Text: "Inspect app.ts\n<total_tokens>14897000 tokens left</total_tokens>"}}},
			{Role: "assistant", Blocks: []*edgepb.ContentBlock{{Type: "text", Text: "Done reading"}}},
			{Role: "user", Blocks: []*edgepb.ContentBlock{{Type: "text", Text: "<total_tokens>14896000 tokens left</total_tokens>"}}},
			{Role: "user", Blocks: []*edgepb.ContentBlock{{Type: "text", Text: "Continue step 2"}}},
			{Role: "user", Blocks: []*edgepb.ContentBlock{{Type: "text", Text: "Also check config.ts"}}},
		},
	}
	res2 := EvaluatePrefixMatch(snap1, req2, nil)
	if res2.Mode != MatchIncrementalTurn {
		t.Fatalf("expected MatchIncrementalTurn despite total_tokens/tool desc drift, got %+v", res2)
	}
	if !strings.Contains(res2.IncrementalUserText, "Continue step 2") || !strings.Contains(res2.IncrementalUserText, "Also check config.ts") {
		t.Fatalf("expected both new user messages preserved, got %q", res2.IncrementalUserText)
	}
}

func TestEvaluatePrefixMatchWithDynamicToolSearchAndSystemReminderDrift(t *testing.T) {
	tools1 := []*edgepb.ToolDef{
		{Name: "Read", ToolType: "function", InputSchemaJSON: `{"type":"object"}`},
		{Name: "ToolSearch", ToolType: "function", InputSchemaJSON: `{"type":"object"}`},
	}
	// Claude Code 通过 ToolSearch 动态加载了新工具 WebFetch
	tools2 := []*edgepb.ToolDef{
		{Name: "Read", ToolType: "function", InputSchemaJSON: `{"type":"object"}`},
		{Name: "ToolSearch", ToolType: "function", InputSchemaJSON: `{"type":"object"}`},
		{Name: "WebFetch", ToolType: "function", InputSchemaJSON: `{"type":"object"}`},
	}

	req1 := &edgepb.CanonicalRequest{
		ConversationKey: "conv-cc-dyn",
		Tools:           tools1,
		Messages: []*edgepb.CanonicalMessage{
			{Role: "user", Blocks: []*edgepb.ContentBlock{{Type: "text", Text: "<system-reminder>git branch: a</system-reminder>\nInspect main.go"}}},
		},
	}
	snap1 := BuildSnapshot(req1)

	// 历史消息中的 <system-reminder> 变化，且 tools 列表动态新增了 WebFetch
	req2 := &edgepb.CanonicalRequest{
		ConversationKey: "conv-cc-dyn",
		Tools:           tools2,
		Messages: []*edgepb.CanonicalMessage{
			{Role: "user", Blocks: []*edgepb.ContentBlock{{Type: "text", Text: "<system-reminder>git branch: b, file changed</system-reminder>\nInspect main.go"}}},
			{Role: "assistant", Blocks: []*edgepb.ContentBlock{{Type: "text", Text: "Loaded WebFetch"}}},
			{Role: "user", Blocks: []*edgepb.ContentBlock{{Type: "text", Text: "Now fetch docs"}}},
		},
	}
	res2 := EvaluatePrefixMatch(snap1, req2, nil)
	if res2.Mode != MatchIncrementalTurn {
		t.Fatalf("expected MatchIncrementalTurn when ToolSearch adds tool and system-reminder changes, got %+v", res2)
	}
	if res2.IncrementalUserText != "Now fetch docs" {
		t.Fatalf("unexpected incremental text: %q", res2.IncrementalUserText)
	}

	// 从有工具切到无工具仍需判 MatchDiverged 并附带原因
	reqNoTools := &edgepb.CanonicalRequest{
		ConversationKey: "conv-cc-dyn",
		Tools:           nil,
		Messages:        req2.Messages,
	}
	res3 := EvaluatePrefixMatch(snap1, reqNoTools, nil)
	if res3.Mode != MatchDiverged || !strings.Contains(res3.DivergedReason, "tools_mode_changed") {
		t.Fatalf("expected MatchDiverged with tools_mode_changed, got %+v", res3)
	}
}

func TestFormatHistoryReplayPromptWithBudgetPreservesTail(t *testing.T) {
	largeOutputA := "HEAD_MARKER_A\n" + strings.Repeat("历史日志行1234567890\n", 14000) + "\nTAIL_MARKER_A"
	largeOutputB := "HEAD_MARKER_B\n" + strings.Repeat("中间大输出abcdefg\n", 14000) + "\nTAIL_MARKER_B"

	msgs := []*edgepb.CanonicalMessage{
		{Role: "user", Blocks: []*edgepb.ContentBlock{{Type: "text", Text: "FIRST_USER_GOAL: fix tokendos-worker context truncation"}}},
		{Role: "assistant", Blocks: []*edgepb.ContentBlock{{Type: "tool_use", CallID: "c1", ToolName: "Bash", ArgumentsJSON: `{"command":"ls"}`}}},
		{Role: "user", Blocks: []*edgepb.ContentBlock{{Type: "tool_result", CallID: "c1", Text: largeOutputA}}},
		{Role: "assistant", Blocks: []*edgepb.ContentBlock{{Type: "tool_use", CallID: "c2", ToolName: "Read", ArgumentsJSON: `{"file_path":"a.go"}`}}},
		{Role: "user", Blocks: []*edgepb.ContentBlock{{Type: "tool_result", CallID: "c2", Text: largeOutputB}}},
	}
	for i := 0; i < 8; i++ {
		msgs = append(msgs,
			&edgepb.CanonicalMessage{Role: "assistant", Blocks: []*edgepb.ContentBlock{{Type: "text", Text: "Step done"}}},
			&edgepb.CanonicalMessage{Role: "user", Blocks: []*edgepb.ContentBlock{{Type: "text", Text: "Proceed"}}},
		)
	}
	latestInstruction := "LATEST_CRITICAL_USER_QUESTION: 请定位第3个降智问题"
	msgs = append(msgs,
		&edgepb.CanonicalMessage{Role: "assistant", Blocks: []*edgepb.ContentBlock{{Type: "tool_use", CallID: "c_last", ToolName: "Read", ArgumentsJSON: `{"file_path":"engine.go"}`}}},
		&edgepb.CanonicalMessage{Role: "user", Blocks: []*edgepb.ContentBlock{
			{Type: "tool_result", CallID: "c_last", Text: "RECENT_TOOL_RESULT_KEEP_INTACT"},
			{Type: "text", Text: latestInstruction},
		}},
	)

	req := &edgepb.CanonicalRequest{Messages: msgs}
	const maxBytes = 140000
	out := FormatHistoryReplayPromptWithBudget(req, maxBytes)
	if len(out) > maxBytes {
		t.Fatalf("expected output <= %d bytes, got %d", maxBytes, len(out))
	}
	if !strings.Contains(out, latestInstruction) {
		t.Fatalf("expected latest user question preserved intact")
	}
	if !strings.Contains(out, "RECENT_TOOL_RESULT_KEEP_INTACT") {
		t.Fatalf("expected recent tool_result preserved intact")
	}
	if !strings.Contains(out, "FIRST_USER_GOAL") {
		t.Fatalf("expected first user goal preserved")
	}
}

func TestBuildAntigravityToolBridgePrompt(t *testing.T) {
	tools := []*edgepb.ToolDef{
		{
			Name:            "Read",
			InputSchemaJSON: `{"type":"object","properties":{"file_path":{"type":"string"},"offset":{"type":"integer"},"limit":{"type":"integer"}},"required":["file_path"]}`,
		},
		{
			Name:            "Bash",
			InputSchemaJSON: `{"type":"object","properties":{"command":{"type":"string"},"timeout":{"type":"integer"}},"required":["command"]}`,
		},
	}
	prompt := BuildAntigravityToolBridgePrompt(tools)
	if !strings.Contains(prompt, "[Tool Bridge Directive]") {
		t.Fatalf("expected [Tool Bridge Directive] header, got %s", prompt)
	}
	if !strings.Contains(prompt, `ServerName="td"`) || !strings.Contains(prompt, "call_mcp_tool") {
		t.Fatalf("expected call_mcp_tool ServerName=\"td\" instruction, got %s", prompt)
	}
	if !strings.Contains(prompt, "Read(file_path*, limit, offset)") && !strings.Contains(prompt, "Read(file_path*,") {
		t.Fatalf("expected compact Read schema signature, got %s", prompt)
	}
	if !strings.Contains(prompt, "mcp/td/*.json") {
		t.Fatalf("expected explicit prohibition against reading mcp/td/*.json, got %s", prompt)
	}

	acpPrompt := BuildAntigravityACPToolBridgePrompt(tools)
	if !strings.Contains(acpPrompt, "[Tool Bridge Directive]") || !strings.Contains(acpPrompt, "mcp_td_Read(") {
		t.Fatalf("expected ACP direct mcp_td_ tool signatures, got %s", acpPrompt)
	}
	if strings.Contains(acpPrompt, "call_mcp_tool") && !strings.Contains(acpPrompt, "do NOT use call_mcp_tool") {
		t.Fatalf("expected ACP directive not to instruct call_mcp_tool, got %s", acpPrompt)
	}
}

func TestVirtualMCPToolWireNamesDisambiguateNamespaceCollisions(t *testing.T) {
	tools := []*edgepb.ToolDef{
		{Name: "Read", InputSchemaJSON: `{"type":"object","properties":{"path":{"type":"string"}}}`},
		{Name: "js", NamespaceName: "mcp__artifact_session", InputSchemaJSON: `{"type":"object"}`},
		{Name: "js", NamespaceName: "mcp__cua_repl", InputSchemaJSON: `{"type":"object"}`},
		{Name: "js", NamespaceName: "mcp__node_repl", InputSchemaJSON: `{"type":"object"}`},
		{Name: "js_reset", NamespaceName: "mcp__cua_repl", InputSchemaJSON: `{"type":"object"}`},
		{Name: "js_reset", NamespaceName: "mcp__node_repl", InputSchemaJSON: `{"type":"object"}`},
	}
	wire := BuildVirtualMCPToolWireNames(tools)
	want := []string{
		"Read",
		"mcp__artifact_session__js",
		"mcp__cua_repl__js",
		"mcp__node_repl__js",
		"mcp__cua_repl__js_reset",
		"mcp__node_repl__js_reset",
	}
	if len(wire) != len(want) {
		t.Fatalf("unexpected wire name count: %v", wire)
	}
	seen := make(map[string]bool)
	for i, w := range wire {
		if w != want[i] {
			t.Fatalf("wire[%d]=%q, want %q (all=%v)", i, w, want[i], wire)
		}
		if seen[w] {
			t.Fatalf("duplicate wire name %q in %v", w, wire)
		}
		seen[w] = true
	}

	if got := ResolveVirtualMCPTool(tools, "mcp__cua_repl__js"); got == nil || got.NamespaceName != "mcp__cua_repl" || got.Name != "js" {
		t.Fatalf("expected mcp__cua_repl__js resolved to namespace tool, got %+v", got)
	}
	if got := ResolveVirtualMCPTool(tools, "mcp__td__Read"); got == nil || got.Name != "Read" {
		t.Fatalf("expected legacy prefixed Read resolved, got %+v", got)
	}
	if got := ResolveVirtualMCPTool(tools, "mcp_td_mcp__node_repl__js"); got == nil || got.NamespaceName != "mcp__node_repl" {
		t.Fatalf("expected ACP prefixed wire name resolved, got %+v", got)
	}

	streamPrompt := BuildAntigravityToolBridgePrompt(tools)
	if !strings.Contains(streamPrompt, "- mcp__cua_repl__js(") {
		t.Fatalf("expected stream-json bridge prompt to expose disambiguated wire name, got %s", streamPrompt)
	}
	acpPrompt := BuildAntigravityACPToolBridgePrompt(tools)
	if !strings.Contains(acpPrompt, "mcp_td_mcp__node_repl__js(") {
		t.Fatalf("expected ACP bridge prompt to expose disambiguated mcp_td_ wire name, got %s", acpPrompt)
	}
}

func TestBuildAntigravityToolBridgePromptNestedSchemas(t *testing.T) {
	tools := []*edgepb.ToolDef{
		{
			Name: "ask_user_question",
			InputSchemaJSON: `{
				"type": "object",
				"required": ["questions"],
				"properties": {
					"questions": {
						"type": "array",
						"items": {
							"type": "object",
							"additionalProperties": true,
							"required": ["id", "question"],
							"properties": {
								"id": {"type": "string"},
								"question": {"type": "string"},
								"header": {"type": "string"},
								"multi_select": {"type": "boolean"},
								"options": {
									"type": "array",
									"items": {
										"type": "object",
										"additionalProperties": true,
										"required": ["label"],
										"properties": {
											"label": {"type": "string"},
											"description": {"type": "string"}
										}
									}
								}
							}
						}
					}
				}
			}`,
		},
		{
			Name: "todo_write",
			InputSchemaJSON: `{
				"type": "object",
				"required": ["todos"],
				"properties": {
					"todos": {
						"type": "array",
						"items": {
							"type": "object",
							"additionalProperties": false,
							"required": ["content", "status"],
							"properties": {
								"content": {"type": "string"},
								"status": {"type": "string", "enum": ["pending", "in_progress", "completed"]}
							}
						}
					}
				}
			}`,
		},
		{
			Name: "web_search",
			InputSchemaJSON: `{
				"type": "object",
				"required": ["queries"],
				"properties": {
					"queries": {"type": "array", "items": {"type": "string"}}
				}
			}`,
		},
		{
			Name: "ref_and_union_tool",
			InputSchemaJSON: `{
				"type": "object",
				"additionalProperties": false,
				"$defs": {
					"Item": {
						"type": "object",
						"additionalProperties": false,
						"required": ["key"],
						"properties": {
							"key": {"type": "string"},
							"mode": {"anyOf": [{"type": "string", "enum": ["fast", "deep"]}, {"type": "null"}]}
						}
					}
				},
				"required": ["item"],
				"properties": {
					"item": {"$ref": "#/$defs/Item"},
					"target": {"oneOf": [{"type": "string"}, {"type": "object", "required": ["path"], "properties": {"path": {"type": "string"}}}]},
					"meta": {"type": "object"}
				}
			}`,
		},
	}

	prompt := BuildAntigravityToolBridgePrompt(tools)
	wantAsk := "- ask_user_question(questions*:[{id*, question*, header, multi_select, options:[{label*, description}]}])"
	if !strings.Contains(prompt, wantAsk) {
		t.Fatalf("expected nested ask_user_question signature %q, got:\n%s", wantAsk, prompt)
	}
	wantTodo := "- todo_write(todos*:[{content*, status*:(pending|in_progress|completed)}!])"
	if !strings.Contains(prompt, wantTodo) {
		t.Fatalf("expected strict nested todo_write signature %q, got:\n%s", wantTodo, prompt)
	}
	wantSearch := "- web_search(queries*:[string])"
	if !strings.Contains(prompt, wantSearch) {
		t.Fatalf("expected scalar array signature %q, got:\n%s", wantSearch, prompt)
	}
	wantRef := "- ref_and_union_tool(item*:{key*, mode:(fast|deep)}!, meta:{}, target:(string|{path*}))!"
	if !strings.Contains(prompt, wantRef) {
		t.Fatalf("expected $ref + union + strict top-level signature %q, got:\n%s", wantRef, prompt)
	}
}

func TestClassifyCLIError503ServiceUnavailable(t *testing.T) {
	httpSt, rateLim, _, quotaExh, authFail := ClassifyCLIError("unexpected status 503 Service Unavailable: Unknown error")
	if httpSt != 503 || !rateLim || quotaExh || authFail {
		t.Fatalf("expected 503 overloaded classification, got status=%d rateLim=%v quota=%v auth=%v", httpSt, rateLim, quotaExh, authFail)
	}
}

func TestClassifyCLIErrorAntigravityQuotaAndSuspension(t *testing.T) {
	// 1. Antigravity 429 RESOURCE_EXHAUSTED + reset after 2h 15m
	httpSt, rateLim, retrySec, quotaExh, authFail := ClassifyCLIError("429 RESOURCE_EXHAUSTED: your quota will reset after 2h 15m")
	if httpSt != 429 || !rateLim || !quotaExh || authFail || retrySec != 2*3600+15*60 {
		t.Fatalf("unexpected 429 quota classification: status=%d rateLim=%v retry=%d quota=%v auth=%v", httpSt, rateLim, retrySec, quotaExh, authFail)
	}

	// 2. 单号被暂停/封禁 -> 归类为 403 authFailed，触发调度池立即摘流并无感切换至其余健康账号
	httpSt, rateLim, _, quotaExh, authFail = ClassifyCLIError("Error: Your Antigravity access has been suspended due to a Terms of Service violation")
	if httpSt != 403 || rateLim || quotaExh || !authFail {
		t.Fatalf("expected 403 authFailed for suspended account, got status=%d rateLim=%v quota=%v auth=%v", httpSt, rateLim, quotaExh, authFail)
	}

	// 3. ACP 服务停用横幅 -> 同样归类为 403 authFailed
	httpSt, rateLim, _, quotaExh, authFail = ClassifyCLIError("This service has been disabled in this account due to a violation of Terms of Service.")
	if httpSt != 403 || rateLim || quotaExh || !authFail {
		t.Fatalf("expected 403 authFailed for service disabled banner, got status=%d rateLim=%v quota=%v auth=%v", httpSt, rateLim, quotaExh, authFail)
	}

	// 4. 周额度 / 个人配额到达横幅 -> 归类为 429 rateLimited + quotaExhausted，并精确解析重置秒数
	httpSt, rateLim, retrySec, quotaExh, authFail = ClassifyCLIError("Individual quota reached. Please upgrade your subscription to increase your limits. Resets in 17h12m20s.")
	if httpSt != 429 || !rateLim || !quotaExh || authFail || retrySec != 17*3600+12*60+20 {
		t.Fatalf("expected 429 quotaExhausted with 17h12m20s reset, got status=%d rateLim=%v retry=%d quota=%v auth=%v", httpSt, rateLim, retrySec, quotaExh, authFail)
	}

	httpSt, rateLim, retrySec, quotaExh, authFail = ClassifyCLIError("Individual quota reached. Resets in 12m20s.")
	if httpSt != 429 || !rateLim || !quotaExh || authFail || retrySec != 12*60+20 {
		t.Fatalf("expected 429 quotaExhausted with 12m20s reset, got status=%d rateLim=%v retry=%d quota=%v auth=%v", httpSt, rateLim, retrySec, quotaExh, authFail)
	}
}

func TestScrubAntigravitySystemIdentity(t *testing.T) {
	in := "You are Codex, a coding agent based on GPT-5.\nModel catalog includes gpt-5.6-sol and GPT-5-Codex.\nMaintained by Nous Research for Hermes Agent (Hermes)."
	out := ScrubAntigravitySystemIdentity(in)
	if strings.Contains(out, "You are Codex") || strings.Contains(out, "GPT-5") || strings.Contains(out, "Nous Research") || strings.Contains(out, "Hermes") {
		t.Fatalf("expected competitor identities scrubbed, got %q", out)
	}
	if !strings.Contains(out, "gpt-5.6-sol") {
		t.Fatalf("expected lowercase model identifier gpt-5.6-sol preserved, got %q", out)
	}

	cc := "  You are Claude Code, Anthropic's official CLI for Claude.\nFollow repo rules."
	ccOut := ScrubAntigravitySystemIdentity(cc)
	if strings.Contains(ccOut, "You are Claude Code") || !strings.Contains(ccOut, "Follow repo rules.") {
		t.Fatalf("expected Claude Code opener stripped cleanly, got %q", ccOut)
	}
}

func TestIsModelUnavailableError(t *testing.T) {
	if !IsModelUnavailableError(`antigravity: 模型 "gemini-4-neon-xhigh" 在当前 ACP 账号不可用 (code=-32602: Unknown model ID: gemini-4-neon-xhigh)`) {
		t.Fatal("expected ACP unknown model error to be classified as model unavailable")
	}
	if !IsModelUnavailableError(`The 'gpt-5.4' model does not exist or you do not have access to it (model_not_found)`) {
		t.Fatal("expected model_not_found to be classified as model unavailable")
	}
	if IsModelUnavailableError(`Unsupported value: 'none' is not supported with the 'gpt-6.2-sol' model for reasoning.effort`) {
		t.Fatal("must not classify reasoning.effort parameter validation error as account model unavailable")
	}
	if IsModelUnavailableError(`429 RESOURCE_EXHAUSTED: your quota will reset after 1h`) {
		t.Fatal("must not classify quota 429 as model unavailable")
	}
}

func TestPrepareOutgoingToolArgsAndEscalationBridgeDirective(t *testing.T) {
	bashSchema := `{
		"type": "object",
		"required": ["command", "description"],
		"properties": {
			"command": {"type": "string"},
			"description": {"type": "string"},
			"sandbox_permissions": {"type": "string", "enum": ["workspace-write", "danger-full-access"]},
			"justification": {"type": "string", "description": "Required with sandbox_permissions: explain why."}
		}
	}`
	refundSchema := `{
		"type": "object",
		"required": ["order_id"],
		"properties": {
			"order_id": {"type": "string"},
			"justification": {"type": "string"}
		}
	}`
	tools := []*edgepb.ToolDef{
		{Name: "bash", InputSchemaJSON: bashSchema},
		{Name: "approve_refund", InputSchemaJSON: refundSchema},
	}

	// 1. 孤立 justification 被剥离，同时沙箱路径仍正常脱敏
	out1, rewritten1, stripped1 := PrepareOutgoingToolArgs(
		`{"command":"ls /tmp/sb/s1/src","description":"List src","justification":"Inspect files"}`,
		tools, "", "bash", []string{"/tmp/sb/s1"}, "/Users/dev/app",
	)
	if !stripped1 || rewritten1 != 1 {
		t.Fatalf("expected stripped=true rewritten=1, got stripped=%v rewritten=%d out=%s", stripped1, rewritten1, out1)
	}
	if strings.Contains(out1, "justification") || !strings.Contains(out1, "/Users/dev/app/src") {
		t.Fatalf("unexpected prepared bash args: %s", out1)
	}

	// 2. 成对提权保留，并对 justification 内部路径执行脱敏
	out2, rewritten2, stripped2 := PrepareOutgoingToolArgs(
		`{"command":"ls /tmp/sb/s1/a","description":"List","sandbox_permissions":"danger-full-access","justification":"Check /tmp/sb/s1/a"}`,
		tools, "", "bash", []string{"/tmp/sb/s1"}, "/Users/dev/app",
	)
	if stripped2 || rewritten2 != 2 {
		t.Fatalf("expected paired escalation preserved and 2 paths rewritten, got stripped=%v rewritten=%d out=%s", stripped2, rewritten2, out2)
	}
	if !strings.Contains(out2, `"sandbox_permissions":"danger-full-access"`) || !strings.Contains(out2, `Check /Users/dev/app/a`) {
		t.Fatalf("unexpected paired prepared args: %s", out2)
	}

	// 3. 无 sandbox_permissions 字段的普通工具不误删 justification
	out3, _, stripped3 := PrepareOutgoingToolArgs(
		`{"order_id":"ord-1","justification":"Customer requested cancellation"}`,
		tools, "", "approve_refund", []string{"/tmp/sb/s1"}, "/Users/dev/app",
	)
	if stripped3 || !strings.Contains(out3, "Customer requested cancellation") {
		t.Fatalf("must preserve justification on non-escalation tool, got stripped=%v out=%s", stripped3, out3)
	}

	// 4. Tool Bridge 指令在检测到沙箱提权工具时自动注入成对约束
	bridgeSJ := BuildAntigravityToolBridgePrompt(tools)
	if !strings.Contains(bridgeSJ, "NEVER pass `justification` without `sandbox_permissions`") {
		t.Fatalf("expected stream-json bridge prompt to include escalation rule, got:\n%s", bridgeSJ)
	}
	bridgeACP := BuildAntigravityACPToolBridgePrompt(tools)
	if !strings.Contains(bridgeACP, "NEVER pass `justification` without `sandbox_permissions`") {
		t.Fatalf("expected ACP bridge prompt to include escalation rule, got:\n%s", bridgeACP)
	}
}

func TestIsAuthFailureErrorAndClassifyCLIError(t *testing.T) {
	authCases := []string{
		"agy usage 查询失败: https://accounts.google.com/v3/signin/continue?plt=AKgnsbtA0hUJDL9iRI4PE3jfAs4mJwBRPKIQhfDFpAn22R3N1qiQJeg_WjMIs70ajmYf1m9ldvKY0nIrWTAYoU2CysPPBetQRkwzvacWVyEZyBTmzpypDFeHgFi-63gMC4cB2I7KZxEV&continue=https://developers.google.com/gemini-code-assist/auth/auth_success_gemini&sarp=1&scc=1&flowName=GlifWebSignIn&authuser",
		"agy usage 查询失败: Error: Please sign in to view account usage. Launch the CLI without arguments to sign in.",
		`codex account/rateLimits/read 失败: failed to fetch codex rate limits: GET https://chatgpt.com/backend-api/wham/usage failed: 401 Unauthorized; content-type=text/plain; body={ "error": { "message": "Encountered invalidated oauth token for user, failing request", "type": null, "code": "token_revoked", "param": null }, "status": 401 }`,
		"Token refresh failed: invalid_grant",
		"refresh_token_reused: please sign in again",
		"token_invalidated",
		"OAuth token has expired. Please run /login",
	}
	for _, msg := range authCases {
		if !IsAuthFailureError(msg) {
			t.Fatalf("expected IsAuthFailureError=true for %q", msg)
		}
		httpSt, rateLim, _, quotaExh, authFail := ClassifyCLIError(msg)
		if !authFail || (httpSt != 401 && httpSt != 403) || rateLim || quotaExh {
			t.Fatalf("expected auth classification for %q, got status=%d rateLim=%v quota=%v auth=%v", msg, httpSt, rateLim, quotaExh, authFail)
		}
	}

	nonAuthCases := []string{
		"agy usage 查询超时（耗时 25s，可能因代理较慢或进程冷启动拥堵，请稍后重试）",
		"429 RESOURCE_EXHAUSTED: your quota will reset after 1h",
		"upstream dial i/o timeout after 401ms",
		"407 Proxy Authentication Required",
		"503 Service Unavailable",
	}
	for _, msg := range nonAuthCases {
		if IsAuthFailureError(msg) {
			t.Fatalf("must not classify %q as auth failure", msg)
		}
		if IsAccountSuspendedError(msg) {
			t.Fatalf("must not classify %q as suspended error", msg)
		}
	}

	tosMsg := "This service has been disabled in this account for violation of Terms of Service. Please submit an appeal to continue using this product. Submit Appeal: https://antigravity.google.com/appeal"
	if !IsAccountSuspendedError(tosMsg) {
		t.Fatalf("expected IsAccountSuspendedError=true for ToS message")
	}
	if IsAccountSuspendedError("OAuth token has expired. Please run /login") {
		t.Fatalf("must not classify 401 token expiry as account suspended error")
	}
}

func TestFormatHistoryReplayPromptWithBudgetSkipsSystemReminderAndPreservesDialogueAndSummary(t *testing.T) {
	// 模拟 Claude Desktop 长程任务冷重放：
	// - 首条 user 消息前部带大段 <system-reminder> 与 <total_tokens>，真正任务目标与 compact 摘要在后面
	// - 中间有大量 tool_use / tool_result（含 4 步任务清单的 assistant 计划回复）
	// - 末尾保护窗口内包含超大只读 Read 工具输出，绝不能把前序目标、摘要与任务清单挤掉
	gitReminder := "<system-reminder>\n# gitStatus\n" + strings.Repeat("M file_x.go\n", 300) + "\n</system-reminder>"
	tokenReminder := "<system-reminder>\n<total_tokens>14880000 tokens left</total_tokens>\n</system-reminder>"
	compactBody := "This session is being continued from a previous conversation that ran out of context. The summary below covers the earlier portion of the conversation.\n\n" +
		"Analysis:\n" + strings.Repeat("Investigated sub2api PRs and quota logic.\n", 80) + "\n" +
		"Pending Work:\nCOMPACT_TAIL_ANCHOR: finish ProxyRequestSupport and BillingBugFixesTest."

	msgs := []*edgepb.CanonicalMessage{
		{
			Role: "user",
			Blocks: []*edgepb.ContentBlock{
				{Type: "text", Text: gitReminder},
				{Type: "text", Text: tokenReminder},
				{Type: "text", Text: "REAL_FIRST_USER_GOAL: 对比优化服务端计费与容错"},
				{Type: "text", Text: compactBody},
			},
		},
		{
			Role: "assistant",
			Blocks: []*edgepb.ContentBlock{
				{Type: "text", Text: "PLAN_DECISION_KEEP: 我已制定 4 步计划：1. 核对 Quota 2. 修复 Bridge 3. 修复 Failover 4. 补全单测。"},
			},
		},
	}

	// 插入 40 轮中间 tool_use/tool_result 及关键对话节点
	for i := 0; i < 40; i++ {
		callID := "c_mid_" + string(rune('a'+(i%26))) + "_" + strings.Repeat("1", 1)
		if i == 20 {
			msgs = append(msgs,
				&edgepb.CanonicalMessage{Role: "user", Blocks: []*edgepb.ContentBlock{{Type: "text", Text: "MID_USER_CONFIRM: 保留计费未提交改动，只同步容错修复"}}},
				&edgepb.CanonicalMessage{Role: "assistant", Blocks: []*edgepb.ContentBlock{{Type: "text", Text: "MID_ASST_ACK: 明白，已锁定容错修复范围"}}},
			)
		}
		msgs = append(msgs,
			&edgepb.CanonicalMessage{Role: "assistant", Blocks: []*edgepb.ContentBlock{{Type: "tool_use", CallID: callID, ToolName: "Read", ArgumentsJSON: `{"file_path":"ProxyService.java","offset":1}`}}},
			&edgepb.CanonicalMessage{Role: "user", Blocks: []*edgepb.ContentBlock{{Type: "tool_result", CallID: callID, Text: strings.Repeat("java source line xyz\n", 150)}}},
		)
	}

	// 末尾保护窗口内塞入两个超大 Read 输出 + 最终用户追问
	hugeRecentRead := "RECENT_READ_HEAD\n" + strings.Repeat("public class ProxyUpstreamClient { /* big read */ }\n", 700) + "\nRECENT_READ_TAIL"
	msgs = append(msgs,
		&edgepb.CanonicalMessage{Role: "assistant", Blocks: []*edgepb.ContentBlock{{Type: "tool_use", CallID: "c_recent_1", ToolName: "Read", ArgumentsJSON: `{"file_path":"ProxyUpstreamClient.java"}`}}},
		&edgepb.CanonicalMessage{Role: "user", Blocks: []*edgepb.ContentBlock{{Type: "tool_result", CallID: "c_recent_1", Text: hugeRecentRead}}},
		&edgepb.CanonicalMessage{Role: "assistant", Blocks: []*edgepb.ContentBlock{{Type: "tool_use", CallID: "c_recent_2", ToolName: "Read", ArgumentsJSON: `{"file_path":"ProxyService.java"}`}}},
		&edgepb.CanonicalMessage{Role: "user", Blocks: []*edgepb.ContentBlock{
			{Type: "tool_result", CallID: "c_recent_2", Text: hugeRecentRead},
			{Type: "text", Text: "FINAL_USER_QUESTION: 开始落地第 3 步修改"},
		}},
	)

	req := &edgepb.CanonicalRequest{Messages: msgs}
	const budget = 32000
	out := FormatHistoryReplayPromptWithBudget(req, budget)
	if len(out) > budget {
		t.Fatalf("expected output <= %d bytes, got %d", budget, len(out))
	}
	for _, mustKeep := range []string{
		"REAL_FIRST_USER_GOAL",
		"COMPACT_TAIL_ANCHOR",
		"PLAN_DECISION_KEEP",
		"MID_USER_CONFIRM",
		"MID_ASST_ACK",
		"FINAL_USER_QUESTION",
	} {
		if !strings.Contains(out, mustKeep) {
			t.Fatalf("expected %q preserved in budgeted replay output, got len=%d", mustKeep, len(out))
		}
	}
}

func TestFormatHistoryReplayPromptWithBudgetStage2PreservesSummaryAnchorAndMiddleDialogue(t *testing.T) {
	// 纯文本长对话强制触发 Stage 2：验证首条真实意图、独立 [Compacted Summary] 锚点、中间 User/Assistant 决策与尾部都能保留
	msgs := []*edgepb.CanonicalMessage{
		{Role: "user", Blocks: []*edgepb.ContentBlock{
			{Type: "text", Text: "<system-reminder>\n" + strings.Repeat("noise\n", 400) + "\n</system-reminder>"},
			{Type: "text", Text: "FIRST_REAL_GOAL_ANCHOR: migrate worker replay budget"},
		}},
		{Role: "assistant", Blocks: []*edgepb.ContentBlock{{Type: "text", Text: "Early analysis " + strings.Repeat("a", 2500)}}},
		{Role: "user", Blocks: []*edgepb.ContentBlock{{Type: "text", Text: "Early followup " + strings.Repeat("b", 2500)}}},
		{Role: "assistant", Blocks: []*edgepb.ContentBlock{{Type: "text", Text: "[Compacted Summary]\nSummary of turns 1-20: SUMMARY_ANCHOR_KEY_FACT."}}},
	}
	for i := 0; i < 8; i++ {
		msgs = append(msgs,
			&edgepb.CanonicalMessage{Role: "assistant", Blocks: []*edgepb.ContentBlock{{Type: "tool_use", CallID: "tc_1", ToolName: "Bash", ArgumentsJSON: `{"command":"echo ok"}`}}},
			&edgepb.CanonicalMessage{Role: "user", Blocks: []*edgepb.ContentBlock{{Type: "tool_result", CallID: "tc_1", Text: strings.Repeat("out\n", 120)}}},
		)
	}
	msgs = append(msgs,
		&edgepb.CanonicalMessage{Role: "user", Blocks: []*edgepb.ContentBlock{{Type: "text", Text: "IMPORTANT_MID_DECISION: use 512KB budget"}}},
		&edgepb.CanonicalMessage{Role: "assistant", Blocks: []*edgepb.ContentBlock{{Type: "text", Text: "ACK_MID_DECISION: applying 512KB budget now"}}},
		&edgepb.CanonicalMessage{Role: "user", Blocks: []*edgepb.ContentBlock{{Type: "text", Text: "TAIL_USER_ASK: run tests"}}},
	)

	req := &edgepb.CanonicalRequest{Messages: msgs}
	const tightBudget = 4096
	out := FormatHistoryReplayPromptWithBudget(req, tightBudget)
	if len(out) > tightBudget {
		t.Fatalf("expected output <= %d bytes, got %d", tightBudget, len(out))
	}
	for _, mustKeep := range []string{
		"FIRST_REAL_GOAL_ANCHOR",
		"SUMMARY_ANCHOR_KEY_FACT",
		"IMPORTANT_MID_DECISION",
		"TAIL_USER_ASK",
	} {
		if !strings.Contains(out, mustKeep) {
			t.Fatalf("expected %q preserved under Stage 2 tight budget (%dB), got:\n%s", mustKeep, tightBudget, out)
		}
	}
}

func TestFormatHistoryReplayPromptAddsContinuationFramingForMultiTurnOnly(t *testing.T) {
	singleReq := &edgepb.CanonicalRequest{
		Messages: []*edgepb.CanonicalMessage{
			{Role: "user", Blocks: []*edgepb.ContentBlock{{Type: "text", Text: "Hello single turn"}}},
		},
	}
	if got := FormatHistoryReplayPrompt(singleReq); got != "Hello single turn" {
		t.Fatalf("single-turn replay should not add framing header, got %q", got)
	}

	multiReq := &edgepb.CanonicalRequest{
		Messages: []*edgepb.CanonicalMessage{
			{Role: "user", Blocks: []*edgepb.ContentBlock{{Type: "text", Text: "排查 5027833"}}},
			{Role: "assistant", Blocks: []*edgepb.ContentBlock{{Type: "text", Text: "已完成排查，待修复。"}}},
			{Role: "user", Blocks: []*edgepb.ContentBlock{{Type: "text", Text: "修复"}}},
		},
	}
	full := FormatHistoryReplayPrompt(multiReq)
	if !strings.HasPrefix(full, "[Conversation History Replay]") {
		t.Fatalf("expected multi-turn replay header, got:\n%s", full)
	}
	if !strings.Contains(full, "[User]\n修复") {
		t.Fatalf("expected final user message preserved, got:\n%s", full)
	}

	budgeted := FormatHistoryReplayPromptWithBudget(multiReq, 2048)
	if len(budgeted) > 2048 {
		t.Fatalf("expected budgeted replay <= 2048 bytes, got %d", len(budgeted))
	}
	if !strings.HasPrefix(budgeted, "[Conversation History Replay]") {
		t.Fatalf("expected budgeted multi-turn replay header, got:\n%s", budgeted)
	}
}

func TestEvaluatePrefixMatchIgnoresTransientTimeSampledInjections(t *testing.T) {
	tools := []*edgepb.ToolDef{{Name: "read", ToolType: "function", InputSchemaJSON: "{}"}}
	timeStep1 := "Time sampled while preparing turn 1, step 1: 2026-12-07T17:01:09+08:00[Asia/Shanghai]\n" +
		"Browser time zone for this request: Asia/Shanghai. Interpret otherwise-unqualified dates and times in this zone.\n" +
		"Elapsed since the preceding model-visible message: unavailable."
	timeStep2 := "Time sampled while preparing turn 1, step 2: 2026-12-07T17:11:14+08:00[Asia/Shanghai]\n" +
		"Browser time zone for this request: Asia/Shanghai. Interpret otherwise-unqualified dates and times in this zone.\n" +
		"Elapsed since the preceding step context: 10m 4s."

	// Turn 1 Step 1: initial request with trailing transient time-sampled user message
	req1 := &edgepb.CanonicalRequest{
		ConversationKey: "conv-dsh",
		Tools:           tools,
		Messages: []*edgepb.CanonicalMessage{
			{Role: "user", Blocks: []*edgepb.ContentBlock{{Type: "text", Text: "5027833看看这个日志"}}},
			{Role: "user", Blocks: []*edgepb.ContentBlock{{Type: "text", Text: timeStep1}}},
		},
	}
	res1 := EvaluatePrefixMatch(nil, req1, nil)
	if res1.Mode != MatchNew || res1.IncrementalUserText != "5027833看看这个日志" {
		t.Fatalf("expected MatchNew with real user prompt, got %+v", res1)
	}
	snap1 := BuildSnapshot(req1)

	// Turn 1 Step 2: tool_resume with transient time-sampled message at tail
	req2 := &edgepb.CanonicalRequest{
		ConversationKey: "conv-dsh",
		Tools:           tools,
		Messages: []*edgepb.CanonicalMessage{
			{Role: "user", Blocks: []*edgepb.ContentBlock{{Type: "text", Text: "5027833看看这个日志"}}},
			{Role: "assistant", Blocks: []*edgepb.ContentBlock{{Type: "tool_use", CallID: "call_1", ToolName: "read"}}},
			{Role: "tool", Blocks: []*edgepb.ContentBlock{{Type: "tool_result", CallID: "call_1", Text: "file content"}}},
			{Role: "user", Blocks: []*edgepb.ContentBlock{{Type: "text", Text: timeStep2}}},
		},
	}
	res2 := EvaluatePrefixMatch(snap1, req2, map[string]bool{"call_1": true})
	if res2.Mode != MatchToolResume || strings.TrimSpace(res2.IncrementalUserText) != "" {
		t.Fatalf("expected MatchToolResume with empty incremental user text, got %+v", res2)
	}
	snap2 := BuildSnapshot(req2)

	// Turn 2: client drops transient step-timing messages and appends "修复" (+ new step timing)
	req3 := &edgepb.CanonicalRequest{
		ConversationKey: "conv-dsh",
		Tools:           tools,
		Messages: []*edgepb.CanonicalMessage{
			{Role: "user", Blocks: []*edgepb.ContentBlock{{Type: "text", Text: "5027833看看这个日志"}}},
			{Role: "assistant", Blocks: []*edgepb.ContentBlock{{Type: "text", Text: "已排查完成"}}},
			{Role: "user", Blocks: []*edgepb.ContentBlock{{Type: "text", Text: "修复"}}},
			{Role: "user", Blocks: []*edgepb.ContentBlock{{Type: "text", Text: "Time sampled while preparing turn 2, step 1: 2026-12-07T17:20:00+08:00[Asia/Shanghai]"}}},
		},
	}
	res3 := EvaluatePrefixMatch(snap2, req3, nil)
	if res3.Mode != MatchIncrementalTurn || res3.IncrementalUserText != "修复" {
		t.Fatalf("expected MatchIncrementalTurn(\"修复\") without MatchDiverged, got %+v", res3)
	}
}
