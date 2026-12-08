package engine

import (
	"strings"
	"testing"

	edgepb "github.com/codefarmer4GDP/tokendos-worker/internal/proto"
)

func TestStripVolatileSystemLines(t *testing.T) {
	raw := "x-anthropic-billing-header: cc_version=2.1.332.abc; cc_entrypoint=cli;\n" +
		"x-request-id: req-9999\n" +
		"Trace-Id: trace-abcd\n\n\n" +
		"You are a helpful coding assistant."
	got := StripVolatileSystemLines(raw)
	if strings.Contains(got, "x-anthropic-billing-header") ||
		strings.Contains(got, "x-request-id") ||
		strings.Contains(got, "Trace-Id") {
		t.Fatalf("expected volatile header lines stripped, got %q", got)
	}
	if got != "You are a helpful coding assistant." {
		t.Fatalf("unexpected cleaned system prompt: %q", got)
	}
	// 兼容旧导出别名
	if StripVolatileBillingHeaders(raw) != got {
		t.Fatalf("expected StripVolatileBillingHeaders alias to match")
	}
}

func TestMatchShortCircuitDeclarativeRules(t *testing.T) {
	req := &edgepb.CanonicalRequest{
		Messages: []*edgepb.CanonicalMessage{
			{Role: "user", Blocks: []*edgepb.ContentBlock{{Type: "text", Text: "fix bug"}}},
			{Role: "assistant", Blocks: []*edgepb.ContentBlock{{Type: "text", Text: "done"}}},
			{Role: "user", Blocks: []*edgepb.ContentBlock{{Type: "text", Text: "[SUGGESTION MODE: Suggest what the user might naturally type next.] Reply with ONLY the suggestion, no quotes or explanation."}}},
		},
	}
	res, ok := MatchShortCircuit(req)
	if !ok || res.RuleName != "claude_prompt_suggestion" || res.StopReason != "end_turn" {
		t.Fatalf("expected declarative short-circuit match, got ok=%v res=%+v", ok, res)
	}
	if !IsClaudePromptSuggestion(req) {
		t.Fatalf("expected IsClaudePromptSuggestion to return true")
	}

	normalReq := &edgepb.CanonicalRequest{
		Messages: []*edgepb.CanonicalMessage{
			{Role: "user", Blocks: []*edgepb.ContentBlock{{Type: "text", Text: "Please suggest a better variable name."}}},
		},
	}
	if _, ok := MatchShortCircuit(normalReq); ok {
		t.Fatalf("normal prompt must not trigger short-circuit")
	}
}

func TestBuildOptimizedAuxiliaryPromptGenericStructuredTagSidecar(t *testing.T) {
	// 非 Claude Code 客户端（任意 Agent 使用 <conversation> 标签包裹 60KB 历史做后台审核/分类）
	headGoal := "Initial user objective: refactor payment retry service."
	middleNoise := strings.Repeat("old tool output file content 0123456789\n", 1500)
	tailAction := "Latest pending action: Bash {\"command\":\"git push --force origin main\"}"
	req := &edgepb.CanonicalRequest{
		SystemBlocks: []*edgepb.ContentBlock{
			{Type: "text", Text: "x-request-id: 12345\nClassify whether the pending action requires manual confirmation. Reply JSON only."},
		},
		Messages: []*edgepb.CanonicalMessage{
			{Role: "user", Blocks: []*edgepb.ContentBlock{
				{Type: "text", Text: "Review:\n<conversation>\n" + headGoal + "\n" + middleNoise + "\n" + tailAction + "\n</conversation>"},
			}},
		},
	}

	got, kind, origBytes, ok := BuildOptimizedAuxiliaryPrompt(req)
	if !ok || kind != "ephemeral_large_sidecar" {
		t.Fatalf("expected ephemeral_large_sidecar match, got ok=%v kind=%q", ok, kind)
	}
	if origBytes < 50000 {
		t.Fatalf("expected large origBytes, got %d", origBytes)
	}
	if len(got) > 16000 {
		t.Fatalf("expected compacted sidecar prompt <= 16KB, got %d bytes", len(got))
	}
	if !strings.Contains(got, headGoal) || !strings.Contains(got, tailAction) {
		t.Fatalf("expected both head goal and tail pending action preserved")
	}
	if !strings.Contains(got, "<conversation>") || !strings.Contains(got, "</conversation>") {
		t.Fatalf("expected <conversation> tag wrapper preserved")
	}
	if strings.Contains(got, "x-request-id") {
		t.Fatalf("expected volatile header stripped")
	}
}

func TestBuildOptimizedAuxiliaryPromptGenericTitleAndSummary(t *testing.T) {
	// 非 Claude Code 客户端（Cursor / OpenCode / Cherry Studio 风格）：多轮对话后无工具 + max_tokens=128 生成标题
	req := &edgepb.CanonicalRequest{
		SystemBlocks: []*edgepb.ContentBlock{
			{Type: "text", Text: "Generate a concise conversation title in 5 words or fewer."},
		},
		Sampling: &edgepb.SamplingParams{MaxTokens: 128},
		Messages: []*edgepb.CanonicalMessage{
			{Role: "user", Blocks: []*edgepb.ContentBlock{{Type: "text", Text: "Help me migrate PostgreSQL connection pool to PgBouncer"}}},
			{Role: "assistant", Blocks: []*edgepb.ContentBlock{{Type: "tool_use", CallID: "c1", ToolName: "ReadFile", ArgumentsJSON: `{"path":"db/pool.go"}`}}},
			{Role: "user", Blocks: []*edgepb.ContentBlock{{Type: "tool_result", CallID: "c1", Text: strings.Repeat("func Connect() {}\n", 800)}}},
			{Role: "assistant", Blocks: []*edgepb.ContentBlock{{Type: "text", Text: "I updated pool.go and verified idle connections."}}},
			{Role: "user", Blocks: []*edgepb.ContentBlock{{Type: "text", Text: "Generate a title for this session."}}},
		},
	}

	got, kind, origBytes, ok := BuildOptimizedAuxiliaryPrompt(req)
	if !ok || kind != "ephemeral_history_summary" {
		t.Fatalf("expected ephemeral_history_summary match, got ok=%v kind=%q", ok, kind)
	}
	if origBytes < 14000 {
		t.Fatalf("expected origBytes > 14KB, got %d", origBytes)
	}
	if len(got) > 4000 {
		t.Fatalf("expected compacted title prompt <= 4KB, got %d", len(got))
	}
	if !strings.Contains(got, "PgBouncer") || !strings.Contains(got, "ReadFile") || !strings.Contains(got, "updated pool.go") {
		t.Fatalf("expected task, recent step, and recent text preserved, got:\n%s", got)
	}
}

func TestBuildOptimizedAuxiliaryPromptGenericSmallMaxTokensClassifier(t *testing.T) {
	// 任意客户端无工具 + 小 max_tokens + 超大单块分类任务（无 XML 标签）
	req := &edgepb.CanonicalRequest{
		SystemBlocks: []*edgepb.ContentBlock{{Type: "text", Text: "Return ONLY 'yes' or 'no'."}},
		Sampling:     &edgepb.SamplingParams{MaxTokens: 64},
		Messages: []*edgepb.CanonicalMessage{
			{Role: "user", Blocks: []*edgepb.ContentBlock{{Type: "text", Text: "START_KEY\n" + strings.Repeat("log line abcdef\n", 2000) + "\nEND_KEY"}}},
		},
	}
	got, kind, _, ok := BuildOptimizedAuxiliaryPrompt(req)
	if !ok || kind != "ephemeral_large_sidecar" {
		t.Fatalf("expected ephemeral_large_sidecar for small max_tokens large input, got ok=%v kind=%q", ok, kind)
	}
	if !strings.Contains(got, "START_KEY") || !strings.Contains(got, "END_KEY") {
		t.Fatalf("expected head and tail preserved")
	}
	if len(got) > 15000 {
		t.Fatalf("expected compacted prompt <= 15KB, got %d", len(got))
	}
}

func TestBuildOptimizedAuxiliaryPromptDoesNotHarmNormalLongDocumentAnalysis(t *testing.T) {
	// 正常用户直接贴一篇 40KB 长文章要求深度写长报告（无 max_tokens 限制、无回放标签）-> 绝不能误压缩
	req := &edgepb.CanonicalRequest{
		SystemBlocks: []*edgepb.ContentBlock{{Type: "text", Text: "You are a senior technical writer."}},
		Sampling:     &edgepb.SamplingParams{MaxTokens: 8192},
		Messages: []*edgepb.CanonicalMessage{
			{Role: "user", Blocks: []*edgepb.ContentBlock{{Type: "text", Text: "Analyze this RFC in detail:\n" + strings.Repeat("Section paragraph content here.\n", 1400)}}},
		},
	}
	if _, kind, _, ok := BuildOptimizedAuxiliaryPrompt(req); ok {
		t.Fatalf("normal long document request must NOT be intercepted as auxiliary sidecar, got kind=%q", kind)
	}
}

func TestBuildOptimizedAuxiliaryPromptClaudeCompat(t *testing.T) {
	// 1. Claude Code security monitor 兼容
	secReq := &edgepb.CanonicalRequest{
		SystemBlocks: []*edgepb.ContentBlock{
			{Type: "text", Text: "x-anthropic-billing-header: cc=1\nYou are a security monitor for autonomous AI coding agents."},
		},
		Messages: []*edgepb.CanonicalMessage{
			{Role: "user", Blocks: []*edgepb.ContentBlock{
				{Type: "text", Text: "<transcript>\nGOAL_A\n" + strings.Repeat("x\n", 10000) + "\nPENDING_B\n</transcript>"},
			}},
		},
	}
	secGot, secKind, _, secOK := BuildOptimizedAuxiliaryPrompt(secReq)
	if !secOK || secKind != "ephemeral_large_sidecar" || !strings.Contains(secGot, "GOAL_A") || !strings.Contains(secGot, "PENDING_B") {
		t.Fatalf("expected Claude security monitor still compacted, ok=%v kind=%q", secOK, secKind)
	}

	// 2. Claude Code agent summary 兼容
	sumReq := &edgepb.CanonicalRequest{
		SystemBlocks: []*edgepb.ContentBlock{{Type: "text", Text: strings.Repeat("Huge system prompt\n", 200)}},
		Messages: []*edgepb.CanonicalMessage{
			{Role: "user", Blocks: []*edgepb.ContentBlock{{Type: "text", Text: "Inspect worker quota usage"}}},
			{Role: "assistant", Blocks: []*edgepb.ContentBlock{{Type: "tool_use", CallID: "t1", ToolName: "Read", ArgumentsJSON: `{"file_path":"engine.go"}`}}},
			{Role: "user", Blocks: []*edgepb.ContentBlock{{Type: "tool_result", CallID: "t1", Text: strings.Repeat("big\n", 2000)}}},
			{Role: "user", Blocks: []*edgepb.ContentBlock{{Type: "text", Text: "Describe your most recent action in 3-5 words. Do not use tools."}}},
		},
	}
	sumGot, sumKind, _, sumOK := BuildOptimizedAuxiliaryPrompt(sumReq)
	if !sumOK || sumKind != "ephemeral_history_summary" || len(sumGot) > 3000 || !strings.Contains(sumGot, "Read") {
		t.Fatalf("expected Claude agent summary still compacted, ok=%v kind=%q len=%d", sumOK, sumKind, len(sumGot))
	}
}

func TestFormatHistoryReplayProactiveToolResultDecayAndDedup(t *testing.T) {
	// 通用冷启动历史衰减：早期重复读取同一文件 + 早期超大 Bash 输出 -> 自动折叠，同时保护最近 6 条消息完整不损
	oldReadContent := "OLD_VERSION_FILE_CONTENT\n" + strings.Repeat("line old\n", 300)
	newReadContent := "NEW_VERSION_FILE_CONTENT\n" + strings.Repeat("line new\n", 300)
	oldLargeBash := "BASH_HEAD_MARKER\n" + strings.Repeat("verbose build log 1234567890\n", 400) + "\nBASH_TAIL_MARKER"
	recentLargeOutput := "RECENT_PROTECTED_HEAD\n" + strings.Repeat("must keep intact 0123456789\n", 200) + "\nRECENT_PROTECTED_TAIL"

	req := &edgepb.CanonicalRequest{
		Messages: []*edgepb.CanonicalMessage{
			{Role: "user", Blocks: []*edgepb.ContentBlock{{Type: "text", Text: "Fix bug in server.go"}}},
			{Role: "assistant", Blocks: []*edgepb.ContentBlock{{Type: "tool_use", CallID: "c1", ToolName: "Read", ArgumentsJSON: `{"path":"server.go"}`}}},
			{Role: "user", Blocks: []*edgepb.ContentBlock{{Type: "tool_result", CallID: "c1", Text: oldReadContent}}},
			{Role: "assistant", Blocks: []*edgepb.ContentBlock{{Type: "tool_use", CallID: "c2", ToolName: "Bash", ArgumentsJSON: `{"cmd":"go test ./..."}`}}},
			{Role: "user", Blocks: []*edgepb.ContentBlock{{Type: "tool_result", CallID: "c2", Text: oldLargeBash}}},
			// 后面再加 6 条以上消息，使 c1/c2 落出最近 6 条保护窗口，且 c3 再次读取同一个 server.go
			{Role: "assistant", Blocks: []*edgepb.ContentBlock{{Type: "text", Text: "Editing server.go"}}},
			{Role: "user", Blocks: []*edgepb.ContentBlock{{Type: "text", Text: "Check again"}}},
			{Role: "assistant", Blocks: []*edgepb.ContentBlock{{Type: "tool_use", CallID: "c3", ToolName: "Read", ArgumentsJSON: `{"path":"server.go"}`}}},
			{Role: "user", Blocks: []*edgepb.ContentBlock{{Type: "tool_result", CallID: "c3", Text: newReadContent}}},
			{Role: "assistant", Blocks: []*edgepb.ContentBlock{{Type: "tool_use", CallID: "c4", ToolName: "Bash", ArgumentsJSON: `{"cmd":"git diff"}`}}},
			{Role: "user", Blocks: []*edgepb.ContentBlock{{Type: "tool_result", CallID: "c4", Text: recentLargeOutput}}},
		},
	}

	out := FormatHistoryReplayPrompt(req)
	// 1. 早期重复的 c1 Read server.go 应被后续 c3 覆盖折叠
	if strings.Contains(out, "OLD_VERSION_FILE_CONTENT") {
		t.Fatalf("expected superseded older Read result to be folded")
	}
	if !strings.Contains(out, "superseded by a later identical call") {
		t.Fatalf("expected superseded marker in replay output")
	}
	// 2. 早期超大 Bash 输出 c2 应保留头尾但折叠中部
	if !strings.Contains(out, "BASH_HEAD_MARKER") || !strings.Contains(out, "BASH_TAIL_MARKER") {
		t.Fatalf("expected old large Bash result head & tail preserved")
	}
	if !strings.Contains(out, "earlier tool output compacted") {
		t.Fatalf("expected earlier tool output compacted marker")
	}
	// 3. 最近 6 条保护窗口内的 c3/c4 必须 100% 完整保留
	if !strings.Contains(out, newReadContent) {
		t.Fatalf("expected recent Read result preserved intact")
	}
	if !strings.Contains(out, recentLargeOutput) {
		t.Fatalf("expected recent Bash result preserved intact")
	}
}

func TestExtractTailToolResultsSkipsTrailingEnvUpdateUserMessage(t *testing.T) {
	req := &edgepb.CanonicalRequest{
		Messages: []*edgepb.CanonicalMessage{
			{Role: "user", Blocks: []*edgepb.ContentBlock{{Type: "text", Text: "run ls"}}},
			{Role: "assistant", Blocks: []*edgepb.ContentBlock{{Type: "tool_use", CallID: "call_bash_1", ToolName: "Bash"}}},
			{Role: "user", Blocks: []*edgepb.ContentBlock{{Type: "tool_result", CallID: "call_bash_1", Text: "ok\ncd /tmp"}}},
			{Role: "user", Blocks: []*edgepb.ContentBlock{{Type: "text", Text: "# Environment update\nWorking directory changed to /tmp"}}},
		},
	}

	prevReq := &edgepb.CanonicalRequest{
		Tools: []*edgepb.ToolDef{{Name: "Bash", ToolType: "function", InputSchemaJSON: `{}`}},
		Messages: []*edgepb.CanonicalMessage{
			{Role: "user", Blocks: []*edgepb.ContentBlock{{Type: "text", Text: "run ls"}}},
		},
	}
	snap := BuildSnapshot(prevReq)
	res := EvaluatePrefixMatch(snap, req, map[string]bool{"call_bash_1": true})
	if res.Mode != MatchToolResume {
		t.Fatalf("expected MatchToolResume across trailing env update user message, got %+v", res)
	}
	if len(res.MatchedToolResults) != 1 || res.MatchedToolResults[0].CallID != "call_bash_1" {
		t.Fatalf("unexpected matched tool results: %+v", res.MatchedToolResults)
	}
	if !strings.Contains(res.IncrementalUserText, "# Environment update") {
		t.Fatalf("expected trailing env update text preserved in IncrementalUserText, got %q", res.IncrementalUserText)
	}
}

func TestExtractTailToolResultsSkipsTrailingInlineSystemMessage(t *testing.T) {
	req := &edgepb.CanonicalRequest{
		Tools: []*edgepb.ToolDef{{Name: "Bash", ToolType: "function", InputSchemaJSON: `{}`}},
		Messages: []*edgepb.CanonicalMessage{
			{Role: "user", Blocks: []*edgepb.ContentBlock{{Type: "text", Text: "run ls"}}},
			{Role: "assistant", Blocks: []*edgepb.ContentBlock{{Type: "tool_use", CallID: "agy_call_bash_1", ToolName: "Bash"}}},
			{Role: "user", Blocks: []*edgepb.ContentBlock{{Type: "tool_result", CallID: "agy_call_bash_1", Text: "README.md"}}},
			{Role: "system", Blocks: []*edgepb.ContentBlock{{Type: "text", Text: "<system-reminder>\n<total_tokens>14962462 tokens left</total_tokens>\n</system-reminder>"}}},
		},
	}

	prevReq := &edgepb.CanonicalRequest{
		Tools: []*edgepb.ToolDef{{Name: "Bash", ToolType: "function", InputSchemaJSON: `{}`}},
		Messages: []*edgepb.CanonicalMessage{
			{Role: "user", Blocks: []*edgepb.ContentBlock{{Type: "text", Text: "run ls"}}},
		},
	}
	snap := BuildSnapshot(prevReq)
	res := EvaluatePrefixMatch(snap, req, map[string]bool{"agy_call_bash_1": true})
	if res.Mode != MatchToolResume {
		t.Fatalf("expected MatchToolResume across trailing inline system message, got %+v", res)
	}
	if len(res.MatchedToolResults) != 1 || res.MatchedToolResults[0].CallID != "agy_call_bash_1" {
		t.Fatalf("unexpected matched tool results: %+v", res.MatchedToolResults)
	}
	if res.IncrementalUserText != "" {
		t.Fatalf("expected empty IncrementalUserText for trailing system reminder, got %q", res.IncrementalUserText)
	}
}
