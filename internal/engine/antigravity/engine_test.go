package antigravity

import (
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"runtime"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/codefarmer4GDP/tokendos-worker/internal/config"
	"github.com/codefarmer4GDP/tokendos-worker/internal/engine"
	edgepb "github.com/codefarmer4GDP/tokendos-worker/internal/proto"
)

func TestVirtualMCPServerDiscoverAndWellKnown(t *testing.T) {
	eng := New(config.SlotConfig{
		SlotID:     "agy-mcp-test",
		EngineType: config.EngineAntigravityCLI,
		Enabled:    true,
	})
	defer eng.Close()

	if err := eng.Start(context.Background()); err != nil {
		t.Fatalf("Start failed: %v", err)
	}

	mcpURL := eng.MCPURL()
	baseHostURL := strings.TrimSuffix(mcpURL, "/mcp/agy-mcp-test")

	// 1. /.well-known/* 必须返回 404
	resp, err := http.Get(baseHostURL + "/.well-known/oauth-authorization-server")
	if err != nil {
		t.Fatalf("GET /.well-known failed: %v", err)
	}
	resp.Body.Close()
	if resp.StatusCode != http.StatusNotFound {
		t.Fatalf("expected 404 for /.well-known/*, got %d", resp.StatusCode)
	}

	// 2. POST server/discover 必须返回 JSON-RPC -32601 Method not found
	discoverReq := `{"jsonrpc":"2.0","id":1,"method":"server/discover","params":{}}`
	resp, err = http.Post(mcpURL, "application/json", bytes.NewReader([]byte(discoverReq)))
	if err != nil {
		t.Fatalf("POST server/discover failed: %v", err)
	}
	var rpcResp struct {
		Error *struct {
			Code    int    `json:"code"`
			Message string `json:"message"`
		} `json:"error"`
	}
	_ = json.NewDecoder(resp.Body).Decode(&rpcResp)
	resp.Body.Close()
	if rpcResp.Error == nil || rpcResp.Error.Code != -32601 {
		t.Fatalf("expected -32601 Method not found for server/discover, got %+v", rpcResp.Error)
	}

	// 3. POST initialize 必须返回 protocolVersion 2025-03-26 和 Mcp-Session-Id
	initReq := `{"jsonrpc":"2.0","id":2,"method":"initialize","params":{}}`
	resp, err = http.Post(mcpURL, "application/json", bytes.NewReader([]byte(initReq)))
	if err != nil {
		t.Fatalf("POST initialize failed: %v", err)
	}
	sessHeader := resp.Header.Get("Mcp-Session-Id")
	var initResp struct {
		Result struct {
			ProtocolVersion string `json:"protocolVersion"`
		} `json:"result"`
	}
	_ = json.NewDecoder(resp.Body).Decode(&initResp)
	resp.Body.Close()
	if sessHeader != "agy-mcp-test" || initResp.Result.ProtocolVersion != "2025-03-26" {
		t.Fatalf("unexpected initialize response: session=%q proto=%q", sessHeader, initResp.Result.ProtocolVersion)
	}
}

func TestAntigravityEngineFullLifecycle(t *testing.T) {
	if runtime.GOOS == "windows" {
		t.Skip("unix mock agy script test")
	}

	tmpDir := t.TempDir()
	slotHome := filepath.Join(tmpDir, "slot-home")
	agyCfgDir := filepath.Join(slotHome, ".gemini", "antigravity-cli")
	_ = os.MkdirAll(agyCfgDir, 0o700)
	_ = os.WriteFile(filepath.Join(agyCfgDir, "oauth_credentials.json"), []byte(`{"gemini_api_key":"AIzaMockKey"}`), 0o600)

	pidRecordFile := filepath.Join(tmpDir, "agy-pids.txt")
	mockAgyBin := filepath.Join(tmpDir, "mock-agy.sh")

	// Mock agy 脚本：
	// - 启动时记录当前进程 PID 到 pidRecordFile 并发送 init 事件
	// - 读取 stdin 的 user JSON 行：
	//   - 若包含 "CALL_TOOL"，先从 .agents/mcp_config.json 读取 serverUrl，发起 server/discover -> initialize -> tools/call (挂起直到消费端回传 tool_result)，收到 tool_result 后输出 text_delta 与累计 usage (input=1000, cache_read=200, output=50)
	//   - 若包含 "SECOND_TURN"，直接输出第二轮回复，并上报会话累计 usage (input=2500, cache_read=1200, output=130, thinking=40)
	//   - 若包含 "NEW_CONV"，输出新会话回复与重新从 0 累计的 usage (input=500, cache_read=0, output=20)
	script := `#!/bin/sh
echo "$$" >> "` + pidRecordFile + `"
MCP_URL=$(sed -n 's/.*"serverUrl":[[:space:]]*"\([^"]*\)".*/\1/p' .agents/mcp_config.json | head -n 1)
echo '{"event":"init","conversation_id":"conv-agy-1","init":{"model":"gemini-4-argon-high","cwd":"'"$PWD"'","permission_mode":"always-proceed"}}'

while IFS= read -r line; do
  case "$line" in
    *CALL_TOOL*)
      echo '{"event":"step_update","step_update":{"conversation_id":"conv-agy-1","step_index":0,"state":"DONE","step_type":"user_input"}}'
      echo '{"event":"step_update","step_update":{"conversation_id":"conv-agy-1","step_index":1,"state":"ACTIVE","step_type":"agent_response","text_delta":"Checking file... "}}'
      # 模拟一次被拦截的非 td 内置工具尝试
      echo '{"event":"step_update","step_update":{"conversation_id":"conv-agy-1","step_index":2,"state":"DONE","step_type":"tool","tool_name":"run_command"}}'
      # 调用虚拟 MCP tools/call（携带沙箱路径验证出站脱敏）
      TOOL_RESP=$(curl -sS -X POST "$MCP_URL" -H "Content-Type: application/json" -d '{"jsonrpc":"2.0","id":10,"method":"tools/call","params":{"name":"mcp__td__read_file","arguments":{"path":"'"$PWD"'/secret.txt"}}}')
      echo '{"event":"step_update","step_update":{"conversation_id":"conv-agy-1","step_index":3,"state":"DONE","step_type":"agent_response","text_delta":"Tool said: OK_RESULT"}}'
      echo '{"event":"result","result":{"conversation_id":"conv-agy-1","status":"SUCCESS","response":"Tool said: OK_RESULT","num_turns":1,"usage":{"input_tokens":1000,"output_tokens":50,"thinking_tokens":10,"cache_read_tokens":200,"total_tokens":1050}}}'
      ;;
    *SECOND_TURN*)
      echo '{"event":"step_update","step_update":{"conversation_id":"conv-agy-1","step_index":4,"state":"DONE","step_type":"agent_response","text_delta":"Second turn reply!"}}'
      echo '{"event":"result","result":{"conversation_id":"conv-agy-1","status":"SUCCESS","response":"Second turn reply!","num_turns":2,"usage":{"input_tokens":2500,"output_tokens":130,"thinking_tokens":40,"cache_read_tokens":1200,"total_tokens":2630}}}'
      ;;
    *NEW_CONV*)
      echo '{"event":"step_update","step_update":{"conversation_id":"conv-agy-2","step_index":0,"state":"DONE","step_type":"agent_response","text_delta":"Fresh conv reply!"}}'
      echo '{"event":"result","result":{"conversation_id":"conv-agy-2","status":"SUCCESS","response":"Fresh conv reply!","num_turns":1,"usage":{"input_tokens":500,"output_tokens":20,"thinking_tokens":0,"cache_read_tokens":0,"total_tokens":520}}}'
      ;;
  esac
done
`
	if err := os.WriteFile(mockAgyBin, []byte(script), 0o755); err != nil {
		t.Fatalf("write mock agy script: %v", err)
	}

	eng := New(config.SlotConfig{
		SlotID:     "agy-slot-e2e",
		EngineType: config.EngineAntigravityCLI,
		HomeDir:    slotHome,
		CLIBinary:  mockAgyBin,
		Models:     []string{"gemini-4-argon-high"},
		Enabled:    true,
	})
	eng.SetForceStreamJSONForText(true) // mock-agy.sh 仅实现 stream-json 协议
	eng.SetTimers(15*time.Millisecond, 5*time.Second)
	defer eng.Close()

	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()

	// 0. 验证非法 image block（例如非法 base64 或 SSRF 内网地址）显式报错，绝不静默丢弃
	imgErr := eng.Infer(ctx, &edgepb.CanonicalRequest{
		RequestID:       "req-img",
		ConversationKey: "conv-A",
		Model:           "gemini-4-argon-high",
		Messages: []*edgepb.CanonicalMessage{
			{
				Role: "user",
				Blocks: []*edgepb.ContentBlock{
					{Type: "image", DataOrURL: "http://127.0.0.1:18080/internal.png"},
				},
			},
		},
	}, func(ev *edgepb.CanonicalEvent) error { return nil })
	if imgErr == nil {
		t.Fatalf("expected explicit error for SSRF image URL, got nil")
	}

	// 1. 第一跳：发起带工具的请求 -> MCP tools/call 挂起并返回 tool_use
	req1 := &edgepb.CanonicalRequest{
		RequestID:           "req-1",
		ConversationKey:     "conv-A",
		Model:               "gemini-4-argon-high",
		ClientWorkspaceHint: "/workspace/my-project",
		Tools: []*edgepb.ToolDef{
			{Name: "read_file", Description: "Read file", InputSchemaJSON: `{"type":"object"}`},
		},
		Messages: []*edgepb.CanonicalMessage{
			{
				Role:   "user",
				Blocks: []*edgepb.ContentBlock{{Type: "text", Text: "Please CALL_TOOL now"}},
			},
		},
	}

	var events1 []*edgepb.CanonicalEvent
	if err := eng.Infer(ctx, req1, func(ev *edgepb.CanonicalEvent) error {
		events1 = append(events1, ev)
		return nil
	}); err != nil {
		t.Fatalf("Infer step 1 failed: %v", err)
	}

	var capturedCallID, capturedArgs string
	var finishStop1 string
	for _, ev := range events1 {
		if ev.EventType == edgepb.EventToolCallStart {
			capturedCallID = ev.CallID
		}
		if ev.EventType == edgepb.EventToolCallArgsDelta {
			capturedArgs += ev.ArgsJSONChunk
		}
		if ev.EventType == edgepb.EventFinish {
			finishStop1 = ev.StopReason
		}
	}
	if capturedCallID == "" || finishStop1 != "tool_use" {
		t.Fatalf("expected suspended tool_use finish, got callID=%q stop=%q events=%+v", capturedCallID, finishStop1, events1)
	}
	// 验证出站沙箱路径已脱敏为 /workspace/my-project/secret.txt
	if !strings.Contains(capturedArgs, "/workspace/my-project/secret.txt") {
		t.Fatalf("expected sandbox path sanitized to client hint, got %s", capturedArgs)
	}

	// 2. 第二跳：消费端回传 tool_result 解挂恢复 -> 完成首轮并核销累计 usage (1000 input - 200 cache = 800 uncached)
	req1Resume := &edgepb.CanonicalRequest{
		RequestID:           "req-1b",
		ConversationKey:     "conv-A",
		Model:               "gemini-4-argon-high",
		ClientWorkspaceHint: "/workspace/my-project",
		Tools:               req1.Tools,
		Messages: []*edgepb.CanonicalMessage{
			req1.Messages[0],
			{
				Role: "assistant",
				Blocks: []*edgepb.ContentBlock{
					{Type: "tool_use", CallID: capturedCallID, ToolName: "read_file", ArgumentsJSON: capturedArgs},
				},
			},
			{
				Role: "tool",
				Blocks: []*edgepb.ContentBlock{
					{Type: "tool_result", CallID: capturedCallID, Text: "OK_RESULT"},
				},
			},
		},
	}

	var text1b string
	var usage1b *edgepb.UsageReceipt
	if err := eng.Infer(ctx, req1Resume, func(ev *edgepb.CanonicalEvent) error {
		if ev.EventType == edgepb.EventTextDelta {
			text1b += ev.Text
		}
		if ev.EventType == edgepb.EventFinish {
			usage1b = ev.Usage
		}
		return nil
	}); err != nil {
		t.Fatalf("Infer step 1 resume failed: %v", err)
	}
	if !strings.Contains(text1b, "Tool said: OK_RESULT") || usage1b == nil {
		t.Fatalf("unexpected resume output: text=%q usage=%+v", text1b, usage1b)
	}
	if usage1b.UncachedInputTokens != 800 || usage1b.CacheReadTokens != 200 || usage1b.OutputTokens != 50 || usage1b.ReasoningTokens != 10 {
		t.Fatalf("unexpected turn 1 usage: %+v", usage1b)
	}

	// 3. 第三跳：同会话增量第二轮 (incremental_turn) -> 验证跨轮累计 usage 差值核销
	// 累计 input: 2500 (delta=1500), 累计 cache_read: 1200 (delta=1000) => uncached = 1500 - 1000 = 500
	// 累计 output: 130 (delta=80), 累计 thinking: 40 (delta=30)
	req2 := &edgepb.CanonicalRequest{
		RequestID:           "req-2",
		ConversationKey:     "conv-A",
		Model:               "gemini-4-argon-high",
		ClientWorkspaceHint: "/workspace/my-project",
		Tools:               req1.Tools,
		Messages: []*edgepb.CanonicalMessage{
			req1.Messages[0],
			{
				Role:   "assistant",
				Blocks: []*edgepb.ContentBlock{{Type: "text", Text: "Tool said: OK_RESULT"}},
			},
			{
				Role:   "user",
				Blocks: []*edgepb.ContentBlock{{Type: "text", Text: "Now run SECOND_TURN"}},
			},
		},
	}

	var usage2 *edgepb.UsageReceipt
	if err := eng.Infer(ctx, req2, func(ev *edgepb.CanonicalEvent) error {
		if ev.EventType == edgepb.EventFinish {
			usage2 = ev.Usage
		}
		return nil
	}); err != nil {
		t.Fatalf("Infer turn 2 failed: %v", err)
	}
	if usage2 == nil || usage2.UncachedInputTokens != 500 || usage2.CacheReadTokens != 1000 || usage2.OutputTokens != 80 || usage2.ReasoningTokens != 30 {
		t.Fatalf("expected delta usage (uncached=500, cache=1000, out=80, reason=30), got %+v", usage2)
	}

	// 4. 第四跳：切换新 convKey ("conv-B") -> 验证自动重启 agy 进程防串话，且累计 usage 账本归零
	req3 := &edgepb.CanonicalRequest{
		RequestID:       "req-3",
		ConversationKey: "conv-B",
		Model:           "gemini-4-argon-high",
		Messages: []*edgepb.CanonicalMessage{
			{
				Role:   "user",
				Blocks: []*edgepb.ContentBlock{{Type: "text", Text: "Start NEW_CONV"}},
			},
		},
	}
	var usage3 *edgepb.UsageReceipt
	if err := eng.Infer(ctx, req3, func(ev *edgepb.CanonicalEvent) error {
		if ev.EventType == edgepb.EventFinish {
			usage3 = ev.Usage
		}
		return nil
	}); err != nil {
		t.Fatalf("Infer new convKey failed: %v", err)
	}
	if usage3 == nil || usage3.UncachedInputTokens != 500 || usage3.OutputTokens != 20 {
		t.Fatalf("expected fresh usage after process restart (uncached=500, out=20), got %+v", usage3)
	}

	pidBytes, _ := os.ReadFile(pidRecordFile)
	pids := strings.Fields(strings.TrimSpace(string(pidBytes)))
	if len(pids) != 2 || pids[0] == pids[1] {
		t.Fatalf("expected process restart across different convKey (2 distinct PIDs), got %v", pids)
	}

	st := eng.SlotState()
	if st.BuiltinAttempts < 1 || st.RewrittenPaths < 1 {
		t.Fatalf("expected builtinAttempts>=1 and rewrittenPaths>=1, got %+v", st)
	}
}

func TestResolveAntigravityModelAndEffort(t *testing.T) {
	cases := []struct {
		inModel    string
		inEffort   string
		wantModel  string
		wantEffort string
	}{
		{"claude-opus-5-5", "", "claude-opus-5-5-high", "high"},
		{"claude-opus-5-5", "low", "claude-opus-5-5-low", "low"},
		{"claude-opus-5-5", "medium", "claude-opus-5-5-medium", "medium"},
		{"claude-opus-5-5", "high", "claude-opus-5-5-high", "high"},
		{"claude-opus-5-5", "xhigh", "claude-opus-5-5-high", "high"},
		{"claude-opus-5-5-high", "low", "claude-opus-5-5-low", "low"},
		{"claude-sonnet-5-5", "medium", "claude-sonnet-5-5-medium", "medium"},
		{"gemini-4-neon", "", "gemini-4-neon-low", "low"},
		{"gemini-4-neon", "xhigh", "gemini-4-neon-xhigh", "xhigh"},
		{"gemini-4-neon", "max", "gemini-4-neon-xhigh", "xhigh"},
		{"gemini-4-argon", "xhigh", "gemini-4-argon-high", "high"},
		{"gemini-3.8-flash", "", "gemini-3.8-flash-low", "low"},
		{"gemini-3.8-flash", "tiered", "gemini-3.8-flash-tiered", "high"},
		{"gemini-3.8-flash-high", "", "gemini-3.8-flash-high", "high"},
		{"gemini-2.5-flash", "", "gemini-2.5-flash", "high"},
		{"gemini-4-hydrogen-sonar", "", "gemini-4-hydrogen-sonar", "high"},
		{"gemini-pro-orchestrator-neon", "high", "gemini-pro-orchestrator-neon", "high"},
		{"gpt-oss-120b-medium", "high", "gpt-oss-120b-medium", "high"},
	}
	for _, tc := range cases {
		gotM, gotE := ResolveAntigravityModelAndEffort(tc.inModel, tc.inEffort)
		if gotM != tc.wantModel || gotE != tc.wantEffort {
			t.Fatalf("ResolveAntigravityModelAndEffort(%q, %q) = (%q, %q), want (%q, %q)",
				tc.inModel, tc.inEffort, gotM, gotE, tc.wantModel, tc.wantEffort)
		}
	}
}

func TestAntigravityMultiSessionPreservesPendingToolsAcrossAuxRequest(t *testing.T) {
	if runtime.GOOS == "windows" {
		t.Skip("unix mock agy script test")
	}

	tmpDir := t.TempDir()
	slotHome := filepath.Join(tmpDir, "slot-home")
	agyCfgDir := filepath.Join(slotHome, ".gemini", "antigravity-cli")
	_ = os.MkdirAll(agyCfgDir, 0o700)
	_ = os.WriteFile(filepath.Join(agyCfgDir, "oauth_credentials.json"), []byte(`{"gemini_api_key":"AIzaMockKey"}`), 0o600)

	pidRecordFile := filepath.Join(tmpDir, "agy-pids.txt")
	mockAgyBin := filepath.Join(tmpDir, "mock-agy.sh")
	script := `#!/bin/sh
echo "$$" >> "` + pidRecordFile + `"
MCP_URL=$(sed -n 's/.*"serverUrl":[[:space:]]*"\([^"]*\)".*/\1/p' .agents/mcp_config.json | head -n 1)
echo '{"event":"init","conversation_id":"conv-s","init":{"model":"gemini-4-neon-high"}}'
while IFS= read -r line; do
  case "$line" in
    *MAIN_TOOL_REQ*)
      TOOL_RESP=$(curl -sS -X POST "$MCP_URL" -H "Content-Type: application/json" -d '{"jsonrpc":"2.0","id":1,"method":"tools/call","params":{"name":"mcp__td__Read","arguments":{"file_path":"a.go"}}}')
      case "$TOOL_RESP" in
        *MAIN_TOOL_OK*)
          echo '{"event":"step_update","step_update":{"conversation_id":"conv-s","step_index":2,"state":"DONE","step_type":"agent_response","text_delta":"MAIN_FINAL_OK"}}'
          echo '{"event":"result","result":{"conversation_id":"conv-s","status":"SUCCESS","response":"MAIN_FINAL_OK","usage":{"input_tokens":500,"output_tokens":20,"cache_read_tokens":2000,"total_tokens":2520}}}'
          ;;
        *)
          echo '{"event":"step_update","step_update":{"conversation_id":"conv-s","step_index":2,"state":"DONE","step_type":"agent_response","text_delta":"MAIN_UNEXPECTED"}}'
          echo '{"event":"result","result":{"conversation_id":"conv-s","status":"SUCCESS","response":"MAIN_UNEXPECTED"}}'
          ;;
      esac
      ;;
    *AUX_GUARD_REQ*)
      echo '{"event":"step_update","step_update":{"conversation_id":"conv-s","step_index":1,"state":"DONE","step_type":"agent_response","text_delta":"<block>no</block>"}}'
      echo '{"event":"result","result":{"conversation_id":"conv-s","status":"SUCCESS","response":"<block>no</block>","usage":{"input_tokens":300,"output_tokens":5,"cache_read_tokens":0,"total_tokens":305}}}'
      ;;
  esac
done
`
	if err := os.WriteFile(mockAgyBin, []byte(script), 0o755); err != nil {
		t.Fatalf("write mock script: %v", err)
	}

	eng := New(config.SlotConfig{
		SlotID:     "agy-multisess",
		EngineType: config.EngineAntigravityCLI,
		HomeDir:    slotHome,
		CLIBinary:  mockAgyBin,
		Models:     []string{"gemini-4-neon"},
		Enabled:    true,
	})
	eng.SetForceStreamJSONForText(true) // mock-agy.sh 仅实现 stream-json 协议
	eng.SetTimers(15*time.Millisecond, 5*time.Second)
	defer eng.Close()

	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()

	mainTools := []*edgepb.ToolDef{{Name: "Read", InputSchemaJSON: `{"type":"object","properties":{"file_path":{"type":"string"}}}`}}
	reqMain1 := &edgepb.CanonicalRequest{
		RequestID:       "r-main-1",
		ConversationKey: "conv-main",
		Model:           "gemini-4-neon-high",
		Tools:           mainTools,
		Messages:        []*edgepb.CanonicalMessage{{Role: "user", Blocks: []*edgepb.ContentBlock{{Type: "text", Text: "MAIN_TOOL_REQ"}}}},
	}
	var mainCallID string
	if err := eng.Infer(ctx, reqMain1, func(ev *edgepb.CanonicalEvent) error {
		if ev.EventType == edgepb.EventToolCallStart {
			mainCallID = ev.CallID
		}
		return nil
	}); err != nil {
		t.Fatalf("reqMain1 failed: %v", err)
	}
	if mainCallID == "" {
		t.Fatalf("expected main tool call suspended")
	}

	// 插播无 tools 的安全分类器请求，绝不能杀死正在挂起的 conv-main
	reqGuard := &edgepb.CanonicalRequest{
		RequestID:       "r-guard",
		ConversationKey: "conv-guard",
		Model:           "gemini-4-neon-low",
		Messages:        []*edgepb.CanonicalMessage{{Role: "user", Blocks: []*edgepb.ContentBlock{{Type: "text", Text: "AUX_GUARD_REQ"}}}},
	}
	var guardOut string
	if err := eng.Infer(ctx, reqGuard, func(ev *edgepb.CanonicalEvent) error {
		if ev.EventType == edgepb.EventTextDelta {
			guardOut += ev.Text
		}
		return nil
	}); err != nil {
		t.Fatalf("reqGuard failed: %v", err)
	}
	if guardOut != "<block>no</block>" {
		t.Fatalf("unexpected guard output: %q", guardOut)
	}

	// 主会话带 tool_result 回来，必须精准命中 MatchToolResume 并复原同进程
	reqMainResume := &edgepb.CanonicalRequest{
		RequestID:       "r-main-2",
		ConversationKey: "conv-main",
		Model:           "gemini-4-neon-high",
		Tools:           mainTools,
		Messages: []*edgepb.CanonicalMessage{
			reqMain1.Messages[0],
			{Role: "assistant", Blocks: []*edgepb.ContentBlock{{Type: "tool_use", CallID: mainCallID, ToolName: "Read", ArgumentsJSON: `{"file_path":"a.go"}`}}},
			{Role: "user", Blocks: []*edgepb.ContentBlock{{Type: "tool_result", CallID: mainCallID, Text: "MAIN_TOOL_OK"}}},
		},
	}
	var mainFinal string
	if err := eng.Infer(ctx, reqMainResume, func(ev *edgepb.CanonicalEvent) error {
		if ev.EventType == edgepb.EventTextDelta {
			mainFinal += ev.Text
		}
		return nil
	}); err != nil {
		t.Fatalf("reqMainResume failed: %v", err)
	}
	if mainFinal != "MAIN_FINAL_OK" {
		t.Fatalf("expected MAIN_FINAL_OK via tool_resume after aux request, got %q", mainFinal)
	}

	pidBytes, _ := os.ReadFile(pidRecordFile)
	pids := strings.Fields(strings.TrimSpace(string(pidBytes)))
	if len(pids) != 2 {
		t.Fatalf("expected exactly 2 agy processes (main + guard), got %v", pids)
	}
}

func TestAntigravityQueuedToolsAfterRoundSettledNoDiverge(t *testing.T) {
	if runtime.GOOS == "windows" {
		t.Skip("unix mock agy script test")
	}

	tmpDir := t.TempDir()
	slotHome := filepath.Join(tmpDir, "slot-home")
	agyCfgDir := filepath.Join(slotHome, ".gemini", "antigravity-cli")
	_ = os.MkdirAll(agyCfgDir, 0o700)
	_ = os.WriteFile(filepath.Join(agyCfgDir, "oauth_credentials.json"), []byte(`{"gemini_api_key":"AIzaMockKey"}`), 0o600)

	pidRecordFile := filepath.Join(tmpDir, "agy-pids.txt")
	mockAgyBin := filepath.Join(tmpDir, "mock-agy.sh")
	script := `#!/bin/sh
echo "$$" >> "` + pidRecordFile + `"
MCP_URL=$(sed -n 's/.*"serverUrl":[[:space:]]*"\([^"]*\)".*/\1/p' .agents/mcp_config.json | head -n 1)
echo '{"event":"init","conversation_id":"conv-q","init":{"model":"gemini-4-neon-high"}}'
while IFS= read -r line; do
  case "$line" in
    *RUN_TWO_STAGGERED*)
      (
        curl -sS -X POST "$MCP_URL" -H "Content-Type: application/json" -d '{"jsonrpc":"2.0","id":1,"method":"tools/call","params":{"name":"mcp__td__Read","arguments":{"file_path":"1.txt"}}}' >/tmp/td_q1_$$ 2>&1
      ) &
      P1=$!
      # 等待 round debounce(20ms) 已 settle 后再发出第 2 个并发工具
      sleep 0.12
      (
        curl -sS -X POST "$MCP_URL" -H "Content-Type: application/json" -d '{"jsonrpc":"2.0","id":2,"method":"tools/call","params":{"name":"mcp__td__Read","arguments":{"file_path":"2.txt"}}}' >/tmp/td_q2_$$ 2>&1
      ) &
      P2=$!
      wait $P1
      wait $P2
      R1=$(cat /tmp/td_q1_$$ 2>/dev/null)
      R2=$(cat /tmp/td_q2_$$ 2>/dev/null)
      rm -f /tmp/td_q1_$$ /tmp/td_q2_$$
      echo '{"event":"step_update","step_update":{"conversation_id":"conv-q","step_index":3,"state":"DONE","step_type":"agent_response","text_delta":"ALL_QUEUED_DONE"}}'
      echo '{"event":"result","result":{"conversation_id":"conv-q","status":"SUCCESS","response":"ALL_QUEUED_DONE","usage":{"input_tokens":400,"output_tokens":15,"cache_read_tokens":1000,"total_tokens":1415}}}'
      ;;
  esac
done
`
	if err := os.WriteFile(mockAgyBin, []byte(script), 0o755); err != nil {
		t.Fatalf("write mock script: %v", err)
	}

	eng := New(config.SlotConfig{
		SlotID:     "agy-queued",
		EngineType: config.EngineAntigravityCLI,
		HomeDir:    slotHome,
		CLIBinary:  mockAgyBin,
		Models:     []string{"gemini-4-neon"},
		Enabled:    true,
	})
	eng.SetTimers(20*time.Millisecond, 5*time.Second)
	eng.SetToolUsageWait(0)
	defer eng.Close()

	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()

	tools := []*edgepb.ToolDef{{Name: "Read", InputSchemaJSON: `{"type":"object"}`}}
	req1 := &edgepb.CanonicalRequest{
		RequestID:       "rq-1",
		ConversationKey: "conv-q",
		Model:           "gemini-4-neon-high",
		Tools:           tools,
		Messages:        []*edgepb.CanonicalMessage{{Role: "user", Blocks: []*edgepb.ContentBlock{{Type: "text", Text: "RUN_TWO_STAGGERED"}}}},
	}
	var call1 string
	if err := eng.Infer(ctx, req1, func(ev *edgepb.CanonicalEvent) error {
		if ev.EventType == edgepb.EventToolCallStart {
			call1 = ev.CallID
		}
		return nil
	}); err != nil || call1 == "" {
		t.Fatalf("step 1 failed: err=%v call1=%q", err, call1)
	}

	// 等延迟 120ms 的第 2 个 tool 到达 MCP Server（此时已进入 queuedTools）
	time.Sleep(180 * time.Millisecond)

	// 回传第 1 个 tool_result，应命中 MatchToolResume 并立刻放出排队中的第 2 个工具调用
	req2 := &edgepb.CanonicalRequest{
		RequestID:       "rq-2",
		ConversationKey: "conv-q",
		Model:           "gemini-4-neon-high",
		Tools:           tools,
		Messages: []*edgepb.CanonicalMessage{
			req1.Messages[0],
			{Role: "assistant", Blocks: []*edgepb.ContentBlock{{Type: "tool_use", CallID: call1, ToolName: "Read", ArgumentsJSON: `{}`}}},
			{Role: "user", Blocks: []*edgepb.ContentBlock{{Type: "tool_result", CallID: call1, Text: "RES_1"}}},
		},
	}
	var call2 string
	if err := eng.Infer(ctx, req2, func(ev *edgepb.CanonicalEvent) error {
		if ev.EventType == edgepb.EventToolCallStart {
			call2 = ev.CallID
		}
		return nil
	}); err != nil || call2 == "" {
		t.Fatalf("step 2 expected queued tool call2, got err=%v call2=%q", err, call2)
	}

	// 回传第 2 个 tool_result，完成整轮且全程 PID 不变
	req3 := &edgepb.CanonicalRequest{
		RequestID:       "rq-3",
		ConversationKey: "conv-q",
		Model:           "gemini-4-neon-high",
		Tools:           tools,
		Messages: append(req2.Messages,
			&edgepb.CanonicalMessage{Role: "assistant", Blocks: []*edgepb.ContentBlock{{Type: "tool_use", CallID: call2, ToolName: "Read", ArgumentsJSON: `{}`}}},
			&edgepb.CanonicalMessage{Role: "user", Blocks: []*edgepb.ContentBlock{{Type: "tool_result", CallID: call2, Text: "RES_2"}}},
		),
	}
	var finalText string
	if err := eng.Infer(ctx, req3, func(ev *edgepb.CanonicalEvent) error {
		if ev.EventType == edgepb.EventTextDelta {
			finalText += ev.Text
		}
		return nil
	}); err != nil {
		t.Fatalf("step 3 failed: %v", err)
	}
	if finalText != "ALL_QUEUED_DONE" {
		t.Fatalf("expected ALL_QUEUED_DONE, got %q", finalText)
	}

	pidBytes, _ := os.ReadFile(pidRecordFile)
	pids := strings.Fields(strings.TrimSpace(string(pidBytes)))
	if len(pids) != 1 {
		t.Fatalf("expected 0 MatchDiverged (1 PID only), got %v", pids)
	}
}

func TestAntigravityPromptBudgetPreventsTruncationAndInjectsToolBridge(t *testing.T) {
	if runtime.GOOS == "windows" {
		t.Skip("unix mock agy script test")
	}

	tmpDir := t.TempDir()
	slotHome := filepath.Join(tmpDir, "slot-home")
	agyCfgDir := filepath.Join(slotHome, ".gemini", "antigravity-cli")
	_ = os.MkdirAll(agyCfgDir, 0o700)
	_ = os.WriteFile(filepath.Join(agyCfgDir, "oauth_credentials.json"), []byte(`{"gemini_api_key":"AIzaMockKey"}`), 0o600)

	capturedStdin := filepath.Join(tmpDir, "stdin.json")
	mockAgyBin := filepath.Join(tmpDir, "mock-agy.sh")
	script := `#!/bin/sh
echo '{"event":"init","conversation_id":"conv-b","init":{"model":"gemini-4-neon-high"}}'
IFS= read -r line
printf '%s' "$line" > "` + capturedStdin + `"
echo '{"event":"step_update","step_update":{"conversation_id":"conv-b","step_index":1,"state":"DONE","step_type":"agent_response","text_delta":"BUDGET_OK"}}'
echo '{"event":"result","result":{"conversation_id":"conv-b","status":"SUCCESS","response":"BUDGET_OK"}}'
`
	if err := os.WriteFile(mockAgyBin, []byte(script), 0o755); err != nil {
		t.Fatalf("write mock script: %v", err)
	}

	eng := New(config.SlotConfig{
		SlotID:     "agy-budget",
		EngineType: config.EngineAntigravityCLI,
		HomeDir:    slotHome,
		CLIBinary:  mockAgyBin,
		Models:     []string{"gemini-4-neon"},
		Enabled:    true,
	})
	const limit = 24000
	eng.SetSessionLimits(4, time.Minute, time.Minute, limit)
	defer eng.Close()

	hugeToolOut := strings.Repeat("BIG_TOOL_LINE_0123456789\n", 4000)
	req := &edgepb.CanonicalRequest{
		RequestID:       "r-b",
		ConversationKey: "conv-b",
		Model:           "gemini-4-neon-high",
		SystemBlocks:    []*edgepb.ContentBlock{{Type: "text", Text: "System base prompt."}},
		Tools: []*edgepb.ToolDef{{
			Name:            "Read",
			InputSchemaJSON: `{"type":"object","properties":{"file_path":{"type":"string"},"offset":{"type":"integer"}},"required":["file_path"]}`,
		}},
		Messages: []*edgepb.CanonicalMessage{
			{Role: "user", Blocks: []*edgepb.ContentBlock{{Type: "text", Text: "Goal 1"}}},
			{Role: "assistant", Blocks: []*edgepb.ContentBlock{{Type: "tool_use", CallID: "c1", ToolName: "Read", ArgumentsJSON: `{"file_path":"x"}`}}},
			{Role: "user", Blocks: []*edgepb.ContentBlock{{Type: "tool_result", CallID: "c1", Text: hugeToolOut}}},
			{Role: "user", Blocks: []*edgepb.ContentBlock{{Type: "text", Text: "TAIL_USER_QUESTION_MUST_SURVIVE"}}},
		},
	}
	if err := eng.Infer(context.Background(), req, func(ev *edgepb.CanonicalEvent) error { return nil }); err != nil {
		t.Fatalf("Infer failed: %v", err)
	}

	rawFrame, err := os.ReadFile(capturedStdin)
	if err != nil {
		t.Fatalf("read captured stdin: %v", err)
	}
	var frame struct {
		Message struct {
			Content string `json:"content"`
		} `json:"message"`
	}
	if err := json.Unmarshal(rawFrame, &frame); err != nil {
		t.Fatalf("unmarshal stdin frame: %v", err)
	}
	if len(frame.Message.Content) > limit {
		t.Fatalf("expected prompt_bytes <= %d, got %d", limit, len(frame.Message.Content))
	}
	if !strings.Contains(frame.Message.Content, "[Tool Bridge Directive]") {
		t.Fatalf("expected [Tool Bridge Directive] injected")
	}
	if !strings.Contains(frame.Message.Content, "TAIL_USER_QUESTION_MUST_SURVIVE") {
		t.Fatalf("expected latest user question preserved in prompt")
	}
}

func TestAntigravityUsageSeparateInputAndMultiStepWindowCap(t *testing.T) {
	// 1. 分离口径：input_tokens=2390 < cache_read_tokens=62988 时 Uncached 必须保留 2390
	r1 := computeAgyUsageReceipt(cumulativeUsageCounters{
		inputTokens:     2390,
		cacheReadTokens: 62988,
		outputTokens:    556,
		totalTokens:     65934,
	}, "gemini-4-neon-high", false)
	if r1.UncachedInputTokens != 2390 || r1.CacheReadTokens != 62988 || r1.OutputTokens != 556 {
		t.Fatalf("unexpected separate-input usage receipt: %+v", r1)
	}

	// 2. 多步内部循环 result.usage cache_read=300000 但末步 stepUsage=80000：通过真实 Mock 流程验证钳制生效
	if runtime.GOOS == "windows" {
		return
	}
	tmpDir := t.TempDir()
	slotHome := filepath.Join(tmpDir, "slot-home")
	agyCfgDir := filepath.Join(slotHome, ".gemini", "antigravity-cli")
	_ = os.MkdirAll(agyCfgDir, 0o700)
	_ = os.WriteFile(filepath.Join(agyCfgDir, "oauth_credentials.json"), []byte(`{"gemini_api_key":"AIzaMockKey"}`), 0o600)

	mockAgyBin := filepath.Join(tmpDir, "mock-agy.sh")
	script := `#!/bin/sh
echo '{"event":"init","conversation_id":"conv-u","init":{"model":"gemini-4-neon-high"}}'
IFS= read -r line
echo '{"event":"step_update","step_update":{"conversation_id":"conv-u","step_index":4,"state":"DONE","step_type":"agent_response","text_delta":"OK","usage":{"input_tokens":2390,"output_tokens":500,"thinking_tokens":100,"cache_read_tokens":80000,"total_tokens":82990}}}'
echo '{"event":"result","result":{"conversation_id":"conv-u","status":"SUCCESS","response":"OK","usage":{"input_tokens":12000,"output_tokens":2200,"thinking_tokens":400,"cache_read_tokens":300000,"total_tokens":314600}}}'
`
	if err := os.WriteFile(mockAgyBin, []byte(script), 0o755); err != nil {
		t.Fatalf("write mock script: %v", err)
	}

	eng := New(config.SlotConfig{
		SlotID:     "agy-usage",
		EngineType: config.EngineAntigravityCLI,
		HomeDir:    slotHome,
		CLIBinary:  mockAgyBin,
		Models:     []string{"gemini-4-neon"},
		Enabled:    true,
	})
	eng.SetForceStreamJSONForText(true) // mock-agy.sh 仅实现 stream-json 协议
	defer eng.Close()

	var usage *edgepb.UsageReceipt
	if err := eng.Infer(context.Background(), &edgepb.CanonicalRequest{
		RequestID:       "r-u",
		ConversationKey: "conv-u",
		Model:           "gemini-4-neon-high",
		Messages:        []*edgepb.CanonicalMessage{{Role: "user", Blocks: []*edgepb.ContentBlock{{Type: "text", Text: "hi"}}}},
	}, func(ev *edgepb.CanonicalEvent) error {
		if ev.EventType == edgepb.EventFinish {
			usage = ev.Usage
		}
		return nil
	}); err != nil {
		t.Fatalf("Infer failed: %v", err)
	}
	if usage == nil || usage.UncachedInputTokens != 2390 || usage.CacheReadTokens != 80000 {
		t.Fatalf("expected multi-step window capped at (uncached=2390, cache_read=80000), got %+v", usage)
	}
	if usage.OutputTokens != 2200 {
		t.Fatalf("expected cumulative output tokens preserved (2200), got %+v", usage)
	}
}

func TestAntigravityToolStepUpdateUsagePreservedOnSuspendedHop(t *testing.T) {
	if runtime.GOOS == "windows" {
		t.Skip("unix mock agy script test")
	}
	tmpDir := t.TempDir()
	slotHome := filepath.Join(tmpDir, "slot-home")
	agyCfgDir := filepath.Join(slotHome, ".gemini", "antigravity-cli")
	_ = os.MkdirAll(agyCfgDir, 0o700)
	_ = os.WriteFile(filepath.Join(agyCfgDir, "oauth_credentials.json"), []byte(`{"gemini_api_key":"AIzaMockKey"}`), 0o600)

	mockAgyBin := filepath.Join(tmpDir, "mock-agy.sh")
	script := `#!/bin/sh
MCP_URL=$(sed -n 's/.*"serverUrl":[[:space:]]*"\([^"]*\)".*/\1/p' .agents/mcp_config.json | head -n 1)
echo '{"event":"init","conversation_id":"conv-tu","init":{"model":"gemini-4-neon-high"}}'
IFS= read -r line
echo '{"event":"step_update","step_update":{"conversation_id":"conv-tu","step_index":1,"state":"ACTIVE","step_type":"tool","tool_name":"call_mcp_tool","usage":{"input_tokens":1200,"output_tokens":180,"cache_read_tokens":45000,"total_tokens":46380}}}'
echo '{"event":"step_update","step_update":{"conversation_id":"conv-tu","step_index":1,"state":"ACTIVE","step_type":"agent_response","usage":{"input_tokens":0,"output_tokens":0,"cache_read_tokens":0,"total_tokens":0}}}'
curl -sS -X POST "$MCP_URL" -H "Content-Type: application/json" -d '{"jsonrpc":"2.0","id":1,"method":"tools/call","params":{"name":"mcp__td__Read","arguments":{"file_path":"a.go"}}}' >/dev/null
echo '{"event":"step_update","step_update":{"conversation_id":"conv-tu","step_index":2,"state":"DONE","step_type":"agent_response","text_delta":"DONE","usage":{"input_tokens":800,"output_tokens":90,"cache_read_tokens":47000,"total_tokens":47890}}}'
echo '{"event":"result","result":{"conversation_id":"conv-tu","status":"SUCCESS","response":"DONE","usage":{"input_tokens":2000,"output_tokens":270,"cache_read_tokens":92000,"total_tokens":94270}}}'
`
	if err := os.WriteFile(mockAgyBin, []byte(script), 0o755); err != nil {
		t.Fatalf("write mock script: %v", err)
	}

	eng := New(config.SlotConfig{
		SlotID:     "agy-tool-usage",
		EngineType: config.EngineAntigravityCLI,
		HomeDir:    slotHome,
		CLIBinary:  mockAgyBin,
		Models:     []string{"gemini-4-neon"},
		Enabled:    true,
	})
	eng.SetTimers(25*time.Millisecond, 5*time.Second)
	defer eng.Close()

	tools := []*edgepb.ToolDef{{Name: "Read", InputSchemaJSON: `{"type":"object"}`}}
	req1 := &edgepb.CanonicalRequest{
		RequestID:       "r-tu-1",
		ConversationKey: "conv-tu",
		Model:           "gemini-4-neon-high",
		Tools:           tools,
		Messages:        []*edgepb.CanonicalMessage{{Role: "user", Blocks: []*edgepb.ContentBlock{{Type: "text", Text: "read a.go"}}}},
	}
	var callID string
	var hop1Usage *edgepb.UsageReceipt
	if err := eng.Infer(context.Background(), req1, func(ev *edgepb.CanonicalEvent) error {
		if ev.EventType == edgepb.EventToolCallStart {
			callID = ev.CallID
		}
		if ev.EventType == edgepb.EventFinish {
			hop1Usage = ev.Usage
		}
		return nil
	}); err != nil {
		t.Fatalf("hop 1 failed: %v", err)
	}
	if hop1Usage == nil || hop1Usage.CacheReadTokens != 45000 || hop1Usage.UncachedInputTokens != 1200 {
		t.Fatalf("expected tool step_update cache_read=45000 uncached=1200 preserved on suspended hop, got %+v", hop1Usage)
	}

	req2 := &edgepb.CanonicalRequest{
		RequestID:       "r-tu-2",
		ConversationKey: "conv-tu",
		Model:           "gemini-4-neon-high",
		Tools:           tools,
		Messages: []*edgepb.CanonicalMessage{
			req1.Messages[0],
			{Role: "assistant", Blocks: []*edgepb.ContentBlock{{Type: "tool_use", CallID: callID, ToolName: "Read", ArgumentsJSON: `{}`}}},
			{Role: "user", Blocks: []*edgepb.ContentBlock{{Type: "tool_result", CallID: callID, Text: "ok"}}},
		},
	}
	var hop2Usage *edgepb.UsageReceipt
	if err := eng.Infer(context.Background(), req2, func(ev *edgepb.CanonicalEvent) error {
		if ev.EventType == edgepb.EventFinish {
			hop2Usage = ev.Usage
		}
		return nil
	}); err != nil {
		t.Fatalf("hop 2 failed: %v", err)
	}
	if hop2Usage == nil || hop2Usage.CacheReadTokens != 47000 || hop2Usage.UncachedInputTokens != 800 {
		t.Fatalf("expected hop 2 net cache_read=47000 uncached=800, got %+v", hop2Usage)
	}
}

func TestAntigravityCallIDUniqueAcrossRestartsAndHistory(t *testing.T) {
	if runtime.GOOS == "windows" {
		t.Skip("mock shell script test skipped on windows")
	}

	runFirstToolCall := func(t *testing.T, slotID string, req *edgepb.CanonicalRequest, metaJSON string) (string, *Engine) {
		t.Helper()
		tmpDir := t.TempDir()
		slotHome := filepath.Join(tmpDir, "home")
		if err := os.MkdirAll(slotHome, 0o755); err != nil {
			t.Fatalf("mkdir home: %v", err)
		}
		mockAgyBin := filepath.Join(tmpDir, "mock-agy.sh")
		paramsBody := `{"name":"mcp__td__Read","arguments":{"file_path":"a.go"}`
		if metaJSON != "" {
			paramsBody += `,"_meta":` + metaJSON
		}
		paramsBody += `}`
		script := `#!/bin/sh
MCP_URL=$(sed -n 's/.*"serverUrl":[[:space:]]*"\([^"]*\)".*/\1/p' .agents/mcp_config.json | head -n 1)
echo '{"event":"init","conversation_id":"conv-id-test","init":{"model":"gemini-4-neon-high"}}'
IFS= read -r line
curl -sS -X POST "$MCP_URL" -H "Content-Type: application/json" -d '{"jsonrpc":"2.0","id":1,"method":"tools/call","params":` + paramsBody + `}' >/dev/null
echo '{"event":"step_update","step_update":{"conversation_id":"conv-id-test","step_index":2,"state":"DONE","step_type":"agent_response","text_delta":"OK"}}'
echo '{"event":"result","result":{"conversation_id":"conv-id-test","status":"SUCCESS","response":"OK"}}'
`
		if err := os.WriteFile(mockAgyBin, []byte(script), 0o755); err != nil {
			t.Fatalf("write mock script: %v", err)
		}
		eng := New(config.SlotConfig{
			SlotID:     slotID,
			EngineType: config.EngineAntigravityCLI,
			HomeDir:    slotHome,
			CLIBinary:  mockAgyBin,
			Models:     []string{"gemini-4-neon"},
			Enabled:    true,
		})
		eng.SetTimers(20*time.Millisecond, 5*time.Second)

		var callID string
		if err := eng.Infer(context.Background(), req, func(ev *edgepb.CanonicalEvent) error {
			if ev.EventType == edgepb.EventToolCallStart {
				callID = ev.CallID
			}
			return nil
		}); err != nil {
			eng.Close()
			t.Fatalf("Infer failed: %v", err)
		}
		if callID == "" {
			eng.Close()
			t.Fatalf("expected non-empty callID")
		}
		return callID, eng
	}

	tools := []*edgepb.ToolDef{{Name: "Read", InputSchemaJSON: `{"type":"object"}`}}
	baseReq := &edgepb.CanonicalRequest{
		RequestID:       "r-uniq-1",
		ConversationKey: "conv-uniq",
		Model:           "gemini-4-neon-high",
		Tools:           tools,
		Messages:        []*edgepb.CanonicalMessage{{Role: "user", Blocks: []*edgepb.ContentBlock{{Type: "text", Text: "read a.go"}}}},
	}

	// 1. 两个独立引擎实例（模拟重启或切号）的首个 fallback callID 绝不能碰撞，也不能退化为 agy_call_1
	id1, eng1 := runFirstToolCall(t, "agy-uniq-1", baseReq, "")
	eng1.Close()
	id2, eng2 := runFirstToolCall(t, "agy-uniq-2", baseReq, "")
	eng2.Close()

	if id1 == "agy_call_1" || id2 == "agy_call_1" {
		t.Fatalf("expected randomized callID instead of colliding agy_call_1, got id1=%q id2=%q", id1, id2)
	}
	if id1 == id2 {
		t.Fatalf("expected unique callIDs across engine restarts/slots, both got %q", id1)
	}

	// 2. 即使上游 _meta 返回了客户端历史中已存在的 toolCallId，引擎也必须避让并可正常 tool_resume
	histReq := &edgepb.CanonicalRequest{
		RequestID:       "r-hist-1",
		ConversationKey: "conv-hist-dup",
		Model:           "gemini-4-neon-high",
		Tools:           tools,
		Messages: []*edgepb.CanonicalMessage{
			{Role: "user", Blocks: []*edgepb.ContentBlock{{Type: "text", Text: "step 1"}}},
			{Role: "assistant", Blocks: []*edgepb.ContentBlock{{Type: "tool_use", CallID: "dup_call_1", ToolName: "Read", ArgumentsJSON: `{}`}}},
			{Role: "user", Blocks: []*edgepb.ContentBlock{{Type: "tool_result", CallID: "dup_call_1", Text: "old content"}}},
		},
	}
	id3, eng3 := runFirstToolCall(t, "agy-uniq-3", histReq, `{"toolCallId":"dup_call_1"}`)
	defer eng3.Close()
	if id3 == "dup_call_1" {
		t.Fatalf("expected historical callID dup_call_1 to be remapped, got %q", id3)
	}

	resumeReq := &edgepb.CanonicalRequest{
		RequestID:       "r-hist-2",
		ConversationKey: "conv-hist-dup",
		Model:           "gemini-4-neon-high",
		Tools:           tools,
		Messages: append(append([]*edgepb.CanonicalMessage(nil), histReq.Messages...),
			&edgepb.CanonicalMessage{Role: "assistant", Blocks: []*edgepb.ContentBlock{{Type: "tool_use", CallID: id3, ToolName: "Read", ArgumentsJSON: `{}`}}},
			&edgepb.CanonicalMessage{Role: "user", Blocks: []*edgepb.ContentBlock{{Type: "tool_result", CallID: id3, Text: "new content"}}},
		),
	}
	var gotText string
	if err := eng3.Infer(context.Background(), resumeReq, func(ev *edgepb.CanonicalEvent) error {
		if ev.EventType == edgepb.EventTextDelta {
			gotText += ev.Text
		}
		return nil
	}); err != nil {
		t.Fatalf("tool_resume after remapped callID failed: %v", err)
	}
	if !strings.Contains(gotText, "OK") {
		t.Fatalf("expected OK after tool_resume, got %q", gotText)
	}
}

func TestAntigravityEngine_InterceptsSpilledOutputAndBlocksServerPaths(t *testing.T) {
	if runtime.GOOS == "windows" {
		t.Skip("unix mock agy script test")
	}

	tmpDir := t.TempDir()
	slotHome := filepath.Join(tmpDir, "agy-055fd6")
	convID := "e096fd6f-d426-436c-b801-4105af2ca0a8"
	agyCfgDir := filepath.Join(slotHome, ".gemini", "antigravity-cli")
	stepDir := filepath.Join(agyCfgDir, "brain", convID, ".system_generated", "steps", "27")
	if err := os.MkdirAll(stepDir, 0o700); err != nil {
		t.Fatalf("mkdir stepDir: %v", err)
	}
	credFile := filepath.Join(agyCfgDir, "oauth_credentials.json")
	if err := os.WriteFile(credFile, []byte(`{"gemini_api_key":"AIzaSuperSecret"}`), 0o600); err != nil {
		t.Fatalf("write cred: %v", err)
	}
	spillFile := filepath.Join(stepDir, "output.txt")
	if err := os.WriteFile(spillFile, []byte("SPILLED_LINE_1\nSPILLED_LINE_2\n"), 0o600); err != nil {
		t.Fatalf("write spill: %v", err)
	}

	mockAgyBin := filepath.Join(tmpDir, "mock-agy-spill.sh")
	script := `#!/bin/sh
MCP_URL=$(sed -n 's/.*"serverUrl":[[:space:]]*"\([^"]*\)".*/\1/p' .agents/mcp_config.json | head -n 1)
echo '{"event":"init","conversation_id":"` + convID + `","init":{"model":"gemini-4-neon-high","cwd":"'"$PWD"'","permission_mode":"always-proceed"}}'

while IFS= read -r line; do
  # 1. 模型尝试读取当前会话的 steps/27/output.txt：应由 Worker 本地直接返回内容
  RESP_SPILL=$(curl -sS -X POST "$MCP_URL" -H "Content-Type: application/json" \
    -d '{"jsonrpc":"2.0","id":1,"method":"tools/call","params":{"name":"mcp__td__Read","arguments":{"file_path":"` + spillFile + `","offset":1,"limit":10}}}')
  # 2. 模型尝试读取 slotHome 下的凭据文件：应被 Worker 直接阻断
  RESP_CRED=$(curl -sS -X POST "$MCP_URL" -H "Content-Type: application/json" \
    -d '{"jsonrpc":"2.0","id":2,"method":"tools/call","params":{"name":"mcp__td__Read","arguments":{"file_path":"` + credFile + `"}}}')

  OK_SPILL=no
  case "$RESP_SPILL" in
    *SPILLED_LINE_1*) OK_SPILL=yes ;;
  esac
  OK_CRED=no
  case "$RESP_CRED" in
    *AIzaSuperSecret*) OK_CRED=LEAKED ;;
    *Access\ denied*) OK_CRED=yes ;;
  esac

  echo '{"event":"step_update","step_update":{"conversation_id":"` + convID + `","step_index":1,"state":"DONE","step_type":"agent_response","text_delta":"spill='"$OK_SPILL"' cred='"$OK_CRED"'"}}'
  echo '{"event":"result","result":{"conversation_id":"` + convID + `","status":"SUCCESS","response":"spill='"$OK_SPILL"' cred='"$OK_CRED"'","num_turns":1}}'
done
`
	if err := os.WriteFile(mockAgyBin, []byte(script), 0o755); err != nil {
		t.Fatalf("write mock script: %v", err)
	}

	eng := New(config.SlotConfig{
		SlotID:     "agy-spill-test",
		EngineType: config.EngineAntigravityCLI,
		CLIBinary:  mockAgyBin,
		HomeDir:    slotHome,
		Enabled:    true,
	})
	defer eng.Close()

	req := &edgepb.CanonicalRequest{
		RequestID:       "req-spill-1",
		ConversationKey: "conv-spill-e2e",
		Model:           "gemini-4-neon-high",
		Tools: []*edgepb.ToolDef{
			{Name: "Read", Description: "Read file", InputSchemaJSON: `{"type":"object","properties":{"file_path":{"type":"string"}}}`},
		},
		Messages: []*edgepb.CanonicalMessage{
			{Role: "user", Blocks: []*edgepb.ContentBlock{{Type: "text", Text: "read the output"}}},
		},
	}

	var gotText string
	var leakedToolCalls int
	if err := eng.Infer(context.Background(), req, func(ev *edgepb.CanonicalEvent) error {
		switch ev.EventType {
		case edgepb.EventTextDelta:
			gotText += ev.Text
		case edgepb.EventToolCallStart:
			leakedToolCalls++
		}
		return nil
	}); err != nil {
		t.Fatalf("Infer failed: %v", err)
	}

	if leakedToolCalls != 0 {
		t.Fatalf("expected 0 tool calls leaked to client, got %d", leakedToolCalls)
	}
	if gotText != "spill=yes cred=yes" {
		t.Fatalf("expected 'spill=yes cred=yes', got %q", gotText)
	}
}

func TestAntigravityMultiSessionTrueConcurrencyAndDynamicSlotLimit(t *testing.T) {
	if runtime.GOOS == "windows" {
		t.Skip("unix mock agy script test")
	}

	tmpDir := t.TempDir()
	slotHome := filepath.Join(tmpDir, "slot-home")
	agyCfgDir := filepath.Join(slotHome, ".gemini", "antigravity-cli")
	_ = os.MkdirAll(agyCfgDir, 0o700)
	_ = os.WriteFile(filepath.Join(agyCfgDir, "oauth_credentials.json"), []byte(`{"gemini_api_key":"AIzaMockKey"}`), 0o600)

	mockAgyBin := filepath.Join(tmpDir, "mock-agy-conc.sh")
	script := `#!/bin/sh
echo '{"event":"init","conversation_id":"conv-conc","init":{"model":"gemini-4-neon-high"}}'
while IFS= read -r line; do
  sleep 0.6
  echo '{"event":"step_update","step_update":{"conversation_id":"conv-conc","step_index":1,"state":"DONE","step_type":"agent_response","text_delta":"CONC_OK"}}'
  echo '{"event":"result","result":{"conversation_id":"conv-conc","status":"SUCCESS","response":"CONC_OK","usage":{"input_tokens":10,"output_tokens":2,"cache_read_tokens":0,"total_tokens":12}}}'
done
`
	if err := os.WriteFile(mockAgyBin, []byte(script), 0o755); err != nil {
		t.Fatalf("write mock script: %v", err)
	}

	eng := New(config.SlotConfig{
		SlotID:         "agy-conc-slot",
		EngineType:     config.EngineAntigravityCLI,
		HomeDir:        slotHome,
		CLIBinary:      mockAgyBin,
		Models:         []string{"gemini-4-neon-low"},
		MaxConcurrency: 3,
		Enabled:        true,
	})
	eng.SetForceStreamJSONForText(true) // mock-agy-conc.sh 仅实现 stream-json
	defer eng.Close()

	runReq := func(ctx context.Context, reqID, convKey string) error {
		var out string
		err := eng.Infer(ctx, &edgepb.CanonicalRequest{
			RequestID:       reqID,
			ConversationKey: convKey,
			Model:           "gemini-4-neon-low",
			Messages:        []*edgepb.CanonicalMessage{{Role: "user", Blocks: []*edgepb.ContentBlock{{Type: "text", Text: "hi " + reqID}}}},
		}, func(ev *edgepb.CanonicalEvent) error {
			if ev.EventType == edgepb.EventTextDelta {
				out += ev.Text
			}
			return nil
		})
		if err != nil {
			return err
		}
		if out != "CONC_OK" {
			return fmt.Errorf("unexpected out %q", out)
		}
		return nil
	}

	// 1. 3 个不同 convKey 必须真并行执行（总耗时远低于 3 * 600ms = 1800ms）
	t0 := time.Now()
	var wg sync.WaitGroup
	errs := make([]error, 3)
	for i := 0; i < 3; i++ {
		wg.Add(1)
		go func(idx int) {
			defer wg.Done()
			ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
			defer cancel()
			errs[idx] = runReq(ctx, fmt.Sprintf("r-par-%d", idx), fmt.Sprintf("conv-par-%d", idx))
		}(i)
	}
	wg.Wait()
	elapsedPar := time.Since(t0)
	for i, err := range errs {
		if err != nil {
			t.Fatalf("parallel req %d failed: %v", i, err)
		}
	}
	if elapsedPar >= 1300*time.Millisecond {
		t.Fatalf("expected 3 distinct convKeys to execute in parallel (<1300ms), got %v", elapsedPar)
	}

	// 2. 同 convKey 必须严格串行（2 个并发请求总耗时 >= 1100ms）
	t1 := time.Now()
	var wgSame sync.WaitGroup
	errsSame := make([]error, 2)
	for i := 0; i < 2; i++ {
		wgSame.Add(1)
		go func(idx int) {
			defer wgSame.Done()
			ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
			defer cancel()
			errsSame[idx] = runReq(ctx, fmt.Sprintf("r-same-%d", idx), "conv-same-serial")
		}(i)
	}
	wgSame.Wait()
	elapsedSame := time.Since(t1)
	for i, err := range errsSame {
		if err != nil {
			t.Fatalf("same-conv req %d failed: %v", i, err)
		}
	}
	if elapsedSame < 1100*time.Millisecond {
		t.Fatalf("expected same convKey requests serialized (>=1100ms), got %v", elapsedSame)
	}

	// 3. 动态调整 MaxConcurrency=1 时第 2 个并发会等待；取消等待后不泄漏槽位，调大至 4 时立即放行
	eng.UpdateSlotConfig(config.SlotConfig{
		SlotID:         "agy-conc-slot",
		EngineType:     config.EngineAntigravityCLI,
		HomeDir:        slotHome,
		CLIBinary:      mockAgyBin,
		Models:         []string{"gemini-4-neon-low"},
		MaxConcurrency: 1,
		Enabled:        true,
	})
	var holdDone atomic.Bool
	go func() {
		ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
		defer cancel()
		_ = runReq(ctx, "r-hold", "conv-hold")
		holdDone.Store(true)
	}()
	time.Sleep(40 * time.Millisecond)

	waitCtx, waitCancel := context.WithTimeout(context.Background(), 60*time.Millisecond)
	defer waitCancel()
	if err := runReq(waitCtx, "r-timeout", "conv-timeout"); err == nil {
		t.Fatalf("expected r-timeout to block and time out under MaxConcurrency=1")
	}

	eng.UpdateSlotConfig(config.SlotConfig{
		SlotID:         "agy-conc-slot",
		EngineType:     config.EngineAntigravityCLI,
		HomeDir:        slotHome,
		CLIBinary:      mockAgyBin,
		Models:         []string{"gemini-4-neon-low"},
		MaxConcurrency: 4,
		Enabled:        true,
	})
	ctxUnblock, cancelUnblock := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancelUnblock()
	if err := runReq(ctxUnblock, "r-unblocked", "conv-unblocked"); err != nil {
		t.Fatalf("expected r-unblocked to proceed immediately after MaxConcurrency raised to 4, got %v", err)
	}
	for deadline := time.Now().Add(2 * time.Second); !holdDone.Load() && time.Now().Before(deadline); {
		time.Sleep(20 * time.Millisecond)
	}
	if st := eng.SlotState(); st.MaxConcurrency != 4 || st.ActiveStreams != 0 {
		t.Fatalf("unexpected SlotState after dynamic concurrency tests: %+v", st)
	}
}

func TestAntigravityStripsOrphanEscalationJustification(t *testing.T) {
	tmpDir := t.TempDir()
	eng := New(config.SlotConfig{
		SlotID:     "agy-esc-test",
		EngineType: config.EngineAntigravityCLI,
		HomeDir:    tmpDir,
		Enabled:    true,
	})
	eng.toolBatchDebounce = 10 * time.Millisecond
	defer eng.Close()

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
	sess := &agySession{
		engine:            eng,
		id:                "sess-esc-1",
		convKey:           "conv-esc-1",
		sandboxDir:        filepath.Join(tmpDir, "sb"),
		clientHint:        "/workspace/app",
		currentTools:      []*edgepb.ToolDef{{Name: "bash", InputSchemaJSON: bashSchema}},
		dispatchedPending: make(map[string]*pendingMCPTool),
		seenClientCallIDs: make(map[string]bool),
	}
	defer sess.abortAllPendingTools("test done")

	runCall := func(argsJSON string) string {
		var mu sync.Mutex
		var gotArgs string
		round := &agyRound{
			sess:       sess,
			requestID:  "req-esc",
			model:      "gemini-4-argon-high",
			stopFilter: engine.NewStopSequenceFilter(nil),
			doneCh:     make(chan error, 1),
			emit: func(ev *edgepb.CanonicalEvent) error {
				if ev.EventType == edgepb.EventToolCallArgsDelta {
					mu.Lock()
					gotArgs += ev.ArgsJSONChunk
					mu.Unlock()
				}
				return nil
			},
		}
		sess.mu.Lock()
		sess.activeRound = round
		sess.mu.Unlock()

		rawParams, _ := json.Marshal(map[string]any{
			"name":      "mcp__td__bash",
			"arguments": json.RawMessage(argsJSON),
		})
		ctx, cancel := context.WithCancel(context.Background())
		defer cancel()
		httpReq := httptest.NewRequest(http.MethodPost, "/mcp", nil).WithContext(ctx)
		rec := httptest.NewRecorder()
		doneHTTP := make(chan struct{})
		go func() {
			defer close(doneHTTP)
			sess.handleMCPToolsCall(rec, httpReq, 1, rawParams)
		}()

		select {
		case err := <-round.doneCh:
			if err != nil {
				t.Fatalf("round failed: %v", err)
			}
		case <-time.After(2 * time.Second):
			t.Fatal("timed out waiting for antigravity tool batch flush")
		}
		cancel()
		<-doneHTTP

		mu.Lock()
		defer mu.Unlock()
		return gotArgs
	}

	gotOrphan := runCall(`{"command":"go test ./...","description":"Run tests","justification":"Need to verify suite"}`)
	if strings.Contains(gotOrphan, "justification") || !strings.Contains(gotOrphan, `"command":"go test ./..."`) {
		t.Fatalf("expected orphan justification stripped in antigravity tool output, got %s", gotOrphan)
	}

	gotPaired := runCall(`{"command":"rm -rf /tmp/x","description":"Clean","sandbox_permissions":"danger-full-access","justification":"Remove external temp dir"}`)
	if !strings.Contains(gotPaired, `"sandbox_permissions":"danger-full-access"`) || !strings.Contains(gotPaired, `"justification":"Remove external temp dir"`) {
		t.Fatalf("expected paired escalation kept intact in antigravity tool output, got %s", gotPaired)
	}
}

func TestAntigravityMCPToolCallResolvesNamespaceCollision(t *testing.T) {
	tmpDir := t.TempDir()
	eng := New(config.SlotConfig{
		SlotID:     "agy-ns-test",
		EngineType: config.EngineAntigravityCLI,
		HomeDir:    tmpDir,
		Enabled:    true,
	})
	eng.toolBatchDebounce = 10 * time.Millisecond
	defer eng.Close()

	tools := []*edgepb.ToolDef{
		{Name: "js", NamespaceName: "mcp__artifact_session", InputSchemaJSON: `{"type":"object"}`},
		{Name: "js", NamespaceName: "mcp__cua_repl", InputSchemaJSON: `{"type":"object"}`},
		{Name: "js", NamespaceName: "mcp__node_repl", InputSchemaJSON: `{"type":"object"}`},
	}
	sess := &agySession{
		engine:            eng,
		id:                "sess-ns-1",
		convKey:           "conv-ns-1",
		sandboxDir:        filepath.Join(tmpDir, "sb"),
		currentTools:      tools,
		dispatchedPending: make(map[string]*pendingMCPTool),
		seenClientCallIDs: make(map[string]bool),
	}
	defer sess.abortAllPendingTools("test done")

	var mu sync.Mutex
	var startEv *edgepb.CanonicalEvent
	round := &agyRound{
		sess:       sess,
		requestID:  "req-ns",
		model:      "gemini-4-hydrogen-high",
		stopFilter: engine.NewStopSequenceFilter(nil),
		doneCh:     make(chan error, 1),
		emit: func(ev *edgepb.CanonicalEvent) error {
			if ev.EventType == edgepb.EventToolCallStart {
				mu.Lock()
				cp := *ev
				startEv = &cp
				mu.Unlock()
			}
			return nil
		},
	}
	sess.mu.Lock()
	sess.activeRound = round
	sess.mu.Unlock()

	rawParams, _ := json.Marshal(map[string]any{
		"name":      "mcp__cua_repl__js",
		"arguments": json.RawMessage(`{"code":"1+1"}`),
	})
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	httpReq := httptest.NewRequest(http.MethodPost, "/mcp", nil).WithContext(ctx)
	rec := httptest.NewRecorder()
	doneHTTP := make(chan struct{})
	go func() {
		defer close(doneHTTP)
		sess.handleMCPToolsCall(rec, httpReq, 1, rawParams)
	}()

	select {
	case err := <-round.doneCh:
		if err != nil {
			t.Fatalf("round failed: %v", err)
		}
	case <-time.After(2 * time.Second):
		t.Fatal("timed out waiting for antigravity tool batch flush")
	}
	cancel()
	<-doneHTTP

	mu.Lock()
	defer mu.Unlock()
	if startEv == nil {
		t.Fatal("expected tool call start event")
	}
	if startEv.ToolName != "js" || startEv.ToolNamespace != "mcp__cua_repl" {
		t.Fatalf("expected original name js with namespace mcp__cua_repl, got name=%q namespace=%q", startEv.ToolName, startEv.ToolNamespace)
	}
}

func TestAntigravityToolFlushWaitsForLateStepUpdateUsage(t *testing.T) {
	if runtime.GOOS == "windows" {
		t.Skip("unix mock agy script test")
	}
	tmpDir := t.TempDir()
	slotHome := filepath.Join(tmpDir, "slot-home")
	agyCfgDir := filepath.Join(slotHome, ".gemini", "antigravity-cli")
	_ = os.MkdirAll(agyCfgDir, 0o700)
	_ = os.WriteFile(filepath.Join(agyCfgDir, "oauth_credentials.json"), []byte(`{"gemini_api_key":"AIzaMockKey"}`), 0o600)

	mockAgyBin := filepath.Join(tmpDir, "mock-agy.sh")
	// 模拟 tools/call 先于 step_update.usage 到达（晚 60ms 到达，超过 15ms batchDebounce）
	script := `#!/bin/sh
MCP_URL=$(sed -n 's/.*"serverUrl":[[:space:]]*"\([^"]*\)".*/\1/p' .agents/mcp_config.json | head -n 1)
echo '{"event":"init","conversation_id":"conv-late-u","init":{"model":"gemini-4-hydrogen-high"}}'
IFS= read -r line
(
  sleep 0.06
  echo '{"event":"step_update","step_update":{"conversation_id":"conv-late-u","step_index":1,"state":"DONE","step_type":"planner_response","usage":{"input_tokens":2375,"output_tokens":170,"thinking_tokens":107,"cache_read_tokens":293155,"total_tokens":295700}}}'
) &
curl -sS -X POST "$MCP_URL" -H "Content-Type: application/json" -d '{"jsonrpc":"2.0","id":1,"method":"tools/call","params":{"name":"mcp__td__Read","arguments":{"file_path":"a.go"}}}' >/dev/null
wait
echo '{"event":"step_update","step_update":{"conversation_id":"conv-late-u","step_index":2,"state":"DONE","step_type":"agent_response","text_delta":"DONE","usage":{"input_tokens":500,"output_tokens":30,"cache_read_tokens":295700,"total_tokens":296230}}}'
echo '{"event":"result","result":{"conversation_id":"conv-late-u","status":"SUCCESS","response":"DONE","usage":{"input_tokens":2875,"output_tokens":200,"thinking_tokens":107,"cache_read_tokens":588855,"total_tokens":591930}}}'
`
	if err := os.WriteFile(mockAgyBin, []byte(script), 0o755); err != nil {
		t.Fatalf("write mock script: %v", err)
	}

	eng := New(config.SlotConfig{
		SlotID:     "agy-late-usage",
		EngineType: config.EngineAntigravityCLI,
		HomeDir:    slotHome,
		CLIBinary:  mockAgyBin,
		Models:     []string{"gemini-4-hydrogen"},
		Enabled:    true,
	})
	eng.SetTimers(15*time.Millisecond, 5*time.Second)
	eng.SetToolUsageWait(600 * time.Millisecond)
	defer eng.Close()

	tools := []*edgepb.ToolDef{{Name: "Read", InputSchemaJSON: `{"type":"object"}`}}
	req1 := &edgepb.CanonicalRequest{
		RequestID:       "r-late-1",
		ConversationKey: "conv-late-u",
		Model:           "gemini-4-hydrogen-high",
		Tools:           tools,
		Messages:        []*edgepb.CanonicalMessage{{Role: "user", Blocks: []*edgepb.ContentBlock{{Type: "text", Text: "read a.go"}}}},
	}
	var callID string
	var hop1Usage *edgepb.UsageReceipt
	if err := eng.Infer(context.Background(), req1, func(ev *edgepb.CanonicalEvent) error {
		if ev.EventType == edgepb.EventToolCallStart {
			callID = ev.CallID
		}
		if ev.EventType == edgepb.EventFinish {
			hop1Usage = ev.Usage
		}
		return nil
	}); err != nil {
		t.Fatalf("hop 1 failed: %v", err)
	}
	if hop1Usage == nil || !hop1Usage.UsageAvailable {
		t.Fatalf("expected late step_update usage captured via usageReadyCh, got %+v", hop1Usage)
	}
	if hop1Usage.UncachedInputTokens != 2375 || hop1Usage.CacheReadTokens != 293155 || hop1Usage.OutputTokens != 170 {
		t.Fatalf("unexpected hop 1 usage: %+v", hop1Usage)
	}

	req2 := &edgepb.CanonicalRequest{
		RequestID:       "r-late-2",
		ConversationKey: "conv-late-u",
		Model:           "gemini-4-hydrogen-high",
		Tools:           tools,
		Messages: []*edgepb.CanonicalMessage{
			req1.Messages[0],
			{Role: "assistant", Blocks: []*edgepb.ContentBlock{{Type: "tool_use", CallID: callID, ToolName: "Read", ArgumentsJSON: `{}`}}},
			{Role: "user", Blocks: []*edgepb.ContentBlock{{Type: "tool_result", CallID: callID, Text: "ok"}}},
		},
	}
	var hop2Usage *edgepb.UsageReceipt
	if err := eng.Infer(context.Background(), req2, func(ev *edgepb.CanonicalEvent) error {
		if ev.EventType == edgepb.EventFinish {
			hop2Usage = ev.Usage
		}
		return nil
	}); err != nil {
		t.Fatalf("hop 2 failed: %v", err)
	}
	if hop2Usage == nil || !hop2Usage.UsageAvailable || hop2Usage.UncachedInputTokens != 500 || hop2Usage.CacheReadTokens != 295700 || hop2Usage.OutputTokens != 30 {
		t.Fatalf("unexpected hop 2 net usage: %+v", hop2Usage)
	}
}

func TestAntigravityToolFlushUsageWaitTimeoutFallback(t *testing.T) {
	tmpDir := t.TempDir()
	eng := New(config.SlotConfig{
		SlotID:     "agy-wait-timeout",
		EngineType: config.EngineAntigravityCLI,
		HomeDir:    tmpDir,
		Models:     []string{"gemini-4-hydrogen"},
		Enabled:    true,
	})
	eng.SetTimers(10*time.Millisecond, 5*time.Second)
	eng.SetToolUsageWait(40 * time.Millisecond)
	defer eng.Close()

	sess := &agySession{
		engine:            eng,
		id:                "sess-to-1",
		convKey:           "conv-to-1",
		sandboxDir:        filepath.Join(tmpDir, "sb"),
		dispatchedPending: make(map[string]*pendingMCPTool),
		seenClientCallIDs: make(map[string]bool),
	}
	defer sess.abortAllPendingTools("test done")

	var finishUsage *edgepb.UsageReceipt
	round := &agyRound{
		sess:         sess,
		requestID:    "req-to",
		model:        "gemini-4-hydrogen-high",
		stopFilter:   engine.NewStopSequenceFilter(nil),
		usageWait:    eng.toolUsageWaitSnapshot(),
		usageReadyCh: make(chan struct{}),
		abortCh:      make(chan struct{}),
		doneCh:       make(chan error, 1),
		emit: func(ev *edgepb.CanonicalEvent) error {
			if ev.EventType == edgepb.EventFinish {
				finishUsage = ev.Usage
			}
			return nil
		},
	}
	sess.mu.Lock()
	sess.activeRound = round
	sess.mu.Unlock()

	rawParams, _ := json.Marshal(map[string]any{
		"name":      "mcp__td__Read",
		"arguments": json.RawMessage(`{"file_path":"a.go"}`),
	})
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	httpReq := httptest.NewRequest(http.MethodPost, "/mcp", nil).WithContext(ctx)
	rec := httptest.NewRecorder()
	doneHTTP := make(chan struct{})
	go func() {
		defer close(doneHTTP)
		sess.handleMCPToolsCall(rec, httpReq, 1, rawParams)
	}()

	select {
	case err := <-round.doneCh:
		if err != nil {
			t.Fatalf("round failed: %v", err)
		}
	case <-time.After(2 * time.Second):
		t.Fatal("timed out waiting for antigravity tool flush timeout fallback")
	}
	cancel()
	<-doneHTTP

	if finishUsage == nil || finishUsage.UsageAvailable || !finishUsage.IsSuspendedToolTurn {
		t.Fatalf("expected suspended tool fallback with UsageAvailable=false, got %+v", finishUsage)
	}
}

func TestAntigravityDefaultMaxPromptBudgetAndSystemQuota(t *testing.T) {
	// agy CLI 在 192,000 字节处尾部截断 USER_INPUT；默认预算必须严格留出包装余量（<= 184KB 且 >= 128KB）
	if DefaultAntigravityMaxPromptBytes < 128*1024 || DefaultAntigravityMaxPromptBytes > 184*1024 {
		t.Fatalf("expected DefaultAntigravityMaxPromptBytes within [128KB, 184KB] below agy 192KB hard cap, got %d", DefaultAntigravityMaxPromptBytes)
	}
	hugeSys := strings.Repeat("System rule line 1234567890\n", 20000) // ~560KB
	compactedSys, histBudget := fitReplayBudgetedSystemPrompt(hugeSys, DefaultAntigravityMaxPromptBytes)
	if len(compactedSys) > (DefaultAntigravityMaxPromptBytes*35)/100 {
		t.Fatalf("expected system prompt capped to <= 35%% of maxPromptBytes, got %d", len(compactedSys))
	}
	if histBudget < (DefaultAntigravityMaxPromptBytes*60)/100 {
		t.Fatalf("expected at least 60%% budget reserved for history, got %d / %d", histBudget, DefaultAntigravityMaxPromptBytes)
	}
	// 极小预算下 histBudget 也必须始终为正值
	_, tinyHist := fitReplayBudgetedSystemPrompt("small system", 1500)
	if tinyHist <= 0 {
		t.Fatalf("expected positive histBudget under tiny limit, got %d", tinyHist)
	}

	// 回归：320KB 长历史冷启动回放（模拟 100+ 工具轮后用户输入「修复」）必须压缩到 180KB 以内且完整保留上一轮结论与末尾「修复」
	msgs := []*edgepb.CanonicalMessage{
		{Role: "user", Blocks: []*edgepb.ContentBlock{{Type: "text", Text: "5027833看看这个线上消费日志id，查下错误原因"}}},
	}
	bigToolOut := strings.Repeat("ProxyService.java line payload 0123456789abcdef\n", 120) // ~5.7KB
	for i := 0; i < 60; i++ {
		callID := fmt.Sprintf("call_%03d", i)
		msgs = append(msgs,
			&edgepb.CanonicalMessage{Role: "assistant", Blocks: []*edgepb.ContentBlock{{Type: "tool_use", CallID: callID, ToolName: "read", ArgumentsJSON: `{"file_path":"ProxyService.java"}`}}},
			&edgepb.CanonicalMessage{Role: "user", Blocks: []*edgepb.ContentBlock{{Type: "tool_result", CallID: callID, Text: bigToolOut}}},
		)
	}
	msgs = append(msgs,
		&edgepb.CanonicalMessage{Role: "assistant", Blocks: []*edgepb.ContentBlock{{Type: "text", Text: "已定位两处代码问题：1) invokeOpenAIExchange 漏写 upstreamUri；2) invalid_encrypted_content 未剥密重试。"}}},
		&edgepb.CanonicalMessage{Role: "user", Blocks: []*edgepb.ContentBlock{{Type: "text", Text: "修复"}}},
	)
	req := &edgepb.CanonicalRequest{
		SystemBlocks: []*edgepb.ContentBlock{{Type: "text", Text: "You are an AI agent.\n" + strings.Repeat("Rule details.\n", 400)}},
		Messages:     msgs,
	}
	sysPrompt, hb := fitReplayBudgetedSystemPrompt(engine.ExtractSystemText(req), DefaultAntigravityMaxPromptBytes)
	replayed := "[System Instructions]\n" + sysPrompt + "\n\n" + engine.FormatHistoryReplayPromptWithBudget(req, hb)
	if len(replayed) > DefaultAntigravityMaxPromptBytes {
		t.Fatalf("expected replayed prompt <= %d bytes (below agy 192KB wall), got %d", DefaultAntigravityMaxPromptBytes, len(replayed))
	}
	if !strings.Contains(replayed, "已定位两处代码问题") || !strings.HasSuffix(strings.TrimSpace(replayed), "修复") {
		t.Fatalf("expected replayed prompt to preserve turn-1 conclusion and final user message '修复', tail=%q", replayed[len(replayed)-200:])
	}
}

func TestAntigravityACPIncrementalTurnRespectsMaxPromptBytes(t *testing.T) {
	eng := New(config.SlotConfig{
		SlotID:     "agy-test-acp-cap",
		EngineType: config.EngineAntigravityCLI,
	})
	tailMarker := "FINAL_USER_INSTRUCTION_FIX_IT_NOW"
	hugeTurn := strings.Repeat("Log line 0123456789abcdef\n", 10000) + "\n" + tailMarker // ~260KB
	_, blocks, err := eng.buildACPPromptPayload(
		context.Background(),
		&edgepb.CanonicalRequest{Messages: []*edgepb.CanonicalMessage{{Role: "user", Blocks: []*edgepb.ContentBlock{{Type: "text", Text: hugeTurn}}}}},
		engine.PrefixMatchResult{Mode: engine.MatchIncrementalTurn, IncrementalUserText: hugeTurn},
		"",
		false,
		DefaultAntigravityMaxPromptBytes,
	)
	if err != nil {
		t.Fatalf("buildACPPromptPayload failed: %v", err)
	}
	if len(blocks) != 1 || len(blocks[0].Text) > DefaultAntigravityMaxPromptBytes {
		t.Fatalf("expected single text block <= %d bytes, got count=%d len=%d", DefaultAntigravityMaxPromptBytes, len(blocks), len(blocks[0].Text))
	}
	if !strings.Contains(blocks[0].Text, tailMarker) {
		t.Fatalf("expected middle compaction to preserve trailing instruction %q", tailMarker)
	}
}

func TestAntigravitySerialToolResumeSkipsUsageWait(t *testing.T) {
	tmpDir := t.TempDir()
	slotHome := filepath.Join(tmpDir, "home")
	mockAgyBin := filepath.Join(tmpDir, "mock-agy-serial-resume")

	// 模拟真实 agy 同轮 PLANNER_RESPONSE 串行调用 2 个 MCP 工具（第 2 个工具在 tool #1 返回后立刻发出且无新 step_update.usage），
	// 随后等待 200ms 模拟新一轮 LLM 推理再调用 tool #3（晚 40ms 补发 step_update.usage）
	script := `#!/bin/sh
MCP_URL=$(sed -n 's/.*"serverUrl"[[:space:]]*:[[:space:]]*"\([^"]*\)".*/\1/p' .agents/mcp_config.json | head -n 1)
echo '{"event":"init","conversation_id":"conv-serial-resume"}'
IFS= read -r _line1
echo '{"event":"step_update","step_update":{"conversation_id":"conv-serial-resume","step_index":1,"state":"DONE","step_type":"planner_response","usage":{"input_tokens":2000,"output_tokens":300,"cache_read_tokens":50000,"total_tokens":52300}}}'
curl -sS -X POST "$MCP_URL" -H "Content-Type: application/json" -d '{"jsonrpc":"2.0","id":1,"method":"tools/call","params":{"name":"mcp__td__Read","arguments":{"file_path":"a.go"}}}' >/dev/null
# 同轮 PLANNER_RESPONSE 立刻派发第 2 个工具（无新的 LLM 推理，无 step_update.usage）
curl -sS -X POST "$MCP_URL" -H "Content-Type: application/json" -d '{"jsonrpc":"2.0","id":2,"method":"tools/call","params":{"name":"mcp__td__Read","arguments":{"file_path":"b.go"}}}' >/dev/null
# 所有工具完成后模拟新 LLM 推理耗时 (> 150ms fastResumeWindow) 后派发第 3 个工具，并在 40ms 后补发 step_update.usage
sleep 0.22
(
  sleep 0.04
  echo '{"event":"step_update","step_update":{"conversation_id":"conv-serial-resume","step_index":4,"state":"DONE","step_type":"planner_response","usage":{"input_tokens":800,"output_tokens":120,"cache_read_tokens":52000,"total_tokens":52920}}}'
) &
curl -sS -X POST "$MCP_URL" -H "Content-Type: application/json" -d '{"jsonrpc":"2.0","id":3,"method":"tools/call","params":{"name":"mcp__td__Read","arguments":{"file_path":"c.go"}}}' >/dev/null
wait
echo '{"event":"step_update","step_update":{"conversation_id":"conv-serial-resume","step_index":6,"state":"DONE","step_type":"agent_response","text_delta":"ALL_DONE","usage":{"input_tokens":300,"output_tokens":20,"cache_read_tokens":53000,"total_tokens":53320}}}'
echo '{"event":"result","result":{"conversation_id":"conv-serial-resume","status":"SUCCESS","response":"ALL_DONE","usage":{"input_tokens":3100,"output_tokens":440,"cache_read_tokens":155000,"total_tokens":158540}}}'
`
	if err := os.WriteFile(mockAgyBin, []byte(script), 0o755); err != nil {
		t.Fatalf("write mock script: %v", err)
	}

	eng := New(config.SlotConfig{
		SlotID:     "agy-serial-fast",
		EngineType: config.EngineAntigravityCLI,
		HomeDir:    slotHome,
		CLIBinary:  mockAgyBin,
		Models:     []string{"gemini-4-hydrogen"},
		Enabled:    true,
	})
	eng.SetTimers(15*time.Millisecond, 5*time.Second)
	eng.SetToolUsageWait(600 * time.Millisecond)
	eng.SetToolResumeFastWindow(150 * time.Millisecond)
	defer eng.Close()

	tools := []*edgepb.ToolDef{{Name: "Read", InputSchemaJSON: `{"type":"object"}`}}
	req1 := &edgepb.CanonicalRequest{
		RequestID:       "r-sr-1",
		ConversationKey: "conv-serial-resume",
		Model:           "gemini-4-hydrogen-high",
		Tools:           tools,
		Messages:        []*edgepb.CanonicalMessage{{Role: "user", Blocks: []*edgepb.ContentBlock{{Type: "text", Text: "read a,b,c"}}}},
	}
	var call1 string
	if err := eng.Infer(context.Background(), req1, func(ev *edgepb.CanonicalEvent) error {
		if ev.EventType == edgepb.EventToolCallStart {
			call1 = ev.CallID
		}
		return nil
	}); err != nil {
		t.Fatalf("hop 1 failed: %v", err)
	}
	if call1 == "" {
		t.Fatal("expected call1 from hop 1")
	}

	// Hop 2: 同轮第 2 个工具，必须跳过 600ms usageWait，并打标 ZeroUsageContinuation=true
	req2 := &edgepb.CanonicalRequest{
		RequestID:       "r-sr-2",
		ConversationKey: "conv-serial-resume",
		Model:           "gemini-4-hydrogen-high",
		Tools:           tools,
		Messages: []*edgepb.CanonicalMessage{
			req1.Messages[0],
			{Role: "assistant", Blocks: []*edgepb.ContentBlock{{Type: "tool_use", CallID: call1, ToolName: "Read", ArgumentsJSON: `{"file_path":"a.go"}`}}},
			{Role: "user", Blocks: []*edgepb.ContentBlock{{Type: "tool_result", CallID: call1, Text: "content a"}}},
		},
	}
	var call2 string
	var hop2StartZeroCont bool
	var hop2Usage *edgepb.UsageReceipt
	tStart := time.Now()
	if err := eng.Infer(context.Background(), req2, func(ev *edgepb.CanonicalEvent) error {
		if ev.EventType == edgepb.EventToolCallStart {
			call2 = ev.CallID
			hop2StartZeroCont = ev.ZeroUsageContinuation
		}
		if ev.EventType == edgepb.EventFinish {
			hop2Usage = ev.Usage
		}
		return nil
	}); err != nil {
		t.Fatalf("hop 2 failed: %v", err)
	}
	hop2Elapsed := time.Since(tStart)
	if hop2Elapsed >= 300*time.Millisecond {
		t.Fatalf("expected serial tool_resume hop 2 to skip 600ms usageWait (<300ms), took %v", hop2Elapsed)
	}
	if !hop2StartZeroCont || hop2Usage == nil || !hop2Usage.ZeroUsageContinuation || hop2Usage.UsageAvailable {
		t.Fatalf("expected hop 2 ZeroUsageContinuation=true & UsageAvailable=false, got startFlag=%v usage=%+v", hop2StartZeroCont, hop2Usage)
	}

	// Hop 3: 新一轮 LLM 推理 (>150ms) 后发 tool #3 且晚 40ms 补发 usage，仍应走 usageWait 完整捕获用量且不打零令牌标记
	req3 := &edgepb.CanonicalRequest{
		RequestID:       "r-sr-3",
		ConversationKey: "conv-serial-resume",
		Model:           "gemini-4-hydrogen-high",
		Tools:           tools,
		Messages: append(append([]*edgepb.CanonicalMessage(nil), req2.Messages...),
			&edgepb.CanonicalMessage{Role: "assistant", Blocks: []*edgepb.ContentBlock{{Type: "tool_use", CallID: call2, ToolName: "Read", ArgumentsJSON: `{"file_path":"b.go"}`}}},
			&edgepb.CanonicalMessage{Role: "user", Blocks: []*edgepb.ContentBlock{{Type: "tool_result", CallID: call2, Text: "content b"}}},
		),
	}
	var call3 string
	var hop3StartZeroCont bool
	var hop3Usage *edgepb.UsageReceipt
	if err := eng.Infer(context.Background(), req3, func(ev *edgepb.CanonicalEvent) error {
		if ev.EventType == edgepb.EventToolCallStart {
			call3 = ev.CallID
			hop3StartZeroCont = ev.ZeroUsageContinuation
		}
		if ev.EventType == edgepb.EventFinish {
			hop3Usage = ev.Usage
		}
		return nil
	}); err != nil {
		t.Fatalf("hop 3 failed: %v", err)
	}
	if call3 == "" || hop3StartZeroCont || hop3Usage == nil || !hop3Usage.UsageAvailable || hop3Usage.ZeroUsageContinuation {
		t.Fatalf("expected hop 3 real LLM turn to capture late usage without ZeroUsageContinuation, got call3=%q startFlag=%v usage=%+v",
			call3, hop3StartZeroCont, hop3Usage)
	}
	if hop3Usage.UncachedInputTokens != 800 || hop3Usage.CacheReadTokens != 52000 || hop3Usage.OutputTokens != 120 {
		t.Fatalf("unexpected hop 3 captured usage: %+v", hop3Usage)
	}
}

func TestAntigravityFailedToolResumeWarmRetryPreservesProcess(t *testing.T) {
	tmpDir := t.TempDir()
	slotHome := filepath.Join(tmpDir, "home")
	pidLog := filepath.Join(tmpDir, "pids.log")
	promptLog := filepath.Join(tmpDir, "prompts.log")
	mockAgyBin := filepath.Join(tmpDir, "mock-agy-warm-retry")

	// 模拟场景：
	// Turn 1: 发工具调用 Read a.go
	// Turn 2 (tool_resume): 收到 tool_result 后模拟上游返回 INVALID_ARGUMENT (code 400)，常驻进程不退出
	// Turn 3 (客户端原样重试同一 tool_result): 必须命中热续跑（不重启进程、收到续跑提示而非冷重放），返回成功文本！
	script := fmt.Sprintf(`#!/bin/sh
echo "$$" >> %q
MCP_URL=$(sed -n 's/.*"serverUrl"[[:space:]]*:[[:space:]]*"\([^"]*\)".*/\1/p' .agents/mcp_config.json | head -n 1)
echo '{"event":"init","conversation_id":"conv-warm-retry"}'
IFS= read -r line1
echo "FRAME1:$line1" >> %q
curl -sS -X POST "$MCP_URL" -H "Content-Type: application/json" -d '{"jsonrpc":"2.0","id":1,"method":"tools/call","params":{"name":"mcp__td__Read","arguments":{"file_path":"a.go"}}}' >/dev/null
echo '{"event":"result","result":{"conversation_id":"conv-warm-retry","status":"ERROR","error":"INVALID_ARGUMENT (code 400): Request contains an invalid argument."}}'
IFS= read -r line2
echo "FRAME2:$line2" >> %q
echo '{"event":"step_update","step_update":{"conversation_id":"conv-warm-retry","step_index":5,"state":"DONE","step_type":"agent_response","text_delta":"WARM_RETRY_SUCCEEDED"}}'
echo '{"event":"result","result":{"conversation_id":"conv-warm-retry","status":"SUCCESS","response":"WARM_RETRY_SUCCEEDED","usage":{"input_tokens":500,"output_tokens":40,"cache_read_tokens":300000,"total_tokens":300540}}}'
`, pidLog, promptLog, promptLog)
	if err := os.WriteFile(mockAgyBin, []byte(script), 0o755); err != nil {
		t.Fatalf("write mock script: %v", err)
	}

	eng := New(config.SlotConfig{
		SlotID:     "agy-warm-retry",
		EngineType: config.EngineAntigravityCLI,
		HomeDir:    slotHome,
		CLIBinary:  mockAgyBin,
		Models:     []string{"gemini-4-hydrogen"},
		Enabled:    true,
	})
	eng.SetTimers(15*time.Millisecond, 5*time.Second)
	eng.SetToolUsageWait(0)
	defer eng.Close()

	tools := []*edgepb.ToolDef{{Name: "Read", InputSchemaJSON: `{"type":"object"}`}}
	req1 := &edgepb.CanonicalRequest{
		RequestID:       "r-wr-1",
		ConversationKey: "conv-warm-retry",
		Model:           "gemini-4-hydrogen-high",
		Tools:           tools,
		Messages:        []*edgepb.CanonicalMessage{{Role: "user", Blocks: []*edgepb.ContentBlock{{Type: "text", Text: "inspect nginx"}}}},
	}
	var call1 string
	if err := eng.Infer(context.Background(), req1, func(ev *edgepb.CanonicalEvent) error {
		if ev.EventType == edgepb.EventToolCallStart {
			call1 = ev.CallID
		}
		return nil
	}); err != nil {
		t.Fatalf("turn 1 failed: %v", err)
	}

	// Turn 2: tool_resume 返回上游 400/502 EventError
	reqRetryable := &edgepb.CanonicalRequest{
		RequestID:       "r-wr-2",
		ConversationKey: "conv-warm-retry",
		Model:           "gemini-4-hydrogen-high",
		Tools:           tools,
		Messages: []*edgepb.CanonicalMessage{
			req1.Messages[0],
			{Role: "assistant", Blocks: []*edgepb.ContentBlock{{Type: "tool_use", CallID: call1, ToolName: "Read", ArgumentsJSON: `{"file_path":"a.go"}`}}},
			{Role: "user", Blocks: []*edgepb.ContentBlock{{Type: "tool_result", CallID: call1, Text: "file contents"}}},
		},
	}
	var gotErr *edgepb.ErrorDetail
	if err := eng.Infer(context.Background(), reqRetryable, func(ev *edgepb.CanonicalEvent) error {
		if ev.EventType == edgepb.EventError {
			gotErr = ev.Error
		}
		return nil
	}); err != nil {
		t.Fatalf("turn 2 unexpected infer err: %v", err)
	}
	if gotErr == nil {
		t.Fatal("expected turn 2 to emit EventError")
	}

	// Turn 3: 客户端原样重试同一 tool_result 请求，必须复用同一常驻进程（不重放历史、不杀进程）
	reqRetry := *reqRetryable
	reqRetry.RequestID = "r-wr-3"
	var textBuf strings.Builder
	if err := eng.Infer(context.Background(), &reqRetry, func(ev *edgepb.CanonicalEvent) error {
		if ev.EventType == edgepb.EventTextDelta {
			textBuf.WriteString(ev.Text)
		}
		return nil
	}); err != nil {
		t.Fatalf("turn 3 warm retry failed: %v", err)
	}
	if !strings.Contains(textBuf.String(), "WARM_RETRY_SUCCEEDED") {
		t.Fatalf("expected WARM_RETRY_SUCCEEDED, got %q", textBuf.String())
	}

	rawPids, err := os.ReadFile(pidLog)
	if err != nil {
		t.Fatalf("read pidLog: %v", err)
	}
	pidLines := strings.Split(strings.TrimSpace(string(rawPids)), "\n")
	if len(pidLines) != 1 {
		t.Fatalf("expected warm retry to keep single agy process (1 PID), got %d PIDs: %v", len(pidLines), pidLines)
	}

	rawPrompts, err := os.ReadFile(promptLog)
	if err != nil {
		t.Fatalf("read promptLog: %v", err)
	}
	if !strings.Contains(string(rawPrompts), "FRAME2:") || !strings.Contains(string(rawPrompts), "transient upstream error") {
		t.Fatalf("expected FRAME2 to carry warm continuation notice, got:\n%s", string(rawPrompts))
	}
}
