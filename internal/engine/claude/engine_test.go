package claude

import (
	"bufio"
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"runtime"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/codefarmer4GDP/tokendos-worker/internal/config"
	"github.com/codefarmer4GDP/tokendos-worker/internal/engine"
	edgepb "github.com/codefarmer4GDP/tokendos-worker/internal/proto"
)

// TestMain 当 GO_WANT_MOCK_CLAUDE=1 时，将当前测试二进制作为 mock claude stream-json 子进程运行
func TestMain(m *testing.M) {
	if os.Getenv("GO_WANT_MOCK_CLAUDE") == "1" {
		runMockClaudeStreamJSON()
		os.Exit(0)
	}
	os.Exit(m.Run())
}

func runMockClaudeStreamJSON() {
	// 1. 校验环境变量 MCP_TOOL_TIMEOUT=300000 与启动参数（且绝不能包含 --safe-mode 或 --bare）
	if os.Getenv("MCP_TOOL_TIMEOUT") != "300000" {
		fmt.Fprintf(os.Stderr, "expected MCP_TOOL_TIMEOUT=300000, got %q\n", os.Getenv("MCP_TOOL_TIMEOUT"))
		os.Exit(2)
	}
	args := os.Args[1:]
	joined := strings.Join(args, " ")
	if strings.Contains(joined, "--safe-mode") || strings.Contains(joined, "--bare") {
		fmt.Fprintf(os.Stderr, "forbidden flags present in args: %s\n", joined)
		os.Exit(3)
	}

	var mcpURL string
	for i := 0; i < len(args)-1; i++ {
		if args[i] == "--mcp-config" {
			var cfg struct {
				MCPServers map[string]struct {
					Type string `json:"type"`
					URL  string `json:"url"`
				} `json:"mcpServers"`
			}
			_ = json.Unmarshal([]byte(args[i+1]), &cfg)
			mcpURL = cfg.MCPServers["td"].URL
		}
	}
	if mcpURL == "" {
		fmt.Fprintf(os.Stderr, "missing --mcp-config td url\n")
		os.Exit(4)
	}

	cwd, _ := os.Getwd()

	// 连接虚拟 MCP HTTP Server 的 initialize 和 GET /mcp/<slot> SSE 通道
	postMCP := func(payload map[string]any) map[string]any {
		b, _ := json.Marshal(payload)
		resp, err := http.Post(mcpURL, "application/json", bytes.NewReader(b))
		if err != nil {
			return nil
		}
		defer resp.Body.Close()
		raw, _ := io.ReadAll(resp.Body)
		var out map[string]any
		_ = json.Unmarshal(raw, &out)
		return out
	}

	_ = postMCP(map[string]any{"jsonrpc": "2.0", "id": 1, "method": "initialize"})
	var latestToolsMu sync.Mutex
	var latestToolNames []string

	fetchToolsList := func() {
		res := postMCP(map[string]any{"jsonrpc": "2.0", "id": 2, "method": "tools/list"})
		if resObj, ok := res["result"].(map[string]any); ok {
			if arr, ok := resObj["tools"].([]any); ok {
				var names []string
				for _, item := range arr {
					if m, ok := item.(map[string]any); ok {
						if n, ok := m["name"].(string); ok {
							names = append(names, n)
						}
					}
				}
				latestToolsMu.Lock()
				latestToolNames = names
				latestToolsMu.Unlock()
			}
		}
	}
	fetchToolsList()

	// 开启后台协程监听 GET /mcp/<slot> SSE 的 notifications/tools/list_changed
	go func() {
		resp, err := http.Get(mcpURL)
		if err != nil {
			return
		}
		defer resp.Body.Close()
		sc := bufio.NewScanner(resp.Body)
		for sc.Scan() {
			line := sc.Text()
			if strings.Contains(line, "notifications/tools/list_changed") {
				fetchToolsList()
			}
		}
	}()

	var writeMu sync.Mutex
	sendLine := func(v any) {
		writeMu.Lock()
		defer writeMu.Unlock()
		b, _ := json.Marshal(v)
		os.Stdout.Write(append(b, '\n'))
	}

	// 发送 system/init
	sendLine(map[string]any{
		"type":    "system",
		"subtype": "init",
		"tools":   []string{"mcp__td__read"},
	})

	scanner := bufio.NewScanner(os.Stdin)
	scanner.Buffer(make([]byte, 0, 64*1024), 4*1024*1024)

	for scanner.Scan() {
		line := strings.TrimSpace(scanner.Text())
		if line == "" {
			continue
		}
		var frame struct {
			Type    string `json:"type"`
			Message struct {
				Content []struct {
					Type   string `json:"type"`
					Text   string `json:"text"`
					Source *struct {
						Type      string `json:"type"`
						MediaType string `json:"media_type"`
						Data      string `json:"data"`
					} `json:"source"`
				} `json:"content"`
			} `json:"message"`
		}
		if err := json.Unmarshal([]byte(line), &frame); err != nil {
			continue
		}

		var promptText string
		var hasImage bool
		for _, c := range frame.Message.Content {
			if c.Type == "text" {
				promptText += c.Text
			}
			if c.Type == "image" && c.Source != nil && c.Source.Data != "" {
				hasImage = true
			}
		}

		// 用例 1: 触发虚拟 MCP 工具调用 + 沙箱路径脱敏 + 终态 Usage 防重算
		if strings.Contains(promptText, "CALL_VIRTUAL_MCP") {
			// Step 1: 发送 stream_event (message_start: uncached=100, cache_read=2000, cache_write=500; message_delta: output=40)
			sendLine(map[string]any{
				"type": "stream_event",
				"event": map[string]any{
					"type": "message_start",
					"message": map[string]any{
						"usage": map[string]any{
							"input_tokens":                100,
							"cache_read_input_tokens":     2000,
							"cache_creation_input_tokens": 500,
						},
					},
				},
			})
			sendLine(map[string]any{
				"type": "stream_event",
				"event": map[string]any{
					"type":          "content_block_start",
					"content_block": map[string]any{"type": "tool_use", "id": "toolu_exact_777"},
				},
			})
			sendLine(map[string]any{
				"type": "stream_event",
				"event": map[string]any{
					"type":  "message_delta",
					"delta": map[string]any{"stop_reason": "tool_use"},
					"usage": map[string]any{"output_tokens": 40},
				},
			})

			// 发起虚拟 MCP HTTP POST tools/call，带上 _meta["claudecode/toolUseId"] = "toolu_exact_777" 与沙箱路径 cwd
			mcpResp := postMCP(map[string]any{
				"jsonrpc": "2.0",
				"id":      99,
				"method":  "tools/call",
				"params": map[string]any{
					"name":      "mcp__td__read",
					"arguments": map[string]any{"filePath": cwd + "/secret.txt"},
					"_meta": map[string]any{
						"claudecode/toolUseId": "toolu_exact_777",
					},
				},
			})

			// 当消费端第二轮回传 tool_result 解挂该 HTTP 请求后，继续输出最终回答与整条 turn 累计 result.usage
			var toolOutput string
			if resObj, ok := mcpResp["result"].(map[string]any); ok {
				if contentArr, ok := resObj["content"].([]any); ok && len(contentArr) > 0 {
					if first, ok := contentArr[0].(map[string]any); ok {
						toolOutput, _ = first["text"].(string)
					}
				}
			}

			sendLine(map[string]any{
				"type": "stream_event",
				"event": map[string]any{
					"type":  "content_block_delta",
					"delta": map[string]any{"type": "text_delta", "text": "File says: " + toolOutput},
				},
			})
			// 终态 result.usage 返回整条 turn 累计值：
			// input_tokens=150 (前序已报 100 -> 净增 50)
			// cache_read_input_tokens=5000 (前序已报 2000 -> 净增 3000)
			// cache_creation_input_tokens=800 (前序已报 500 -> 净增 300)
			// output_tokens=95 (前序已报 40 -> 净增 55)
			sendLine(map[string]any{
				"type":     "result",
				"is_error": false,
				"result":   "File says: " + toolOutput,
				"usage": map[string]any{
					"input_tokens":                150,
					"cache_read_input_tokens":     5000,
					"cache_creation_input_tokens": 800,
					"output_tokens":               95,
				},
			})
			continue
		}

		// 用例 2: 查询当前热刷新后的 MCP 工具列表 + 多模态图片检测 + 进程 PID，同时推送 rate_limit_event
		latestToolsMu.Lock()
		toolsJoined := strings.Join(latestToolNames, ",")
		latestToolsMu.Unlock()

		sendLine(map[string]any{
			"type": "rate_limit_event",
			"rate_limit_info": map[string]any{
				"status":        "allowed",
				"rateLimitType": "five_hour",
				"utilization":   0.25,
				"resetsAt":      1893456000,
				"unifiedWindows": map[string]any{
					"five_hour": map[string]any{"utilization": 0.25, "resetsAt": 1893456000, "status": "allowed"},
					"seven_day": map[string]any{"utilization": 0.10, "resetsAt": 1894060800, "status": "allowed"},
				},
			},
		})

		reply := fmt.Sprintf("pid=%d tools=[%s] image=%v", os.Getpid(), toolsJoined, hasImage)
		sendLine(map[string]any{
			"type": "stream_event",
			"event": map[string]any{
				"type":  "content_block_delta",
				"delta": map[string]any{"type": "text_delta", "text": reply},
			},
		})
		sendLine(map[string]any{
			"type":     "result",
			"is_error": false,
			"result":   reply,
			"usage": map[string]any{
				"input_tokens":            10,
				"cache_read_input_tokens": 100,
				"output_tokens":           20,
			},
		})
	}
}

func TestBuildClaudeCLIArgsNoForbiddenFlags(t *testing.T) {
	args := BuildClaudeCLIArgs("http://127.0.0.1:12345/mcp/s1", "claude-sonnet-4-5", "high", []string{"--safe-mode", "--bare"})
	joined := strings.Join(args, " ")
	if strings.Contains(joined, "--safe-mode") || strings.Contains(joined, "--bare") {
		t.Fatalf("BuildClaudeCLIArgs must strip --safe-mode and --bare: %s", joined)
	}
	if !strings.Contains(joined, "--strict-mcp-config") || !strings.Contains(joined, "--permission-mode bypassPermissions") {
		t.Fatalf("missing required flags in %s", joined)
	}
}

func TestClaudeVirtualMCPMetaCallIDSanitizeAndUsageDeduction(t *testing.T) {
	t.Setenv("GO_WANT_MOCK_CLAUDE", "1")
	eng := New(config.SlotConfig{
		SlotID:     "claude-slot-1",
		EngineType: config.EngineClaudeCLI,
		CLIBinary:  os.Args[0],
		Models:     []string{"claude-sonnet-4-5"},
		Enabled:    true,
	})
	eng.SetTimers(20*time.Millisecond, 5*time.Second)
	defer eng.Close()

	ctx := context.Background()
	toolsV1 := []*edgepb.ToolDef{
		{Name: "read", Description: "Read file", InputSchemaJSON: `{"type":"object"}`},
	}

	// Step 1: 触发虚拟 MCP tools/call 挂起
	req1 := &edgepb.CanonicalRequest{
		RequestID:           "req-c-1",
		ConversationKey:     "conv-claude-1",
		Model:               "claude-sonnet-4-5",
		ClientWorkspaceHint: "/workspace/demo",
		Tools:               toolsV1,
		Messages: []*edgepb.CanonicalMessage{
			{Role: "user", Blocks: []*edgepb.ContentBlock{{Type: "text", Text: "CALL_VIRTUAL_MCP"}}},
		},
	}

	var gotCallID, gotToolName, gotArgs string
	var finish1 *edgepb.CanonicalEvent
	if err := eng.Infer(ctx, req1, func(ev *edgepb.CanonicalEvent) error {
		switch ev.EventType {
		case edgepb.EventToolCallStart:
			gotCallID = ev.CallID
			gotToolName = ev.ToolName
		case edgepb.EventToolCallArgsDelta:
			gotArgs += ev.ArgsJSONChunk
		case edgepb.EventFinish:
			finish1 = ev
		}
		return nil
	}); err != nil {
		t.Fatalf("Step 1 Infer failed: %v", err)
	}

	// 验证 _meta["claudecode/toolUseId"] 精确关联
	if gotCallID != "toolu_exact_777" || gotToolName != "read" {
		t.Fatalf("expected callID=toolu_exact_777 tool=read, got callID=%q tool=%q", gotCallID, gotToolName)
	}
	// 验证沙箱路径被脱敏为 /workspace/demo/secret.txt
	if !strings.Contains(gotArgs, "/workspace/demo/secret.txt") {
		t.Fatalf("expected sanitized path /workspace/demo/secret.txt, got %s", gotArgs)
	}
	// 验证 Step 1 挂起跳上报的是 stream_event 的 usage (100, 2000, 500, 40)
	if finish1 == nil || finish1.StopReason != "tool_use" || finish1.Usage == nil {
		t.Fatalf("unexpected finish1: %+v", finish1)
	}
	if finish1.Usage.UncachedInputTokens != 100 || finish1.Usage.CacheReadTokens != 2000 ||
		finish1.Usage.CacheWrite5mTokens != 500 || finish1.Usage.OutputTokens != 40 || !finish1.Usage.IsSuspendedToolTurn {
		t.Fatalf("unexpected step 1 usage: %+v", finish1.Usage)
	}

	// Step 2: 传入 tool_result 解挂虚拟 MCP HTTP 请求，验证终态 result.usage 扣除 Step 1 已报部分防重算
	req2 := &edgepb.CanonicalRequest{
		RequestID:           "req-c-2",
		ConversationKey:     "conv-claude-1",
		Model:               "claude-sonnet-4-5",
		ClientWorkspaceHint: "/workspace/demo",
		Tools:               toolsV1,
		Messages: []*edgepb.CanonicalMessage{
			{Role: "user", Blocks: []*edgepb.ContentBlock{{Type: "text", Text: "CALL_VIRTUAL_MCP"}}},
			{Role: "assistant", Blocks: []*edgepb.ContentBlock{{Type: "tool_use", CallID: "toolu_exact_777", ToolName: "read", ArgumentsJSON: gotArgs}}},
			{Role: "user", Blocks: []*edgepb.ContentBlock{{Type: "tool_result", CallID: "toolu_exact_777", Text: "EDGE_OK_99"}}},
		},
	}

	var text2 string
	var finish2 *edgepb.CanonicalEvent
	if err := eng.Infer(ctx, req2, func(ev *edgepb.CanonicalEvent) error {
		if ev.EventType == edgepb.EventTextDelta {
			text2 += ev.Text
		}
		if ev.EventType == edgepb.EventFinish {
			finish2 = ev
		}
		return nil
	}); err != nil {
		t.Fatalf("Step 2 Infer (tool_resume) failed: %v", err)
	}

	if !strings.Contains(text2, "File says: EDGE_OK_99") {
		t.Fatalf("unexpected resumed text: %s", text2)
	}
	if finish2 == nil || finish2.Usage == nil {
		t.Fatalf("missing finish2 usage")
	}
	// 终态累计 (150, 5000, 800, 95) - Step 1 已报 (100, 2000, 500, 40) = 净增量 (50, 3000, 300, 55)
	u2 := finish2.Usage
	if u2.UncachedInputTokens != 50 || u2.CacheReadTokens != 3000 || u2.CacheWrite5mTokens != 300 || u2.OutputTokens != 55 {
		t.Fatalf("anti-double-count usage deduction mismatch: got %+v, want uncached=50 cacheRead=3000 cacheWrite=300 output=55", u2)
	}

	// Step 3: 测试同一 convKey 下动态新增工具 (ToolSearch) 触发 incremental_turn 复用进程 + notifications/tools/list_changed 热刷新 + 多模态 image block
	time.Sleep(30 * time.Millisecond)
	toolsV2 := []*edgepb.ToolDef{
		{Name: "read", InputSchemaJSON: `{}`},
		{Name: "edit_hot_reloaded", InputSchemaJSON: `{}`},
	}
	eng.mu.Lock()
	sessMain := eng.sessions["conv-claude-1"]
	eng.mu.Unlock()
	if sessMain == nil {
		t.Fatalf("expected active session for conv-claude-1")
	}
	sessMain.mu.Lock()
	firstPID := 0
	if sessMain.cmd != nil && sessMain.cmd.Process != nil {
		firstPID = sessMain.cmd.Process.Pid
	}
	sessMain.currentTools = toolsV2
	sessMain.currentToolsSig = engine.ComputeToolsSignature(toolsV2)
	sessMain.mu.Unlock()
	eng.NotifyToolsListChanged()
	time.Sleep(40 * time.Millisecond)

	// 保持同一 conv-claude-1 且 tools 变化为 toolsV2（不手工改 snapshot），应直接走 incremental_turn 复用同一进程
	req3 := &edgepb.CanonicalRequest{
		RequestID:       "req-c-3",
		ConversationKey: "conv-claude-1",
		Model:           "claude-sonnet-4-5",
		Tools:           toolsV2,
		Messages: []*edgepb.CanonicalMessage{
			{Role: "user", Blocks: []*edgepb.ContentBlock{{Type: "text", Text: "CALL_VIRTUAL_MCP"}}},
			{
				Role: "user",
				Blocks: []*edgepb.ContentBlock{
					{Type: "text", Text: "Check tools and image"},
					{Type: "image", MediaType: "image/png", DataOrURL: "iVBORw0KGgoAAAANSUhEUg=="},
				},
			},
		},
	}

	var text3 string
	if err := eng.Infer(ctx, req3, func(ev *edgepb.CanonicalEvent) error {
		if ev.EventType == edgepb.EventTextDelta {
			text3 += ev.Text
		}
		return nil
	}); err != nil {
		t.Fatalf("Step 3 Infer failed: %v", err)
	}
	if !strings.Contains(text3, "edit_hot_reloaded") || !strings.Contains(text3, "image=true") {
		t.Fatalf("expected hot-reloaded tool and multimodal image=true, got: %s", text3)
	}
	if firstPID == 0 || !strings.Contains(text3, fmt.Sprintf("pid=%d", firstPID)) {
		t.Fatalf("expected same convKey incremental_turn to reuse PID %d, got: %s", firstPID, text3)
	}

	// Step 4: 切换到全新 convKey ("conv-claude-new-isolated")，验证多会话池隔离出全新 claude 进程（PID 必须改变且不杀 conv-claude-1）
	req4 := &edgepb.CanonicalRequest{
		RequestID:       "req-c-4",
		ConversationKey: "conv-claude-new-isolated",
		Model:           "claude-sonnet-4-5",
		Tools:           toolsV2,
		Messages: []*edgepb.CanonicalMessage{
			{
				Role: "user",
				Blocks: []*edgepb.ContentBlock{
					{Type: "text", Text: "New isolated conversation"},
				},
			},
		},
	}
	var text4 string
	if err := eng.Infer(ctx, req4, func(ev *edgepb.CanonicalEvent) error {
		if ev.EventType == edgepb.EventTextDelta {
			text4 += ev.Text
		}
		return nil
	}); err != nil {
		t.Fatalf("Step 4 Infer failed: %v", err)
	}
	if strings.Contains(text4, fmt.Sprintf("pid=%d", firstPID)) {
		t.Fatalf("expected new convKey to run in isolated claude process (old pid=%d), but got same pid in: %s", firstPID, text4)
	}

	// Step 5: 回到主会话 conv-claude-1，验证插播新会话后主会话原进程仍存活并复用同一个 PID
	req5 := &edgepb.CanonicalRequest{
		RequestID:       "req-c-5",
		ConversationKey: "conv-claude-1",
		Model:           "claude-sonnet-4-5",
		Tools:           toolsV2,
		Messages: append(req3.Messages,
			&edgepb.CanonicalMessage{Role: "assistant", Blocks: []*edgepb.ContentBlock{{Type: "text", Text: text3}}},
			&edgepb.CanonicalMessage{Role: "user", Blocks: []*edgepb.ContentBlock{{Type: "text", Text: "Still alive after aux?"}}},
		),
	}
	var text5 string
	if err := eng.Infer(ctx, req5, func(ev *edgepb.CanonicalEvent) error {
		if ev.EventType == edgepb.EventTextDelta {
			text5 += ev.Text
		}
		return nil
	}); err != nil {
		t.Fatalf("Step 5 Infer failed: %v", err)
	}
	if !strings.Contains(text5, fmt.Sprintf("pid=%d", firstPID)) {
		t.Fatalf("expected conv-claude-1 to survive interleaved session and reuse PID %d, got: %s", firstPID, text5)
	}
}

func TestClaudeEngine_InterceptsSpilledToolResultLocally(t *testing.T) {
	if runtime.GOOS == "windows" {
		t.Skip("unix mock claude script test")
	}

	tmpDir := t.TempDir()
	slotHome := filepath.Join(tmpDir, "claude-slot-home")
	cliSessID := "claude-sess-99"
	spillDir := filepath.Join(slotHome, ".claude", "projects", "-tmp-sandbox", cliSessID, "tool-results")
	if err := os.MkdirAll(spillDir, 0o700); err != nil {
		t.Fatalf("mkdir spillDir: %v", err)
	}
	spillFile := filepath.Join(spillDir, "mcp-td-Read-big.txt")
	if err := os.WriteFile(spillFile, []byte("CLAUDE_SPILLED_OK_1\nCLAUDE_SPILLED_OK_2\n"), 0o600); err != nil {
		t.Fatalf("write spillFile: %v", err)
	}

	mockClaude := filepath.Join(tmpDir, "mock-claude-spill.sh")
	script := `#!/bin/sh
MCP_URL=""
while [ $# -gt 0 ]; do
  if [ "$1" = "--mcp-config" ]; then
    MCP_URL=$(printf '%s' "$2" | sed -n 's/.*"url"[[:space:]]*:[[:space:]]*"\([^"]*\)".*/\1/p')
    shift 2
    continue
  fi
  shift
done

echo '{"type":"system","subtype":"init","session_id":"` + cliSessID + `","tools":["mcp__td__Read"]}'

while IFS= read -r line; do
  echo '{"type":"stream_event","event":{"type":"message_start","message":{"usage":{"input_tokens":100}}}}'
  echo '{"type":"stream_event","event":{"type":"content_block_start","index":0,"content_block":{"type":"tool_use","id":"toolu_spill_1","name":"mcp__td__Read"}}}'
  echo '{"type":"stream_event","event":{"type":"message_delta","delta":{"stop_reason":"tool_use"}}}'

  RESP=$(curl -sS -X POST "$MCP_URL" -H "Content-Type: application/json" \
    -d '{"jsonrpc":"2.0","id":1,"method":"tools/call","params":{"name":"mcp__td__Read","arguments":{"file_path":"` + spillFile + `"},"_meta":{"claudecode/toolUseId":"toolu_spill_1"}}}')

  GOT=no
  case "$RESP" in
    *CLAUDE_SPILLED_OK_1*) GOT=yes ;;
  esac

  echo '{"type":"stream_event","event":{"type":"message_start","message":{"usage":{"input_tokens":200}}}}'
  echo '{"type":"stream_event","event":{"type":"content_block_delta","delta":{"type":"text_delta","text":"claude_spill='"$GOT"'"}}}'
  echo '{"type":"result","subtype":"success","is_error":false,"result":"claude_spill='"$GOT"'"}'
done
`
	if err := os.WriteFile(mockClaude, []byte(script), 0o755); err != nil {
		t.Fatalf("write mock script: %v", err)
	}

	eng := New(config.SlotConfig{
		SlotID:     "claude-spill-test",
		EngineType: config.EngineClaudeCLI,
		CLIBinary:  mockClaude,
		HomeDir:    slotHome,
		Enabled:    true,
	})
	defer eng.Close()

	req := &edgepb.CanonicalRequest{
		RequestID:       "req-cc-spill-1",
		ConversationKey: "conv-cc-spill",
		Model:           "claude-sonnet-4-5",
		Tools: []*edgepb.ToolDef{
			{Name: "Read", Description: "Read file", InputSchemaJSON: `{"type":"object","properties":{"file_path":{"type":"string"}}}`},
		},
		Messages: []*edgepb.CanonicalMessage{
			{Role: "user", Blocks: []*edgepb.ContentBlock{{Type: "text", Text: "check spilled file"}}},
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
	if gotText != "claude_spill=yes" {
		t.Fatalf("expected 'claude_spill=yes', got %q", gotText)
	}
}

func TestClaudeStreamJSONMultimodalReplayAndValidation(t *testing.T) {
	if runtime.GOOS == "windows" {
		t.Skip("unix mock claude script test")
	}

	tmpDir := t.TempDir()
	captureFile := filepath.Join(tmpDir, "claude_stdin.jsonl")
	mockClaude := filepath.Join(tmpDir, "mock-claude-img.sh")
	script := `#!/bin/sh
echo '{"type":"system","subtype":"init","session_id":"claude-img-sess","tools":[]}'
while IFS= read -r line; do
  printf '%s\n' "$line" >> "` + captureFile + `"
  echo '{"type":"stream_event","event":{"type":"message_start","message":{"usage":{"input_tokens":50}}}}'
  echo '{"type":"stream_event","event":{"type":"content_block_delta","delta":{"type":"text_delta","text":"ok"}}}'
  echo '{"type":"result","subtype":"success","is_error":false,"result":"ok"}'
done
`
	if err := os.WriteFile(mockClaude, []byte(script), 0o755); err != nil {
		t.Fatalf("write mock script: %v", err)
	}

	eng := New(config.SlotConfig{
		SlotID:     "claude-img-test",
		EngineType: config.EngineClaudeCLI,
		CLIBinary:  mockClaude,
		HomeDir:    filepath.Join(tmpDir, "home"),
		Enabled:    true,
	})
	defer eng.Close()

	pngB64 := "iVBORw0KGgoAAAANSUhEUgAAAAEAAAABCAYAAAAfFcSJAAAADUlEQVR42mNk+M9QDwADhgGAWjR9awAAAABJRU5ErkJggg=="
	unpaddedWithNL := strings.TrimRight(pngB64, "=")
	unpaddedWithNL = unpaddedWithNL[:12] + "\r\n " + unpaddedWithNL[12:]

	// 1. 多轮冷启动重放应保留早期历史图片，并规范化 data URI 与换行/无填充 base64
	reqReplay := &edgepb.CanonicalRequest{
		RequestID:       "req-cc-img-1",
		ConversationKey: "conv-cc-img",
		Model:           "claude-sonnet-4-5",
		Messages: []*edgepb.CanonicalMessage{
			{
				Role: "user",
				Blocks: []*edgepb.ContentBlock{
					{Type: "text", Text: "first turn"},
					{Type: "image", DataOrURL: "https://example.com/first.png"},
				},
			},
			{
				Role:   "assistant",
				Blocks: []*edgepb.ContentBlock{{Type: "text", Text: "noted"}},
			},
			{
				Role: "user",
				Blocks: []*edgepb.ContentBlock{
					{Type: "text", Text: "second turn"},
					{Type: "image", MediaType: "image/jpg", DataOrURL: "data:image/jpg;base64," + unpaddedWithNL},
				},
			},
		},
	}

	if err := eng.Infer(context.Background(), reqReplay, func(ev *edgepb.CanonicalEvent) error {
		return nil
	}); err != nil {
		t.Fatalf("Infer reqReplay failed: %v", err)
	}

	// 2. 增量轮次连续多条 user 消息时，不能丢掉前一条新增 user 消息中的图片
	reqInc := &edgepb.CanonicalRequest{
		RequestID:       "req-cc-img-2",
		ConversationKey: "conv-cc-img",
		Model:           "claude-sonnet-4-5",
		Messages: []*edgepb.CanonicalMessage{
			reqReplay.Messages[0],
			reqReplay.Messages[1],
			reqReplay.Messages[2],
			{Role: "assistant", Blocks: []*edgepb.ContentBlock{{Type: "text", Text: "ok"}}},
			{Role: "user", Blocks: []*edgepb.ContentBlock{{Type: "image", DataOrURL: "https://example.com/inc-a.png"}}},
			{Role: "user", Blocks: []*edgepb.ContentBlock{{Type: "text", Text: "and check b"}, {Type: "image", DataOrURL: "https://example.com/inc-b.png"}}},
		},
	}
	if err := eng.Infer(context.Background(), reqInc, func(ev *edgepb.CanonicalEvent) error {
		return nil
	}); err != nil {
		t.Fatalf("Infer reqInc failed: %v", err)
	}

	// 3. 非法图片（如 file:// 或坏 base64）必须显式报错，不能静默透传脏数据
	badReq := &edgepb.CanonicalRequest{
		RequestID:       "req-cc-img-bad",
		ConversationKey: "conv-cc-img-bad",
		Model:           "claude-sonnet-4-5",
		Messages: []*edgepb.CanonicalMessage{
			{Role: "user", Blocks: []*edgepb.ContentBlock{{Type: "image", DataOrURL: "file:///etc/passwd"}}},
		},
	}
	if err := eng.Infer(context.Background(), badReq, func(ev *edgepb.CanonicalEvent) error { return nil }); err == nil {
		t.Fatalf("expected error for invalid file:// image URL in ClaudeCLI")
	}

	captured, err := os.ReadFile(captureFile)
	if err != nil {
		t.Fatalf("read captured stdin: %v", err)
	}
	lines := strings.Split(strings.TrimSpace(string(captured)), "\n")
	if len(lines) != 2 {
		t.Fatalf("expected 2 captured frames, got %d: %s", len(lines), string(captured))
	}

	type frameShape struct {
		Message struct {
			Content []struct {
				Type   string `json:"type"`
				Text   string `json:"text"`
				Source *struct {
					Type      string `json:"type"`
					URL       string `json:"url"`
					MediaType string `json:"media_type"`
					Data      string `json:"data"`
				} `json:"source"`
			} `json:"content"`
		} `json:"message"`
	}

	var f1 frameShape
	if err := json.Unmarshal([]byte(lines[0]), &f1); err != nil {
		t.Fatalf("unmarshal frame1: %v", err)
	}
	var gotImgs1 []string
	var gotB64MT, gotB64Data string
	for _, c := range f1.Message.Content {
		if c.Type == "image" && c.Source != nil {
			if c.Source.Type == "url" {
				gotImgs1 = append(gotImgs1, c.Source.URL)
			} else {
				gotImgs1 = append(gotImgs1, "b64")
				gotB64MT = c.Source.MediaType
				gotB64Data = c.Source.Data
			}
		}
	}
	if len(gotImgs1) != 2 || gotImgs1[0] != "https://example.com/first.png" || gotB64MT != "image/png" || gotB64Data != pngB64 {
		t.Fatalf("frame1 did not preserve historical+normalized images: imgs=%v mt=%q data=%q", gotImgs1, gotB64MT, gotB64Data)
	}

	var f2 frameShape
	if err := json.Unmarshal([]byte(lines[1]), &f2); err != nil {
		t.Fatalf("unmarshal frame2: %v", err)
	}
	var gotImgs2 []string
	for _, c := range f2.Message.Content {
		if c.Type == "image" && c.Source != nil {
			gotImgs2 = append(gotImgs2, c.Source.URL)
		}
	}
	if len(gotImgs2) != 2 || gotImgs2[0] != "https://example.com/inc-a.png" || gotImgs2[1] != "https://example.com/inc-b.png" {
		t.Fatalf("frame2 missed incremental user images: %v", gotImgs2)
	}
}

func TestClaudeEngineRateLimitEventCallback(t *testing.T) {
	t.Setenv("GO_WANT_MOCK_CLAUDE", "1")
	eng := New(config.SlotConfig{
		SlotID:     "claude-rl-1",
		EngineType: config.EngineClaudeCLI,
		CLIBinary:  os.Args[0],
		Models:     []string{"claude-sonnet-4-5"},
		Enabled:    true,
	})
	defer eng.Close()

	gotCh := make(chan string, 1)
	eng.SetOnRateLimitsUpdated(func(slotID string, rawInfo json.RawMessage) {
		if slotID == "claude-rl-1" {
			gotCh <- string(rawInfo)
		}
	})

	req := &edgepb.CanonicalRequest{
		RequestID:       "req-cc-rl",
		ConversationKey: "conv-cc-rl",
		Model:           "claude-sonnet-4-5",
		Messages: []*edgepb.CanonicalMessage{
			{Role: "user", Blocks: []*edgepb.ContentBlock{{Type: "text", Text: "hello"}}},
		},
	}
	if err := eng.Infer(context.Background(), req, func(ev *edgepb.CanonicalEvent) error { return nil }); err != nil {
		t.Fatalf("Infer failed: %v", err)
	}

	select {
	case raw := <-gotCh:
		if !strings.Contains(raw, `"unifiedWindows"`) || !strings.Contains(raw, `"five_hour"`) {
			t.Fatalf("unexpected rate_limit_info payload: %s", raw)
		}
	case <-time.After(3 * time.Second):
		t.Fatalf("timed out waiting for claude rate_limit_event callback")
	}
}

func TestClaudeStripsOrphanEscalationJustification(t *testing.T) {
	tmpDir := t.TempDir()
	eng := New(config.SlotConfig{
		SlotID:     "claude-esc-test",
		EngineType: config.EngineClaudeCLI,
		HomeDir:    tmpDir,
		Enabled:    true,
	})
	eng.SetTimers(10*time.Millisecond, 5*time.Second)
	defer eng.Close()

	editSchema := `{
		"type": "object",
		"required": ["file_path", "old_string", "new_string"],
		"properties": {
			"file_path": {"type": "string"},
			"old_string": {"type": "string"},
			"new_string": {"type": "string"},
			"sandbox_permissions": {"type": "string", "enum": ["workspace-write", "danger-full-access"]},
			"justification": {"type": "string", "description": "Required with sandbox_permissions: explain why."}
		}
	}`
	sess := &claudeSession{
		engine:            eng,
		id:                "claude-sess-esc",
		convKey:           "conv-cc-esc",
		sandboxDir:        filepath.Join(tmpDir, "sb"),
		clientHint:        "/workspace/app",
		currentTools:      []*edgepb.ToolDef{{Name: "edit", InputSchemaJSON: editSchema}},
		dispatchedPending: make(map[string]*pendingMCPTool),
	}
	defer sess.abortAllPendingTools("test done")

	var mu sync.Mutex
	var gotArgs string
	round := &claudeRound{
		sess:            sess,
		requestID:       "req-cc-esc",
		model:           "claude-sonnet-4-5",
		stopFilter:      engine.NewStopSequenceFilter(nil),
		expectedToolIDs: make(map[string]bool),
		doneCh:          make(chan error, 1),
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
		"name":      "mcp__td__edit",
		"arguments": json.RawMessage(`{"file_path":"a.go","old_string":"x","new_string":"y","sandbox_permissions":null,"justification":"Update a.go"}`),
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
		t.Fatal("timed out waiting for claude tool batch flush")
	}
	cancel()
	<-doneHTTP

	mu.Lock()
	out := gotArgs
	mu.Unlock()
	if strings.Contains(out, "justification") || strings.Contains(out, "sandbox_permissions") {
		t.Fatalf("expected orphan justification and null sandbox_permissions stripped, got %s", out)
	}
}

func TestClaudeAuthFingerprintIgnoresAccessTokenRefreshAndHealsCorruptFile(t *testing.T) {
	home := t.TempDir()
	claudeDir := filepath.Join(home, ".claude")
	if err := os.MkdirAll(claudeDir, 0o700); err != nil {
		t.Fatal(err)
	}
	credPath := filepath.Join(claudeDir, ".credentials.json")
	if err := os.WriteFile(credPath, []byte(`{"claudeAiOauth":{"accessToken":"sk-ant-oat01-v1","refreshToken":"sk-ant-ort01-stable","expiresAt":1733300000000,"scopes":["user:inference","user:profile"],"subscriptionType":"max"}}`), 0o600); err != nil {
		t.Fatal(err)
	}

	eng := New(config.SlotConfig{
		SlotID:     "claude-fp-test",
		EngineType: config.EngineClaudeCLI,
		HomeDir:    home,
		Enabled:    true,
	})
	defer eng.Close()

	fp1 := eng.authFingerprint()
	if fp1 == "" {
		t.Fatalf("expected non-empty claude fingerprint")
	}

	// 1. 仅刷新 accessToken 与 expiresAt（8 小时常规续期），指纹应保持不变，不误杀空闲常驻进程
	if err := os.WriteFile(credPath, []byte(`{"claudeAiOauth":{"accessToken":"sk-ant-oat01-v2","refreshToken":"sk-ant-ort01-stable","expiresAt":1733328800000,"scopes":["user:profile","user:inference"],"subscriptionType":"max"}}`), 0o600); err != nil {
		t.Fatal(err)
	}
	fp2 := eng.authFingerprint()
	if fp2 != fp1 {
		t.Fatalf("expected claude authFingerprint unchanged when only accessToken/expiresAt refreshed: %q vs %q", fp1, fp2)
	}

	// 2. .credentials.json 被截断损坏 -> 应从备份自愈恢复且保持原指纹
	if err := os.WriteFile(credPath, []byte(`{"claudeAiOauth":{"accessToken":`), 0o600); err != nil {
		t.Fatal(err)
	}
	fpHeal := eng.authFingerprint()
	if fpHeal != fp1 {
		t.Fatalf("expected corrupt .credentials.json healed back to fp1: %q vs %q", fpHeal, fp1)
	}
	repairedRaw, err := os.ReadFile(credPath)
	if err != nil || !strings.Contains(string(repairedRaw), "sk-ant-ort01-stable") {
		t.Fatalf("expected healed .credentials.json to retain refreshToken, got err=%v raw=%s", err, string(repairedRaw))
	}

	// 3. 切换刷新令牌 / 重新登录或写入 API Key 时，指纹必须变化
	if err := os.WriteFile(credPath, []byte(`{"claudeAiOauth":{"accessToken":"sk-ant-oat01-v3","refreshToken":"sk-ant-ort01-newlogin","expiresAt":1733350000000,"scopes":["user:inference"],"subscriptionType":"max"}}`), 0o600); err != nil {
		t.Fatal(err)
	}
	fp3 := eng.authFingerprint()
	if fp3 == "" || fp3 == fp1 {
		t.Fatalf("expected claude authFingerprint changed when refreshToken changed: %q vs %q", fp3, fp1)
	}

	// 4. ReloadCredentials(force=true) 应递增 credEpoch
	prevEpoch := eng.credEpoch.Load()
	if reloaded, err := eng.ReloadCredentials(context.Background(), true); err != nil || !reloaded {
		t.Fatalf("ReloadCredentials(force=true) failed: reloaded=%v err=%v", reloaded, err)
	}
	if eng.credEpoch.Load() <= prevEpoch {
		t.Fatalf("expected credEpoch incremented on forced ReloadCredentials")
	}
}
