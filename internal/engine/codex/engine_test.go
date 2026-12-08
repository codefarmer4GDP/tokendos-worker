package codex

import (
	"bufio"
	"context"
	"encoding/json"
	"fmt"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"testing"
	"time"
	"unicode/utf8"

	"github.com/codefarmer4GDP/tokendos-worker/internal/config"
	"github.com/codefarmer4GDP/tokendos-worker/internal/engine"
	edgepb "github.com/codefarmer4GDP/tokendos-worker/internal/proto"
)

// TestMain 当检测到 GO_WANT_MOCK_CODEX=1 时，将当前测试二进制作为 mock codex app-server --stdio 子进程运行
func TestMain(m *testing.M) {
	if os.Getenv("GO_WANT_MOCK_CODEX") == "1" {
		runMockCodexAppServer()
		os.Exit(0)
	}
	os.Exit(m.Run())
}

func runMockCodexAppServer() {
	// 校验必选启动参数
	joinedArgs := strings.Join(os.Args[1:], " ")
	for _, required := range []string{
		"app-server", "--stdio",
		"--disable shell_tool", "--disable unified_exec", "--disable browser_use",
		"--disable computer_use", "--disable apps", "--disable sleep_tool",
		"--disable tool_suggest", "--disable js_repl", `web_search="disabled"`,
	} {
		if !strings.Contains(joinedArgs, required) {
			fmt.Fprintf(os.Stderr, "missing required arg: %s in %s\n", required, joinedArgs)
			os.Exit(2)
		}
	}

	cwd, _ := os.Getwd()
	scanner := bufio.NewScanner(os.Stdin)
	scanner.Buffer(make([]byte, 0, 64*1024), 2*1024*1024)

	var writeMu sync.Mutex
	sendJSON := func(v any) {
		writeMu.Lock()
		defer writeMu.Unlock()
		b, _ := json.Marshal(v)
		os.Stdout.Write(append(b, '\n'))
	}

	threadCount := 0
	turnCount := 0
	pendingServerReqs := make(map[string]string) // rpcId -> turnId
	threadServiceTier := make(map[string]string) // threadId -> "omitted" | "null" | tier string
	cliHasFastTier := strings.Contains(joinedArgs, `service_tier="fast"`)
	// 模拟真实 codex app-server 在启动时把 CODEX_HOME/auth.json 读入进程内存
	startupAuthToken := ""
	if codexHome := os.Getenv("CODEX_HOME"); codexHome != "" {
		if b, err := os.ReadFile(codexHome + "/auth.json"); err == nil {
			var parsed struct {
				Tokens struct {
					RefreshToken string `json:"refresh_token"`
				} `json:"tokens"`
			}
			_ = json.Unmarshal(b, &parsed)
			startupAuthToken = parsed.Tokens.RefreshToken
		}
	}
	startupProxy := os.Getenv("HTTPS_PROXY")

	extractServiceTierTag := func(raw json.RawMessage) string {
		var m map[string]json.RawMessage
		if err := json.Unmarshal(raw, &m); err != nil {
			return "omitted"
		}
		v, ok := m["serviceTier"]
		if !ok {
			return "omitted"
		}
		s := strings.TrimSpace(string(v))
		if s == "null" {
			return "null"
		}
		var str string
		if err := json.Unmarshal(v, &str); err == nil {
			return str
		}
		return s
	}

	for scanner.Scan() {
		line := strings.TrimSpace(scanner.Text())
		if line == "" {
			continue
		}
		var msg rpcMessage
		if err := json.Unmarshal([]byte(line), &msg); err != nil {
			continue
		}

		// 处理 Worker 返回给 ServerRequest 的 JSON-RPC Response
		if msg.ID != nil && msg.Method == "" {
			idKey := normalizeRPCID(msg.ID)
			turnID := pendingServerReqs[idKey]
			var res struct {
				Success      bool   `json:"success"`
				Decision     string `json:"decision"`
				ContentItems []struct {
					Type string `json:"type"`
					Text string `json:"text"`
				} `json:"contentItems"`
			}
			_ = json.Unmarshal(msg.Result, &res)

			// 若是审批请求的响应（带 decision == "decline"），不结束 turn，等待后续流程
			if res.Decision == "decline" {
				continue
			}

			// 若是孤儿超时返回的 Cancelled by client，不主动发 turn/completed，等待 turn/interrupt
			if !res.Success && len(res.ContentItems) > 0 && strings.Contains(res.ContentItems[0].Text, "Cancelled by client") {
				continue
			}

			// 正常 tool_resume 回填完成（如并行 2 个工具的第 2 个回填后），输出最终回答与 usage
			delete(pendingServerReqs, idKey)
			stillPending := false
			for _, tid := range pendingServerReqs {
				if tid == turnID {
					stillPending = true
					break
				}
			}
			if !stillPending && turnID != "" {
				outText := ""
				if len(res.ContentItems) > 0 {
					outText = res.ContentItems[0].Text
				}
				sendJSON(map[string]any{
					"jsonrpc": "2.0",
					"method":  "item/agentMessage/delta",
					"params":  map[string]any{"turnId": turnID, "delta": "Resumed with: " + outText},
				})
				sendJSON(map[string]any{
					"jsonrpc": "2.0",
					"method":  "rawResponse/completed",
					"params": map[string]any{
						"turnId": turnID,
						"model":  "gpt-6.2-sol",
						"usage": map[string]any{
							"totalTokens":           16400,
							"inputTokens":           16300,
							"cachedInputTokens":     16000,
							"cacheWriteInputTokens": 0,
							"outputTokens":          100,
							"reasoningOutputTokens": 20,
						},
					},
				})
				sendJSON(map[string]any{
					"jsonrpc": "2.0",
					"method":  "turn/completed",
					"params":  map[string]any{"turnId": turnID, "turn": map[string]any{"id": turnID, "status": "completed"}},
				})
			}
			continue
		}

		switch msg.Method {
		case "initialize":
			sendJSON(map[string]any{
				"jsonrpc": "2.0",
				"id":      msg.ID,
				"result":  map[string]any{"serverInfo": map[string]any{"name": "mock-codex"}},
			})

		case "account/read":
			// 模拟官方 codex 在 CODEX_HOME 内自动续期 auth.json 并广播 account/updated
			if codexHome := os.Getenv("CODEX_HOME"); codexHome != "" {
				_ = os.WriteFile(codexHome+"/auth.json", []byte(`{"auth_mode":"chatgpt","tokens":{"access_token":"at-refreshed","refresh_token":"rt-rotated"}}`), 0o600)
			}
			sendJSON(map[string]any{
				"jsonrpc": "2.0",
				"method":  "account/updated",
				"params":  map[string]any{"authMode": "chatgpt", "planType": "pro"},
			})
			sendJSON(map[string]any{
				"jsonrpc": "2.0",
				"id":      msg.ID,
				"result":  map[string]any{"account": map[string]any{"type": "chatgpt", "email": "rpc@example.com", "planType": "pro"}, "requiresOpenaiAuth": true},
			})

		case "account/rateLimits/read":
			// 若调用方传入了 null params 应报错以校验 nil params 被省略
			if len(msg.Params) > 0 && strings.TrimSpace(string(msg.Params)) == "null" {
				sendJSON(map[string]any{
					"jsonrpc": "2.0",
					"id":      msg.ID,
					"error":   map[string]any{"code": -32602, "message": "unexpected null params"},
				})
				continue
			}
			sendJSON(map[string]any{
				"jsonrpc": "2.0",
				"method":  "account/rateLimits/updated",
				"params": map[string]any{
					"rateLimits": map[string]any{
						"limitId": "codex",
						"primary": map[string]any{"usedPercent": 33, "windowDurationMins": 300, "resetsAt": 1795790000},
					},
				},
			})
			sendJSON(map[string]any{
				"jsonrpc": "2.0",
				"id":      msg.ID,
				"result": map[string]any{
					"rateLimits": map[string]any{
						"limitId": "codex",
						"primary": map[string]any{"usedPercent": 33, "windowDurationMins": 300, "resetsAt": 1795790000},
					},
				},
			})

		case "thread/start":
			threadCount++
			tid := fmt.Sprintf("thread_%d", threadCount)
			threadServiceTier[tid] = extractServiceTierTag(msg.Params)
			sendJSON(map[string]any{
				"jsonrpc": "2.0",
				"id":      msg.ID,
				"result":  map[string]any{"thread": map[string]any{"id": tid}},
			})

		case "turn/start":
			turnCount++
			turnID := fmt.Sprintf("turn_%d", turnCount)
			var params struct {
				ThreadID string `json:"threadId"`
				Input    []struct {
					Type string `json:"type"`
					Text string `json:"text"`
				} `json:"input"`
			}
			_ = json.Unmarshal(msg.Params, &params)
			prompt := ""
			if len(params.Input) > 0 {
				prompt = params.Input[0].Text
			}
			turnTier := extractServiceTierTag(msg.Params)
			thTier := threadServiceTier[params.ThreadID]

			sendJSON(map[string]any{
				"jsonrpc": "2.0",
				"id":      msg.ID,
				"result":  map[string]any{"turn": map[string]any{"id": turnID}},
			})

			go func(tID, thID, text, thTierVal, turnTierVal string) {
				time.Sleep(5 * time.Millisecond)

				if strings.Contains(text, "ROTATE_AUTH_SILENTLY") {
					if codexHome := os.Getenv("CODEX_HOME"); codexHome != "" {
						_ = os.WriteFile(codexHome+"/auth.json", []byte(`{"auth_mode":"chatgpt","tokens":{"access_token":"at-turn-new","refresh_token":"rt-rotated-in-turn","account_id":"acc-silent-1"},"last_refresh":"2026-12-04T02:00:00Z"}`), 0o600)
					}
					sendJSON(map[string]any{
						"jsonrpc": "2.0",
						"method":  "item/agentMessage/delta",
						"params":  map[string]any{"turnId": tID, "delta": "rotated"},
					})
					sendJSON(map[string]any{
						"jsonrpc": "2.0",
						"method":  "turn/completed",
						"params":  map[string]any{"turnId": tID, "turn": map[string]any{"id": tID, "status": "completed"}},
					})
					return
				}

				if strings.Contains(text, "ECHO_AUTH_TOKEN") {
					reply := fmt.Sprintf("pid=%d rt=%s proxy=%s", os.Getpid(), startupAuthToken, startupProxy)
					sendJSON(map[string]any{
						"jsonrpc": "2.0",
						"method":  "item/agentMessage/delta",
						"params":  map[string]any{"turnId": tID, "delta": reply},
					})
					sendJSON(map[string]any{
						"jsonrpc": "2.0",
						"method":  "turn/completed",
						"params":  map[string]any{"turnId": tID, "turn": map[string]any{"id": tID, "status": "completed"}},
					})
					return
				}

				if strings.Contains(text, "ECHO_SERVICE_TIER") {
					reply := fmt.Sprintf("cliFast=%v threadTier=%s turnTier=%s", cliHasFastTier, thTierVal, turnTierVal)
					sendJSON(map[string]any{
						"jsonrpc": "2.0",
						"method":  "item/agentMessage/delta",
						"params":  map[string]any{"turnId": tID, "delta": reply},
					})
					sendJSON(map[string]any{
						"jsonrpc": "2.0",
						"method":  "turn/completed",
						"params":  map[string]any{"turnId": tID, "turn": map[string]any{"id": tID, "status": "completed"}},
					})
					return
				}

				if strings.Contains(text, "PARALLEL_TOOLS") {
					// 先发一个内置审批探测，验证引擎强制回复 decline
					sendJSON(map[string]any{
						"jsonrpc": "2.0",
						"id":      "srv_approve_1",
						"method":  "item/commandExecution/requestApproval",
						"params":  map[string]any{"turnId": tID},
					})
					// 紧接着连续发出 2 个并行动态工具调用，且参数故意带沙箱路径 cwd
					pendingServerReqs["srv_tool_1"] = tID
					pendingServerReqs["srv_tool_2"] = tID
					sendJSON(map[string]any{
						"jsonrpc": "2.0",
						"id":      "srv_tool_1",
						"method":  "item/tool/call",
						"params": map[string]any{
							"threadId":  thID,
							"turnId":    tID,
							"callId":    "call:bad/1",
							"tool":      "read",
							"arguments": map[string]any{"filePath": cwd + "/hello.txt"},
						},
					})
					sendJSON(map[string]any{
						"jsonrpc": "2.0",
						"id":      "srv_tool_2",
						"method":  "item/tool/call",
						"params": map[string]any{
							"threadId":  thID,
							"turnId":    tID,
							"callId":    "call_2",
							"tool":      "glob",
							"arguments": map[string]any{"dir": cwd},
						},
					})
					return
				}

				if strings.Contains(text, "CAPACITY_WILL_RETRY") {
					sendJSON(map[string]any{
						"jsonrpc": "2.0",
						"method":  "error",
						"params": map[string]any{
							"turnId":    tID,
							"willRetry": true,
							"error": map[string]any{
								"message": "Selected model is at capacity. Please try a different model.",
							},
						},
					})
					return
				}

				if strings.Contains(text, "STDERR_CAPACITY_RETRY") {
					fmt.Fprintf(os.Stderr, "\x1b[2m2026-12-01T03:01:52.123456Z\x1b[0m \x1b[33mWARN\x1b[0m codex_core::responses_retry: stream disconnected - retrying sampling request (1/5 in 368.998765496s)... turn_id=%s retries=1 max_retries=5 sampling_error=Selected model is at capacity. Please try a different model.\n", tID)
					return
				}

				if strings.Contains(text, "SLOW_TURN") {
					time.Sleep(500 * time.Millisecond)
					sendJSON(map[string]any{
						"jsonrpc": "2.0",
						"method":  "item/agentMessage/delta",
						"params":  map[string]any{"turnId": tID, "delta": "slow-done"},
					})
					sendJSON(map[string]any{
						"jsonrpc": "2.0",
						"method":  "turn/completed",
						"params":  map[string]any{"turnId": tID, "turn": map[string]any{"id": tID, "status": "completed"}},
					})
					return
				}

				if strings.Contains(text, "ORPHAN_TOOL") {
					pendingServerReqs["srv_orphan_1"] = tID
					sendJSON(map[string]any{
						"jsonrpc": "2.0",
						"id":      "srv_orphan_1",
						"method":  "item/tool/call",
						"params": map[string]any{
							"threadId":  thID,
							"turnId":    tID,
							"callId":    "call_orphan_99",
							"tool":      "read",
							"arguments": map[string]any{"filePath": "a.txt"},
						},
					})
					return
				}

				// 普通对话输出（携带 threadId 以验证多轮粘滞复用）
				sendJSON(map[string]any{
					"jsonrpc": "2.0",
					"method":  "item/reasoning/textDelta",
					"params":  map[string]any{"turnId": tID, "delta": "thinking..."},
				})
				sendJSON(map[string]any{
					"jsonrpc": "2.0",
					"method":  "item/agentMessage/delta",
					"params":  map[string]any{"turnId": tID, "delta": fmt.Sprintf("[%s] Echo: %s", thID, text)},
				})
				sendJSON(map[string]any{
					"jsonrpc": "2.0",
					"method":  "rawResponse/completed",
					"params": map[string]any{
						"turnId": tID,
						"model":  "gpt-6.2-sol",
						"usage": map[string]any{
							"totalTokens":           1050,
							"inputTokens":           1000,
							"cachedInputTokens":     800,
							"cacheWriteInputTokens": 50,
							"outputTokens":          50,
							"reasoningOutputTokens": 10,
						},
					},
				})
				sendJSON(map[string]any{
					"jsonrpc": "2.0",
					"method":  "turn/completed",
					"params":  map[string]any{"turnId": tID, "turn": map[string]any{"id": tID, "status": "completed"}},
				})
			}(turnID, params.ThreadID, prompt, thTier, turnTier)

		case "turn/interrupt":
			var params struct {
				TurnID string `json:"turnId"`
			}
			_ = json.Unmarshal(msg.Params, &params)
			sendJSON(map[string]any{
				"jsonrpc": "2.0",
				"id":      msg.ID,
				"result":  map[string]any{"ok": true},
			})
			// 孤儿 turn 被 interrupt 后延迟发出 rawResponse/completed 补报 usage
			go func(tID string) {
				time.Sleep(10 * time.Millisecond)
				sendJSON(map[string]any{
					"jsonrpc": "2.0",
					"method":  "rawResponse/completed",
					"params": map[string]any{
						"turnId": tID,
						"model":  "gpt-6.2-sol",
						"usage": map[string]any{
							"inputTokens":       5000,
							"cachedInputTokens": 4000,
							"outputTokens":      88,
						},
					},
				})
			}(params.TurnID)
		}
	}
}

func newTestCodexEngine(t *testing.T) *Engine {
	t.Helper()
	t.Setenv("GO_WANT_MOCK_CODEX", "1")
	eng := New(config.SlotConfig{
		SlotID:     "codex-test-slot",
		EngineType: config.EngineCodexAppServer,
		CLIBinary:  os.Args[0],
		Models:     []string{"gpt-6.2-sol"},
		Enabled:    true,
	})
	eng.SetTimers(25*time.Millisecond, 100*time.Millisecond)
	return eng
}

func TestCodexWarmupStickyAndUsageDeduction(t *testing.T) {
	eng := newTestCodexEngine(t)
	defer eng.Close()

	ctx := context.Background()
	if err := eng.Start(ctx); err != nil {
		t.Fatalf("Start failed: %v", err)
	}

	// Round 1: 新会话
	req1 := &edgepb.CanonicalRequest{
		RequestID:       "req-1",
		ConversationKey: "conv-sticky-1",
		Model:           "gpt-6.2-sol",
		Messages: []*edgepb.CanonicalMessage{
			{Role: "user", Blocks: []*edgepb.ContentBlock{{Type: "text", Text: "BLUE-WHALE-99"}}},
		},
	}
	var text1 string
	var usage1 *edgepb.UsageReceipt
	if err := eng.Infer(ctx, req1, func(ev *edgepb.CanonicalEvent) error {
		if ev.EventType == edgepb.EventTextDelta {
			text1 += ev.Text
		}
		if ev.EventType == edgepb.EventFinish {
			usage1 = ev.Usage
		}
		return nil
	}); err != nil {
		t.Fatalf("Round 1 Infer failed: %v", err)
	}
	if !strings.Contains(text1, "[thread_1] Echo: BLUE-WHALE-99") {
		t.Fatalf("unexpected round 1 text: %s", text1)
	}
	// inputTokens=1000, cachedInputTokens=800 -> uncached_input_tokens 必须为 200
	if usage1 == nil || usage1.UncachedInputTokens != 200 || usage1.CacheReadTokens != 800 || usage1.OutputTokens != 50 {
		t.Fatalf("unexpected usage1: %+v", usage1)
	}

	// Round 2: incremental_turn 必须复用同一个 thread_1
	req2 := &edgepb.CanonicalRequest{
		RequestID:       "req-2",
		ConversationKey: "conv-sticky-1",
		Model:           "gpt-6.2-sol",
		Messages: []*edgepb.CanonicalMessage{
			{Role: "user", Blocks: []*edgepb.ContentBlock{{Type: "text", Text: "BLUE-WHALE-99"}}},
			{Role: "assistant", Blocks: []*edgepb.ContentBlock{{Type: "text", Text: text1}}},
			{Role: "user", Blocks: []*edgepb.ContentBlock{{Type: "text", Text: "What code?"}}},
		},
	}
	var text2 string
	if err := eng.Infer(ctx, req2, func(ev *edgepb.CanonicalEvent) error {
		if ev.EventType == edgepb.EventTextDelta {
			text2 += ev.Text
		}
		return nil
	}); err != nil {
		t.Fatalf("Round 2 Infer failed: %v", err)
	}
	if !strings.Contains(text2, "[thread_1] Echo: What code?") {
		t.Fatalf("expected thread_1 reuse in incremental_turn, got: %s", text2)
	}
}

func TestCodexParallelToolsSanitizeApprovalAndResume(t *testing.T) {
	eng := newTestCodexEngine(t)
	defer eng.Close()

	ctx := context.Background()
	tools := []*edgepb.ToolDef{
		{Name: "read", ToolType: "function", InputSchemaJSON: `{"type":"object"}`},
		{Name: "glob", ToolType: "custom"},
	}

	req1 := &edgepb.CanonicalRequest{
		RequestID:           "req-tool-1",
		ConversationKey:     "conv-tools",
		Model:               "gpt-6.2-sol",
		ClientWorkspaceHint: "/Users/dev/project",
		Tools:               tools,
		Messages: []*edgepb.CanonicalMessage{
			{Role: "user", Blocks: []*edgepb.ContentBlock{{Type: "text", Text: "PARALLEL_TOOLS"}}},
		},
	}

	var toolStarts []*edgepb.CanonicalEvent
	var toolArgs []string
	var finish1 *edgepb.CanonicalEvent
	if err := eng.Infer(ctx, req1, func(ev *edgepb.CanonicalEvent) error {
		switch ev.EventType {
		case edgepb.EventToolCallStart:
			toolStarts = append(toolStarts, ev)
		case edgepb.EventToolCallArgsDelta:
			toolArgs = append(toolArgs, ev.ArgsJSONChunk)
		case edgepb.EventFinish:
			finish1 = ev
		}
		return nil
	}); err != nil {
		t.Fatalf("Infer step 1 failed: %v", err)
	}

	// 验证 2 个并行工具调用均被 40ms 微批捕获
	if len(toolStarts) != 2 || finish1 == nil || finish1.StopReason != "tool_use" {
		t.Fatalf("expected 2 batched tool calls and tool_use stop, got starts=%d finish=%+v", len(toolStarts), finish1)
	}
	// 验证沙箱路径被脱敏为 /Users/dev/project
	if !strings.Contains(toolArgs[0], "/Users/dev/project/hello.txt") || !strings.Contains(toolArgs[1], "/Users/dev/project") {
		t.Fatalf("expected sandbox paths sanitized to /Users/dev/project, got %v", toolArgs)
	}
	// 验证内置命令审批被拦截并计数
	if eng.SlotState().BuiltinAttempts != 1 {
		t.Fatalf("expected 1 declined builtin attempt, got %d", eng.SlotState().BuiltinAttempts)
	}

	// Step 2: 回填 2 个并行工具的 tool_result
	req2 := &edgepb.CanonicalRequest{
		RequestID:           "req-tool-2",
		ConversationKey:     "conv-tools",
		Model:               "gpt-6.2-sol",
		ClientWorkspaceHint: "/Users/dev/project",
		Tools:               tools,
		Messages: []*edgepb.CanonicalMessage{
			{Role: "user", Blocks: []*edgepb.ContentBlock{{Type: "text", Text: "PARALLEL_TOOLS"}}},
			{
				Role: "assistant",
				Blocks: []*edgepb.ContentBlock{
					{Type: "tool_use", CallID: toolStarts[0].CallID, ToolName: "read", ArgumentsJSON: toolArgs[0]},
					{Type: "tool_use", CallID: toolStarts[1].CallID, ToolName: "glob", ArgumentsJSON: toolArgs[1]},
				},
			},
			{
				Role: "tool",
				Blocks: []*edgepb.ContentBlock{
					{Type: "tool_result", CallID: toolStarts[0].CallID, Text: "SECRET_42"},
					{Type: "tool_result", CallID: toolStarts[1].CallID, Text: "hello.txt"},
				},
			},
		},
	}

	var resumedText string
	var finish2 *edgepb.CanonicalEvent
	if err := eng.Infer(ctx, req2, func(ev *edgepb.CanonicalEvent) error {
		if ev.EventType == edgepb.EventTextDelta {
			resumedText += ev.Text
		}
		if ev.EventType == edgepb.EventFinish {
			finish2 = ev
		}
		return nil
	}); err != nil {
		t.Fatalf("Infer step 2 (tool_resume) failed: %v", err)
	}
	if !strings.Contains(resumedText, "Resumed with:") || finish2 == nil || finish2.StopReason != "end_turn" {
		t.Fatalf("unexpected tool_resume result: text=%q finish=%+v", resumedText, finish2)
	}
	if finish2.Usage == nil || finish2.Usage.UncachedInputTokens != 300 || finish2.Usage.CacheReadTokens != 16000 {
		t.Fatalf("unexpected resumed usage: %+v", finish2.Usage)
	}
}

func TestCodexOrphanToolTimeoutAndLateUsage(t *testing.T) {
	eng := newTestCodexEngine(t)
	defer eng.Close()

	lateUsageCh := make(chan *edgepb.UsageReceipt, 1)
	eng.SetLateUsageCallback(func(requestID string, usage *edgepb.UsageReceipt) {
		if requestID == "req-orphan-1" {
			lateUsageCh <- usage
		}
	})

	req := &edgepb.CanonicalRequest{
		RequestID:       "req-orphan-1",
		ConversationKey: "conv-orphan",
		Model:           "gpt-6.2-sol",
		Tools:           []*edgepb.ToolDef{{Name: "read", ToolType: "function"}},
		Messages: []*edgepb.CanonicalMessage{
			{Role: "user", Blocks: []*edgepb.ContentBlock{{Type: "text", Text: "ORPHAN_TOOL"}}},
		},
	}
	if err := eng.Infer(context.Background(), req, func(ev *edgepb.CanonicalEvent) error {
		return nil
	}); err != nil {
		t.Fatalf("Infer orphan step failed: %v", err)
	}

	// 不发第二轮 tool_result，等待 100ms 孤儿超时触发 Cancelled by client + turn/interrupt + 延迟 Usage 补报
	select {
	case u := <-lateUsageCh:
		if u.UncachedInputTokens != 1000 || u.CacheReadTokens != 4000 || u.OutputTokens != 88 {
			t.Fatalf("unexpected late usage receipt: %+v", u)
		}
	case <-time.After(2 * time.Second):
		t.Fatalf("timed out waiting for orphan timeout and late usage callback")
	}
}

func TestCodexNamespaceSchemaAndImageURLInput(t *testing.T) {
	// 1. 验证 NamespaceDynamicToolSpec 包含必填 tools 数组且自动归并同 namespace 子工具，空 namespace 自动丢弃
	tools := []*edgepb.ToolDef{
		{Name: "fs", Description: "Filesystem tools", ToolType: "namespace"},
		{Name: "read", Description: "Read file", ToolType: "function", NamespaceName: "fs", InputSchemaJSON: `{"type":"object"}`},
		{Name: "write", Description: "Write file", ToolType: "function", NamespaceName: "fs", InputSchemaJSON: `{"type":"object"}`},
		{Name: "empty_ns", Description: "Empty namespace", ToolType: "namespace"},
		{Name: "patch", Description: "Custom patch", ToolType: "custom"},
	}
	specs := buildCodexDynamicTools(tools)
	if len(specs) != 2 {
		t.Fatalf("expected 2 top-level specs (fs namespace, patch custom; empty_ns dropped), got %d: %+v", len(specs), specs)
	}
	if specs[0]["type"] != "namespace" || specs[0]["name"] != "fs" {
		t.Fatalf("expected specs[0] to be namespace fs, got %+v", specs[0])
	}
	subTools, ok := specs[0]["tools"].([]map[string]any)
	if !ok || len(subTools) != 2 || subTools[0]["name"] != "read" || subTools[1]["name"] != "write" {
		t.Fatalf("expected fs namespace to contain 2 merged subTools, got %+v", specs[0]["tools"])
	}
	for _, s := range specs {
		if s["name"] == "empty_ns" {
			t.Fatalf("expected empty_ns to be dropped, got %+v", s)
		}
	}

	// 1b. 兼容老格式：子工具 ToolType=="namespace" 且 NamespaceName != Name 时仍能归并进 namespace
	legacyTools := []*edgepb.ToolDef{
		{Name: "clock", Description: "Clock", ToolType: "namespace"},
		{Name: "now", Description: "Current time", ToolType: "namespace", NamespaceName: "clock", InputSchemaJSON: `{"type":"object"}`},
	}
	legacySpecs := buildCodexDynamicTools(legacyTools)
	if len(legacySpecs) != 1 || legacySpecs[0]["type"] != "namespace" || legacySpecs[0]["name"] != "clock" {
		t.Fatalf("expected 1 clock namespace spec, got %+v", legacySpecs)
	}
	legacySubTools, ok := legacySpecs[0]["tools"].([]map[string]any)
	if !ok || len(legacySubTools) != 1 || legacySubTools[0]["name"] != "now" {
		t.Fatalf("expected clock namespace to contain 1 subTool 'now', got %+v", legacySpecs[0]["tools"])
	}

	// 2. 验证远程图片块使用 Codex v2 Schema 的 "url" 字段而非 "imageUrl"
	eng := New(config.SlotConfig{SlotID: "codex-schema-test", EngineType: config.EngineCodexAppServer})
	req := &edgepb.CanonicalRequest{
		RequestID: "req-img-url",
		Messages: []*edgepb.CanonicalMessage{
			{
				Role: "user",
				Blocks: []*edgepb.ContentBlock{
					{Type: "text", Text: "Describe image"},
					{Type: "image", DataOrURL: "https://example.com/demo.png"},
				},
			},
		},
	}
	inputs, tmpFiles := eng.buildTurnInputs(req, "Describe image")
	if len(tmpFiles) != 0 || len(inputs) != 2 {
		t.Fatalf("expected 2 inputs and 0 tmpFiles, got inputs=%+v", inputs)
	}
	if inputs[1]["type"] != "image" || inputs[1]["url"] != "https://example.com/demo.png" {
		t.Fatalf("expected image input with 'url' field, got %+v", inputs[1])
	}
	if _, hasOldKey := inputs[1]["imageUrl"]; hasOldKey {
		t.Fatalf("unexpected legacy 'imageUrl' key in %+v", inputs[1])
	}
}

func TestCodexDynamicToolsReservedNamespaceAndAliasRoundTrip(t *testing.T) {
	longDesc := strings.Repeat("说明", 700) // 1400 runes > 1024
	longNS := "mcp__" + strings.Repeat("a", 70)
	tools := []*edgepb.ToolDef{
		// 1. 保留 mcp__ 前缀 namespace，并与用户已有的合法 ext_mcp__cua_repl 共存
		{Name: "mcp__cua_repl", Description: longDesc, ToolType: "namespace"},
		{Name: "exec", Description: "Run REPL", ToolType: "function", NamespaceName: "mcp__cua_repl", InputSchemaJSON: `{"type":"object"}`},
		{Name: "mcp__inner", Description: "Reserved subtool", ToolType: "function", NamespaceName: "mcp__cua_repl", InputSchemaJSON: `{"type":"null"}`},
		{Name: "exec", Description: "Duplicate subtool", ToolType: "function", NamespaceName: "mcp__cua_repl", InputSchemaJSON: `{"type":"object"}`},
		// 已有合法同名目标 ext_mcp__cua_repl，应保持原名不被抢占
		{Name: "ext_mcp__cua_repl", Description: "Existing legit namespace", ToolType: "namespace"},
		{Name: "ping", Description: "Ping", ToolType: "function", NamespaceName: "ext_mcp__cua_repl", InputSchemaJSON: `{"type":"object"}`},
		// 2. Responses API 保留 namespace（browser）
		{Name: "browser", Description: "Browser tools", ToolType: "namespace"},
		{Name: "open.url", Description: "Open URL", ToolType: "function", NamespaceName: "browser", InputSchemaJSON: `{"type":"object"}`},
		// 3. 超长保留 namespace
		{Name: "run", Description: "Run", ToolType: "function", NamespaceName: longNS, InputSchemaJSON: `{"type":"object"}`},
		// 4. 顶层保留工具名与重复项
		{Name: "mcp__github__search", Description: "Search GitHub", ToolType: "function", InputSchemaJSON: `{"type":"object"}`},
		{Name: "mcp__github__search", Description: "Duplicate top tool", ToolType: "function", InputSchemaJSON: `{"type":"object"}`},
		{Name: "mcp", Description: "Exact mcp", ToolType: "function", InputSchemaJSON: `{"type":"object"}`},
		{Name: "request_user_input", Description: "Builtin colliding top tool", ToolType: "function", InputSchemaJSON: `{"type":"object"}`},
		{Name: "normal_tool", Description: "Normal tool", ToolType: "function", InputSchemaJSON: `{"type":"object"}`},
	}

	specs, aliases := buildCodexDynamicToolsWithAliases(tools)
	if aliases == nil || !aliases.hasAliases() {
		t.Fatalf("expected aliases map to be populated")
	}
	if len(specs) != 8 {
		t.Fatalf("expected 8 top-level specs (4 namespaces + 4 top functions), got %d: %+v", len(specs), specs)
	}

	// 校验所有输出的 namespace / tool 名称、长度、描述都完全符合 Codex validate_dynamic_tools 规则
	seenNS := make(map[string]bool)
	seenTop := make(map[string]bool)
	wireByOrig := make(map[codexToolKey]codexToolKey)
	for _, s := range specs {
		typ, _ := s["type"].(string)
		name, _ := s["name"].(string)
		switch typ {
		case "namespace":
			if !isCodexValidNamespace(name) {
				t.Fatalf("emitted invalid codex namespace: %q", name)
			}
			if seenNS[name] {
				t.Fatalf("duplicate emitted namespace: %q", name)
			}
			seenNS[name] = true
			desc, _ := s["description"].(string)
			if utf8.RuneCountInString(desc) > codexMaxNamespaceDescLen {
				t.Fatalf("namespace %q description exceeds %d runes: %d", name, codexMaxNamespaceDescLen, utf8.RuneCountInString(desc))
			}
			subs, _ := s["tools"].([]map[string]any)
			if len(subs) == 0 {
				t.Fatalf("namespace %q must not be empty", name)
			}
			seenSub := make(map[string]bool)
			for _, sub := range subs {
				subName, _ := sub["name"].(string)
				if !isCodexValidToolName(subName) {
					t.Fatalf("emitted invalid subtool %q in namespace %q", subName, name)
				}
				if seenSub[subName] {
					t.Fatalf("duplicate emitted subtool %q in namespace %q", subName, name)
				}
				seenSub[subName] = true
				if schema, _ := sub["inputSchema"].(map[string]any); schema["type"] == "null" {
					t.Fatalf("subtool %q inputSchema type must not be null", subName)
				}
				sess := &codexSession{toolAliases: aliases}
				origNS, origTool := sess.resolveOriginalTool(name, subName)
				wireByOrig[codexToolKey{namespace: origNS, name: origTool}] = codexToolKey{namespace: name, name: subName}
			}
		case "function":
			if !isCodexValidToolName(name) {
				t.Fatalf("emitted invalid top tool name: %q", name)
			}
			if seenTop[name] {
				t.Fatalf("duplicate emitted top tool name: %q", name)
			}
			seenTop[name] = true
			sess := &codexSession{toolAliases: aliases}
			origNS, origTool := sess.resolveOriginalTool("", name)
			wireByOrig[codexToolKey{namespace: origNS, name: origTool}] = codexToolKey{namespace: "", name: name}
		default:
			t.Fatalf("unexpected spec type: %+v", s)
		}
	}

	// 验证合法的 ext_mcp__cua_repl 与 normal_tool 未被改名
	if got := wireByOrig[codexToolKey{namespace: "ext_mcp__cua_repl", name: "ping"}]; got.namespace != "ext_mcp__cua_repl" || got.name != "ping" {
		t.Fatalf("expected existing legit ext_mcp__cua_repl.ping unchanged, got %+v", got)
	}
	if got := wireByOrig[codexToolKey{namespace: "", name: "normal_tool"}]; got.namespace != "" || got.name != "normal_tool" {
		t.Fatalf("expected normal_tool unchanged, got %+v", got)
	}
	// 验证所有被重命名的原始工具都在映射里且与原名不同
	mustBeMapped := []codexToolKey{
		{namespace: "mcp__cua_repl", name: "exec"},
		{namespace: "mcp__cua_repl", name: "mcp__inner"},
		{namespace: "browser", name: "open.url"},
		{namespace: longNS, name: "run"},
		{namespace: "", name: "mcp__github__search"},
		{namespace: "", name: "mcp"},
		{namespace: "", name: "request_user_input"},
	}
	for _, orig := range mustBeMapped {
		wire, ok := wireByOrig[orig]
		if !ok {
			t.Fatalf("missing wire mapping for %+v", orig)
		}
		if wire == orig {
			t.Fatalf("expected %+v to be aliased on wire, got unchanged", orig)
		}
	}

	// 端到端验证 onDynamicToolCall -> flushSuspendedTools 还原原始 namespace 与 toolName
	eng := New(config.SlotConfig{SlotID: "codex-alias-e2e", EngineType: config.EngineCodexAppServer})
	eng.toolBatchDebounce = 5 * time.Millisecond
	sess := &codexSession{
		convKey:     "conv-alias",
		toolAliases: aliases,
		pendingTool: make(map[string]*pendingToolCall),
	}
	var events []*edgepb.CanonicalEvent
	var evMu sync.Mutex
	round := &turnRound{
		requestID:  "req-alias",
		session:    sess,
		stopFilter: engine.NewStopSequenceFilter(nil),
		doneCh:     make(chan error, 1),
		emit: func(ev *edgepb.CanonicalEvent) error {
			evMu.Lock()
			events = append(events, ev)
			evMu.Unlock()
			return nil
		},
	}
	wireExec := wireByOrig[codexToolKey{namespace: "mcp__cua_repl", name: "exec"}]
	eng.onDynamicToolCall(round, 1, "turn-1", "call-1", wireExec.name, wireExec.namespace, json.RawMessage(`{"code":"1+1"}`))
	<-round.doneCh

	var gotStart *edgepb.CanonicalEvent
	for _, ev := range events {
		if ev.EventType == edgepb.EventToolCallStart {
			gotStart = ev
			break
		}
	}
	if gotStart == nil || gotStart.ToolNamespace != "mcp__cua_repl" || gotStart.ToolName != "exec" {
		t.Fatalf("expected restored tool call mcp__cua_repl.exec, got %+v", gotStart)
	}
}

func TestSanitizeCodexModelCatalogJSON(t *testing.T) {
	raw := []byte(`WARNING: ignored prefix
{"models":[{"slug":"gpt-6.2-sol","tool_mode":"code_mode_only","shell_type":"unified_exec","apply_patch_tool_type":"freeform","supports_search_tool":true,"multi_agent_version":"v2","multi_agent_tools_in_code_mode":true,"experimental_supported_tools":["request_user_input_async","multi_agent_v2_in_code_mode"],"display_name":"GPT-6.2-Sol"}]}`)
	out, ok := sanitizeCodexModelCatalogJSON(raw)
	if !ok {
		t.Fatalf("expected sanitizeCodexModelCatalogJSON to succeed")
	}
	var parsed map[string]any
	if err := json.Unmarshal(out, &parsed); err != nil {
		t.Fatalf("unmarshal sanitized catalog failed: %v", err)
	}
	models := parsed["models"].([]any)
	m := models[0].(map[string]any)
	if m["tool_mode"] != nil {
		t.Fatalf("expected tool_mode cleared, got %v", m["tool_mode"])
	}
	if m["shell_type"] != "disabled" {
		t.Fatalf("expected shell_type=disabled, got %v", m["shell_type"])
	}
	if m["apply_patch_tool_type"] != nil || m["multi_agent_version"] != nil {
		t.Fatalf("expected apply_patch/multi_agent cleared, got %+v", m)
	}
	if m["supports_search_tool"] != false || m["multi_agent_tools_in_code_mode"] != false {
		t.Fatalf("expected search/multi_agent_code_mode disabled, got %+v", m)
	}
	if exp, _ := m["experimental_supported_tools"].([]any); len(exp) != 0 {
		t.Fatalf("expected experimental_supported_tools empty, got %+v", exp)
	}
	if m["display_name"] != "GPT-6.2-Sol" {
		t.Fatalf("expected unrelated fields preserved, got %v", m["display_name"])
	}
}

func TestCodexWillRetryCapacityErrorAbortsImmediately(t *testing.T) {
	eng := newTestCodexEngine(t)
	defer eng.Close()

	ctx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
	defer cancel()

	req := &edgepb.CanonicalRequest{
		RequestID:       "req-cap-1",
		ConversationKey: "conv-cap-1",
		Model:           "gpt-6.2-sol",
		Messages: []*edgepb.CanonicalMessage{
			{Role: "user", Blocks: []*edgepb.ContentBlock{{Type: "text", Text: "CAPACITY_WILL_RETRY"}}},
		},
	}

	var errEv *edgepb.CanonicalEvent
	if err := eng.Infer(ctx, req, func(ev *edgepb.CanonicalEvent) error {
		if ev.EventType == edgepb.EventError {
			errEv = ev
		}
		return nil
	}); err != nil {
		t.Fatalf("Infer failed: %v", err)
	}
	if errEv == nil || errEv.Error == nil {
		t.Fatalf("expected EventError on willRetry=true capacity error, got nil")
	}
	if errEv.Error.HTTPStatus != 503 || errEv.Error.Code != "overloaded_error" || !errEv.Error.Retryable {
		t.Fatalf("unexpected error detail: %+v", errEv.Error)
	}
}

func TestCodexFastModeAndHotToggle(t *testing.T) {
	t.Setenv("GO_WANT_MOCK_CODEX", "1")
	selfBin, err := os.Executable()
	if err != nil {
		t.Fatalf("os.Executable failed: %v", err)
	}

	collectText := func(eng *Engine, convKey string, msgs ...string) string {
		t.Helper()
		ctx, cancel := context.WithTimeout(context.Background(), 3*time.Second)
		defer cancel()
		canonicalMsgs := make([]*edgepb.CanonicalMessage, 0, len(msgs))
		for _, m := range msgs {
			canonicalMsgs = append(canonicalMsgs, &edgepb.CanonicalMessage{
				Role:   "user",
				Blocks: []*edgepb.ContentBlock{{Type: "text", Text: m}},
			})
		}
		var sb strings.Builder
		req := &edgepb.CanonicalRequest{
			RequestID:       fmt.Sprintf("req-%d", time.Now().UnixNano()),
			ConversationKey: convKey,
			Model:           "gpt-6.2-sol",
			Messages:        canonicalMsgs,
		}
		if err := eng.Infer(ctx, req, func(ev *edgepb.CanonicalEvent) error {
			if ev.EventType == edgepb.EventTextDelta {
				sb.WriteString(ev.Text)
			}
			return nil
		}); err != nil {
			t.Fatalf("Infer failed: %v", err)
		}
		return sb.String()
	}

	// 1. 启动时即开启 FastMode -> CLI 启动参数与 RPC 均携带 fast，热关闭后显式发送 null 覆盖
	fastSlot := config.SlotConfig{
		SlotID:     "codex-fast-test",
		EngineType: config.EngineCodexAppServer,
		CLIBinary:  selfBin,
		Models:     []string{"gpt-6.2-sol"},
		FastMode:   true,
		Enabled:    true,
	}
	engFast := New(fastSlot)
	defer engFast.Close()

	got1 := collectText(engFast, "conv-fast-1", "ECHO_SERVICE_TIER 1")
	if got1 != "cliFast=true threadTier=fast turnTier=fast" {
		t.Fatalf("unexpected initial fast tier state: %q", got1)
	}

	fastSlot.FastMode = false
	engFast.UpdateSlotConfig(fastSlot)
	// 同会话续接应通过 turn/start 的 serviceTier=null 覆盖
	got2 := collectText(engFast, "conv-fast-1", "ECHO_SERVICE_TIER 1", "ECHO_SERVICE_TIER 2")
	if got2 != "cliFast=true threadTier=fast turnTier=null" {
		t.Fatalf("unexpected hot-disabled incremental turn tier state: %q", got2)
	}
	// 新会话的 thread/start 与 turn/start 均应传 serviceTier=null 覆盖 CLI 默认
	got3 := collectText(engFast, "conv-fast-2", "ECHO_SERVICE_TIER 3")
	if got3 != "cliFast=true threadTier=null turnTier=null" {
		t.Fatalf("unexpected hot-disabled new thread tier state: %q", got3)
	}

	// 2. 默认关闭 FastMode -> 启动参数与 RPC 均不带 fast，热开启后立即生效
	stdSlot := config.SlotConfig{
		SlotID:     "codex-std-test",
		EngineType: config.EngineCodexAppServer,
		CLIBinary:  selfBin,
		Models:     []string{"gpt-6.2-sol"},
		FastMode:   false,
		Enabled:    true,
	}
	engStd := New(stdSlot)
	defer engStd.Close()

	gotStd1 := collectText(engStd, "conv-std-1", "ECHO_SERVICE_TIER 1")
	if gotStd1 != "cliFast=false threadTier=omitted turnTier=omitted" {
		t.Fatalf("unexpected standard tier state: %q", gotStd1)
	}

	stdSlot.FastMode = true
	engStd.UpdateSlotConfig(stdSlot)
	gotStd2 := collectText(engStd, "conv-std-1", "ECHO_SERVICE_TIER 1", "ECHO_SERVICE_TIER 2")
	if gotStd2 != "cliFast=false threadTier=omitted turnTier=fast" {
		t.Fatalf("unexpected hot-enabled incremental turn tier state: %q", gotStd2)
	}
}

func TestParseCodexRawServiceTier(t *testing.T) {
	cases := []struct {
		name string
		raw  string
		want string
	}{
		{name: "top_camel", raw: `{"serviceTier":"priority"}`, want: "priority"},
		{name: "top_snake", raw: `{"service_tier":"fast"}`, want: "fast"},
		{name: "nested_snake", raw: `{"response":{"service_tier":"default"}}`, want: "default"},
		{name: "nested_camel", raw: `{"response":{"serviceTier":"priority"}}`, want: "priority"},
		{name: "missing", raw: `{"model":"gpt-6.2-sol"}`, want: ""},
		{name: "invalid_json", raw: `{bad`, want: ""},
	}
	for _, tc := range cases {
		if got := parseCodexRawServiceTier(json.RawMessage(tc.raw)); got != tc.want {
			t.Fatalf("%s: got %q, want %q", tc.name, got, tc.want)
		}
	}
}

func TestCodexConcurrentDifferentSessions(t *testing.T) {
	eng := newTestCodexEngine(t)
	defer eng.Close()

	slowDone := make(chan error, 1)
	go func() {
		ctx, cancel := context.WithTimeout(context.Background(), 3*time.Second)
		defer cancel()
		slowDone <- eng.Infer(ctx, &edgepb.CanonicalRequest{
			RequestID:       "req-conc-slow",
			ConversationKey: "conv-session-A",
			Model:           "gpt-6.2-sol",
			Messages: []*edgepb.CanonicalMessage{
				{Role: "user", Blocks: []*edgepb.ContentBlock{{Type: "text", Text: "SLOW_TURN"}}},
			},
		}, func(ev *edgepb.CanonicalEvent) error { return nil })
	}()

	// 等待会话 A 进入执行后再并发发起会话 B
	time.Sleep(80 * time.Millisecond)

	startB := time.Now()
	ctxB, cancelB := context.WithTimeout(context.Background(), 2*time.Second)
	defer cancelB()
	var gotB strings.Builder
	if err := eng.Infer(ctxB, &edgepb.CanonicalRequest{
		RequestID:       "req-conc-fast",
		ConversationKey: "conv-session-B",
		Model:           "gpt-6.2-sol",
		Messages: []*edgepb.CanonicalMessage{
			{Role: "user", Blocks: []*edgepb.ContentBlock{{Type: "text", Text: "ECHO_SERVICE_TIER fast"}}},
		},
	}, func(ev *edgepb.CanonicalEvent) error {
		if ev.EventType == edgepb.EventTextDelta {
			gotB.WriteString(ev.Text)
		}
		return nil
	}); err != nil {
		t.Fatalf("session B Infer failed: %v", err)
	}
	elapsedB := time.Since(startB)
	if elapsedB > 300*time.Millisecond {
		t.Fatalf("expected different session B to run concurrently without waiting for 500ms session A, took %v", elapsedB)
	}
	if gotB.Len() == 0 {
		t.Fatalf("expected non-empty output from session B")
	}

	if err := <-slowDone; err != nil {
		t.Fatalf("session A Infer failed: %v", err)
	}
}

func TestCodexSameSessionLockRespectsContextCancel(t *testing.T) {
	eng := newTestCodexEngine(t)
	defer eng.Close()

	firstDone := make(chan error, 1)
	go func() {
		ctx, cancel := context.WithTimeout(context.Background(), 3*time.Second)
		defer cancel()
		firstDone <- eng.Infer(ctx, &edgepb.CanonicalRequest{
			RequestID:       "req-same-1",
			ConversationKey: "conv-same-1",
			Model:           "gpt-6.2-sol",
			Messages: []*edgepb.CanonicalMessage{
				{Role: "user", Blocks: []*edgepb.ContentBlock{{Type: "text", Text: "SLOW_TURN"}}},
			},
		}, func(ev *edgepb.CanonicalEvent) error { return nil })
	}()

	time.Sleep(80 * time.Millisecond)

	// 同会话并发第 2 个请求在等锁期间取消，应立即返回 context.DeadlineExceeded 而不被卡满 500ms
	start2 := time.Now()
	ctx2, cancel2 := context.WithTimeout(context.Background(), 80*time.Millisecond)
	defer cancel2()
	err2 := eng.Infer(ctx2, &edgepb.CanonicalRequest{
		RequestID:       "req-same-2",
		ConversationKey: "conv-same-1",
		Model:           "gpt-6.2-sol",
		Messages: []*edgepb.CanonicalMessage{
			{Role: "user", Blocks: []*edgepb.ContentBlock{{Type: "text", Text: "ECHO_SERVICE_TIER second"}}},
		},
	}, func(ev *edgepb.CanonicalEvent) error { return nil })
	elapsed2 := time.Since(start2)
	if err2 == nil {
		t.Fatalf("expected canceled waiting request to return error, got nil")
	}
	if elapsed2 > 250*time.Millisecond {
		t.Fatalf("expected waiting request to abort promptly on ctx cancel, took %v", elapsed2)
	}

	if err := <-firstDone; err != nil {
		t.Fatalf("first request failed: %v", err)
	}
	if eng.activeStreams.Load() != 0 {
		t.Fatalf("expected activeStreams=0 after completion, got %d", eng.activeStreams.Load())
	}
}

func TestCodexStderrResponsesRetryCapacityAbortsImmediately(t *testing.T) {
	eng := newTestCodexEngine(t)
	defer eng.Close()

	ctx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
	defer cancel()

	start := time.Now()
	var errEv *edgepb.CanonicalEvent
	if err := eng.Infer(ctx, &edgepb.CanonicalRequest{
		RequestID:       "req-stderr-cap",
		ConversationKey: "conv-stderr-cap",
		Model:           "gpt-6.2-sol",
		Messages: []*edgepb.CanonicalMessage{
			{Role: "user", Blocks: []*edgepb.ContentBlock{{Type: "text", Text: "STDERR_CAPACITY_RETRY"}}},
		},
	}, func(ev *edgepb.CanonicalEvent) error {
		if ev.EventType == edgepb.EventError {
			errEv = ev
		}
		return nil
	}); err != nil {
		t.Fatalf("Infer returned unexpected error: %v", err)
	}
	if time.Since(start) > 1*time.Second {
		t.Fatalf("expected immediate abort on stderr responses_retry capacity warning, took %v", time.Since(start))
	}
	if errEv == nil || errEv.Error == nil {
		t.Fatalf("expected EventError on stderr capacity retry, got nil")
	}
	if errEv.Error.HTTPStatus != 503 || errEv.Error.Code != "overloaded_error" || !strings.Contains(errEv.Error.Message, "Selected model is at capacity") {
		t.Fatalf("unexpected error detail: %+v", errEv.Error)
	}
}

func TestCodexReplayHistoryImagesFlexibleBase64AndTempCleanup(t *testing.T) {
	eng := New(config.SlotConfig{SlotID: "codex-img-edge", EngineType: config.EngineCodexAppServer})
	// "RIFF\x00\x00\x00\x00WEBP" 的 base64（合法 WebP 文件头，且人为加入换行与去掉 '=' 填充）
	webpB64 := "UklGRgAAAABXRUJQ\r\n"
	pngB64 := "iVBORw0KGgoAAAANSUhEUgAAAAEAAAABCAYAAAAfFcSJAAAADUlEQVR42mNk+M9QDwADhgGAWjR9awAAAABJRU5ErkJggg=="

	req := &edgepb.CanonicalRequest{
		RequestID: "../../evil/req:1",
		Messages: []*edgepb.CanonicalMessage{
			{
				Role: "user",
				Blocks: []*edgepb.ContentBlock{
					{Type: "text", Text: "first"},
					{Type: "image", DataOrURL: "https://example.com/history.png"},
				},
			},
			{Role: "assistant", Blocks: []*edgepb.ContentBlock{{Type: "text", Text: "reply"}}},
			{
				Role: "user",
				Blocks: []*edgepb.ContentBlock{
					{Type: "image", DataOrURL: "data:image/webp;base64," + strings.TrimRight(webpB64, "=")},
				},
			},
			{
				Role: "user",
				Blocks: []*edgepb.ContentBlock{
					{Type: "text", Text: "compare"},
					{Type: "image", MediaType: "image/jpeg", DataOrURL: pngB64[:10] + "\n" + pngB64[10:]},
				},
			},
		},
	}

	// 1. 全量重放场景：应保留历史 URL + WebP(.webp) + PNG(.png) 且路径安全可清理
	inputs, tmpFiles, err := eng.buildTurnInputsWithReplay(req, "ignored on full replay", true)
	if err != nil {
		t.Fatalf("buildTurnInputsWithReplay(full=true) failed: %v", err)
	}
	defer func() {
		for _, f := range tmpFiles {
			_ = os.Remove(f)
		}
	}()
	if len(tmpFiles) != 2 {
		t.Fatalf("expected 2 temp files, got %v", tmpFiles)
	}
	if !strings.HasSuffix(tmpFiles[0], ".webp") || !strings.HasSuffix(tmpFiles[1], ".png") {
		t.Fatalf("unexpected temp file extensions (expected .webp and .png): %v", tmpFiles)
	}
	if strings.Contains(tmpFiles[0], "..") {
		t.Fatalf("unsafe temp path generated from RequestID: %s", tmpFiles[0])
	}
	var imgURLs, localPaths []string
	for _, item := range inputs {
		switch item["type"] {
		case "image":
			imgURLs = append(imgURLs, item["url"].(string))
		case "localImage":
			localPaths = append(localPaths, item["path"].(string))
		}
	}
	if len(imgURLs) != 1 || imgURLs[0] != "https://example.com/history.png" || len(localPaths) != 2 {
		t.Fatalf("unexpected replay inputs: %+v", inputs)
	}

	// 2. 增量场景：同一 assistant 后两条连续 user 消息图片都要提取出来
	incInputs, incTmpFiles, err := eng.buildTurnInputsWithReplay(req, "compare", false)
	if err != nil {
		t.Fatalf("buildTurnInputsWithReplay(full=false) failed: %v", err)
	}
	for _, f := range incTmpFiles {
		_ = os.Remove(f)
	}
	if len(incTmpFiles) != 2 || len(incInputs) != 3 {
		t.Fatalf("expected 1 text + 2 incremental localImage inputs, got inputs=%+v tmp=%v", incInputs, incTmpFiles)
	}

	// 3. 失败场景：同一轮第二张图片解码失败时必须显式报错且不能遗留第一张创建的临时文件
	beforeMatches, _ := os.ReadDir(os.TempDir())
	beforeCount := 0
	for _, e := range beforeMatches {
		if strings.HasPrefix(e.Name(), "td-codex-img-badclean-") {
			beforeCount++
		}
	}
	badReq := &edgepb.CanonicalRequest{
		RequestID: "badclean",
		Messages: []*edgepb.CanonicalMessage{
			{
				Role: "user",
				Blocks: []*edgepb.ContentBlock{
					{Type: "image", MediaType: "image/png", DataOrURL: pngB64},
					{Type: "image", MediaType: "image/png", DataOrURL: "!!!broken_b64!!!"},
				},
			},
		},
	}
	if _, _, err := eng.buildTurnInputsWithReplay(badReq, "test", false); err == nil {
		t.Fatalf("expected error on broken base64")
	}
	afterMatches, _ := os.ReadDir(os.TempDir())
	for _, e := range afterMatches {
		if strings.HasPrefix(e.Name(), "td-codex-img-badclean-") {
			_ = os.Remove(os.TempDir() + string(os.PathSeparator) + e.Name())
			t.Fatalf("expected temp file %s to be cleaned up on error", e.Name())
		}
	}
	_ = beforeCount
}

func TestCodexSuspendedToolWaitsForLateRawResponseUsage(t *testing.T) {
	eng := New(config.SlotConfig{
		SlotID:     "codex-tool-usage-slot",
		EngineType: config.EngineCodexAppServer,
		Models:     []string{"gpt-6.2-astra"},
		Enabled:    true,
	})
	eng.SetTimers(15*time.Millisecond, 5*time.Second)
	eng.SetToolUsageWait(600 * time.Millisecond)

	sess := &codexSession{
		convKey:     "conv-late-usage",
		threadID:    "thr-1",
		pendingTool: make(map[string]*pendingToolCall),
	}
	var mu sync.Mutex
	var finishEv *edgepb.CanonicalEvent
	round := &turnRound{
		slotID:       "codex-tool-usage-slot",
		turnID:       "turn-late-1",
		requestID:    "req-late-1",
		model:        "gpt-6.2-astra",
		startedAt:    time.Now(),
		session:      sess,
		stopFilter:   engine.NewStopSequenceFilter(nil),
		usageWait:    eng.toolUsageWaitSnapshot(),
		usageReadyCh: make(chan struct{}),
		abortCh:      make(chan struct{}),
		doneCh:       make(chan error, 1),
		emit: func(ev *edgepb.CanonicalEvent) error {
			if ev.EventType == edgepb.EventFinish {
				mu.Lock()
				finishEv = ev
				mu.Unlock()
			}
			return nil
		},
	}

	start := time.Now()
	// 1. 先收到 item/tool/call（触发 15ms debounceTimer）
	eng.onDynamicToolCall(round, "rpc-1", "turn-late-1", "call-1", "exec", "", json.RawMessage(`{"cmd":"ls"}`))

	// 2. 模拟 rawResponse/completed 在 60ms 后到达（晚于 15ms debounce，但在 600ms 等待窗口内）
	go func() {
		time.Sleep(60 * time.Millisecond)
		round.handleNotification(eng, rpcMessage{
			Method: "rawResponse/completed",
			Params: json.RawMessage(`{
				"turnId":"turn-late-1",
				"model":"gpt-6.2-astra",
				"usage":{
					"inputTokens":122972,
					"cachedInputTokens":119296,
					"outputTokens":159,
					"reasoningOutputTokens":12
				}
			}`),
		})
	}()

	select {
	case err := <-round.doneCh:
		if err != nil {
			t.Fatalf("unexpected round error: %v", err)
		}
	case <-time.After(1 * time.Second):
		t.Fatal("timed out waiting for suspended tool flush")
	}
	elapsed := time.Since(start)
	if elapsed >= 400*time.Millisecond {
		t.Fatalf("expected immediate wakeup after rawResponse/completed, elapsed=%v", elapsed)
	}

	mu.Lock()
	ev := finishEv
	mu.Unlock()
	if ev == nil || ev.Usage == nil {
		t.Fatalf("expected finish event with usage, got %+v", ev)
	}
	if !ev.Usage.UsageAvailable || !ev.Usage.IsSuspendedToolTurn {
		t.Fatalf("expected UsageAvailable=true and IsSuspendedToolTurn=true, got %+v", ev.Usage)
	}
	if ev.Usage.UncachedInputTokens != 3676 || ev.Usage.CacheReadTokens != 119296 || ev.Usage.OutputTokens != 159 || ev.Usage.ReasoningTokens != 12 {
		t.Fatalf("unexpected usage values: %+v", ev.Usage)
	}
}

func TestCodexSuspendedToolUsageWaitTimeoutFallsBackUnavailable(t *testing.T) {
	eng := New(config.SlotConfig{
		SlotID:     "codex-tool-timeout-slot",
		EngineType: config.EngineCodexAppServer,
		Models:     []string{"gpt-6.2-astra"},
		Enabled:    true,
	})
	eng.SetTimers(10*time.Millisecond, 5*time.Second)
	eng.SetToolUsageWait(40 * time.Millisecond)

	sess := &codexSession{
		convKey:     "conv-timeout",
		threadID:    "thr-2",
		pendingTool: make(map[string]*pendingToolCall),
	}
	var finishEv *edgepb.CanonicalEvent
	round := &turnRound{
		slotID:       "codex-tool-timeout-slot",
		turnID:       "turn-timeout-1",
		requestID:    "req-timeout-1",
		model:        "gpt-6.2-astra",
		startedAt:    time.Now(),
		session:      sess,
		stopFilter:   engine.NewStopSequenceFilter(nil),
		usageWait:    eng.toolUsageWaitSnapshot(),
		usageReadyCh: make(chan struct{}),
		abortCh:      make(chan struct{}),
		doneCh:       make(chan error, 1),
		emit: func(ev *edgepb.CanonicalEvent) error {
			if ev.EventType == edgepb.EventFinish {
				finishEv = ev
			}
			return nil
		},
	}

	eng.onDynamicToolCall(round, "rpc-2", "turn-timeout-1", "call-2", "exec", "", json.RawMessage(`{"cmd":"pwd"}`))

	select {
	case err := <-round.doneCh:
		if err != nil {
			t.Fatalf("unexpected round error: %v", err)
		}
	case <-time.After(1 * time.Second):
		t.Fatal("timed out waiting for timeout fallback flush")
	}

	if finishEv == nil || finishEv.Usage == nil {
		t.Fatalf("expected finish event, got %+v", finishEv)
	}
	if finishEv.Usage.UsageAvailable || !finishEv.Usage.IsSuspendedToolTurn {
		t.Fatalf("expected UsageAvailable=false and IsSuspendedToolTurn=true, got %+v", finishEv.Usage)
	}
}

func TestCodexEngineCallRPCAuthSyncAndRateLimitsNotification(t *testing.T) {
	t.Setenv("GO_WANT_MOCK_CODEX", "1")
	selfBin, err := os.Executable()
	if err != nil {
		t.Fatalf("os.Executable failed: %v", err)
	}

	slotHome := t.TempDir()
	codexDir := slotHome + "/.codex"
	if err := os.MkdirAll(codexDir, 0o700); err != nil {
		t.Fatal(err)
	}
	authPath := codexDir + "/auth.json"
	if err := os.WriteFile(authPath, []byte(`{"auth_mode":"chatgpt","tokens":{"access_token":"at-old","refresh_token":"rt-old"}}`), 0o600); err != nil {
		t.Fatal(err)
	}

	eng := New(config.SlotConfig{
		SlotID:     "codex-rpc-sync-slot",
		EngineType: config.EngineCodexAppServer,
		HomeDir:    slotHome,
		CLIBinary:  selfBin,
		Models:     []string{"gpt-5.3-codex"},
		Enabled:    true,
	})
	defer eng.Close()

	notifCh := make(chan string, 1)
	eng.SetOnRateLimitsUpdated(func(slotID string, rawParams json.RawMessage) {
		select {
		case notifCh <- slotID + ":" + string(rawParams):
		default:
		}
	})

	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()

	// 1. CallRPC("account/read") 触发冷启动、续期 auth.json 并自动原子回写到 slotHome/.codex/auth.json
	accRaw, err := eng.CallRPC(ctx, "account/read", map[string]any{"refreshToken": false})
	if err != nil || !strings.Contains(string(accRaw), "rpc@example.com") {
		t.Fatalf("CallRPC account/read failed: err=%v raw=%s", err, string(accRaw))
	}
	syncedBytes, err := os.ReadFile(authPath)
	if err != nil || !strings.Contains(string(syncedBytes), "rt-rotated") {
		t.Fatalf("expected refreshed auth.json synced back to slotHome, got err=%v body=%s", err, string(syncedBytes))
	}

	// 2. CallRPC("account/rateLimits/read", nil) 省略 params 并触发被动 account/rateLimits/updated 回调
	limRaw, err := eng.CallRPC(ctx, "account/rateLimits/read", nil)
	if err != nil || !strings.Contains(string(limRaw), `"usedPercent":33`) {
		t.Fatalf("CallRPC account/rateLimits/read failed: err=%v raw=%s", err, string(limRaw))
	}
	select {
	case got := <-notifCh:
		if !strings.HasPrefix(got, "codex-rpc-sync-slot:") || !strings.Contains(got, `"usedPercent":33`) {
			t.Fatalf("unexpected rateLimits notification: %s", got)
		}
	case <-time.After(2 * time.Second):
		t.Fatal("timed out waiting for account/rateLimits/updated callback")
	}

	// 3. 若外部重新登录覆盖了 slotHome/.codex/auth.json，引擎关闭回写不得覆盖外部新凭据
	externalAuth := `{"auth_mode":"chatgpt","tokens":{"access_token":"at-external-new","refresh_token":"rt-external-new"}}`
	if err := os.WriteFile(authPath, []byte(externalAuth), 0o600); err != nil {
		t.Fatal(err)
	}
	_ = os.WriteFile(eng.codexHomeDir+"/auth.json", []byte(`{"auth_mode":"chatgpt","tokens":{"access_token":"at-stale","refresh_token":"rt-stale"}}`), 0o600)
	_ = eng.Close()

	afterClose, err := os.ReadFile(authPath)
	if err != nil || !strings.Contains(string(afterClose), "rt-external-new") {
		t.Fatalf("expected external auth.json preserved after Close(), got err=%v body=%s", err, string(afterClose))
	}
}

func TestCodexEngineAutoReloadsOnExternalReloginAndProxyChange(t *testing.T) {
	t.Setenv("GO_WANT_MOCK_CODEX", "1")
	selfBin, err := os.Executable()
	if err != nil {
		t.Fatalf("os.Executable failed: %v", err)
	}

	slotHome := t.TempDir()
	codexDir := slotHome + "/.codex"
	if err := os.MkdirAll(codexDir, 0o700); err != nil {
		t.Fatal(err)
	}
	authPath := codexDir + "/auth.json"
	if err := os.WriteFile(authPath, []byte(`{"auth_mode":"chatgpt","tokens":{"access_token":"at-0930","refresh_token":"rt-revoked-0930"}}`), 0o600); err != nil {
		t.Fatal(err)
	}

	slot := config.SlotConfig{
		SlotID:     "codex-relogin-hot-slot",
		EngineType: config.EngineCodexAppServer,
		HomeDir:    slotHome,
		CLIBinary:  selfBin,
		Models:     []string{"gpt-5.3-codex"},
		Enabled:    true,
	}
	eng := New(slot)
	defer eng.Close()

	inferAuthEcho := func(reqID string) string {
		t.Helper()
		ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
		defer cancel()
		var out strings.Builder
		err := eng.Infer(ctx, &edgepb.CanonicalRequest{
			RequestID:       reqID,
			ConversationKey: "conv-" + reqID,
			Model:           "gpt-5.3-codex",
			Messages: []*edgepb.CanonicalMessage{
				{Role: "user", Blocks: []*edgepb.ContentBlock{{Type: "text", Text: "ECHO_AUTH_TOKEN"}}},
			},
		}, func(ev *edgepb.CanonicalEvent) error {
			if ev.EventType == edgepb.EventTextDelta {
				out.WriteString(ev.Text)
			}
			return nil
		})
		if err != nil {
			t.Fatalf("Infer(%s) failed: %v", reqID, err)
		}
		return out.String()
	}

	// 1. 初始进程启动并持有 09:30 的旧 refresh token
	got1 := inferAuthEcho("req-1")
	if !strings.Contains(got1, "rt=rt-revoked-0930") {
		t.Fatalf("expected initial token rt-revoked-0930, got %q", got1)
	}

	// 2. 模拟设备码重新登录写入 10:23 新凭据，并调用 ReloadCredentials(ctx, true) 立即热重载
	if err := os.WriteFile(authPath, []byte(`{"auth_mode":"chatgpt","tokens":{"access_token":"at-1023","refresh_token":"rt-fresh-1023"}}`), 0o600); err != nil {
		t.Fatal(err)
	}
	reloaded, err := eng.ReloadCredentials(context.Background(), true)
	if err != nil || !reloaded {
		t.Fatalf("ReloadCredentials failed: reloaded=%v err=%v", reloaded, err)
	}
	// 确认旧沙箱凭据没有反写覆盖新凭据
	if b, err := os.ReadFile(authPath); err != nil || !strings.Contains(string(b), "rt-fresh-1023") {
		t.Fatalf("expected slotHome auth.json kept fresh after reload, got err=%v body=%s", err, string(b))
	}
	got2 := inferAuthEcho("req-2")
	if !strings.Contains(got2, "rt=rt-fresh-1023") {
		t.Fatalf("expected reloaded process to use rt-fresh-1023 immediately, got %q", got2)
	}

	// 3. 模拟外部 SSH 重新登录写入 11:00 新凭据（未显式调用 ReloadCredentials），下一次推理应自动检测变更并热重启
	if err := os.WriteFile(authPath, []byte(`{"auth_mode":"chatgpt","tokens":{"access_token":"at-1100","refresh_token":"rt-fresh-1100"}}`), 0o600); err != nil {
		t.Fatal(err)
	}
	got3 := inferAuthEcho("req-3")
	if !strings.Contains(got3, "rt=rt-fresh-1100") {
		t.Fatalf("expected automatic hot-reload on external auth.json change, got %q", got3)
	}

	// 4. 修改槽位 ProxyURL 后，下一次推理应自动按新代理重启常驻进程
	slot.ProxyURL = "http://127.0.0.1:17890"
	eng.UpdateSlotConfig(slot)
	got4 := inferAuthEcho("req-4")
	if !strings.Contains(got4, "proxy=http://127.0.0.1:17890") {
		t.Fatalf("expected updated proxy reflected after UpdateSlotConfig, got %q", got4)
	}
}

func TestCodexStripsOrphanEscalationJustification(t *testing.T) {
	eng := New(config.SlotConfig{
		SlotID:     "codex-esc-test",
		EngineType: config.EngineCodexAppServer,
		HomeDir:    t.TempDir(),
		Enabled:    true,
	})
	eng.mu.Lock()
	eng.toolBatchDebounce = 10 * time.Millisecond
	eng.mu.Unlock()
	defer eng.Close()

	writeSchema := `{
		"type": "object",
		"required": ["file_path", "content"],
		"properties": {
			"file_path": {"type": "string"},
			"content": {"type": "string"},
			"sandbox_permissions": {"type": "string", "enum": ["workspace-write", "danger-full-access"]},
			"justification": {"type": "string", "description": "Required with sandbox_permissions: explain why."}
		}
	}`
	sess := &codexSession{
		convKey:      "conv-codex-esc",
		clientHint:   "/workspace/app",
		currentTools: []*edgepb.ToolDef{{Name: "write", InputSchemaJSON: writeSchema}},
		pendingTool:  make(map[string]*pendingToolCall),
	}
	defer eng.abortPendingTools(sess)

	var mu sync.Mutex
	var gotArgs string
	round := &turnRound{
		slotID:       "codex-esc-test",
		requestID:    "req-codex-esc",
		model:        "gpt-6.2-sol",
		session:      sess,
		stopFilter:   engine.NewStopSequenceFilter(nil),
		usageWait:    0,
		usageReadyCh: make(chan struct{}),
		abortCh:      make(chan struct{}),
		doneCh:       make(chan error, 1),
		emit: func(ev *edgepb.CanonicalEvent) error {
			if ev.EventType == edgepb.EventToolCallArgsDelta {
				mu.Lock()
				gotArgs += ev.ArgsJSONChunk
				mu.Unlock()
			}
			return nil
		},
	}

	eng.onDynamicToolCall(
		round,
		1,
		"turn-esc-1",
		"call-esc-1",
		"write",
		"",
		json.RawMessage(`{"file_path":"out.txt","content":"hi","justification":"Writing output file"}`),
	)

	select {
	case err := <-round.doneCh:
		if err != nil {
			t.Fatalf("round failed: %v", err)
		}
	case <-time.After(2 * time.Second):
		t.Fatal("timed out waiting for codex dynamic tool flush")
	}

	mu.Lock()
	out := gotArgs
	mu.Unlock()
	if strings.Contains(out, "justification") || !strings.Contains(out, `"file_path":"out.txt"`) {
		t.Fatalf("expected orphan justification stripped in codex dynamic tool output, got %s", out)
	}
}

func TestCodexProxyReloadPreservesRotatedRTAndColdBootRescuesSandbox(t *testing.T) {
	t.Setenv("GO_WANT_MOCK_CODEX", "1")
	selfBin, err := os.Executable()
	if err != nil {
		t.Fatalf("os.Executable failed: %v", err)
	}

	slotID := fmt.Sprintf("codex-rt-preserve-%d", time.Now().UnixNano())
	slotHome := t.TempDir()
	codexDir := filepath.Join(slotHome, ".codex")
	if err := os.MkdirAll(codexDir, 0o700); err != nil {
		t.Fatal(err)
	}
	authPath := filepath.Join(codexDir, "auth.json")
	if err := os.WriteFile(authPath, []byte(`{"auth_mode":"chatgpt","tokens":{"access_token":"at-init","refresh_token":"rt-initial-001","account_id":"acc-silent-1"},"last_refresh":"2026-12-01T00:00:00Z"}`), 0o600); err != nil {
		t.Fatal(err)
	}

	slot := config.SlotConfig{
		SlotID:     slotID,
		EngineType: config.EngineCodexAppServer,
		HomeDir:    slotHome,
		CLIBinary:  selfBin,
		Models:     []string{"gpt-5.3-codex"},
		Enabled:    true,
	}
	eng := New(slot)
	defer eng.Close()

	runInfer := func(prompt string) string {
		t.Helper()
		ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
		defer cancel()
		var out strings.Builder
		err := eng.Infer(ctx, &edgepb.CanonicalRequest{
			RequestID:       "req-" + prompt,
			ConversationKey: "conv-" + prompt,
			Model:           "gpt-5.3-codex",
			Messages: []*edgepb.CanonicalMessage{
				{Role: "user", Blocks: []*edgepb.ContentBlock{{Type: "text", Text: prompt}}},
			},
		}, func(ev *edgepb.CanonicalEvent) error {
			if ev.EventType == edgepb.EventTextDelta {
				out.WriteString(ev.Text)
			}
			return nil
		})
		if err != nil {
			t.Fatalf("Infer(%s) failed: %v", prompt, err)
		}
		return out.String()
	}

	// 1. 推理过程中静默轮换 auth.json（无 account/updated 通知），Infer 结束后应立即同步回 slotHome
	runInfer("ROTATE_AUTH_SILENTLY")
	if raw, err := os.ReadFile(authPath); err != nil || !strings.Contains(string(raw), "rt-rotated-in-turn") {
		t.Fatalf("expected silent turn RT rotation synced back to slotHome, got err=%v body=%s", err, string(raw))
	}

	// 2. 热切换代理并触发 ReloadCredentials(force=true)：不得丢失或回滚沙箱中刚轮换的新 RT
	slot.ProxyURL = "http://127.0.0.1:19999"
	eng.UpdateSlotConfig(slot)
	if reloaded, err := eng.ReloadCredentials(context.Background(), true); err != nil || !reloaded {
		t.Fatalf("ReloadCredentials(proxy change) failed: reloaded=%v err=%v", reloaded, err)
	}
	got := runInfer("ECHO_AUTH_TOKEN")
	if !strings.Contains(got, "rt=rt-rotated-in-turn") || !strings.Contains(got, "proxy=http://127.0.0.1:19999") {
		t.Fatalf("expected rotated RT and updated proxy preserved across reload, got %q", got)
	}
	_ = eng.Close()

	// 3. 模拟从旧版崩溃/升级重启冷启动：持久目录停留在较旧 last_refresh，而沙箱保留着同账号更新的 last_refresh -> 启动时自动抢救回持久目录
	rescueSlotID := fmt.Sprintf("codex-rescue-%d", time.Now().UnixNano())
	rescueHome := t.TempDir()
	rescueCodexDir := filepath.Join(rescueHome, ".codex")
	if err := os.MkdirAll(rescueCodexDir, 0o700); err != nil {
		t.Fatal(err)
	}
	rescueAuthPath := filepath.Join(rescueCodexDir, "auth.json")
	if err := os.WriteFile(rescueAuthPath, []byte(`{"auth_mode":"chatgpt","tokens":{"access_token":"at-stale","refresh_token":"rt-stale-pre-upgrade","account_id":"acc-rescue-1"},"last_refresh":"2026-12-01T10:00:00Z"}`), 0o600); err != nil {
		t.Fatal(err)
	}
	rescueEng := New(config.SlotConfig{
		SlotID:     rescueSlotID,
		EngineType: config.EngineCodexAppServer,
		HomeDir:    rescueHome,
		CLIBinary:  selfBin,
		Models:     []string{"gpt-5.3-codex"},
		Enabled:    true,
	})
	defer rescueEng.Close()
	defer os.RemoveAll(filepath.Dir(rescueEng.codexHomeDir))

	if err := os.MkdirAll(rescueEng.codexHomeDir, 0o700); err != nil {
		t.Fatal(err)
	}
	sandboxAuth := filepath.Join(rescueEng.codexHomeDir, "auth.json")
	if err := os.WriteFile(sandboxAuth, []byte(`{"auth_mode":"chatgpt","tokens":{"access_token":"at-newer","refresh_token":"rt-rescued-newer","account_id":"acc-rescue-1"},"last_refresh":"2026-12-03T10:00:00Z"}`), 0o600); err != nil {
		t.Fatal(err)
	}
	// 确保沙箱文件 mtime 不早于源目录
	now := time.Now()
	_ = os.Chtimes(rescueAuthPath, now.Add(-time.Hour), now.Add(-time.Hour))
	_ = os.Chtimes(sandboxAuth, now, now)

	var outRescue strings.Builder
	if err := rescueEng.Infer(context.Background(), &edgepb.CanonicalRequest{
		RequestID:       "req-rescue",
		ConversationKey: "conv-rescue",
		Model:           "gpt-5.3-codex",
		Messages: []*edgepb.CanonicalMessage{
			{Role: "user", Blocks: []*edgepb.ContentBlock{{Type: "text", Text: "ECHO_AUTH_TOKEN"}}},
		},
	}, func(ev *edgepb.CanonicalEvent) error {
		if ev.EventType == edgepb.EventTextDelta {
			outRescue.WriteString(ev.Text)
		}
		return nil
	}); err != nil {
		t.Fatalf("rescue Infer failed: %v", err)
	}
	if !strings.Contains(outRescue.String(), "rt=rt-rescued-newer") {
		t.Fatalf("expected rescued newer RT from sandbox on cold boot, got %q", outRescue.String())
	}
	if raw, err := os.ReadFile(rescueAuthPath); err != nil || !strings.Contains(string(raw), "rt-rescued-newer") {
		t.Fatalf("expected rescued newer RT persisted back to slotHome, got err=%v body=%s", err, string(raw))
	}
}

func TestCodexColdStartMultiTurnReplaysFullHistory(t *testing.T) {
	eng := newTestCodexEngine(t)
	defer eng.Close()

	ctx := context.Background()
	if err := eng.Start(ctx); err != nil {
		t.Fatalf("Start failed: %v", err)
	}

	// 模拟冷启动/重启/切槽后的多轮会话首跳（MatchNew, session==nil）：必须回放完整前序历史，不能只发最后一条“修复”
	req1 := &edgepb.CanonicalRequest{
		RequestID:       "req-cold-multi-1",
		ConversationKey: "conv-cold-multi-1",
		Model:           "gpt-6.2-sol",
		Messages: []*edgepb.CanonicalMessage{
			{Role: "user", Blocks: []*edgepb.ContentBlock{{Type: "text", Text: "排查 5027833 日志和 1004159 失败原因"}}},
			{Role: "assistant", Blocks: []*edgepb.ContentBlock{{Type: "text", Text: "已排查完成，发现两处代码问题需要修复。"}}},
			{Role: "user", Blocks: []*edgepb.ContentBlock{{Type: "text", Text: "修复"}}},
		},
	}
	var text1 string
	if err := eng.Infer(ctx, req1, func(ev *edgepb.CanonicalEvent) error {
		if ev.EventType == edgepb.EventTextDelta {
			text1 += ev.Text
		}
		return nil
	}); err != nil {
		t.Fatalf("Cold-start multi-turn Infer failed: %v", err)
	}
	for _, want := range []string{
		"[thread_1]",
		"[Conversation History Replay]",
		"排查 5027833",
		"已排查完成，发现两处代码问题需要修复。",
		"修复",
	} {
		if !strings.Contains(text1, want) {
			t.Fatalf("expected cold-start Codex replay to contain %q, got: %s", want, text1)
		}
	}

	// 紧接着下一轮 incremental_turn 必须复用同一个 thread_1，且仅发增量消息
	req2 := &edgepb.CanonicalRequest{
		RequestID:       "req-cold-multi-2",
		ConversationKey: "conv-cold-multi-1",
		Model:           "gpt-6.2-sol",
		Messages: append(req1.Messages,
			&edgepb.CanonicalMessage{Role: "assistant", Blocks: []*edgepb.ContentBlock{{Type: "text", Text: "已修复两处代码"}}},
			&edgepb.CanonicalMessage{Role: "user", Blocks: []*edgepb.ContentBlock{{Type: "text", Text: "跑一下单测"}}},
		),
	}
	var text2 string
	if err := eng.Infer(ctx, req2, func(ev *edgepb.CanonicalEvent) error {
		if ev.EventType == edgepb.EventTextDelta {
			text2 += ev.Text
		}
		return nil
	}); err != nil {
		t.Fatalf("Incremental turn after cold replay failed: %v", err)
	}
	if !strings.Contains(text2, "[thread_1] Echo: 跑一下单测") {
		t.Fatalf("expected incremental_turn to reuse thread_1 with delta only, got: %s", text2)
	}
}
