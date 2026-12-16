package antigravity

import (
	"bufio"
	"bytes"
	"context"
	"encoding/base64"
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/codefarmer4GDP/tokendos-worker/internal/config"
	"github.com/codefarmer4GDP/tokendos-worker/internal/engine"
	edgepb "github.com/codefarmer4GDP/tokendos-worker/internal/proto"
	tdruntime "github.com/codefarmer4GDP/tokendos-worker/internal/runtime"
)

// TestMain 当 GO_WANT_MOCK_AGY=1 时，将测试二进制自身作为 mock agy（支持 stream-json 与 acp 两种子命令模式）
func TestMain(m *testing.M) {
	if os.Getenv("GO_WANT_MOCK_AGY") == "1" {
		if len(os.Args) > 1 && os.Args[1] == "acp" {
			runMockAgyACP()
		} else {
			runMockAgyStreamJSON()
		}
		os.Exit(0)
	}
	os.Exit(m.Run())
}

func appendMockRecord(line string) {
	p := strings.TrimSpace(os.Getenv("MOCK_AGY_RECORD_FILE"))
	if p == "" {
		return
	}
	f, err := os.OpenFile(p, os.O_CREATE|os.O_WRONLY|os.O_APPEND, 0o644)
	if err != nil {
		return
	}
	defer f.Close()
	_, _ = f.WriteString(line + "\n")
}

func runMockAgyStreamJSON() {
	appendMockRecord(fmt.Sprintf("MODE=stream-json PID=%d", os.Getpid()))
	fmt.Println(`{"event":"init","conversation_id":"conv-sj-1","init":{"model":"gemini-4-neon-high"}}`)

	scanner := bufio.NewScanner(os.Stdin)
	scanner.Buffer(make([]byte, 0, 64*1024), 4*1024*1024)
	for scanner.Scan() {
		txt := strings.TrimSpace(scanner.Text())
		if txt == "" {
			continue
		}
		appendMockRecord("SJ_IN:" + txt)
		fmt.Println(`{"event":"step_update","step_update":{"conversation_id":"conv-sj-1","step_index":1,"state":"DONE","step_type":"agent_response","text_delta":"SJ_TEXT_OK"}}`)
		fmt.Println(`{"event":"result","result":{"conversation_id":"conv-sj-1","status":"SUCCESS","response":"SJ_TEXT_OK","usage":{"input_tokens":100,"output_tokens":10,"cache_read_tokens":20,"total_tokens":110}}}`)
	}
}

func runMockAgyACP() {
	appendMockRecord(fmt.Sprintf("MODE=acp PID=%d", os.Getpid()))
	scenario := strings.TrimSpace(os.Getenv("MOCK_AGY_SCENARIO"))

	scanner := bufio.NewScanner(os.Stdin)
	scanner.Buffer(make([]byte, 0, 64*1024), 16*1024*1024)

	writeLine := func(v any) {
		b, _ := json.Marshal(v)
		fmt.Println(string(b))
	}

	var mcpURL string
	var serverReqSeq int64
	const sessionID = "acp-sess-mock-1"
	curModel := "gemini-3.1-pro-low"

	for scanner.Scan() {
		line := strings.TrimSpace(scanner.Text())
		if line == "" {
			continue
		}
		var req struct {
			JSONRPC string          `json:"jsonrpc"`
			ID      any             `json:"id"`
			Method  string          `json:"method"`
			Params  json.RawMessage `json:"params"`
		}
		if err := json.Unmarshal([]byte(line), &req); err != nil {
			continue
		}

		switch req.Method {
		case "initialize":
			writeLine(map[string]any{
				"jsonrpc": "2.0",
				"id":      req.ID,
				"result": map[string]any{
					"protocolVersion": 1,
					"agentCapabilities": map[string]any{
						"promptCapabilities": map[string]any{"image": true},
						"_meta":              map[string]any{"antigravity": map[string]any{"systemPrompt": map[string]any{"append": true}}},
					},
				},
			})

		case "authenticate":
			writeLine(map[string]any{"jsonrpc": "2.0", "id": req.ID, "result": map[string]any{}})

		case "session/new":
			var p struct {
				MCPServers []struct {
					Name string `json:"name"`
					URL  string `json:"url"`
				} `json:"mcpServers"`
				Meta map[string]any `json:"_meta"`
			}
			_ = json.Unmarshal(req.Params, &p)
			if len(p.MCPServers) > 0 {
				mcpURL = p.MCPServers[0].URL
			}
			appendMockRecord(fmt.Sprintf("ACP_NEW mcp=%s meta=%s", mcpURL, string(req.Params)))

			availModels := []map[string]string{
				{"modelId": "gemini-4-neon-high", "name": "Gemini 4 Neon (High)"},
				{"modelId": "gemini-4-neon-xhigh", "name": "Gemini 4 Neon (XHigh)"},
				{"modelId": "gemini-4-argon-high", "name": "Gemini 4 Argon (High)"},
				{"modelId": "gemini-3.8-flash-high", "name": "Gemini 3.8 Flash (High)"},
			}
			if scenario == "stale_429_then_ok" {
				// session/new 阶段即模拟历史 429 日志已存在于 acp-server-*.log，验证本轮从 EOF cursor 起读不会误杀
				if home := strings.TrimSpace(os.Getenv("HOME")); home != "" {
					logDir := filepath.Join(home, ".gemini", "antigravity-cli", "log")
					_ = os.MkdirAll(logDir, 0o755)
					logFile := filepath.Join(logDir, fmt.Sprintf("acp-server-20261215_115900-%d.log", os.Getpid()))
					_ = os.WriteFile(logFile, []byte("2026/12/15 11:59:00 transport error (ResourceExhausted, HTTP 429): RESOURCE_EXHAUSTED (code 429); retrying in 4s (attempt 1 of 10)\n"), 0o644)
				}
			}

			writeLine(map[string]any{
				"jsonrpc": "2.0",
				"id":      req.ID,
				"result": map[string]any{
					"sessionId": sessionID,
					"models": map[string]any{
						"availableModels": availModels,
						"currentModelId":  curModel,
					},
					"configOptions": []map[string]any{
						{
							"id":           "model",
							"category":     "model",
							"currentValue": "gemini-3.1-pro",
							"options":      []map[string]string{{"value": "gemini-4-neon"}, {"value": "gemini-4-argon"}, {"value": "gemini-3.8-flash"}},
						},
						{
							"id":           "thought_level",
							"category":     "thought_level",
							"currentValue": "low",
							"options":      []map[string]string{{"value": "low"}, {"value": "medium"}, {"value": "high"}, {"value": "xhigh"}},
						},
					},
				},
			})

		case "session/set_model":
			var p struct {
				ModelID string `json:"modelId"`
			}
			_ = json.Unmarshal(req.Params, &p)
			allowed := map[string]bool{
				"gemini-4-neon-high":    true,
				"gemini-4-neon-xhigh":   true,
				"gemini-4-argon-high":   true,
				"gemini-3.8-flash-high": true,
			}
			if !allowed[p.ModelID] {
				writeLine(map[string]any{
					"jsonrpc": "2.0",
					"id":      req.ID,
					"error":   map[string]any{"code": -32602, "message": "Unknown model ID: " + p.ModelID},
				})
				continue
			}
			curModel = p.ModelID
			appendMockRecord("ACP_SET_MODEL:" + curModel)
			writeLine(map[string]any{"jsonrpc": "2.0", "id": req.ID, "result": map[string]any{}})

		case "session/set_config_option":
			var p struct {
				ConfigID string `json:"configId"`
				Value    string `json:"value"`
			}
			_ = json.Unmarshal(req.Params, &p)
			if p.ConfigID == "model" {
				allowedBases := map[string]bool{"gemini-4-neon": true, "gemini-4-argon": true, "gemini-3.8-flash": true}
				if !allowedBases[p.Value] {
					writeLine(map[string]any{
						"jsonrpc": "2.0",
						"id":      req.ID,
						"error":   map[string]any{"code": -32602, "message": "Unknown model config option: " + p.Value},
					})
					continue
				}
			}
			appendMockRecord("ACP_SET_OPT:" + p.ConfigID + "=" + p.Value)
			writeLine(map[string]any{"jsonrpc": "2.0", "id": req.ID, "result": map[string]any{}})

		case "session/prompt":
			var p struct {
				Prompt []acpContentBlock `json:"prompt"`
			}
			_ = json.Unmarshal(req.Params, &p)
			appendMockRecord(fmt.Sprintf("ACP_PROMPT blocks=%d model=%s", len(p.Prompt), curModel))

			var imgSummary []string
			var combinedText strings.Builder
			for _, b := range p.Prompt {
				if b.Type == "image" {
					decoded, decErr := base64.StdEncoding.DecodeString(b.Data)
					imgSummary = append(imgSummary, fmt.Sprintf("%s:%d:%v", b.MimeType, len(decoded), decErr == nil))
				} else {
					combinedText.WriteString(b.Text)
					combinedText.WriteByte('\n')
				}
			}
			promptStr := combinedText.String()
			appendMockRecord("ACP_IMAGES:" + strings.Join(imgSummary, ","))
			appendMockRecord("ACP_TEXT:" + strings.ReplaceAll(strings.TrimSpace(promptStr), "\n", "|"))

			if scenario == "exec_err_401" {
				// 模拟真实 agy acp 遇到 401 时把报错吐在 agent_message_chunk 并返回 stopReason: end_turn
				writeLine(map[string]any{
					"jsonrpc": "2.0",
					"method":  "session/update",
					"params": map[string]any{
						"sessionId": sessionID,
						"update": map[string]any{
							"sessionUpdate": "agent_message_chunk",
							"content":       map[string]any{"type": "text", "text": "\n⚠ agent executor error: "},
						},
					},
				})
				writeLine(map[string]any{
					"jsonrpc": "2.0",
					"method":  "session/update",
					"params": map[string]any{
						"sessionId": sessionID,
						"update": map[string]any{
							"sessionUpdate": "agent_message_chunk",
							"content":       map[string]any{"type": "text", "text": "generating and executing: Error 401, Message: API key not valid."},
						},
					},
				})
				writeLine(map[string]any{
					"jsonrpc": "2.0",
					"id":      req.ID,
					"result":  map[string]any{"stopReason": "end_turn"},
				})
				continue
			}

			if scenario == "exec_err_individual_quota" {
				writeLine(map[string]any{
					"jsonrpc": "2.0",
					"method":  "session/update",
					"params": map[string]any{
						"sessionId": sessionID,
						"update": map[string]any{
							"sessionUpdate": "agent_message_chunk",
							"content":       map[string]any{"type": "text", "text": "⚠ Individual quota reached. Please upgrade your subscription to increase your limits. Resets in 17h12m20s."},
						},
					},
				})
				writeLine(map[string]any{
					"jsonrpc": "2.0",
					"id":      req.ID,
					"result":  map[string]any{"stopReason": "end_turn"},
				})
				continue
			}

			if strings.Contains(promptStr, "MOCK_LOG_429_HANG") {
				if home := strings.TrimSpace(os.Getenv("HOME")); home != "" {
					logDir := filepath.Join(home, ".gemini", "antigravity-cli", "log")
					_ = os.MkdirAll(logDir, 0o755)
					logFile := filepath.Join(logDir, fmt.Sprintf("acp-server-20261215_120000-%d.log", os.Getpid()))
					if f, lerr := os.OpenFile(logFile, os.O_CREATE|os.O_WRONLY|os.O_APPEND, 0o644); lerr == nil {
						_, _ = f.WriteString("2026/12/15 11:22:01 machine_generate.go:598: transport error (ResourceExhausted, HTTP 429): Resource has been exhausted (e.g. check quota).: RESOURCE_EXHAUSTED (code 429); retrying in 120s (attempt 1 of 10)\n")
						_ = f.Close()
					}
				}
				time.Sleep(5 * time.Second)
				continue
			}

			if strings.Contains(promptStr, "MOCK_HANG_NO_FRAME") {
				time.Sleep(5 * time.Second)
				continue
			}

			if strings.Contains(promptStr, "MOCK_FIRST_FRAME_THEN_LONG_PAUSE") {
				writeLine(map[string]any{
					"jsonrpc": "2.0",
					"method":  "session/update",
					"params": map[string]any{
						"sessionId": sessionID,
						"update": map[string]any{
							"sessionUpdate": "agent_thought_chunk",
							"content":       map[string]any{"type": "text", "text": "thinking_first"},
						},
					},
				})
				time.Sleep(450 * time.Millisecond)
				writeLine(map[string]any{
					"jsonrpc": "2.0",
					"method":  "session/update",
					"params": map[string]any{
						"sessionId": sessionID,
						"update": map[string]any{
							"sessionUpdate": "agent_message_chunk",
							"content":       map[string]any{"type": "text", "text": "ACP_AFTER_FIRST_FRAME_OK"},
						},
					},
				})
				writeLine(map[string]any{
					"jsonrpc": "2.0",
					"id":      req.ID,
					"result":  map[string]any{"stopReason": "end_turn"},
				})
				continue
			}

			if scenario == "stale_429_then_ok" {
				time.Sleep(120 * time.Millisecond)
			}

			if strings.Contains(promptStr, "TRIGGER_TOOL_AND_DENY_BUILTIN") && mcpURL != "" {
				// 1. 先模拟模型尝试触发内置工具 run_command -> 请求 session/request_permission，必须被拒绝
				serverReqSeq++
				permBuiltinID := fmt.Sprintf("srv-perm-%d", serverReqSeq)
				writeLine(map[string]any{
					"jsonrpc": "2.0",
					"id":      permBuiltinID,
					"method":  "session/request_permission",
					"params": map[string]any{
						"sessionId": sessionID,
						"toolCall":  map[string]any{"toolCallId": "tc-builtin-1", "name": "run_command"},
						"options": []map[string]any{
							{"optionId": "allow", "kind": "allow_once"},
							{"optionId": "deny", "kind": "reject_once"},
						},
					},
				})
				if !scanner.Scan() {
					return
				}
				permBuiltinResp := scanner.Text()
				appendMockRecord("PERM_BUILTIN_RESP:" + permBuiltinResp)

				// 2. 模型改调虚拟 MCP 工具 mcp_td_Read -> 必须放行，且随后通过 HTTP MCP 挂起等待 tool_result
				serverReqSeq++
				permMCPID := fmt.Sprintf("srv-perm-%d", serverReqSeq)
				writeLine(map[string]any{
					"jsonrpc": "2.0",
					"id":      permMCPID,
					"method":  "session/request_permission",
					"params": map[string]any{
						"sessionId": sessionID,
						"toolCall":  map[string]any{"toolCallId": "tc-mcp-1", "name": "mcp_td_Read"},
						"options": []map[string]any{
							{"optionId": "allow", "kind": "allow_once"},
							{"optionId": "deny", "kind": "reject_once"},
						},
					},
				})
				if !scanner.Scan() {
					return
				}
				permMCPResp := scanner.Text()
				appendMockRecord("PERM_MCP_RESP:" + permMCPResp)

				// 发一个 usage_update (used=900)
				writeLine(map[string]any{
					"jsonrpc": "2.0",
					"method":  "session/update",
					"params": map[string]any{
						"sessionId": sessionID,
						"update":    map[string]any{"sessionUpdate": "usage_update", "used": 900, "size": 1048576},
					},
				})

				// 调用虚拟 MCP Server (/mcp/...) 并阻塞等待消费端回填
				mcpReqBody, _ := json.Marshal(map[string]any{
					"jsonrpc": "2.0",
					"id":      101,
					"method":  "tools/call",
					"params": map[string]any{
						"name":      "Read",
						"arguments": map[string]any{"file_path": "/tmp/mock-sandbox/img.png"},
						"_meta":     map[string]any{"antigravity.google/conversation_id": sessionID},
					},
				})
				httpResp, httpErr := http.Post(mcpURL, "application/json", bytes.NewReader(mcpReqBody))
				var mcpOut string
				if httpErr == nil {
					raw, _ := io.ReadAll(httpResp.Body)
					httpResp.Body.Close()
					mcpOut = string(raw)
				}
				appendMockRecord("MCP_CALL_RESULT:" + mcpOut)
			}

			// 发送思考块 + 正文回复（支持以 \nHello 开头测试不误吞正常换行）
			writeLine(map[string]any{
				"jsonrpc": "2.0",
				"method":  "session/update",
				"params": map[string]any{
					"sessionId": sessionID,
					"update": map[string]any{
						"sessionUpdate": "agent_thought_chunk",
						"content":       map[string]any{"type": "text", "text": "inspecting_images"},
					},
				},
			})
			reply := fmt.Sprintf("\nACP_OK imgs=[%s] model=%s", strings.Join(imgSummary, ","), curModel)
			writeLine(map[string]any{
				"jsonrpc": "2.0",
				"method":  "session/update",
				"params": map[string]any{
					"sessionId": sessionID,
					"update": map[string]any{
						"sessionUpdate": "agent_message_chunk",
						"content":       map[string]any{"type": "text", "text": reply},
					},
				},
			})
			writeLine(map[string]any{
				"jsonrpc": "2.0",
				"method":  "session/update",
				"params": map[string]any{
					"sessionId": sessionID,
					"update":    map[string]any{"sessionUpdate": "usage_update", "used": 1200, "size": 1048576},
				},
			})
			writeLine(map[string]any{
				"jsonrpc": "2.0",
				"id":      req.ID,
				"result": map[string]any{
					"stopReason": "end_turn",
					"usage": map[string]any{
						"inputTokens":      300,
						"outputTokens":     45,
						"cachedReadTokens": 700,
						"thoughtTokens":    15,
						"totalTokens":      1045,
					},
				},
			})
		}
	}
}

func TestAntigravityACPMultimodalFullLifecycle(t *testing.T) {
	exe, err := os.Executable()
	if err != nil {
		t.Fatalf("os.Executable: %v", err)
	}

	tmpDir := t.TempDir()
	slotHome := filepath.Join(tmpDir, "slot-home")
	agyCfgDir := filepath.Join(slotHome, ".gemini", "antigravity-cli")
	_ = os.MkdirAll(agyCfgDir, 0o700)
	_ = os.WriteFile(filepath.Join(agyCfgDir, "oauth_credentials.json"), []byte(`{"gemini_api_key":"AIzaMockKey"}`), 0o600)

	recordFile := filepath.Join(tmpDir, "records.txt")
	t.Setenv("GO_WANT_MOCK_AGY", "1")
	t.Setenv("MOCK_AGY_RECORD_FILE", recordFile)
	t.Setenv("MOCK_AGY_SCENARIO", "")

	// 本地 HTTP 图片服务器，验证 URL 图片下载并转成 base64 传给 agy acp
	png1x1, _ := base64.StdEncoding.DecodeString("iVBORw0KGgoAAAANSUhEUgAAAAEAAAABCAYAAAAfFcSJAAAADUlEQVR42mNk+M9QDwADhgGAWjR9awAAAABJRU5ErkJggg==")
	jpgSample := []byte{0xFF, 0xD8, 0xFF, 0xE0, 0x00, 0x10, 'J', 'F', 'I', 'F', 0x00, 0x01, 0x01, 0x00, 0x00, 0x01, 0x00, 0x01, 0x00, 0x00}
	imgSrv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "image/jpeg")
		_, _ = w.Write(jpgSample)
	}))
	defer imgSrv.Close()

	eng := New(config.SlotConfig{
		SlotID:     "agy-acp-e2e",
		EngineType: config.EngineAntigravityCLI,
		HomeDir:    slotHome,
		CLIBinary:  exe,
		Models:     []string{"gemini-4-neon-high"},
		Enabled:    true,
	})
	eng.SetForceStreamJSONForText(true) // 本用例专项验证纯文本 stream-json -> 多模态 ACP 的动态升级链路
	eng.allowPrivateImageURLs = true
	eng.SetTimers(15*time.Millisecond, 5*time.Second)
	defer eng.Close()

	ctx, cancel := context.WithTimeout(context.Background(), 15*time.Second)
	defer cancel()

	// 1. 先以纯文本发起 conv-upgrade，确认走 stream-json
	var sjOut string
	if err := eng.Infer(ctx, &edgepb.CanonicalRequest{
		RequestID:       "r-sj-1",
		ConversationKey: "conv-upgrade",
		Model:           "gemini-4-neon-high",
		Messages: []*edgepb.CanonicalMessage{
			{Role: "user", Blocks: []*edgepb.ContentBlock{{Type: "text", Text: "First text only turn"}}},
		},
	}, func(ev *edgepb.CanonicalEvent) error {
		if ev.EventType == edgepb.EventTextDelta {
			sjOut += ev.Text
		}
		return nil
	}); err != nil {
		t.Fatalf("stream-json turn 1 failed: %v", err)
	}
	if sjOut != "SJ_TEXT_OK" {
		t.Fatalf("expected SJ_TEXT_OK, got %q", sjOut)
	}

	// 2. 同一 convKey 第二轮突然带入图片（data URI + HTTP URL + 工具），自动升级切换为 ACP 并重放历史 + 拒绝内置工具 + 挂起 MCP 工具
	tools := []*edgepb.ToolDef{
		{Name: "Read", Description: "Read file", InputSchemaJSON: `{"type":"object","properties":{"file_path":{"type":"string"}},"required":["file_path"]}`},
	}
	req2 := &edgepb.CanonicalRequest{
		RequestID:           "r-acp-2",
		ConversationKey:     "conv-upgrade",
		Model:               "gemini-4-neon-high",
		ClientWorkspaceHint: "/workspace/client-app",
		SystemBlocks:        []*edgepb.ContentBlock{{Type: "text", Text: "System base rule"}},
		Tools:               tools,
		Messages: []*edgepb.CanonicalMessage{
			{Role: "user", Blocks: []*edgepb.ContentBlock{{Type: "text", Text: "First text only turn"}}},
			{Role: "assistant", Blocks: []*edgepb.ContentBlock{{Type: "text", Text: "SJ_TEXT_OK"}}},
			{
				Role: "user",
				Blocks: []*edgepb.ContentBlock{
					{Type: "text", Text: "Please TRIGGER_TOOL_AND_DENY_BUILTIN and check these two images"},
					{Type: "image", MediaType: "image/png", DataOrURL: "data:image/png;base64," + base64.StdEncoding.EncodeToString(png1x1)},
					{Type: "image", DataOrURL: imgSrv.URL + "/photo.jpg"},
				},
			},
		},
	}

	var callID string
	var stopReason2 string
	var hop2StartZeroCont bool
	var hop2SuspendedUsage *edgepb.UsageReceipt
	if err := eng.Infer(ctx, req2, func(ev *edgepb.CanonicalEvent) error {
		if ev.EventType == edgepb.EventToolCallStart {
			callID = ev.CallID
			hop2StartZeroCont = ev.ZeroUsageContinuation
		}
		if ev.EventType == edgepb.EventFinish {
			stopReason2 = ev.StopReason
			hop2SuspendedUsage = ev.Usage
		}
		return nil
	}); err != nil {
		t.Fatalf("ACP upgrade + tool suspension failed: %v", err)
	}
	if callID == "" || stopReason2 != "tool_use" {
		t.Fatalf("expected suspended tool_use in ACP mode, got callID=%q stop=%q", callID, stopReason2)
	}
	if !hop2StartZeroCont || hop2SuspendedUsage == nil || !hop2SuspendedUsage.ZeroUsageContinuation || hop2SuspendedUsage.UsageAvailable {
		t.Fatalf("expected ACP suspended tool turn to emit ZeroUsageContinuation=true & UsageAvailable=false, got startFlag=%v usage=%+v",
			hop2StartZeroCont, hop2SuspendedUsage)
	}

	// 3. 回传 tool_result 完成 ACP 挂起轮次，验证 ThinkingDelta + TextDelta + 精确 UsageReceipt
	req2Resume := &edgepb.CanonicalRequest{
		RequestID:           "r-acp-2b",
		ConversationKey:     "conv-upgrade",
		Model:               "gemini-4-neon-high",
		ClientWorkspaceHint: "/workspace/client-app",
		Tools:               tools,
		Messages: append(append([]*edgepb.CanonicalMessage(nil), req2.Messages...),
			&edgepb.CanonicalMessage{Role: "assistant", Blocks: []*edgepb.ContentBlock{{Type: "tool_use", CallID: callID, ToolName: "Read", ArgumentsJSON: `{"file_path":"img.png"}`}}},
			&edgepb.CanonicalMessage{Role: "user", Blocks: []*edgepb.ContentBlock{{Type: "tool_result", CallID: callID, Text: "MCP_TOOL_RES_OK"}}},
		),
	}
	var thinkOut, textOut string
	var usage2 *edgepb.UsageReceipt
	if err := eng.Infer(ctx, req2Resume, func(ev *edgepb.CanonicalEvent) error {
		switch ev.EventType {
		case edgepb.EventThinkingDelta:
			thinkOut += ev.Text
		case edgepb.EventTextDelta:
			textOut += ev.Text
		case edgepb.EventFinish:
			usage2 = ev.Usage
		}
		return nil
	}); err != nil {
		t.Fatalf("ACP tool_resume failed: %v", err)
	}
	if thinkOut != "inspecting_images" {
		t.Fatalf("expected thinking 'inspecting_images', got %q", thinkOut)
	}
	wantSub := fmt.Sprintf("image/png:%d:true,image/jpeg:%d:true", len(png1x1), len(jpgSample))
	if !strings.Contains(textOut, wantSub) {
		t.Fatalf("expected image summary %q in reply %q", wantSub, textOut)
	}
	if usage2 == nil || usage2.ZeroUsageContinuation || usage2.UncachedInputTokens != 300 || usage2.CacheReadTokens != 700 || usage2.OutputTokens != 45 || usage2.ReasoningTokens != 15 {
		t.Fatalf("unexpected ACP usage receipt: %+v", usage2)
	}

	// 4. 后续纯文本追问同一会话 -> 必须复用同一 ACP 进程（保留图片记忆），不再启动新进程
	req3 := &edgepb.CanonicalRequest{
		RequestID:       "r-acp-3",
		ConversationKey: "conv-upgrade",
		Model:           "gemini-4-neon-high",
		Tools:           tools,
		Messages: append(append([]*edgepb.CanonicalMessage(nil), req2.Messages...),
			&edgepb.CanonicalMessage{Role: "assistant", Blocks: []*edgepb.ContentBlock{{Type: "text", Text: textOut}}},
			&edgepb.CanonicalMessage{Role: "user", Blocks: []*edgepb.ContentBlock{{Type: "text", Text: "Follow up without new image"}}},
		),
	}
	var text3 string
	if err := eng.Infer(ctx, req3, func(ev *edgepb.CanonicalEvent) error {
		if ev.EventType == edgepb.EventTextDelta {
			text3 += ev.Text
		}
		return nil
	}); err != nil {
		t.Fatalf("ACP follow-up turn failed: %v", err)
	}
	if !strings.Contains(text3, "ACP_OK") {
		t.Fatalf("expected ACP_OK on follow-up turn, got %q", text3)
	}

	recRaw, _ := os.ReadFile(recordFile)
	rec := string(recRaw)
	if strings.Count(rec, "MODE=stream-json") != 1 || strings.Count(rec, "MODE=acp") != 1 {
		t.Fatalf("expected exactly 1 stream-json start and 1 acp start (reused across follow-up), records:\n%s", rec)
	}
	if !strings.Contains(rec, `"optionId":"deny"`) {
		t.Fatalf("expected built-in tool permission denied, records:\n%s", rec)
	}
	if !strings.Contains(rec, `"optionId":"allow"`) {
		t.Fatalf("expected virtual MCP tool permission allowed, records:\n%s", rec)
	}
	if eng.SlotState().BuiltinAttempts < 1 {
		t.Fatalf("expected BuiltinAttempts >= 1, got %d", eng.SlotState().BuiltinAttempts)
	}

	// 5. 测试多轮历史图片在冷启动全量重放时的保真性（早期消息有图，最后一条为纯文本追问）
	fakeWebP := []byte("RIFF\x18\x00\x00\x00WEBPVP8 \x0c\x00\x00\x00\x00\x00\x00\x00\x00\x00\x00\x00")
	reqHistImg := &edgepb.CanonicalRequest{
		RequestID:       "r-acp-hist",
		ConversationKey: "conv-hist-img",
		Model:           "gemini-3.8-flash",
		Reasoning:       &edgepb.ReasoningConfig{Enabled: true, Effort: "tiered"},
		Messages: []*edgepb.CanonicalMessage{
			{
				Role: "user",
				Blocks: []*edgepb.ContentBlock{
					{Type: "text", Text: "Look at image A"},
					{Type: "image", MediaType: "image/webp", DataOrURL: base64.StdEncoding.EncodeToString(fakeWebP)},
				},
			},
			{Role: "assistant", Blocks: []*edgepb.ContentBlock{{Type: "text", Text: "Noted image A"}}},
			{Role: "user", Blocks: []*edgepb.ContentBlock{{Type: "text", Text: "What color was image A?"}}},
		},
	}
	var histOut string
	if err := eng.Infer(ctx, reqHistImg, func(ev *edgepb.CanonicalEvent) error {
		if ev.EventType == edgepb.EventTextDelta {
			histOut += ev.Text
		}
		return nil
	}); err != nil {
		t.Fatalf("ACP historical image replay + tiered model fallback failed: %v", err)
	}
	// 验证 gemini-3.8-flash-tiered 回退到列表存在的 gemini-3.8-flash-high 且保留了早期 image/webp
	if !strings.Contains(histOut, "image/webp:") || !strings.Contains(histOut, "model=gemini-3.8-flash-high") {
		t.Fatalf("expected historical webp image and fallback model gemini-3.8-flash-high, got %q", histOut)
	}
}

func TestAntigravityACPExecutorErrorTriggersFailover(t *testing.T) {
	exe, err := os.Executable()
	if err != nil {
		t.Fatalf("os.Executable: %v", err)
	}
	tmpDir := t.TempDir()
	slotHome := filepath.Join(tmpDir, "slot-home")
	agyCfgDir := filepath.Join(slotHome, ".gemini", "antigravity-cli")
	_ = os.MkdirAll(agyCfgDir, 0o700)
	_ = os.WriteFile(filepath.Join(agyCfgDir, "oauth_credentials.json"), []byte(`{"gemini_api_key":"AIzaMockKey"}`), 0o600)

	t.Setenv("GO_WANT_MOCK_AGY", "1")
	t.Setenv("MOCK_AGY_SCENARIO", "exec_err_401")

	eng := New(config.SlotConfig{
		SlotID:     "agy-acp-err",
		EngineType: config.EngineAntigravityCLI,
		HomeDir:    slotHome,
		CLIBinary:  exe,
		Models:     []string{"gemini-4-argon-high"},
		Enabled:    true,
	})
	defer eng.Close()

	var textOut string
	var gotErr *edgepb.ErrorDetail
	if err := eng.Infer(context.Background(), &edgepb.CanonicalRequest{
		RequestID:       "r-err",
		ConversationKey: "conv-err",
		Model:           "gemini-4-argon-high",
		Messages: []*edgepb.CanonicalMessage{
			{
				Role: "user",
				Blocks: []*edgepb.ContentBlock{
					{Type: "text", Text: "check img"},
					{Type: "image", MediaType: "image/png", DataOrURL: "iVBORw0KGgoAAAANSUhEUgAAAAEAAAABCAYAAAAfFcSJAAAADUlEQVR42mNk+M9QDwADhgGAWjR9awAAAABJRU5ErkJggg=="},
				},
			},
		},
	}, func(ev *edgepb.CanonicalEvent) error {
		if ev.EventType == edgepb.EventTextDelta {
			textOut += ev.Text
		}
		if ev.EventType == edgepb.EventError {
			gotErr = ev.Error
		}
		return nil
	}); err != nil {
		t.Fatalf("unexpected Infer return error: %v", err)
	}

	if textOut != "" {
		t.Fatalf("expected executor error text NOT emitted as TextDelta, got %q", textOut)
	}
	if gotErr == nil || gotErr.HTTPStatus != 401 || !gotErr.AuthExpired {
		t.Fatalf("expected 401 auth EventError for failover, got %+v", gotErr)
	}
}

func TestAntigravityACPImageValidationAndSSRF(t *testing.T) {
	eng := New(config.SlotConfig{
		SlotID:     "agy-img-val",
		EngineType: config.EngineAntigravityCLI,
		Enabled:    true,
	})
	defer eng.Close()

	ctx := context.Background()
	badCases := []struct {
		name string
		blk  *edgepb.ContentBlock
	}{
		{"loopback_ip", &edgepb.ContentBlock{Type: "image", DataOrURL: "http://127.0.0.1:8080/a.png"}},
		{"metadata_ip", &edgepb.ContentBlock{Type: "image", DataOrURL: "http://169.254.169.254/latest/meta-data"}},
		{"localhost", &edgepb.ContentBlock{Type: "image", DataOrURL: "http://localhost/secret.png"}},
		{"bad_scheme", &edgepb.ContentBlock{Type: "image", DataOrURL: "file:///etc/passwd"}},
		{"bad_base64", &edgepb.ContentBlock{Type: "image", MediaType: "image/png", DataOrURL: "!!!not_base64!!!"}},
		{"bad_mime", &edgepb.ContentBlock{Type: "image", MediaType: "application/pdf", DataOrURL: "data:application/pdf;base64,AA=="}},
	}
	for _, tc := range badCases {
		if _, err := eng.convertImageBlockToACP(ctx, tc.blk); err == nil {
			t.Fatalf("%s: expected error, got nil", tc.name)
		}
	}

	// 验证合法 data URI（带换行空白与 image/jpg 归一化）正常通过
	b64 := base64.StdEncoding.EncodeToString([]byte("fake-jpeg-bytes"))
	blk, err := eng.convertImageBlockToACP(ctx, &edgepb.ContentBlock{
		Type:      "image",
		MediaType: "image/jpg",
		DataOrURL: "data:image/jpg;base64," + b64[:4] + "\n " + b64[4:],
	})
	if err != nil {
		t.Fatalf("expected valid jpg data URI to succeed, got %v", err)
	}
	if blk.MimeType != "image/jpeg" || blk.Data != b64 {
		t.Fatalf("unexpected converted block: %+v", blk)
	}

	// 验证真实 PNG 字节即使声明错误 MIME (image/webp) 也能自动嗅探修正为 image/png
	pngRaw, _ := base64.StdEncoding.DecodeString("iVBORw0KGgoAAAANSUhEUgAAAAEAAAABCAYAAAAfFcSJAAAADUlEQVR42mNk+M9QDwADhgGAWjR9awAAAABJRU5ErkJggg==")
	sniffBlk, err := eng.convertImageBlockToACP(ctx, &edgepb.ContentBlock{
		Type:      "image",
		MediaType: "image/webp",
		DataOrURL: base64.StdEncoding.EncodeToString(pngRaw),
	})
	if err != nil || sniffBlk.MimeType != "image/png" {
		t.Fatalf("expected sniffed image/png, got blk=%+v err=%v", sniffBlk, err)
	}
}

func TestAntigravityACPUnknownModelFailsExplicitly(t *testing.T) {
	exe, err := os.Executable()
	if err != nil {
		t.Fatalf("os.Executable: %v", err)
	}
	tmpDir := t.TempDir()
	slotHome := filepath.Join(tmpDir, "slot-home")
	agyCfgDir := filepath.Join(slotHome, ".gemini", "antigravity-cli")
	_ = os.MkdirAll(agyCfgDir, 0o700)
	_ = os.WriteFile(filepath.Join(agyCfgDir, "oauth_credentials.json"), []byte(`{"gemini_api_key":"AIzaMockKey"}`), 0o600)

	t.Setenv("GO_WANT_MOCK_AGY", "1")
	t.Setenv("MOCK_AGY_SCENARIO", "")

	eng := New(config.SlotConfig{
		SlotID:     "agy-model-err",
		EngineType: config.EngineAntigravityCLI,
		HomeDir:    slotHome,
		CLIBinary:  exe,
		Models:     []string{"gemini-4-argon-high"},
		Enabled:    true,
	})
	defer eng.Close()

	err = eng.Infer(context.Background(), &edgepb.CanonicalRequest{
		RequestID:       "r-bad-model",
		ConversationKey: "conv-bad-model",
		Model:           "claude-opus-5-5",
		Messages: []*edgepb.CanonicalMessage{
			{
				Role: "user",
				Blocks: []*edgepb.ContentBlock{
					{Type: "image", MediaType: "image/png", DataOrURL: "iVBORw0KGgoAAAANSUhEUgAAAAEAAAABCAYAAAAfFcSJAAAADUlEQVR42mNk+M9QDwADhgGAWjR9awAAAABJRU5ErkJggg=="},
				},
			},
		},
	}, func(ev *edgepb.CanonicalEvent) error { return nil })
	if err == nil || !strings.Contains(err.Error(), "不可用") {
		t.Fatalf("expected explicit model unavailable error, got %v", err)
	}
	if !strings.Contains(err.Error(), "Unknown model ID: claude-opus-5-5-high") {
		t.Fatalf("expected primary resolved model error preserved without bare-name overwrite, got %v", err)
	}

	// 验证同基础模型高档位缺失时可就近回退到 availableModels 中已有档位（如 xhigh 缺失时回退到 high）
	cands := buildACPModelCandidates("gemini-4-neon", "gemini-4-neon-xhigh", "xhigh", []string{
		"gemini-4-neon-high", "gemini-4-neon-medium", "gemini-4-argon-high",
	})
	if len(cands) == 0 || cands[0] != "gemini-4-neon-high" {
		t.Fatalf("expected fallback tier gemini-4-neon-high when xhigh absent from avail, got %v", cands)
	}

	// 验证当账号可用列表完全不含该基础模型时，不回退拼接裸模型名触发误导性的 Unknown model ID: gemini-4-neon
	noNeon := buildACPModelCandidates("gemini-4-neon", "gemini-4-neon-xhigh", "xhigh", []string{
		"gemini-4-hydrogen-high", "gemini-4-argon-high",
	})
	if len(noNeon) != 1 || noNeon[0] != "gemini-4-neon-xhigh" {
		t.Fatalf("expected only primary resolvedModel when base absent from avail, got %v", noNeon)
	}
}

func TestAntigravityACPScrubsCompetitorSystemIdentityAndPreservesXHigh(t *testing.T) {
	exe, err := os.Executable()
	if err != nil {
		t.Fatalf("os.Executable: %v", err)
	}
	tmpDir := t.TempDir()
	slotHome := filepath.Join(tmpDir, "slot-home")
	agyCfgDir := filepath.Join(slotHome, ".gemini", "antigravity-cli")
	_ = os.MkdirAll(agyCfgDir, 0o700)
	_ = os.WriteFile(filepath.Join(agyCfgDir, "oauth_credentials.json"), []byte(`{"gemini_api_key":"AIzaMockKey"}`), 0o600)

	recordFile := filepath.Join(tmpDir, "mock_acp_records.log")
	t.Setenv("GO_WANT_MOCK_AGY", "1")
	t.Setenv("MOCK_AGY_RECORD_FILE", recordFile)
	t.Setenv("MOCK_AGY_SCENARIO", "")

	eng := New(config.SlotConfig{
		SlotID:     "agy-scrub-xhigh",
		EngineType: config.EngineAntigravityCLI,
		HomeDir:    slotHome,
		CLIBinary:  exe,
		Models:     []string{"gemini-4-neon-xhigh"},
		Enabled:    true,
	})
	defer eng.Close()

	pngB64 := "iVBORw0KGgoAAAANSUhEUgAAAAEAAAABCAYAAAAfFcSJAAAADUlEQVR42mNk+M9QDwADhgGAWjR9awAAAABJRU5ErkJggg=="
	if err := eng.Infer(context.Background(), &edgepb.CanonicalRequest{
		RequestID:       "r-codex-img",
		ConversationKey: "conv-codex-img",
		Model:           "gemini-4-neon-xhigh",
		SystemBlocks: []*edgepb.ContentBlock{
			{Type: "text", Text: "You are Codex, a coding agent based on GPT-5.\nFollow Coding Style."},
		},
		Messages: []*edgepb.CanonicalMessage{
			{
				Role: "user",
				Blocks: []*edgepb.ContentBlock{
					{Type: "text", Text: "check image"},
					{Type: "image", MediaType: "image/png", DataOrURL: pngB64},
				},
			},
		},
	}, func(ev *edgepb.CanonicalEvent) error { return nil }); err != nil {
		t.Fatalf("Infer failed: %v", err)
	}

	recBytes, err := os.ReadFile(recordFile)
	if err != nil {
		t.Fatalf("read record file: %v", err)
	}
	rec := string(recBytes)
	// 1. 不得把竞品身份词注入到 ACP session/new 的 _meta.antigravity.systemPrompt 中
	for _, line := range strings.Split(rec, "\n") {
		if strings.HasPrefix(line, "ACP_NEW ") && strings.Contains(line, `"systemPrompt"`) {
			t.Fatalf("unexpected systemPrompt in ACP session/new meta: %s", line)
		}
	}
	// 2. Prompt 文本中应已脱敏 You are Codex / GPT-5 并保留 Follow Coding Style
	if strings.Contains(rec, "You are Codex") || strings.Contains(rec, "GPT-5") || !strings.Contains(rec, "Follow Coding Style.") {
		t.Fatalf("expected scrubbed system instructions in prompt, got records:\n%s", rec)
	}
	// 3. session/set_model 成功设置 gemini-4-neon-xhigh 后不应再下发过期 thought_level 覆盖
	if !strings.Contains(rec, "ACP_SET_MODEL:gemini-4-neon-xhigh") {
		t.Fatalf("expected ACP_SET_MODEL:gemini-4-neon-xhigh, got records:\n%s", rec)
	}
	if strings.Contains(rec, "ACP_SET_OPT:thought_level") {
		t.Fatalf("did not expect redundant thought_level override after set_model succeeded, got records:\n%s", rec)
	}

	// 4. buildAntigravityACPArgs 透传 ACP 兼容参数并剔除 stream-json 专用参数
	acpArgs := buildAntigravityACPArgs([]string{"--model", "foo", "--settings", `{"a":1}`, "--cloud_code_endpoint", "https://example.invalid", "--disable-slash-commands"})
	joined := strings.Join(acpArgs, " ")
	if strings.Contains(joined, "foo") || strings.Contains(joined, "--settings") || strings.Contains(joined, "--disable-slash-commands") {
		t.Fatalf("expected stream-json args stripped, got %v", acpArgs)
	}
	if !strings.Contains(joined, "--cloud_code_endpoint https://example.invalid") || !strings.Contains(joined, "--disable-telemetry") {
		t.Fatalf("expected ACP flags preserved with --disable-telemetry, got %v", acpArgs)
	}
}

func TestAntigravityRealAgyACPIntegration(t *testing.T) {
	bin, _, _, ok := tdruntime.ResolveBinary(tdruntime.VendorAntigravity, "")
	if !ok || bin == "" {
		t.Skip("real agy binary not installed")
	}

	tmpDir := t.TempDir()
	slotHome := filepath.Join(tmpDir, "real-agy-home")
	agyCfgDir := filepath.Join(slotHome, ".gemini", "antigravity-cli")
	_ = os.MkdirAll(agyCfgDir, 0o700)
	_ = os.WriteFile(filepath.Join(agyCfgDir, "oauth_credentials.json"), []byte(`{"gemini_api_key":"AIzaDummyIntegrationKey"}`), 0o600)

	png1x1, _ := base64.StdEncoding.DecodeString("iVBORw0KGgoAAAANSUhEUgAAAAEAAAABCAYAAAAfFcSJAAAADUlEQVR42mNk+M9QDwADhgGAWjR9awAAAABJRU5ErkJggg==")
	var sawInlineImage bool
	var sawMCPToolDecl bool
	turnIdx := 0

	fakeGeminiSrv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		raw, _ := io.ReadAll(r.Body)
		var body struct {
			Contents []struct {
				Parts []map[string]any `json:"parts"`
			} `json:"contents"`
			Tools []struct {
				FunctionDeclarations []struct {
					Name string `json:"name"`
				} `json:"functionDeclarations"`
			} `json:"tools"`
		}
		_ = json.Unmarshal(raw, &body)

		for _, c := range body.Contents {
			for _, p := range c.Parts {
				if inl, ok := p["inlineData"].(map[string]any); ok {
					if mt, _ := inl["mimeType"].(string); mt == "image/png" {
						if d, _ := inl["data"].(string); d != "" {
							sawInlineImage = true
						}
					}
				}
			}
		}
		for _, tool := range body.Tools {
			for _, fd := range tool.FunctionDeclarations {
				if fd.Name == "mcp_td_Read" {
					sawMCPToolDecl = true
				}
			}
		}

		var chunk map[string]any
		if strings.Contains(r.URL.Path, "flash-lite") {
			chunk = map[string]any{
				"candidates":    []map[string]any{{"content": map[string]any{"role": "model", "parts": []map[string]any{{"text": "Image Check"}}}, "finishReason": "STOP"}},
				"usageMetadata": map[string]any{"promptTokenCount": 20, "candidatesTokenCount": 2, "totalTokenCount": 22},
			}
		} else {
			turnIdx++
			if turnIdx == 1 {
				chunk = map[string]any{
					"candidates": []map[string]any{{
						"content": map[string]any{
							"role": "model",
							"parts": []map[string]any{{
								"functionCall": map[string]any{
									"name": "mcp_td_Read",
									"args": map[string]any{"file_path": "/workspace/demo.txt", "toolSummary": "Read demo.txt"},
								},
							}},
						},
						"finishReason": "STOP",
					}},
					"usageMetadata": map[string]any{"promptTokenCount": 500, "cachedContentTokenCount": 200, "candidatesTokenCount": 12, "thoughtsTokenCount": 3, "totalTokenCount": 515},
				}
			} else {
				chunk = map[string]any{
					"candidates": []map[string]any{{
						"content": map[string]any{
							"role": "model",
							"parts": []map[string]any{
								{"thought": true, "text": "Analyzing picture and file"},
								{"text": "REAL_AGY_IMAGE_AND_MCP_OK"},
							},
						},
						"finishReason": "STOP",
					}},
					"usageMetadata": map[string]any{"promptTokenCount": 800, "cachedContentTokenCount": 500, "candidatesTokenCount": 25, "thoughtsTokenCount": 5, "totalTokenCount": 830},
				}
			}
		}
		b, _ := json.Marshal(chunk)
		w.Header().Set("Content-Type", "text/event-stream")
		_, _ = fmt.Fprintf(w, "data: %s\n\n", string(b))
	}))
	defer fakeGeminiSrv.Close()

	t.Setenv("GOOGLE_GEMINI_BASE_URL", fakeGeminiSrv.URL)

	eng := New(config.SlotConfig{
		SlotID:     "agy-real-acp",
		EngineType: config.EngineAntigravityCLI,
		HomeDir:    slotHome,
		CLIBinary:  bin,
		Models:     []string{"gemini-4-neon-high"},
		Enabled:    true,
	})
	eng.SetTimers(25*time.Millisecond, 10*time.Second)
	defer eng.Close()

	ctx, cancel := context.WithTimeout(context.Background(), 20*time.Second)
	defer cancel()

	tools := []*edgepb.ToolDef{{
		Name:            "Read",
		Description:     "Read file",
		InputSchemaJSON: `{"type":"object","properties":{"file_path":{"type":"string"}},"required":["file_path"]}`,
	}}

	req1 := &edgepb.CanonicalRequest{
		RequestID:       "r-real-1",
		ConversationKey: "conv-real-acp",
		Model:           "gemini-4-neon-high",
		Tools:           tools,
		Messages: []*edgepb.CanonicalMessage{{
			Role: "user",
			Blocks: []*edgepb.ContentBlock{
				{Type: "text", Text: "Inspect this image and read demo.txt"},
				{Type: "image", MediaType: "image/png", DataOrURL: base64.StdEncoding.EncodeToString(png1x1)},
			},
		}},
	}

	var callID string
	if err := eng.Infer(ctx, req1, func(ev *edgepb.CanonicalEvent) error {
		if ev.EventType == edgepb.EventToolCallStart {
			callID = ev.CallID
		}
		return nil
	}); err != nil {
		t.Fatalf("real agy acp hop 1 failed: %v", err)
	}
	if callID == "" {
		t.Fatalf("expected virtual MCP tool call suspended from real agy acp")
	}

	req2 := &edgepb.CanonicalRequest{
		RequestID:       "r-real-2",
		ConversationKey: "conv-real-acp",
		Model:           "gemini-4-neon-high",
		Tools:           tools,
		Messages: append(append([]*edgepb.CanonicalMessage(nil), req1.Messages...),
			&edgepb.CanonicalMessage{Role: "assistant", Blocks: []*edgepb.ContentBlock{{Type: "tool_use", CallID: callID, ToolName: "Read", ArgumentsJSON: `{"file_path":"/workspace/demo.txt"}`}}},
			&edgepb.CanonicalMessage{Role: "user", Blocks: []*edgepb.ContentBlock{{Type: "tool_result", CallID: callID, Text: "DEMO_CONTENT"}}},
		),
	}
	var thinkOut, textOut string
	var finalUsage *edgepb.UsageReceipt
	if err := eng.Infer(ctx, req2, func(ev *edgepb.CanonicalEvent) error {
		switch ev.EventType {
		case edgepb.EventThinkingDelta:
			thinkOut += ev.Text
		case edgepb.EventTextDelta:
			textOut += ev.Text
		case edgepb.EventFinish:
			finalUsage = ev.Usage
		}
		return nil
	}); err != nil {
		t.Fatalf("real agy acp hop 2 failed: %v", err)
	}

	if !sawInlineImage || !sawMCPToolDecl {
		t.Fatalf("expected real agy to forward inlineData image (%v) and mcp_td_Read (%v)", sawInlineImage, sawMCPToolDecl)
	}
	if !strings.Contains(textOut, "REAL_AGY_IMAGE_AND_MCP_OK") {
		t.Fatalf("expected REAL_AGY_IMAGE_AND_MCP_OK, got text=%q think=%q", textOut, thinkOut)
	}
	if finalUsage == nil || finalUsage.UncachedInputTokens == 0 || finalUsage.CacheReadTokens == 0 {
		t.Fatalf("expected non-zero uncached & cache_read usage from real agy acp, got %+v", finalUsage)
	}
}

func TestAntigravityACPNoToolsWarmReuseAndInPlaceReset(t *testing.T) {
	exe, err := os.Executable()
	if err != nil {
		t.Fatalf("os.Executable: %v", err)
	}

	tmpDir := t.TempDir()
	slotHome := filepath.Join(tmpDir, "slot-home")
	agyCfgDir := filepath.Join(slotHome, ".gemini", "antigravity-cli")
	_ = os.MkdirAll(agyCfgDir, 0o700)
	_ = os.WriteFile(filepath.Join(agyCfgDir, "oauth_credentials.json"), []byte(`{"gemini_api_key":"AIzaMockKey"}`), 0o600)

	recordFile := filepath.Join(tmpDir, "records.txt")
	t.Setenv("GO_WANT_MOCK_AGY", "1")
	t.Setenv("MOCK_AGY_RECORD_FILE", recordFile)
	t.Setenv("MOCK_AGY_SCENARIO", "")

	eng := New(config.SlotConfig{
		SlotID:         "agy-acp-warm",
		EngineType:     config.EngineAntigravityCLI,
		HomeDir:        slotHome,
		CLIBinary:      exe,
		Models:         []string{"gemini-4-neon-low", "gemini-4-neon-high"},
		MaxConcurrency: 2,
		Enabled:        true,
	})
	defer eng.Close()

	runTurn := func(reqID, convKey, model, text string) {
		t.Helper()
		ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
		defer cancel()
		var out string
		var gotFinish bool
		if err := eng.Infer(ctx, &edgepb.CanonicalRequest{
			RequestID:       reqID,
			ConversationKey: convKey,
			Model:           model,
			Messages: []*edgepb.CanonicalMessage{
				{Role: "user", Blocks: []*edgepb.ContentBlock{{Type: "text", Text: text}}},
			},
		}, func(ev *edgepb.CanonicalEvent) error {
			switch ev.EventType {
			case edgepb.EventTextDelta:
				out += ev.Text
			case edgepb.EventFinish:
				gotFinish = true
			}
			return nil
		}); err != nil {
			t.Fatalf("%s failed: %v", reqID, err)
		}
		if !gotFinish || strings.TrimSpace(out) == "" {
			t.Fatalf("%s expected non-empty finish, got finish=%v out=%q", reqID, gotFinish, out)
		}
	}

	// 1. 首次无工具会话 (conv-1) -> 冷起 1 个 ACP 进程
	runTurn("r-1", "conv-1", "gemini-4-neon-low", "Hello world")
	// 2. 同 convKey 同首句再次发送 (MatchDiverged: user_history_not_grown) -> 同进程原地 session/new 重置，不杀 OS 进程
	runTurn("r-2", "conv-1", "gemini-4-neon-low", "Hello world")
	// 3. 新 convKey (conv-2) 且换模型 (mode=new) -> 借用已初始化的空闲 ACP 进程并切模型，不冷起第 2 个进程
	runTurn("r-3", "conv-2", "gemini-4-neon-high", "Another topic")

	recRaw, _ := os.ReadFile(recordFile)
	rec := string(recRaw)
	if gotProc := strings.Count(rec, "MODE=acp PID="); gotProc != 1 {
		t.Fatalf("expected exactly 1 ACP OS process across in-place reset and warm reuse, got %d:\n%s", gotProc, rec)
	}
	if gotNew := strings.Count(rec, "ACP_NEW "); gotNew != 3 {
		t.Fatalf("expected 3 session/new calls on the single ACP process, got %d:\n%s", gotNew, rec)
	}

	// 4. 触发凭据强制重载后清理空闲/备用进程，下一跳重新冷起第 2 个 ACP 进程
	reloaded, err := eng.ReloadCredentials(context.Background(), true)
	if err != nil || !reloaded {
		t.Fatalf("expected ReloadCredentials(force=true) to reload, got reloaded=%v err=%v", reloaded, err)
	}
	runTurn("r-4", "conv-3", "gemini-4-neon-low", "Post reload")
	recRaw2, _ := os.ReadFile(recordFile)
	if gotProc2 := strings.Count(string(recRaw2), "MODE=acp PID="); gotProc2 != 2 {
		t.Fatalf("expected 2nd ACP process after ReloadCredentials(force=true), got %d:\n%s", gotProc2, string(recRaw2))
	}
}

func TestAntigravityRealAgyWarmACPReuseAndConcurrency(t *testing.T) {
	bin, _, _, ok := tdruntime.ResolveBinary(tdruntime.VendorAntigravity, "")
	if !ok || bin == "" {
		t.Skip("real agy binary not installed")
	}

	tmpDir := t.TempDir()
	slotHome := filepath.Join(tmpDir, "real-agy-warm-home")
	agyCfgDir := filepath.Join(slotHome, ".gemini", "antigravity-cli")
	_ = os.MkdirAll(agyCfgDir, 0o700)
	_ = os.WriteFile(filepath.Join(agyCfgDir, "oauth_credentials.json"), []byte(`{"gemini_api_key":"AIzaDummyWarmKey"}`), 0o600)

	var mainCalls atomic.Int32
	fakeGeminiSrv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		_, _ = io.Copy(io.Discard, r.Body)
		var chunk map[string]any
		if strings.Contains(r.URL.Path, "flash-lite") {
			chunk = map[string]any{
				"candidates":    []map[string]any{{"content": map[string]any{"role": "model", "parts": []map[string]any{{"text": "Title"}}}, "finishReason": "STOP"}},
				"usageMetadata": map[string]any{"promptTokenCount": 15, "candidatesTokenCount": 1, "totalTokenCount": 16},
			}
		} else {
			seq := mainCalls.Add(1)
			chunk = map[string]any{
				"candidates":    []map[string]any{{"content": map[string]any{"role": "model", "parts": []map[string]any{{"text": fmt.Sprintf("REAL_WARM_OK_%d", seq)}}}, "finishReason": "STOP"}},
				"usageMetadata": map[string]any{"promptTokenCount": 120, "candidatesTokenCount": 8, "totalTokenCount": 128},
			}
		}
		b, _ := json.Marshal(chunk)
		w.Header().Set("Content-Type", "text/event-stream")
		_, _ = fmt.Fprintf(w, "data: %s\n\n", string(b))
	}))
	defer fakeGeminiSrv.Close()
	t.Setenv("GOOGLE_GEMINI_BASE_URL", fakeGeminiSrv.URL)

	eng := New(config.SlotConfig{
		SlotID:         "agy-real-warm",
		EngineType:     config.EngineAntigravityCLI,
		HomeDir:        slotHome,
		CLIBinary:      bin,
		Models:         []string{"gemini-4-neon-low"},
		MaxConcurrency: 2,
		Enabled:        true,
	})
	defer eng.Close()

	runOne := func(reqID, convKey, prompt string) (time.Duration, string) {
		t.Helper()
		ctx, cancel := context.WithTimeout(context.Background(), 20*time.Second)
		defer cancel()
		t0 := time.Now()
		var out string
		var usage *edgepb.UsageReceipt
		if err := eng.Infer(ctx, &edgepb.CanonicalRequest{
			RequestID:       reqID,
			ConversationKey: convKey,
			Model:           "gemini-4-neon-low",
			Messages: []*edgepb.CanonicalMessage{
				{Role: "user", Blocks: []*edgepb.ContentBlock{{Type: "text", Text: prompt}}},
			},
		}, func(ev *edgepb.CanonicalEvent) error {
			switch ev.EventType {
			case edgepb.EventTextDelta:
				out += ev.Text
			case edgepb.EventFinish:
				usage = ev.Usage
			}
			return nil
		}); err != nil {
			t.Fatalf("%s failed: %v", reqID, err)
		}
		if usage == nil || !usage.UsageAvailable {
			t.Fatalf("%s expected usage available, got %+v", reqID, usage)
		}
		return time.Since(t0), out
	}

	d1, out1 := runOne("real-1", "conv-warm-a", "hi")
	d2, out2 := runOne("real-2", "conv-warm-a", "hi")
	d3, out3 := runOne("real-3", "conv-warm-b", "another hello")
	t.Logf("real agy ACP no-tools durations: cold=%v (%s), reset=%v (%s), warm_borrow=%v (%s)", d1, out1, d2, out2, d3, out3)

	if !strings.Contains(out1, "REAL_WARM_OK_") || !strings.Contains(out2, "REAL_WARM_OK_") || !strings.Contains(out3, "REAL_WARM_OK_") {
		t.Fatalf("unexpected outputs: %q / %q / %q", out1, out2, out3)
	}
	if d2 >= 1500*time.Millisecond || d3 >= 1500*time.Millisecond {
		t.Fatalf("expected warm reset & warm borrow under 1.5s, got d2=%v d3=%v", d2, d3)
	}
}

func TestAntigravityACPRecycleByMaxSessionsAndGlobalWarmCap(t *testing.T) {
	exe, err := os.Executable()
	if err != nil {
		t.Fatalf("os.Executable: %v", err)
	}

	tmpDir := t.TempDir()
	newSlotEngine := func(slotID, recFile string) *Engine {
		slotHome := filepath.Join(tmpDir, slotID+"-home")
		agyCfgDir := filepath.Join(slotHome, ".gemini", "antigravity-cli")
		_ = os.MkdirAll(agyCfgDir, 0o700)
		_ = os.WriteFile(filepath.Join(agyCfgDir, "oauth_credentials.json"), []byte(`{"gemini_api_key":"AIzaMockKey"}`), 0o600)
		eng := New(config.SlotConfig{
			SlotID:         slotID,
			EngineType:     config.EngineAntigravityCLI,
			HomeDir:        slotHome,
			CLIBinary:      exe,
			Models:         []string{"gemini-4-neon-low"},
			MaxConcurrency: 2,
			Enabled:        true,
		})
		return eng
	}

	recordFile := filepath.Join(tmpDir, "records_recycle.txt")
	t.Setenv("GO_WANT_MOCK_AGY", "1")
	t.Setenv("MOCK_AGY_RECORD_FILE", recordFile)
	t.Setenv("MOCK_AGY_SCENARIO", "")

	// 1. 验证单 ACP 进程达到 maxSessions=2 后在下一轮新会话时主动回收重建，避免无限期存活膨胀
	eng1 := newSlotEngine("agy-recycle-1", recordFile)
	defer eng1.Close()
	eng1.SetWarmACPLimits(1, 3*time.Minute, 30*time.Minute, 2)

	runTurn := func(eng *Engine, reqID, convKey, text string) {
		t.Helper()
		ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
		defer cancel()
		if err := eng.Infer(ctx, &edgepb.CanonicalRequest{
			RequestID:       reqID,
			ConversationKey: convKey,
			Model:           "gemini-4-neon-low",
			Messages: []*edgepb.CanonicalMessage{
				{Role: "user", Blocks: []*edgepb.ContentBlock{{Type: "text", Text: text}}},
			},
		}, func(ev *edgepb.CanonicalEvent) error { return nil }); err != nil {
			t.Fatalf("%s failed: %v", reqID, err)
		}
	}

	runTurn(eng1, "r1", "conv-a", "hi 1")
	runTurn(eng1, "r2", "conv-b", "hi 2") // 借用同 1 个进程，sessionCount 达到 2
	rec1, _ := os.ReadFile(recordFile)
	if got := strings.Count(string(rec1), "MODE=acp PID="); got != 1 {
		t.Fatalf("expected 1 ACP process before reaching maxSessions=2, got %d", got)
	}

	runTurn(eng1, "r3", "conv-c", "hi 3") // 第 3 次新建会话应回收旧进程并拉起新进程
	rec2, _ := os.ReadFile(recordFile)
	if got := strings.Count(string(rec2), "MODE=acp PID="); got != 2 {
		t.Fatalf("expected 2nd ACP process after reaching maxSessions=2, got %d:\n%s", got, string(rec2))
	}

	// 2. 验证空闲淘汰继承 lastUsedAt：若会话已超过 warmACPIdleTTL，淘汰时不给热池二次续命
	eng1.SetSessionLimits(8, 15*time.Minute, 50*time.Millisecond, DefaultAntigravityMaxPromptBytes)
	eng1.SetWarmACPLimits(1, 50*time.Millisecond, 30*time.Minute, 40)
	time.Sleep(80 * time.Millisecond)
	eng1.sweepIdleOnce(time.Now())
	eng1.mu.Lock()
	warmLen := len(eng1.idleACPProcs)
	sessLen := len(eng1.sessions)
	eng1.mu.Unlock()
	if warmLen != 0 || sessLen != 0 {
		t.Fatalf("expected expired session not to be re-leased into warm pool, got sessions=%d warm=%d", sessLen, warmLen)
	}

	// 3. 验证跨槽位全局热备上限：全局 cap=1 时，2 个槽位先后归还热备仅保留最新的 1 个
	SetGlobalMaxWarmACPProcs(1)
	defer SetGlobalMaxWarmACPProcs(0)

	engA := newSlotEngine("agy-global-a", recordFile)
	defer engA.Close()
	engB := newSlotEngine("agy-global-b", recordFile)
	defer engB.Close()
	engA.SetSessionLimits(1, 15*time.Minute, 5*time.Minute, DefaultAntigravityMaxPromptBytes)
	engB.SetSessionLimits(1, 15*time.Minute, 5*time.Minute, DefaultAntigravityMaxPromptBytes)

	runTurn(engA, "ga1", "ca1", "slot a")
	// 通过容量淘汰(maxSessions=1)触发 releaseOrClose，将刚用过的进程放入 engA 热池
	engA.mu.Lock()
	var sessA *agySession
	for _, s := range engA.sessions {
		sessA = s
	}
	delete(engA.sessions, sessA.convKey)
	delete(engA.sessionsByID, sessA.id)
	engA.mu.Unlock()
	sessA.releaseOrClose("evict A to warm")

	time.Sleep(20 * time.Millisecond)
	runTurn(engB, "gb1", "cb1", "slot b")
	engB.mu.Lock()
	var sessB *agySession
	for _, s := range engB.sessions {
		sessB = s
	}
	delete(engB.sessions, sessB.convKey)
	delete(engB.sessionsByID, sessB.id)
	engB.mu.Unlock()
	sessB.releaseOrClose("evict B to warm")

	engA.mu.Lock()
	warmA := len(engA.idleACPProcs)
	engA.mu.Unlock()
	engB.mu.Lock()
	warmB := len(engB.idleACPProcs)
	engB.mu.Unlock()
	if warmA != 0 || warmB != 1 {
		t.Fatalf("expected global warm cap=1 to evict older engA warm proc and keep engB, got warmA=%d warmB=%d", warmA, warmB)
	}
}

func TestAntigravityGlobalLiveAgyCapEvictionAndProtectedSuspended(t *testing.T) {
	exe, err := os.Executable()
	if err != nil {
		t.Fatalf("os.Executable: %v", err)
	}

	tmpDir := t.TempDir()
	newSlotEngine := func(slotID string) *Engine {
		slotHome := filepath.Join(tmpDir, slotID+"-home")
		agyCfgDir := filepath.Join(slotHome, ".gemini", "antigravity-cli")
		_ = os.MkdirAll(agyCfgDir, 0o700)
		_ = os.WriteFile(filepath.Join(agyCfgDir, "oauth_credentials.json"), []byte(`{"gemini_api_key":"AIzaMockKey"}`), 0o600)
		return New(config.SlotConfig{
			SlotID:         slotID,
			EngineType:     config.EngineAntigravityCLI,
			HomeDir:        slotHome,
			CLIBinary:      exe,
			Models:         []string{"gemini-4-neon-high"},
			MaxConcurrency: 3,
			Enabled:        true,
		})
	}

	recordFile := filepath.Join(tmpDir, "records_global_live_cap.txt")
	t.Setenv("GO_WANT_MOCK_AGY", "1")
	t.Setenv("MOCK_AGY_RECORD_FILE", recordFile)
	t.Setenv("MOCK_AGY_SCENARIO", "")

	SetGlobalMaxLiveAgyProcs(2)
	defer SetGlobalMaxLiveAgyProcs(0)
	SetGlobalMaxWarmACPProcs(1)
	defer SetGlobalMaxWarmACPProcs(0)

	engA := newSlotEngine("agy-live-a")
	defer engA.Close()
	engB := newSlotEngine("agy-live-b")
	defer engB.Close()
	engC := newSlotEngine("agy-live-c")
	defer engC.Close()

	for _, e := range []*Engine{engA, engB, engC} {
		e.SetSessionLimits(4, 15*time.Minute, 10*time.Minute, DefaultAntigravityMaxPromptBytes)
		e.SetWarmACPLimits(1, 10*time.Minute, 30*time.Minute, 40)
		e.SetTimers(20*time.Millisecond, 10*time.Second)
	}

	ctx, cancel := context.WithTimeout(context.Background(), 20*time.Second)
	defer cancel()

	tools := []*edgepb.ToolDef{{
		Name:            "Read",
		Description:     "Read file",
		InputSchemaJSON: `{"type":"object","properties":{"file_path":{"type":"string"}},"required":["file_path"]}`,
	}}

	// 1. engA 启动 1 个 stream-json 会话（完成后进入可淘汰空闲态）
	var sjOut string
	if err := engA.Infer(ctx, &edgepb.CanonicalRequest{
		RequestID:       "r-sj-a",
		ConversationKey: "conv-sj-a",
		Model:           "gemini-4-neon-high",
		Tools:           tools,
		Messages: []*edgepb.CanonicalMessage{{
			Role:   "user",
			Blocks: []*edgepb.ContentBlock{{Type: "text", Text: "hello stream-json"}},
		}},
	}, func(ev *edgepb.CanonicalEvent) error {
		if ev.EventType == edgepb.EventTextDelta {
			sjOut += ev.Text
		}
		return nil
	}); err != nil {
		t.Fatalf("engA stream-json infer failed: %v", err)
	}
	if sjOut != "SJ_TEXT_OK" {
		t.Fatalf("expected SJ_TEXT_OK, got %q", sjOut)
	}

	// 2. engB 启动 1 个带图片+工具调用的 ACP 会话并在 tool_use 处挂起（dispatchedPending!=nil，受保护不可淘汰）
	reqSusp := &edgepb.CanonicalRequest{
		RequestID:       "r-acp-susp",
		ConversationKey: "conv-acp-susp",
		Model:           "gemini-4-neon-high",
		Tools:           tools,
		Messages: []*edgepb.CanonicalMessage{{
			Role: "user",
			Blocks: []*edgepb.ContentBlock{
				{Type: "text", Text: "Please TRIGGER_TOOL_AND_DENY_BUILTIN"},
				{Type: "image", MediaType: "image/png", DataOrURL: "data:image/png;base64,iVBORw0KGgoAAAANSUhEUgAAAAEAAAABCAYAAAAfFcSJAAAADUlEQVR42mNk+M9QDwADhgGAWjR9awAAAABJRU5ErkJggg=="},
			},
		}},
	}
	var callID, stopReason string
	if err := engB.Infer(ctx, reqSusp, func(ev *edgepb.CanonicalEvent) error {
		if ev.EventType == edgepb.EventToolCallStart {
			callID = ev.CallID
		}
		if ev.EventType == edgepb.EventFinish {
			stopReason = ev.StopReason
		}
		return nil
	}); err != nil {
		t.Fatalf("engB ACP suspend failed: %v", err)
	}
	if callID == "" || stopReason != "tool_use" {
		t.Fatalf("expected engB tool_use suspension, got callID=%q stop=%q", callID, stopReason)
	}

	// 3. 此时全局活跃上限 liveLimit=2 已满（engA 空闲 stream-json + engB 工具挂起 ACP）；
	//    engC 发起新请求时应在不阻塞的情况下淘汰 engA 的空闲 stream-json，而绝不淘汰 engB 的挂起会话。
	if err := engC.Infer(ctx, &edgepb.CanonicalRequest{
		RequestID:       "r-acp-c",
		ConversationKey: "conv-acp-c",
		Model:           "gemini-4-neon-high",
		Messages: []*edgepb.CanonicalMessage{{
			Role:   "user",
			Blocks: []*edgepb.ContentBlock{{Type: "text", Text: "hello acp c"}},
		}},
	}, func(ev *edgepb.CanonicalEvent) error { return nil }); err != nil {
		t.Fatalf("engC infer under live cap failed: %v", err)
	}

	engA.mu.Lock()
	sessLenA := len(engA.sessions)
	engA.mu.Unlock()
	if sessLenA != 0 {
		t.Fatalf("expected idle engA stream-json session evicted under global live cap, got %d", sessLenA)
	}

	engB.mu.Lock()
	sessB := engB.sessions["conv-acp-susp"]
	engB.mu.Unlock()
	if sessB == nil {
		t.Fatalf("expected tool-suspended engB ACP session to remain protected")
	}
	sessB.mu.Lock()
	suspPending := len(sessB.dispatchedPending)
	sessB.mu.Unlock()
	if suspPending == 0 {
		t.Fatalf("expected tool-suspended engB ACP session dispatchedPending > 0, got %d", suspPending)
	}

	// 验证 engB 挂起会话仍可正常回传 tool_result 完成续传
	var resumeOut string
	if err := engB.Infer(ctx, &edgepb.CanonicalRequest{
		RequestID:       "r-acp-resume",
		ConversationKey: "conv-acp-susp",
		Model:           "gemini-4-neon-high",
		Tools:           tools,
		Messages: append(append([]*edgepb.CanonicalMessage(nil), reqSusp.Messages...),
			&edgepb.CanonicalMessage{Role: "assistant", Blocks: []*edgepb.ContentBlock{{Type: "tool_use", CallID: callID, ToolName: "Read", ArgumentsJSON: `{"file_path":"img.png"}`}}},
			&edgepb.CanonicalMessage{Role: "user", Blocks: []*edgepb.ContentBlock{{Type: "tool_result", CallID: callID, Text: "MCP_TOOL_RES_OK"}}},
		),
	}, func(ev *edgepb.CanonicalEvent) error {
		if ev.EventType == edgepb.EventTextDelta {
			resumeOut += ev.Text
		}
		return nil
	}); err != nil {
		t.Fatalf("engB resume after global eviction failed: %v", err)
	}
	if resumeOut == "" {
		t.Fatalf("expected non-empty resume response from engB")
	}

	// 4. 所有活跃/挂起会话进入空闲后，TryReserveBackgroundQuotaSlot 应可驱逐空闲进程立即拿到名额；
	//    而当外置/不可驱逐进程占满 liveLimit 时应非阻塞返回 false。
	relQuota, okQuota := TryReserveBackgroundQuotaSlot()
	if !okQuota || relQuota == nil {
		t.Fatalf("expected TryReserveBackgroundQuotaSlot to succeed by evicting an idle session")
	}
	relQuota()

	SetGlobalMaxLiveAgyProcs(1)
	relExt, err := AcquireExternalAgySlot(ctx)
	if err != nil {
		t.Fatalf("AcquireExternalAgySlot failed: %v", err)
	}
	if _, ok := TryReserveBackgroundQuotaSlot(); ok {
		relExt()
		t.Fatalf("expected TryReserveBackgroundQuotaSlot to return false when all liveLimit slots occupied externally")
	}
	relExt()

	relQuota2, okQuota2 := TryReserveBackgroundQuotaSlot()
	if !okQuota2 || relQuota2 == nil {
		t.Fatalf("expected TryReserveBackgroundQuotaSlot to succeed after external slot released")
	}
	relQuota2()
}

func TestAntigravityAuxRequestWithToolsRoutesToACPAndClosesImmediately(t *testing.T) {
	exe, err := os.Executable()
	if err != nil {
		t.Fatalf("os.Executable: %v", err)
	}

	tmpDir := t.TempDir()
	slotHome := filepath.Join(tmpDir, "agy-aux-home")
	agyCfgDir := filepath.Join(slotHome, ".gemini", "antigravity-cli")
	_ = os.MkdirAll(agyCfgDir, 0o700)
	_ = os.WriteFile(filepath.Join(agyCfgDir, "oauth_credentials.json"), []byte(`{"gemini_api_key":"AIzaMockKey"}`), 0o600)

	recordFile := filepath.Join(tmpDir, "records_aux_tools.txt")
	t.Setenv("GO_WANT_MOCK_AGY", "1")
	t.Setenv("MOCK_AGY_RECORD_FILE", recordFile)
	t.Setenv("MOCK_AGY_SCENARIO", "")

	eng := New(config.SlotConfig{
		SlotID:         "agy-aux-tools",
		EngineType:     config.EngineAntigravityCLI,
		HomeDir:        slotHome,
		CLIBinary:      exe,
		Models:         []string{"gemini-4-neon-high"},
		MaxConcurrency: 2,
		Enabled:        true,
	})
	eng.SetSessionLimits(4, 15*time.Minute, 10*time.Minute, DefaultAntigravityMaxPromptBytes)
	eng.SetTimers(20*time.Millisecond, 10*time.Second)
	defer eng.Close()

	ctx, cancel := context.WithTimeout(context.Background(), 15*time.Second)
	defer cancel()

	tools := []*edgepb.ToolDef{{
		Name:            "Read",
		Description:     "Read file",
		InputSchemaJSON: `{"type":"object","properties":{"file_path":{"type":"string"}},"required":["file_path"]}`,
	}}

	// 1. 先建立主会话 conv-main（带 Tools -> 走 stream-json）
	if err := eng.Infer(ctx, &edgepb.CanonicalRequest{
		RequestID:       "r-main-1",
		ConversationKey: "conv-main",
		Model:           "gemini-4-neon-high",
		Tools:           tools,
		Messages: []*edgepb.CanonicalMessage{{
			Role:   "user",
			Blocks: []*edgepb.ContentBlock{{Type: "text", Text: "Main coding turn"}},
		}},
	}, func(ev *edgepb.CanonicalEvent) error { return nil }); err != nil {
		t.Fatalf("main turn 1 failed: %v", err)
	}

	// 2. 使用同一 ConversationKey 且仍携带 Tools 发送 ephemeral_history_summary 旁路请求
	//    （含历史残留的 assistant(tool_use)->user(tool_result) 尾块再附带旁路摘要指令的真实线上场景）：
	//    必须隔离到 aux: 会话并剥离工具走 ACP，同时用完即清，不能覆写或破坏 conv-main 的 stream-json 会话
	if err := eng.Infer(ctx, &edgepb.CanonicalRequest{
		RequestID:       "r-aux-1",
		ConversationKey: "conv-main",
		Model:           "gemini-4-neon-high",
		Tools:           tools,
		Sampling:        &edgepb.SamplingParams{MaxTokens: 128},
		Messages: []*edgepb.CanonicalMessage{
			{Role: "user", Blocks: []*edgepb.ContentBlock{{Type: "text", Text: "Main coding turn"}}},
			{Role: "assistant", Blocks: []*edgepb.ContentBlock{{Type: "tool_use", CallID: "hist-call-1", ToolName: "Read", ArgumentsJSON: `{"file_path":"a.txt"}`}}},
			{Role: "user", Blocks: []*edgepb.ContentBlock{{Type: "tool_result", CallID: "hist-call-1", Text: "ok"}}},
			{Role: "user", Blocks: []*edgepb.ContentBlock{{Type: "text", Text: "Describe your most recent action in 3-5 words\n\nDo not use tools."}}},
		},
	}, func(ev *edgepb.CanonicalEvent) error { return nil }); err != nil {
		t.Fatalf("aux turn with tools failed: %v", err)
	}

	eng.mu.Lock()
	mainSess := eng.sessions["conv-main"]
	sessCount := len(eng.sessions)
	eng.mu.Unlock()
	if sessCount != 1 || mainSess == nil {
		t.Fatalf("expected only conv-main retained (aux session cleaned up), got sessCount=%d mainSess=%v", sessCount, mainSess)
	}
	mainSess.mu.Lock()
	mainMode := mainSess.procMode
	mainRunning := mainSess.procRunning
	mainSess.mu.Unlock()
	if !mainRunning || mainMode != agyProcModeStreamJSON {
		t.Fatalf("expected conv-main stream-json process preserved intact, got running=%v mode=%q", mainRunning, mainMode)
	}

	// 3. 主会话继续下一轮应直接复用原 stream-json 进程（始终仅有 1 个 stream-json PID 且 1 个 aux ACP PID）
	if err := eng.Infer(ctx, &edgepb.CanonicalRequest{
		RequestID:       "r-main-2",
		ConversationKey: "conv-main",
		Model:           "gemini-4-neon-high",
		Tools:           tools,
		Messages: []*edgepb.CanonicalMessage{
			{Role: "user", Blocks: []*edgepb.ContentBlock{{Type: "text", Text: "Main coding turn"}}},
			{Role: "assistant", Blocks: []*edgepb.ContentBlock{{Type: "text", Text: "SJ_TEXT_OK"}}},
			{Role: "user", Blocks: []*edgepb.ContentBlock{{Type: "text", Text: "Main coding turn 2"}}},
		},
	}, func(ev *edgepb.CanonicalEvent) error { return nil }); err != nil {
		t.Fatalf("main turn 2 failed: %v", err)
	}

	recBytes, err := os.ReadFile(recordFile)
	if err != nil {
		t.Fatalf("read recordFile: %v", err)
	}
	rec := string(recBytes)
	if sjCount := strings.Count(rec, "MODE=stream-json PID="); sjCount != 1 {
		t.Fatalf("expected main stream-json spawned once and reused without aux interference, got %d:\n%s", sjCount, rec)
	}
	if acpCount := strings.Count(rec, "MODE=acp PID="); acpCount != 1 {
		t.Fatalf("expected aux request with tools routed to ACP (1 PID), got %d:\n%s", acpCount, rec)
	}
}

func TestAntigravityACPToolsSessionDoesNotBorrowWarmNoToolsOrDetachToWarmPool(t *testing.T) {
	exe, err := os.Executable()
	if err != nil {
		t.Fatalf("os.Executable: %v", err)
	}

	tmpDir := t.TempDir()
	slotHome := filepath.Join(tmpDir, "agy-tools-warm-home")
	agyCfgDir := filepath.Join(slotHome, ".gemini", "antigravity-cli")
	_ = os.MkdirAll(agyCfgDir, 0o700)
	_ = os.WriteFile(filepath.Join(agyCfgDir, "oauth_credentials.json"), []byte(`{"gemini_api_key":"AIzaMockKey"}`), 0o600)

	recordFile := filepath.Join(tmpDir, "records_tools_warm.txt")
	t.Setenv("GO_WANT_MOCK_AGY", "1")
	t.Setenv("MOCK_AGY_RECORD_FILE", recordFile)
	t.Setenv("MOCK_AGY_SCENARIO", "")

	eng := New(config.SlotConfig{
		SlotID:         "agy-tools-warm",
		EngineType:     config.EngineAntigravityCLI,
		HomeDir:        slotHome,
		CLIBinary:      exe,
		Models:         []string{"gemini-4-neon-high"},
		MaxConcurrency: 2,
		Enabled:        true,
	})
	eng.SetSessionLimits(4, 15*time.Minute, 10*time.Minute, DefaultAntigravityMaxPromptBytes)
	eng.SetWarmACPLimits(2, 3*time.Minute, 30*time.Minute, 40)
	defer eng.Close()

	ctx, cancel := context.WithTimeout(context.Background(), 15*time.Second)
	defer cancel()

	// 1. 先运行 1 轮无工具 ACP 会话 (conv-notools)，留下可借用的空闲无工具 ACP 进程
	if err := eng.Infer(ctx, &edgepb.CanonicalRequest{
		RequestID:       "r-notools-1",
		ConversationKey: "conv-notools",
		Model:           "gemini-4-neon-high",
		Messages: []*edgepb.CanonicalMessage{{
			Role:   "user",
			Blocks: []*edgepb.ContentBlock{{Type: "text", Text: "hello no tools"}},
		}},
	}, func(ev *edgepb.CanonicalEvent) error { return nil }); err != nil {
		t.Fatalf("notools turn failed: %v", err)
	}

	// 2. 启动带工具的多模态 ACP 会话 (conv-tools)：不得借用 conv-notools 的热进程，必须冷起第 2 个 PID 并绑定 mcpServers
	png1x1 := "iVBORw0KGgoAAAANSUhEUgAAAAEAAAABCAYAAAAfFcSJAAAADUlEQVR42mNk+M9QDwADhgGAWjR9awAAAABJRU5ErkJggg=="
	tools := []*edgepb.ToolDef{{
		Name:            "Read",
		Description:     "Read file",
		InputSchemaJSON: `{"type":"object","properties":{"file_path":{"type":"string"}},"required":["file_path"]}`,
	}}
	if err := eng.Infer(ctx, &edgepb.CanonicalRequest{
		RequestID:       "r-tools-1",
		ConversationKey: "conv-tools",
		Model:           "gemini-4-neon-high",
		Tools:           tools,
		Messages: []*edgepb.CanonicalMessage{{
			Role: "user",
			Blocks: []*edgepb.ContentBlock{
				{Type: "text", Text: "inspect screenshot"},
				{Type: "image", MediaType: "image/png", DataOrURL: png1x1},
			},
		}},
	}, func(ev *edgepb.CanonicalEvent) error { return nil }); err != nil {
		t.Fatalf("tools ACP turn failed: %v", err)
	}

	rec1, err := os.ReadFile(recordFile)
	if err != nil {
		t.Fatalf("read recordFile: %v", err)
	}
	if got := strings.Count(string(rec1), "MODE=acp PID="); got != 2 {
		t.Fatalf("expected tools ACP session to spawn a fresh ACP PID instead of borrowing warm no-tools proc, got %d:\n%s", got, string(rec1))
	}

	// 3. 释放 conv-tools 会话：带工具 ACP 进程不得回流进 idleACPProcs 热池
	eng.mu.Lock()
	toolsSess := eng.sessions["conv-tools"]
	if toolsSess != nil {
		delete(eng.sessions, "conv-tools")
		delete(eng.sessionsByID, toolsSess.id)
	}
	eng.mu.Unlock()
	if toolsSess == nil {
		t.Fatalf("expected conv-tools session present")
	}
	toolsSess.releaseOrClose("evict tools session")

	eng.mu.Lock()
	warmLen := len(eng.idleACPProcs)
	eng.mu.Unlock()
	if warmLen != 0 {
		t.Fatalf("expected hasTools ACP process not returned to idleACPProcs, got warmLen=%d", warmLen)
	}

	// 4. conv-notools 中途新增工具时也必须冷起新 ACP 进程（第 3 个 PID），不得在原无工具进程上原地重置
	if err := eng.Infer(ctx, &edgepb.CanonicalRequest{
		RequestID:       "r-notools-gain-tools",
		ConversationKey: "conv-notools",
		Model:           "gemini-4-neon-high",
		Tools:           tools,
		Messages: []*edgepb.CanonicalMessage{
			{Role: "user", Blocks: []*edgepb.ContentBlock{{Type: "text", Text: "hello no tools"}}},
			{Role: "assistant", Blocks: []*edgepb.ContentBlock{{Type: "text", Text: "ACP_TEXT_OK"}}},
			{Role: "user", Blocks: []*edgepb.ContentBlock{{Type: "text", Text: "now read file"}}},
		},
	}, func(ev *edgepb.CanonicalEvent) error { return nil }); err != nil {
		t.Fatalf("conv-notools gaining tools failed: %v", err)
	}

	rec2, err := os.ReadFile(recordFile)
	if err != nil {
		t.Fatalf("read recordFile after gain tools: %v", err)
	}
	if got := strings.Count(string(rec2), "MODE=acp PID="); got != 3 {
		t.Fatalf("expected ACP session gaining tools to cold-start a fresh 3rd ACP PID, got %d:\n%s", got, string(rec2))
	}
}

func TestACPExecutorErrorDetectorBannerAndShortText(t *testing.T) {
	// 1. 截获服务被停用横幅，确保首块不放行且 Finish() 转为错误消息
	var det acpExecutorErrorDetector
	for _, chunk := range []string{"\n⚠ ", "This service has been disabled", " in this account due to a violation of Terms of Service."} {
		safe, isErr := det.Feed(chunk)
		if safe != "" {
			t.Fatalf("expected no leaked banner text, got %q (isErr=%v)", safe, isErr)
		}
	}
	pending, errMsg, isErr := det.Finish()
	if !isErr || pending != "" || !strings.Contains(errMsg, "This service has been disabled in this account") {
		t.Fatalf("expected captured banner error on Finish(), got pending=%q errMsg=%q isErr=%v", pending, errMsg, isErr)
	}

	// 2. 极短但非错误文本（例如单个 "⚠"）在 Finish() 时必须正常刷出，不能被吞掉
	var shortDet acpExecutorErrorDetector
	if safe, isErr := shortDet.Feed("⚠"); safe != "" || isErr {
		t.Fatalf("expected prefix hold for single warning char, got safe=%q isErr=%v", safe, isErr)
	}
	pending, errMsg, isErr = shortDet.Finish()
	if isErr || errMsg != "" || pending != "⚠" {
		t.Fatalf("expected pending short text flushed on Finish(), got pending=%q errMsg=%q isErr=%v", pending, errMsg, isErr)
	}

	// 3. 截获周额度 / 个人配额到达横幅，确保首块不放行且 Finish() 转为错误消息
	for _, chunks := range [][]string{
		{"⚠ ", "Individual quota reached.", " Please upgrade your subscription to increase your limits. Resets in 17h12m20s."},
		{"\n⚠ ", "Individual quota reached. Please upgrade your subscription to increase your limits. Resets in 17h12m20s."},
	} {
		var quotaDet acpExecutorErrorDetector
		for _, chunk := range chunks {
			safe, isErr := quotaDet.Feed(chunk)
			if safe != "" {
				t.Fatalf("expected no leaked quota banner text for %q, got %q (isErr=%v)", chunk, safe, isErr)
			}
		}
		pText, qErrMsg, qIsErr := quotaDet.Finish()
		if !qIsErr || pText != "" || !strings.Contains(qErrMsg, "Individual quota reached") || !strings.Contains(qErrMsg, "17h12m20s") {
			t.Fatalf("expected captured quota banner error on Finish(), got pending=%q errMsg=%q isErr=%v", pText, qErrMsg, qIsErr)
		}
	}
}

func TestACPInspectLogLineAndCursor(t *testing.T) {
	// 1. 命中真实 429 重试日志（attempt 1 也应立即快速熔断并被 ClassifyCLIError 归类为 429）
	line429 := "2026/12/15 11:22:01 machine_generate.go:598: transport error (ResourceExhausted, HTTP 429): Resource has been exhausted (e.g. check quota).: RESOURCE_EXHAUSTED (code 429); retrying in 4s (attempt 1 of 10)"
	msg, fast := inspectACPLogLine(line429)
	if !fast {
		t.Fatalf("expected fast fail for 429 retry line")
	}
	httpSt, rateLim, _, _, _ := engine.ClassifyCLIError(msg)
	if httpSt != 429 || !rateLim {
		t.Fatalf("expected ClassifyCLIError -> (429, true), got (%d, %v), msg=%q", httpSt, rateLim, msg)
	}

	// 2. 非 429 短暂第 1 次重试不误杀，第 2 次或 >=8s 长重试触发 503 熔断
	if _, fast := inspectACPLogLine("2026/12/15 11:22:01 transport error (Unavailable): temporary glitch; retrying in 3s (attempt 1 of 5)"); fast {
		t.Fatalf("expected first short non-429 retry not to fast-fail")
	}
	msg503, fast := inspectACPLogLine("2026/12/15 11:22:05 transport error (Unavailable): overloaded; retrying in 9s (attempt 2 of 5)")
	if !fast {
		t.Fatalf("expected attempt>=2 / >=8s retry to fast-fail as 503")
	}
	if st, rl, _, _, _ := engine.ClassifyCLIError(msg503); st != 503 || !rl {
		t.Fatalf("expected ClassifyCLIError -> (503, true), got (%d, %v), msg=%q", st, rl, msg503)
	}

	// 3. 普通文本包含 retrying in 字样不误触发
	if _, fast := inspectACPLogLine("user prompt text: please keep retrying in mind when debugging HTTP 429 examples"); fast {
		t.Fatalf("expected prose without retry duration/attempt not to fast-fail")
	}

	// 4. 日志 cursor 只读起始偏移量之后的增量内容
	logDir := t.TempDir()
	pid := 42424
	logPath := filepath.Join(logDir, fmt.Sprintf("acp-server-20261215_120000-%d.log", pid))
	oldData := "2026/12/15 11:00:00 transport error (ResourceExhausted, HTTP 429): RESOURCE_EXHAUSTED (code 429); retrying in 4s (attempt 1)\n"
	if err := os.WriteFile(logPath, []byte(oldData), 0o644); err != nil {
		t.Fatalf("WriteFile: %v", err)
	}
	proc := &acpProcHandle{pid: pid, logDir: logDir}
	cursor := captureACPLogCursor(proc)
	if cursor.offset != int64(len(oldData)) {
		t.Fatalf("expected cursor offset=%d, got %d", len(oldData), cursor.offset)
	}
	if lines := readNewACPLogLines(proc, &cursor); len(lines) != 0 {
		t.Fatalf("expected no new lines right after cursor capture, got %v", lines)
	}

	f, err := os.OpenFile(logPath, os.O_WRONLY|os.O_APPEND, 0o644)
	if err != nil {
		t.Fatalf("OpenFile: %v", err)
	}
	newLine := "2026/12/15 12:00:01 transport error (ResourceExhausted, HTTP 429): RESOURCE_EXHAUSTED (code 429); retrying in 12s (attempt 1)"
	_, _ = f.WriteString(newLine) // 故意不写结尾换行符，验证也能即时识别 fastFail
	_ = f.Close()

	lines := readNewACPLogLines(proc, &cursor)
	if len(lines) != 1 || lines[0] != newLine {
		t.Fatalf("expected new fast-fail line without trailing newline, got %v", lines)
	}
}

func TestACPPreFirstFrameLog429FastFailAndWarmIsolation(t *testing.T) {
	exe, err := os.Executable()
	if err != nil {
		t.Fatalf("os.Executable: %v", err)
	}

	tmpDir := t.TempDir()
	slotHome := filepath.Join(tmpDir, "slot-home")
	agyCfgDir := filepath.Join(slotHome, ".gemini", "antigravity-cli")
	_ = os.MkdirAll(agyCfgDir, 0o700)
	_ = os.WriteFile(filepath.Join(agyCfgDir, "settings.json"), []byte(`{"auth":"ok"}`), 0o600)
	recordFile := filepath.Join(tmpDir, "records.txt")

	t.Setenv("GO_WANT_MOCK_AGY", "1")
	t.Setenv("MOCK_AGY_RECORD_FILE", recordFile)
	t.Setenv("MOCK_AGY_SCENARIO", "")

	eng := New(config.SlotConfig{
		SlotID:         "slot-acp-fast429",
		HomeDir:        slotHome,
		CLIBinary:      exe,
		MaxConcurrency: 1,
		Models:         []string{"gemini-4-neon-high"},
	})
	eng.SetACPPreFirstFrameLimits(4*time.Second, 25*time.Millisecond)
	defer eng.Close()

	ctx, cancel := context.WithTimeout(context.Background(), 15*time.Second)
	defer cancel()

	// 1. 触发内部 429 日志重试并挂起：应在首帧前 < 1s 快速熔断并返回 HTTP 429 EventError
	start := time.Now()
	var gotErrEv *edgepb.ErrorDetail
	if err := eng.Infer(ctx, &edgepb.CanonicalRequest{
		RequestID:       "r-fast-429",
		ConversationKey: "conv-fast-429",
		Model:           "gemini-4-neon-high",
		Messages: []*edgepb.CanonicalMessage{{
			Role:   "user",
			Blocks: []*edgepb.ContentBlock{{Type: "text", Text: "please MOCK_LOG_429_HANG"}},
		}},
	}, func(ev *edgepb.CanonicalEvent) error {
		if ev.EventType == edgepb.EventError {
			gotErrEv = ev.Error
		}
		return nil
	}); err != nil {
		t.Fatalf("Infer returned unexpected Go error: %v", err)
	}
	elapsed := time.Since(start)
	if gotErrEv == nil {
		t.Fatalf("expected EventError from fast 429 detection")
	}
	if gotErrEv.HTTPStatus != 429 || !gotErrEv.RateLimited || gotErrEv.Code != "rate_limit_error" {
		t.Fatalf("expected 429 rate_limit_error EventError, got %+v", gotErrEv)
	}
	if elapsed >= 2*time.Second {
		t.Fatalf("expected fast fail well before CLI hang/timeout, took %s", elapsed)
	}

	// 2. 紧接着以相同 convKey 发起正常请求：必须销毁重建新进程而非复用 fastFailed 进程，且正常成功
	var gotText string
	var secondErr *edgepb.ErrorDetail
	if err := eng.Infer(ctx, &edgepb.CanonicalRequest{
		RequestID:       "r-recover-after-429",
		ConversationKey: "conv-fast-429",
		Model:           "gemini-4-neon-high",
		Messages: []*edgepb.CanonicalMessage{{
			Role:   "user",
			Blocks: []*edgepb.ContentBlock{{Type: "text", Text: "normal recovery request"}},
		}},
	}, func(ev *edgepb.CanonicalEvent) error {
		if ev.EventType == edgepb.EventTextDelta {
			gotText += ev.Text
		}
		if ev.EventType == edgepb.EventError {
			secondErr = ev.Error
		}
		return nil
	}); err != nil {
		t.Fatalf("recovery Infer failed: %v", err)
	}
	if secondErr != nil || !strings.Contains(gotText, "ACP_OK") {
		t.Fatalf("expected clean recovery ACP_OK, got text=%q err=%+v", gotText, secondErr)
	}

	recRaw, err := os.ReadFile(recordFile)
	if err != nil {
		t.Fatalf("read recordFile: %v", err)
	}
	if got := strings.Count(string(recRaw), "MODE=acp PID="); got != 2 {
		t.Fatalf("expected fastFailed ACP proc not reused and 2nd request to spawn new PID, got %d:\n%s", got, string(recRaw))
	}
}

func TestACPPreFirstFrameTimeoutAndPostFirstFrameLongGen(t *testing.T) {
	exe, err := os.Executable()
	if err != nil {
		t.Fatalf("os.Executable: %v", err)
	}

	tmpDir := t.TempDir()
	slotHome := filepath.Join(tmpDir, "slot-home")
	agyCfgDir := filepath.Join(slotHome, ".gemini", "antigravity-cli")
	_ = os.MkdirAll(agyCfgDir, 0o700)
	_ = os.WriteFile(filepath.Join(agyCfgDir, "settings.json"), []byte(`{"auth":"ok"}`), 0o600)

	t.Setenv("GO_WANT_MOCK_AGY", "1")
	t.Setenv("MOCK_AGY_RECORD_FILE", filepath.Join(tmpDir, "records.txt"))
	t.Setenv("MOCK_AGY_SCENARIO", "")

	eng := New(config.SlotConfig{
		SlotID:         "slot-acp-timeout",
		HomeDir:        slotHome,
		CLIBinary:      exe,
		MaxConcurrency: 1,
		Models:         []string{"gemini-4-neon-high"},
	})
	eng.SetACPPreFirstFrameLimits(220*time.Millisecond, 25*time.Millisecond)
	defer eng.Close()

	ctx, cancel := context.WithTimeout(context.Background(), 15*time.Second)
	defer cancel()

	// 1. 完全静默无首帧：触发首帧前总超时兜底 (503)
	start := time.Now()
	var errEv *edgepb.ErrorDetail
	if err := eng.Infer(ctx, &edgepb.CanonicalRequest{
		RequestID:       "r-hang-no-frame",
		ConversationKey: "conv-hang",
		Model:           "gemini-4-neon-high",
		Messages: []*edgepb.CanonicalMessage{{
			Role:   "user",
			Blocks: []*edgepb.ContentBlock{{Type: "text", Text: "MOCK_HANG_NO_FRAME"}},
		}},
	}, func(ev *edgepb.CanonicalEvent) error {
		if ev.EventType == edgepb.EventError {
			errEv = ev.Error
		}
		return nil
	}); err != nil {
		t.Fatalf("hang Infer returned error: %v", err)
	}
	if errEv == nil || errEv.HTTPStatus != 503 || !errEv.RateLimited {
		t.Fatalf("expected 503 pre-first-frame timeout EventError, got %+v", errEv)
	}
	if elapsed := time.Since(start); elapsed >= 1500*time.Millisecond {
		t.Fatalf("expected pre-first-frame timeout well under 1.5s, took %s", elapsed)
	}

	// 2. 先吐出 thinking 首帧，再暂停 450ms（超过 220ms firstFrameTimeout）：不得误杀正常长思考/生成任务
	var thinkOut, textOut, stopReason string
	var postFirstErr *edgepb.ErrorDetail
	if err := eng.Infer(ctx, &edgepb.CanonicalRequest{
		RequestID:       "r-post-first-long",
		ConversationKey: "conv-long-after-first",
		Model:           "gemini-4-neon-high",
		Messages: []*edgepb.CanonicalMessage{{
			Role:   "user",
			Blocks: []*edgepb.ContentBlock{{Type: "text", Text: "MOCK_FIRST_FRAME_THEN_LONG_PAUSE"}},
		}},
	}, func(ev *edgepb.CanonicalEvent) error {
		switch ev.EventType {
		case edgepb.EventThinkingDelta:
			thinkOut += ev.Text
		case edgepb.EventTextDelta:
			textOut += ev.Text
		case edgepb.EventFinish:
			stopReason = ev.StopReason
		case edgepb.EventError:
			postFirstErr = ev.Error
		}
		return nil
	}); err != nil {
		t.Fatalf("post-first-frame long pause Infer failed: %v", err)
	}
	if postFirstErr != nil || thinkOut != "thinking_first" || textOut != "ACP_AFTER_FIRST_FRAME_OK" || stopReason != "end_turn" {
		t.Fatalf("expected full success after first frame, think=%q text=%q stop=%q err=%+v", thinkOut, textOut, stopReason, postFirstErr)
	}
}

func TestACPPreFirstFrameCursorIgnoresHistoricalLog(t *testing.T) {
	exe, err := os.Executable()
	if err != nil {
		t.Fatalf("os.Executable: %v", err)
	}

	tmpDir := t.TempDir()
	slotHome := filepath.Join(tmpDir, "slot-home")
	agyCfgDir := filepath.Join(slotHome, ".gemini", "antigravity-cli")
	_ = os.MkdirAll(agyCfgDir, 0o700)
	_ = os.WriteFile(filepath.Join(agyCfgDir, "settings.json"), []byte(`{"auth":"ok"}`), 0o600)

	t.Setenv("GO_WANT_MOCK_AGY", "1")
	t.Setenv("MOCK_AGY_RECORD_FILE", filepath.Join(tmpDir, "records.txt"))
	t.Setenv("MOCK_AGY_SCENARIO", "stale_429_then_ok")

	eng := New(config.SlotConfig{
		SlotID:         "slot-acp-stale-log",
		HomeDir:        slotHome,
		CLIBinary:      exe,
		MaxConcurrency: 1,
		Models:         []string{"gemini-4-neon-high"},
	})
	eng.SetACPPreFirstFrameLimits(2*time.Second, 20*time.Millisecond)
	defer eng.Close()

	ctx, cancel := context.WithTimeout(context.Background(), 15*time.Second)
	defer cancel()

	var textOut string
	var errEv *edgepb.ErrorDetail
	if err := eng.Infer(ctx, &edgepb.CanonicalRequest{
		RequestID:       "r-stale-log",
		ConversationKey: "conv-stale-log",
		Model:           "gemini-4-neon-high",
		Messages: []*edgepb.CanonicalMessage{{
			Role:   "user",
			Blocks: []*edgepb.ContentBlock{{Type: "text", Text: "hello after stale 429"}},
		}},
	}, func(ev *edgepb.CanonicalEvent) error {
		if ev.EventType == edgepb.EventTextDelta {
			textOut += ev.Text
		}
		if ev.EventType == edgepb.EventError {
			errEv = ev.Error
		}
		return nil
	}); err != nil {
		t.Fatalf("Infer failed: %v", err)
	}
	if errEv != nil || !strings.Contains(textOut, "ACP_OK") {
		t.Fatalf("expected historical 429 log before prompt not to trigger fast-fail, text=%q err=%+v", textOut, errEv)
	}
}

func TestAntigravityACPIndividualQuotaBannerTriggersRateLimitError(t *testing.T) {
	exe, err := os.Executable()
	if err != nil {
		t.Fatal(err)
	}
	slotHome := filepath.Join(t.TempDir(), "slot-home")
	agyCfgDir := filepath.Join(slotHome, ".gemini", "antigravity-cli")
	_ = os.MkdirAll(agyCfgDir, 0o700)
	_ = os.WriteFile(filepath.Join(agyCfgDir, "oauth_credentials.json"), []byte(`{"gemini_api_key":"AIzaMockKey"}`), 0o600)

	t.Setenv("GO_WANT_MOCK_AGY", "1")
	t.Setenv("MOCK_AGY_SCENARIO", "exec_err_individual_quota")

	eng := New(config.SlotConfig{
		SlotID:     "agy-acp-quota",
		EngineType: config.EngineAntigravityCLI,
		HomeDir:    slotHome,
		CLIBinary:  exe,
		Models:     []string{"gemini-4-argon-high"},
		Enabled:    true,
	})
	defer eng.Close()

	var textOut string
	var gotErr *edgepb.ErrorDetail
	if err := eng.Infer(context.Background(), &edgepb.CanonicalRequest{
		RequestID:       "r-quota",
		ConversationKey: "conv-quota",
		Model:           "gemini-4-argon-high",
		Messages: []*edgepb.CanonicalMessage{
			{
				Role:   "user",
				Blocks: []*edgepb.ContentBlock{{Type: "text", Text: "hello"}},
			},
		},
	}, func(ev *edgepb.CanonicalEvent) error {
		if ev.EventType == edgepb.EventTextDelta {
			textOut += ev.Text
		}
		if ev.EventType == edgepb.EventError {
			gotErr = ev.Error
		}
		return nil
	}); err != nil {
		t.Fatalf("unexpected Infer return error: %v", err)
	}

	if textOut != "" {
		t.Fatalf("expected quota banner NOT emitted as TextDelta, got %q", textOut)
	}
	wantRetry := int32(17*3600 + 12*60 + 20)
	if gotErr == nil || gotErr.HTTPStatus != 429 || !gotErr.RateLimited || gotErr.RetryAfterSeconds != wantRetry {
		t.Fatalf("expected 429 rate_limit EventError with retry=%d, got %+v", wantRetry, gotErr)
	}
}
