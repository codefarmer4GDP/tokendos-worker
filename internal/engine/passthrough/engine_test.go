package passthrough

import (
	"context"
	"fmt"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"

	"github.com/codefarmer4GDP/tokendos-worker/internal/config"
	edgepb "github.com/codefarmer4GDP/tokendos-worker/internal/proto"
)

func TestOpenAIPassthroughStreamAndToolCalls(t *testing.T) {
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.Header.Get("Authorization") != "Bearer sk-test-openai" {
			w.WriteHeader(http.StatusUnauthorized)
			return
		}
		w.Header().Set("Content-Type", "text/event-stream")
		chunks := []string{
			`data: {"model":"qwen3-coder","choices":[{"delta":{"reasoning_content":"Thinking..."}}]}`,
			`data: {"model":"qwen3-coder","choices":[{"delta":{"content":"Hello from vLLM"}}]}`,
			`data: {"model":"qwen3-coder","choices":[{"delta":{"tool_calls":[{"index":0,"id":"call_01","function":{"name":"read","arguments":"{\"path\":\"a.go\"}"}}]},"finish_reason":"tool_calls"}]}`,
			`data: {"model":"qwen3-coder","choices":[],"usage":{"prompt_tokens":1000,"completion_tokens":50,"prompt_tokens_details":{"cached_tokens":800},"completion_tokens_details":{"reasoning_tokens":10}}}`,
			`data: [DONE]`,
		}
		for _, c := range chunks {
			fmt.Fprintln(w, c)
			fmt.Fprintln(w)
		}
	}))
	defer srv.Close()

	eng := New(config.SlotConfig{
		SlotID:           "http-openai-1",
		EngineType:       config.EngineHTTPPassthrough,
		UpstreamBaseURL:  srv.URL,
		UpstreamAPIKey:   "sk-test-openai",
		UpstreamProtocol: "OPENAI",
		MaxConcurrency:   4,
		Enabled:          true,
	})
	if err := eng.Start(context.Background()); err != nil {
		t.Fatalf("Start failed: %v", err)
	}
	defer eng.Close()

	if eng.SlotState().CapabilityTier != config.TierL0 {
		t.Fatalf("expected tier L0, got %s", eng.SlotState().CapabilityTier)
	}

	req := &edgepb.CanonicalRequest{
		RequestID: "req-oai-1",
		Model:     "qwen3-coder",
		Messages: []*edgepb.CanonicalMessage{
			{Role: "user", Blocks: []*edgepb.ContentBlock{{Type: "text", Text: "Read a.go"}}},
		},
	}

	var events []*edgepb.CanonicalEvent
	err := eng.Infer(context.Background(), req, func(ev *edgepb.CanonicalEvent) error {
		events = append(events, ev)
		return nil
	})
	if err != nil {
		t.Fatalf("Infer failed: %v", err)
	}

	var gotText, gotThinking, gotToolArgs string
	var finishEv *edgepb.CanonicalEvent
	for _, ev := range events {
		switch ev.EventType {
		case edgepb.EventThinkingDelta:
			gotThinking += ev.Text
		case edgepb.EventTextDelta:
			gotText += ev.Text
		case edgepb.EventToolCallArgsDelta:
			gotToolArgs += ev.ArgsJSONChunk
		case edgepb.EventFinish:
			finishEv = ev
		}
	}
	if gotThinking != "Thinking..." || gotText != "Hello from vLLM" || !strings.Contains(gotToolArgs, "a.go") {
		t.Fatalf("unexpected events: thinking=%q text=%q args=%q", gotThinking, gotText, gotToolArgs)
	}
	if finishEv == nil || finishEv.StopReason != "tool_use" || finishEv.Usage == nil {
		t.Fatalf("unexpected finish event: %+v", finishEv)
	}
	// prompt_tokens=1000, cached=800 -> uncached=200
	if finishEv.Usage.UncachedInputTokens != 200 || finishEv.Usage.CacheReadTokens != 800 || finishEv.Usage.OutputTokens != 50 {
		t.Fatalf("unexpected usage calculation: %+v", finishEv.Usage)
	}
}

func TestAnthropicPassthroughStream(t *testing.T) {
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "text/event-stream")
		chunks := []string{
			`data: {"type":"message_start","message":{"model":"claude-3-7-sonnet","usage":{"input_tokens":15,"cache_read_input_tokens":1200,"cache_creation_input_tokens":300,"output_tokens":1}}}`,
			`data: {"type":"content_block_delta","index":0,"delta":{"type":"text_delta","text":"Anthropic response"}}`,
			`data: {"type":"message_delta","delta":{"stop_reason":"end_turn"},"usage":{"output_tokens":42}}`,
		}
		for _, c := range chunks {
			fmt.Fprintln(w, c)
			fmt.Fprintln(w)
		}
	}))
	defer srv.Close()

	eng := New(config.SlotConfig{
		SlotID:           "http-anth-1",
		EngineType:       config.EngineHTTPPassthrough,
		UpstreamBaseURL:  srv.URL,
		UpstreamAPIKey:   "sk-ant-test",
		UpstreamProtocol: "ANTHROPIC",
		Enabled:          true,
	})

	req := &edgepb.CanonicalRequest{
		RequestID: "req-ant-1",
		Model:     "claude-3-7-sonnet",
		Messages: []*edgepb.CanonicalMessage{
			{Role: "user", Blocks: []*edgepb.ContentBlock{{Type: "text", Text: "Hi"}}},
		},
	}

	var finishEv *edgepb.CanonicalEvent
	var text string
	err := eng.Infer(context.Background(), req, func(ev *edgepb.CanonicalEvent) error {
		if ev.EventType == edgepb.EventTextDelta {
			text += ev.Text
		}
		if ev.EventType == edgepb.EventFinish {
			finishEv = ev
		}
		return nil
	})
	if err != nil {
		t.Fatalf("Infer failed: %v", err)
	}
	if text != "Anthropic response" || finishEv == nil || finishEv.Usage.CacheReadTokens != 1200 || finishEv.Usage.OutputTokens != 42 {
		t.Fatalf("unexpected anthropic passthrough output: text=%q finish=%+v", text, finishEv)
	}
}

func TestBuildAnthropicPayloadCacheBreakpoints(t *testing.T) {
	req := &edgepb.CanonicalRequest{
		Model:        "claude-sonnet-4-5",
		SystemBlocks: []*edgepb.ContentBlock{{Type: "text", Text: "You are Claude Code."}},
		Tools: []*edgepb.ToolDef{
			{Name: "Read", Description: "Read file", InputSchemaJSON: `{"type":"object"}`},
			{Name: "Edit", Description: "Edit file", InputSchemaJSON: `{"type":"object"}`},
		},
		Messages: []*edgepb.CanonicalMessage{
			{Role: "user", Blocks: []*edgepb.ContentBlock{{Type: "text", Text: "m1"}}},
			{Role: "assistant", Blocks: []*edgepb.ContentBlock{{Type: "text", Text: "a1"}}},
			{Role: "user", Blocks: []*edgepb.ContentBlock{{Type: "text", Text: "m2"}}},
			{Role: "assistant", Blocks: []*edgepb.ContentBlock{{Type: "text", Text: "a2"}}},
			{Role: "user", Blocks: []*edgepb.ContentBlock{{Type: "text", Text: "m3"}}},
		},
	}

	payload := buildAnthropicPayload(req)
	sysBlocks, ok := payload["system"].([]map[string]any)
	if !ok || len(sysBlocks) != 1 || sysBlocks[0]["cache_control"] == nil {
		t.Fatalf("expected system block with cache_control, got %#v", payload["system"])
	}
	tools, ok := payload["tools"].([]map[string]any)
	if !ok || len(tools) != 2 || tools[0]["cache_control"] != nil || tools[1]["cache_control"] == nil {
		t.Fatalf("expected cache_control on last tool only, got %#v", payload["tools"])
	}
	msgs, ok := payload["messages"].([]map[string]any)
	if !ok || len(msgs) != 5 {
		t.Fatalf("unexpected messages: %#v", payload["messages"])
	}
	// 断点应在倒数第 2 个 user (idx=2) 与最后一条 message (idx=4)
	if msgs[2]["content"].([]map[string]any)[0]["cache_control"] == nil {
		t.Fatalf("expected cache_control on second-to-last user message")
	}
	if msgs[4]["content"].([]map[string]any)[0]["cache_control"] == nil {
		t.Fatalf("expected cache_control on last message")
	}
	if msgs[0]["content"].([]map[string]any)[0]["cache_control"] != nil {
		t.Fatalf("did not expect cache_control on first message")
	}
}

func TestPassthroughPreservesImageBlocksForOpenAIAndAnthropic(t *testing.T) {
	pngB64 := "iVBORw0KGgoAAAANSUhEUgAAAAEAAAABCAYAAAAfFcSJAAAADUlEQVR42mNk+M9QDwADhgGAWjR9awAAAABJRU5ErkJggg=="
	req := &edgepb.CanonicalRequest{
		Model: "gpt-4o",
		Messages: []*edgepb.CanonicalMessage{
			{
				Role: "user",
				Blocks: []*edgepb.ContentBlock{
					{Type: "text", Text: "look at both"},
					{Type: "image", MediaType: "image/png", DataOrURL: "https://example.com/a.png"},
					{Type: "image", MediaType: "image/png", DataOrURL: pngB64[:12] + "\n " + pngB64[12:]},
				},
			},
			{
				Role:   "assistant",
				Blocks: []*edgepb.ContentBlock{{Type: "text", Text: "checked"}},
			},
			{
				Role: "user",
				Blocks: []*edgepb.ContentBlock{
					{Type: "image", MediaType: "image/jpg", DataOrURL: "data:image/jpg;base64," + pngB64},
				},
			},
		},
	}

	oaiPayload := buildOpenAIPayload(req)
	oaiMsgs, ok := oaiPayload["messages"].([]map[string]any)
	if !ok || len(oaiMsgs) != 3 {
		t.Fatalf("expected 3 OpenAI messages, got %#v", oaiPayload["messages"])
	}
	parts0, ok := oaiMsgs[0]["content"].([]map[string]any)
	if !ok || len(parts0) != 3 {
		t.Fatalf("expected 3 multimodal parts in msg0, got %#v", oaiMsgs[0]["content"])
	}
	if parts0[0]["type"] != "text" || parts0[0]["text"] != "look at both" {
		t.Fatalf("unexpected text part: %#v", parts0[0])
	}
	if parts0[1]["type"] != "image_url" || parts0[1]["image_url"].(map[string]any)["url"] != "https://example.com/a.png" {
		t.Fatalf("unexpected url image part: %#v", parts0[1])
	}
	wantDataURL := "data:image/png;base64," + pngB64
	if parts0[2]["type"] != "image_url" || parts0[2]["image_url"].(map[string]any)["url"] != wantDataURL {
		t.Fatalf("unexpected base64 image part: %#v", parts0[2])
	}
	// 纯文本助手消息应保持 string content
	if s, ok := oaiMsgs[1]["content"].(string); !ok || s != "checked" {
		t.Fatalf("expected plain string content for text-only msg, got %#v", oaiMsgs[1]["content"])
	}
	// PNG 字节即使声明 image/jpg 也应被魔数嗅探矫正为 image/png data URL
	parts2, ok := oaiMsgs[2]["content"].([]map[string]any)
	if !ok || len(parts2) != 1 || parts2[0]["image_url"].(map[string]any)["url"] != wantDataURL {
		t.Fatalf("expected sniffed png data URL in msg2, got %#v", oaiMsgs[2]["content"])
	}

	antPayload := buildAnthropicPayload(req)
	antMsgs, ok := antPayload["messages"].([]map[string]any)
	if !ok || len(antMsgs) != 3 {
		t.Fatalf("expected 3 Anthropic messages, got %#v", antPayload["messages"])
	}
	blocks0, ok := antMsgs[0]["content"].([]map[string]any)
	if !ok || len(blocks0) != 3 {
		t.Fatalf("expected 3 blocks in Anthropic msg0, got %#v", antMsgs[0]["content"])
	}
	src1 := blocks0[1]["source"].(map[string]any)
	if blocks0[1]["type"] != "image" || src1["type"] != "url" || src1["url"] != "https://example.com/a.png" {
		t.Fatalf("unexpected Anthropic url image block: %#v", blocks0[1])
	}
	src2 := blocks0[2]["source"].(map[string]any)
	if blocks0[2]["type"] != "image" || src2["type"] != "base64" || src2["media_type"] != "image/png" || src2["data"] != pngB64 {
		t.Fatalf("unexpected Anthropic base64 image block: %#v", blocks0[2])
	}
	blocks2 := antMsgs[2]["content"].([]map[string]any)
	src3 := blocks2[0]["source"].(map[string]any)
	if blocks2[0]["type"] != "image" || src3["type"] != "base64" || src3["media_type"] != "image/png" || src3["data"] != pngB64 {
		t.Fatalf("unexpected Anthropic msg2 image block: %#v", blocks2[0])
	}
}
