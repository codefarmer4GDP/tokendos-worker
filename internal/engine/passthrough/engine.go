package passthrough

import (
	"bufio"
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"net/url"
	"strings"
	"sync/atomic"
	"time"

	"github.com/codefarmer4GDP/tokendos-worker/internal/config"
	"github.com/codefarmer4GDP/tokendos-worker/internal/engine"
	edgepb "github.com/codefarmer4GDP/tokendos-worker/internal/proto"
)

// Engine 面向私有 API Key / Ollama / vLLM 的 L0 直通引擎
type Engine struct {
	slot          config.SlotConfig
	client        *http.Client
	sem           chan struct{}
	activeStreams atomic.Int32
	closed        atomic.Bool
	lastErr       atomic.Value
}

func New(slot config.SlotConfig) *Engine {
	slot.ApplyDefaults()
	transport := &http.Transport{
		MaxIdleConns:        64,
		MaxIdleConnsPerHost: 32,
		IdleConnTimeout:     90 * time.Second,
	}
	if p := strings.TrimSpace(slot.ProxyURL); p != "" && !strings.EqualFold(p, "direct") {
		if u, err := url.Parse(p); err == nil {
			transport.Proxy = http.ProxyURL(u)
		}
	}
	maxConc := slot.MaxConcurrency
	if maxConc <= 0 {
		maxConc = 8
	}
	return &Engine{
		slot: slot,
		client: &http.Client{
			Transport: transport,
		},
		sem: make(chan struct{}, maxConc),
	}
}

func (e *Engine) Start(ctx context.Context) error {
	if strings.TrimSpace(e.slot.UpstreamBaseURL) == "" {
		return fmt.Errorf("passthrough: 槽位 %s 未配置 upstream_base_url", e.slot.SlotID)
	}
	return nil
}

func (e *Engine) Health() engine.HealthStatus {
	if e.closed.Load() {
		return engine.HealthStatus{Healthy: false, Status: "STOPPED", UpdatedAt: time.Now()}
	}
	var lastErrStr string
	if v := e.lastErr.Load(); v != nil {
		lastErrStr, _ = v.(string)
	}
	return engine.HealthStatus{
		Healthy:       true,
		Status:        "ONLINE",
		ActiveStreams: e.activeStreams.Load(),
		LastError:     lastErrStr,
		UpdatedAt:     time.Now(),
	}
}

func (e *Engine) SlotState() engine.SlotRuntimeState {
	status := "ONLINE"
	if e.closed.Load() {
		status = "STOPPED"
	} else if e.activeStreams.Load() >= int32(cap(e.sem)) {
		status = "BUSY"
	}
	return engine.SlotRuntimeState{
		SlotID:         e.slot.SlotID,
		EngineType:     config.EngineHTTPPassthrough,
		CapabilityTier: config.TierL0,
		Models:         e.slot.Models,
		Status:         status,
		ActiveStreams:  e.activeStreams.Load(),
		MaxConcurrency: int32(cap(e.sem)),
		SoftCapPercent: int32(e.slot.SoftCapPercent),
	}
}

func (e *Engine) Close() error {
	e.closed.Store(true)
	return nil
}

func (e *Engine) Infer(ctx context.Context, req *edgepb.CanonicalRequest, emit engine.EventEmitter) error {
	if e.closed.Load() {
		return fmt.Errorf("passthrough: 引擎已关闭")
	}
	select {
	case e.sem <- struct{}{}:
		defer func() { <-e.sem }()
	case <-ctx.Done():
		return ctx.Err()
	}

	e.activeStreams.Add(1)
	defer e.activeStreams.Add(-1)

	protocol := strings.ToUpper(strings.TrimSpace(e.slot.UpstreamProtocol))
	if protocol == "ANTHROPIC" {
		return e.inferAnthropic(ctx, req, emit)
	}
	return e.inferOpenAI(ctx, req, emit)
}

func (e *Engine) inferOpenAI(ctx context.Context, req *edgepb.CanonicalRequest, emit engine.EventEmitter) error {
	base := strings.TrimRight(strings.TrimSpace(e.slot.UpstreamBaseURL), "/")
	endpoint := base + "/chat/completions"
	if strings.HasSuffix(base, "/chat/completions") {
		endpoint = base
	}

	payload := buildOpenAIPayload(req)
	bodyBytes, err := json.Marshal(payload)
	if err != nil {
		return err
	}

	httpReq, err := http.NewRequestWithContext(ctx, http.MethodPost, endpoint, bytes.NewReader(bodyBytes))
	if err != nil {
		return err
	}
	httpReq.Header.Set("Content-Type", "application/json")
	httpReq.Header.Set("Accept", "text/event-stream")
	if e.slot.UpstreamAPIKey != "" {
		httpReq.Header.Set("Authorization", "Bearer "+e.slot.UpstreamAPIKey)
	}

	resp, err := e.client.Do(httpReq)
	if err != nil {
		e.lastErr.Store(err.Error())
		return err
	}
	defer resp.Body.Close()

	var seq uint64 = 1
	nextSeq := func() uint64 {
		s := seq
		seq++
		return s
	}

	if resp.StatusCode >= 400 {
		raw, _ := io.ReadAll(io.LimitReader(resp.Body, 8192))
		msg := strings.TrimSpace(string(raw))
		_ = emit(&edgepb.CanonicalEvent{
			RequestID: req.RequestID,
			Seq:       nextSeq(),
			EventType: edgepb.EventError,
			Error: &edgepb.ErrorDetail{
				Code:        fmt.Sprintf("upstream_http_%d", resp.StatusCode),
				HTTPStatus:  int32(resp.StatusCode),
				Message:     msg,
				Retryable:   resp.StatusCode >= 500 || resp.StatusCode == 429,
				AuthExpired: resp.StatusCode == 401 || resp.StatusCode == 403,
				RateLimited: resp.StatusCode == 429,
			},
		})
		return nil
	}

	var stopFilter *engine.StopSequenceFilter
	if req.Sampling != nil && len(req.Sampling.StopSequences) > 0 {
		stopFilter = engine.NewStopSequenceFilter(req.Sampling.StopSequences)
	}

	usage := &edgepb.UsageReceipt{
		EngineType:    config.EngineHTTPPassthrough,
		UpstreamModel: req.Model,
	}
	stopReason := "end_turn"
	activeToolCalls := make(map[int]string) // index -> callID

	scanner := bufio.NewScanner(resp.Body)
	scanner.Buffer(make([]byte, 0, 64*1024), 2*1024*1024)

	for scanner.Scan() {
		line := strings.TrimSpace(scanner.Text())
		if !strings.HasPrefix(line, "data:") {
			continue
		}
		dataStr := strings.TrimSpace(strings.TrimPrefix(line, "data:"))
		if dataStr == "" || dataStr == "[DONE]" {
			continue
		}

		var chunk struct {
			Model   string `json:"model"`
			Choices []struct {
				Delta struct {
					Content          string `json:"content"`
					ReasoningContent string `json:"reasoning_content"`
					ToolCalls        []struct {
						Index    int    `json:"index"`
						ID       string `json:"id"`
						Function struct {
							Name      string `json:"name"`
							Arguments string `json:"arguments"`
						} `json:"function"`
					} `json:"tool_calls"`
				} `json:"delta"`
				FinishReason string `json:"finish_reason"`
			} `json:"choices"`
			Usage *struct {
				PromptTokens        int32 `json:"prompt_tokens"`
				CompletionTokens    int32 `json:"completion_tokens"`
				PromptTokensDetails struct {
					CachedTokens int32 `json:"cached_tokens"`
				} `json:"prompt_tokens_details"`
				CompletionTokensDetails struct {
					ReasoningTokens int32 `json:"reasoning_tokens"`
				} `json:"completion_tokens_details"`
			} `json:"usage"`
		}
		if err := json.Unmarshal([]byte(dataStr), &chunk); err != nil {
			continue
		}
		if chunk.Model != "" {
			usage.UpstreamModel = chunk.Model
		}
		if chunk.Usage != nil {
			uncached := chunk.Usage.PromptTokens - chunk.Usage.PromptTokensDetails.CachedTokens
			if uncached < 0 {
				uncached = 0
			}
			usage.UncachedInputTokens = uncached
			usage.CacheReadTokens = chunk.Usage.PromptTokensDetails.CachedTokens
			usage.OutputTokens = chunk.Usage.CompletionTokens
			usage.ReasoningTokens = chunk.Usage.CompletionTokensDetails.ReasoningTokens
			usage.UsageAvailable = true
		}

		for _, ch := range chunk.Choices {
			if ch.Delta.ReasoningContent != "" {
				if err := emit(&edgepb.CanonicalEvent{
					RequestID: req.RequestID,
					Seq:       nextSeq(),
					EventType: edgepb.EventThinkingDelta,
					Text:      ch.Delta.ReasoningContent,
				}); err != nil {
					return err
				}
			}
			if ch.Delta.Content != "" {
				textOut := ch.Delta.Content
				var hitStop bool
				if stopFilter.HasStops() {
					textOut, _, hitStop = stopFilter.Feed(textOut)
				}
				if textOut != "" {
					if err := emit(&edgepb.CanonicalEvent{
						RequestID: req.RequestID,
						Seq:       nextSeq(),
						EventType: edgepb.EventTextDelta,
						Text:      textOut,
					}); err != nil {
						return err
					}
				}
				if hitStop {
					stopReason = "stop_sequence"
					goto finishStream
				}
			}
			for _, tc := range ch.Delta.ToolCalls {
				callID := tc.ID
				if callID != "" {
					activeToolCalls[tc.Index] = callID
					if err := emit(&edgepb.CanonicalEvent{
						RequestID: req.RequestID,
						Seq:       nextSeq(),
						EventType: edgepb.EventToolCallStart,
						CallID:    callID,
						ToolName:  tc.Function.Name,
					}); err != nil {
						return err
					}
				} else {
					callID = activeToolCalls[tc.Index]
				}
				if tc.Function.Arguments != "" && callID != "" {
					if err := emit(&edgepb.CanonicalEvent{
						RequestID:     req.RequestID,
						Seq:           nextSeq(),
						EventType:     edgepb.EventToolCallArgsDelta,
						CallID:        callID,
						ArgsJSONChunk: tc.Function.Arguments,
					}); err != nil {
						return err
					}
				}
			}
			if ch.FinishReason == "tool_calls" {
				stopReason = "tool_use"
			} else if ch.FinishReason == "length" {
				stopReason = "max_tokens"
			}
		}
	}

	if rem := stopFilter.Flush(); rem != "" {
		_ = emit(&edgepb.CanonicalEvent{
			RequestID: req.RequestID,
			Seq:       nextSeq(),
			EventType: edgepb.EventTextDelta,
			Text:      rem,
		})
	}

finishStream:
	for _, callID := range activeToolCalls {
		_ = emit(&edgepb.CanonicalEvent{
			RequestID: req.RequestID,
			Seq:       nextSeq(),
			EventType: edgepb.EventToolCallEnd,
			CallID:    callID,
		})
	}

	return emit(&edgepb.CanonicalEvent{
		RequestID:  req.RequestID,
		Seq:        nextSeq(),
		EventType:  edgepb.EventFinish,
		StopReason: stopReason,
		Usage:      usage,
	})
}

func (e *Engine) inferAnthropic(ctx context.Context, req *edgepb.CanonicalRequest, emit engine.EventEmitter) error {
	base := strings.TrimRight(strings.TrimSpace(e.slot.UpstreamBaseURL), "/")
	endpoint := base + "/v1/messages"
	if strings.HasSuffix(base, "/v1") {
		endpoint = base + "/messages"
	} else if strings.HasSuffix(base, "/messages") {
		endpoint = base
	}

	payload := buildAnthropicPayload(req)
	bodyBytes, err := json.Marshal(payload)
	if err != nil {
		return err
	}

	httpReq, err := http.NewRequestWithContext(ctx, http.MethodPost, endpoint, bytes.NewReader(bodyBytes))
	if err != nil {
		return err
	}
	httpReq.Header.Set("Content-Type", "application/json")
	httpReq.Header.Set("Accept", "text/event-stream")
	httpReq.Header.Set("anthropic-version", "2023-06-01")
	if e.slot.UpstreamAPIKey != "" {
		httpReq.Header.Set("x-api-key", e.slot.UpstreamAPIKey)
	}

	resp, err := e.client.Do(httpReq)
	if err != nil {
		e.lastErr.Store(err.Error())
		return err
	}
	defer resp.Body.Close()

	var seq uint64 = 1
	nextSeq := func() uint64 {
		s := seq
		seq++
		return s
	}

	if resp.StatusCode >= 400 {
		raw, _ := io.ReadAll(io.LimitReader(resp.Body, 8192))
		_ = emit(&edgepb.CanonicalEvent{
			RequestID: req.RequestID,
			Seq:       nextSeq(),
			EventType: edgepb.EventError,
			Error: &edgepb.ErrorDetail{
				Code:        fmt.Sprintf("upstream_http_%d", resp.StatusCode),
				HTTPStatus:  int32(resp.StatusCode),
				Message:     strings.TrimSpace(string(raw)),
				Retryable:   resp.StatusCode >= 500 || resp.StatusCode == 429,
				AuthExpired: resp.StatusCode == 401 || resp.StatusCode == 403,
				RateLimited: resp.StatusCode == 429,
			},
		})
		return nil
	}

	usage := &edgepb.UsageReceipt{
		EngineType:    config.EngineHTTPPassthrough,
		UpstreamModel: req.Model,
	}
	stopReason := "end_turn"
	blockIndexToCallID := make(map[int]string)

	scanner := bufio.NewScanner(resp.Body)
	scanner.Buffer(make([]byte, 0, 64*1024), 2*1024*1024)

	for scanner.Scan() {
		line := strings.TrimSpace(scanner.Text())
		if !strings.HasPrefix(line, "data:") {
			continue
		}
		dataStr := strings.TrimSpace(strings.TrimPrefix(line, "data:"))
		if dataStr == "" {
			continue
		}
		var ev struct {
			Type    string `json:"type"`
			Index   int    `json:"index"`
			Message struct {
				Model string `json:"model"`
				Usage struct {
					InputTokens              int32 `json:"input_tokens"`
					CacheReadInputTokens     int32 `json:"cache_read_input_tokens"`
					CacheCreationInputTokens int32 `json:"cache_creation_input_tokens"`
					OutputTokens             int32 `json:"output_tokens"`
				} `json:"usage"`
			} `json:"message"`
			ContentBlock struct {
				Type string `json:"type"`
				ID   string `json:"id"`
				Name string `json:"name"`
			} `json:"content_block"`
			Delta struct {
				Type        string `json:"type"`
				Text        string `json:"text"`
				Thinking    string `json:"thinking"`
				Signature   string `json:"signature"`
				PartialJSON string `json:"partial_json"`
				StopReason  string `json:"stop_reason"`
			} `json:"delta"`
			Usage struct {
				OutputTokens int32 `json:"output_tokens"`
			} `json:"usage"`
		}
		if err := json.Unmarshal([]byte(dataStr), &ev); err != nil {
			continue
		}
		switch ev.Type {
		case "message_start":
			if ev.Message.Model != "" {
				usage.UpstreamModel = ev.Message.Model
			}
			usage.UncachedInputTokens = ev.Message.Usage.InputTokens
			usage.CacheReadTokens = ev.Message.Usage.CacheReadInputTokens
			usage.CacheWrite5mTokens = ev.Message.Usage.CacheCreationInputTokens
			usage.OutputTokens = ev.Message.Usage.OutputTokens
			usage.UsageAvailable = true
		case "content_block_start":
			if ev.ContentBlock.Type == "tool_use" && ev.ContentBlock.ID != "" {
				blockIndexToCallID[ev.Index] = ev.ContentBlock.ID
				if err := emit(&edgepb.CanonicalEvent{
					RequestID: req.RequestID,
					Seq:       nextSeq(),
					EventType: edgepb.EventToolCallStart,
					CallID:    ev.ContentBlock.ID,
					ToolName:  ev.ContentBlock.Name,
				}); err != nil {
					return err
				}
			}
		case "content_block_delta":
			switch ev.Delta.Type {
			case "text_delta":
				if ev.Delta.Text != "" {
					if err := emit(&edgepb.CanonicalEvent{
						RequestID: req.RequestID,
						Seq:       nextSeq(),
						EventType: edgepb.EventTextDelta,
						Text:      ev.Delta.Text,
					}); err != nil {
						return err
					}
				}
			case "thinking_delta", "signature_delta":
				if err := emit(&edgepb.CanonicalEvent{
					RequestID: req.RequestID,
					Seq:       nextSeq(),
					EventType: edgepb.EventThinkingDelta,
					Text:      ev.Delta.Thinking,
					Signature: ev.Delta.Signature,
				}); err != nil {
					return err
				}
			case "input_json_delta":
				if callID, ok := blockIndexToCallID[ev.Index]; ok && ev.Delta.PartialJSON != "" {
					if err := emit(&edgepb.CanonicalEvent{
						RequestID:     req.RequestID,
						Seq:           nextSeq(),
						EventType:     edgepb.EventToolCallArgsDelta,
						CallID:        callID,
						ArgsJSONChunk: ev.Delta.PartialJSON,
					}); err != nil {
						return err
					}
				}
			}
		case "content_block_stop":
			if callID, ok := blockIndexToCallID[ev.Index]; ok {
				if err := emit(&edgepb.CanonicalEvent{
					RequestID: req.RequestID,
					Seq:       nextSeq(),
					EventType: edgepb.EventToolCallEnd,
					CallID:    callID,
				}); err != nil {
					return err
				}
			}
		case "message_delta":
			if ev.Delta.StopReason != "" {
				stopReason = ev.Delta.StopReason
			}
			if ev.Usage.OutputTokens > 0 {
				usage.OutputTokens = ev.Usage.OutputTokens
				usage.UsageAvailable = true
			}
		}
	}

	return emit(&edgepb.CanonicalEvent{
		RequestID:  req.RequestID,
		Seq:        nextSeq(),
		EventType:  edgepb.EventFinish,
		StopReason: stopReason,
		Usage:      usage,
	})
}

func buildOpenAIImageURL(b *edgepb.ContentBlock) string {
	if b == nil {
		return ""
	}
	raw := strings.TrimSpace(b.DataOrURL)
	if raw == "" {
		return ""
	}
	if resolved, err := engine.ResolveImageSource(b); err == nil && resolved != nil {
		if resolved.IsURL {
			return resolved.URL
		}
		return "data:" + resolved.MIMEType + ";base64," + resolved.Base64
	}
	lowerRaw := strings.ToLower(raw)
	if strings.Contains(raw, "://") || strings.HasPrefix(lowerRaw, "data:") {
		return raw
	}
	mt := engine.NormalizeImageMIME(b.MediaType)
	if mt == "" {
		mt = engine.DefaultImageMIME
	}
	return "data:" + mt + ";base64," + engine.StripBase64Whitespace(raw)
}

func buildAnthropicImageBlock(b *edgepb.ContentBlock) map[string]any {
	if b == nil {
		return nil
	}
	raw := strings.TrimSpace(b.DataOrURL)
	if raw == "" {
		return nil
	}
	if resolved, err := engine.ResolveImageSource(b); err == nil && resolved != nil {
		if resolved.IsURL {
			return map[string]any{
				"type": "image",
				"source": map[string]any{
					"type": "url",
					"url":  resolved.URL,
				},
			}
		}
		return map[string]any{
			"type": "image",
			"source": map[string]any{
				"type":       "base64",
				"media_type": resolved.MIMEType,
				"data":       resolved.Base64,
			},
		}
	}
	if strings.Contains(raw, "://") {
		return map[string]any{
			"type": "image",
			"source": map[string]any{
				"type": "url",
				"url":  raw,
			},
		}
	}
	mt := engine.NormalizeImageMIME(b.MediaType)
	if mt == "" {
		mt = engine.DefaultImageMIME
	}
	return map[string]any{
		"type": "image",
		"source": map[string]any{
			"type":       "base64",
			"media_type": mt,
			"data":       engine.StripBase64Whitespace(raw),
		},
	}
}

func buildOpenAIPayload(req *edgepb.CanonicalRequest) map[string]any {
	var messages []map[string]any
	if sys := engine.ExtractSystemText(req); sys != "" {
		messages = append(messages, map[string]any{"role": "system", "content": sys})
	}
	for _, m := range req.Messages {
		if m == nil {
			continue
		}
		var parts []map[string]any
		var textParts []string
		var toolCalls []map[string]any
		hasImages := false
		for _, b := range m.Blocks {
			if b == nil {
				continue
			}
			switch strings.ToLower(strings.TrimSpace(b.Type)) {
			case "tool_use":
				toolCalls = append(toolCalls, map[string]any{
					"id":   b.CallID,
					"type": "function",
					"function": map[string]any{
						"name":      b.ToolName,
						"arguments": b.ArgumentsJSON,
					},
				})
			case "tool_result":
				messages = append(messages, map[string]any{
					"role":         "tool",
					"tool_call_id": b.CallID,
					"content":      b.Text,
				})
			case "image":
				if urlPart := buildOpenAIImageURL(b); urlPart != "" {
					hasImages = true
					parts = append(parts, map[string]any{
						"type":      "image_url",
						"image_url": map[string]any{"url": urlPart},
					})
				}
			default:
				if b.Text != "" {
					textParts = append(textParts, b.Text)
					parts = append(parts, map[string]any{
						"type": "text",
						"text": b.Text,
					})
				}
			}
		}
		if hasImages {
			msgObj := map[string]any{
				"role":    m.Role,
				"content": parts,
			}
			if len(toolCalls) > 0 {
				msgObj["tool_calls"] = toolCalls
			}
			messages = append(messages, msgObj)
		} else if len(textParts) > 0 || len(toolCalls) > 0 {
			msgObj := map[string]any{
				"role":    m.Role,
				"content": strings.Join(textParts, "\n"),
			}
			if len(toolCalls) > 0 {
				msgObj["tool_calls"] = toolCalls
			}
			messages = append(messages, msgObj)
		}
	}

	out := map[string]any{
		"model":          req.Model,
		"messages":       messages,
		"stream":         true,
		"stream_options": map[string]any{"include_usage": true},
	}
	if len(req.Tools) > 0 {
		var tools []map[string]any
		for _, t := range req.Tools {
			if t == nil {
				continue
			}
			var schema any = map[string]any{"type": "object", "properties": map[string]any{}}
			if t.InputSchemaJSON != "" {
				_ = json.Unmarshal([]byte(t.InputSchemaJSON), &schema)
			}
			tools = append(tools, map[string]any{
				"type": "function",
				"function": map[string]any{
					"name":        t.Name,
					"description": t.Description,
					"parameters":  schema,
				},
			})
		}
		out["tools"] = tools
	}
	if req.Sampling != nil {
		if req.Sampling.MaxTokens > 0 {
			out["max_tokens"] = req.Sampling.MaxTokens
		}
		if req.Sampling.HasTemperature {
			out["temperature"] = req.Sampling.Temperature
		}
		if req.Sampling.HasTopP {
			out["top_p"] = req.Sampling.TopP
		}
		if len(req.Sampling.StopSequences) > 0 {
			out["stop"] = req.Sampling.StopSequences
		}
	}
	return out
}

func buildAnthropicPayload(req *edgepb.CanonicalRequest) map[string]any {
	var messages []map[string]any
	for _, m := range req.Messages {
		if m == nil {
			continue
		}
		role := m.Role
		if role == "tool" {
			role = "user"
		}
		var blocks []map[string]any
		for _, b := range m.Blocks {
			if b == nil {
				continue
			}
			switch strings.ToLower(strings.TrimSpace(b.Type)) {
			case "tool_use":
				var input any = map[string]any{}
				if b.ArgumentsJSON != "" {
					_ = json.Unmarshal([]byte(b.ArgumentsJSON), &input)
				}
				blocks = append(blocks, map[string]any{
					"type":  "tool_use",
					"id":    b.CallID,
					"name":  b.ToolName,
					"input": input,
				})
			case "tool_result":
				blocks = append(blocks, map[string]any{
					"type":        "tool_result",
					"tool_use_id": b.CallID,
					"content":     b.Text,
					"is_error":    b.IsError,
				})
			case "image":
				if imgBlock := buildAnthropicImageBlock(b); imgBlock != nil {
					blocks = append(blocks, imgBlock)
				}
			default:
				if b.Text != "" {
					blocks = append(blocks, map[string]any{
						"type": "text",
						"text": b.Text,
					})
				}
			}
		}
		if len(blocks) > 0 {
			messages = append(messages, map[string]any{
				"role":    role,
				"content": blocks,
			})
		}
	}

	// 参考 sub2api gateway_messages_cache.go / gateway_tool_rewrite.go 稳定 4 断点策略：
	// 1) system 最后一个文本块  2) tools 最后一个工具  3) 倒数第 2 条 user 消息（len>=4）  4) 最后 1 条消息
	ephemeralCache := map[string]any{"type": "ephemeral"}
	if len(messages) > 0 {
		injectCacheControlOnLastBlock(messages[len(messages)-1], ephemeralCache)
		if len(messages) >= 4 {
			userCount := 0
			for i := len(messages) - 1; i >= 0; i-- {
				if role, _ := messages[i]["role"].(string); role != "user" {
					continue
				}
				userCount++
				if userCount == 2 {
					injectCacheControlOnLastBlock(messages[i], ephemeralCache)
					break
				}
			}
		}
	}

	maxTok := int32(4096)
	if req.Sampling != nil && req.Sampling.MaxTokens > 0 {
		maxTok = req.Sampling.MaxTokens
	}
	out := map[string]any{
		"model":      req.Model,
		"max_tokens": maxTok,
		"messages":   messages,
		"stream":     true,
	}
	if sys := engine.ExtractSystemText(req); sys != "" {
		out["system"] = []map[string]any{
			{
				"type":          "text",
				"text":          sys,
				"cache_control": ephemeralCache,
			},
		}
	}
	if len(req.Tools) > 0 {
		var tools []map[string]any
		for _, t := range req.Tools {
			if t == nil {
				continue
			}
			var schema any = map[string]any{"type": "object", "properties": map[string]any{}}
			if t.InputSchemaJSON != "" {
				_ = json.Unmarshal([]byte(t.InputSchemaJSON), &schema)
			}
			tools = append(tools, map[string]any{
				"name":         t.Name,
				"description":  t.Description,
				"input_schema": schema,
			})
		}
		if len(tools) > 0 {
			tools[len(tools)-1]["cache_control"] = ephemeralCache
			out["tools"] = tools
		}
	}
	return out
}

func injectCacheControlOnLastBlock(msg map[string]any, cacheControl map[string]any) {
	blocks, ok := msg["content"].([]map[string]any)
	if !ok || len(blocks) == 0 {
		return
	}
	blocks[len(blocks)-1]["cache_control"] = cacheControl
}
