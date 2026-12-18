package dispatch

import (
	"context"
	"errors"
	"fmt"
	"strings"
	"sync"
	"time"

	"github.com/codefarmer4GDP/tokendos-worker/internal/config"
	"github.com/codefarmer4GDP/tokendos-worker/internal/engine"
	edgepb "github.com/codefarmer4GDP/tokendos-worker/internal/proto"
)

// SlotTestDefaultPrompt 账号连通性测试默认提示词
const SlotTestDefaultPrompt = "hi"

// slotTestTimeout 单次账号测试的最长等待时间（CLI 引擎冷启动较慢，留足余量）
const slotTestTimeout = 120 * time.Second

// slotTestInflight 防止同一账号被并发重复测试
var slotTestInflight sync.Map // slotID -> struct{}

// SlotTestResult 单账号连通性测试结果（管理面直接 JSON 返回）
type SlotTestResult struct {
	SlotID      string               `json:"slot_id"`
	DisplayName string               `json:"display_name,omitempty"`
	EngineType  string               `json:"engine_type,omitempty"`
	Model       string               `json:"model,omitempty"`
	Prompt      string               `json:"prompt"`
	Reply       string               `json:"reply"`
	Thinking    string               `json:"thinking,omitempty"`
	ElapsedMs   int64                `json:"elapsed_ms"`
	Usage       *edgepb.UsageReceipt `json:"usage,omitempty"`
	OK           bool                 `json:"ok"`
	Error        string               `json:"error,omitempty"`
	ErrorCode    string               `json:"error_code,omitempty"`
	HTTPStatus   int32                `json:"http_status,omitempty"`
	AutoDisabled bool                 `json:"auto_disabled,omitempty"`
	Note         string               `json:"note,omitempty"`
}

// ResolveTestModel 解析测试用模型：显式指定 > 账号配置的首个模型
func ResolveTestModel(cfg config.SlotConfig, explicit string) string {
	if v := strings.TrimSpace(explicit); v != "" {
		return v
	}
	for _, m := range cfg.Models {
		if v := strings.TrimSpace(m); v != "" {
			return v
		}
	}
	return ""
}

// TestSlot 向指定账号发送一次最小化推理请求（默认 "hi"），用于验证账号是否可用。
// 该路径不走调度器选号与失败摘流，避免一次人工测试污染健康分与自动摘流状态。
func (p *Pool) TestSlot(ctx context.Context, slotID, prompt, model string) SlotTestResult {
	slotID = strings.TrimSpace(slotID)
	prompt = strings.TrimSpace(prompt)
	if prompt == "" {
		prompt = SlotTestDefaultPrompt
	}
	res := SlotTestResult{SlotID: slotID, Prompt: prompt}
	if slotID == "" {
		res.Error = "缺少账号 ID"
		return res
	}

	p.mu.RLock()
	ms := p.slots[slotID]
	p.mu.RUnlock()
	if ms == nil {
		res.Error = "未找到账号 " + slotID
		return res
	}

	ms.mu.RLock()
	cfg := ms.Config
	cfg.Models = append([]string(nil), ms.Config.Models...)
	cfg.Tags = append([]string(nil), ms.Config.Tags...)
	cfg.CLIExtraArgs = append([]string(nil), ms.Config.CLIExtraArgs...)
	cfg.ActiveWindow.Days = append([]string(nil), ms.Config.ActiveWindow.Days...)
	eng := ms.Engine
	quotaEmail := ""
	if ms.QuotaSnap != nil {
		quotaEmail = strings.TrimSpace(ms.QuotaSnap.Email)
	}
	ms.mu.RUnlock()

	res.EngineType = cfg.EngineType
	res.DisplayName = strings.TrimSpace(cfg.Name)
	if (res.DisplayName == "" || res.DisplayName == slotID) && quotaEmail != "" {
		res.DisplayName = quotaEmail
	}
	if res.DisplayName == "" {
		res.DisplayName = slotID
	}
	if !cfg.Enabled {
		res.Note = "账号当前处于停用状态，测试结果仅供排查参考"
	}

	res.Model = ResolveTestModel(cfg, model)
	if res.Model == "" {
		res.Error = "该账号未配置模型，请先填写测试模型或到账号配置里补充模型列表"
		return res
	}

	if _, loaded := slotTestInflight.LoadOrStore(slotID, struct{}{}); loaded {
		res.Error = "该账号正在测试中，请稍候再试"
		return res
	}
	defer slotTestInflight.Delete(slotID)

	if eng == nil {
		// 停用槽位未常驻引擎实例，按需创建临时引擎完成单次探测后立即释放，不改变槽位停用状态
		if p.engineFactory != nil {
			eng = p.createEngine(cfg)
		} else {
			eng = DefaultEngineFactory(cfg)
			p.attachEngineCallbacks(eng)
		}
		if eng == nil {
			res.Error = "账号引擎初始化失败"
			return res
		}
		defer func() {
			_ = eng.Close()
		}()
	}

	runCtx, cancel := context.WithTimeout(ctx, slotTestTimeout)
	defer cancel()

	if err := eng.Start(runCtx); err != nil {
		res.Error = "账号引擎启动失败: " + err.Error()
		return res
	}

	req := &edgepb.CanonicalRequest{
		RequestID:       fmt.Sprintf("slot-test-%s-%d", slotID, time.Now().UnixNano()),
		Model:           res.Model,
		IngressProtocol: edgepb.IngressOpenAIChat,
		Stream:          false,
		Messages: []*edgepb.CanonicalMessage{{
			Role:   "user",
			Blocks: []*edgepb.ContentBlock{{Type: "text", Text: prompt}},
		}},
	}

	var reply, thinking strings.Builder
	emit := func(ev *edgepb.CanonicalEvent) error {
		if ev == nil {
			return nil
		}
		switch ev.EventType {
		case edgepb.EventTextDelta:
			reply.WriteString(ev.Text)
		case edgepb.EventThinkingDelta:
			thinking.WriteString(ev.Text)
		case edgepb.EventFinish:
			if ev.Usage != nil {
				res.Usage = ev.Usage
			}
		case edgepb.EventError:
			if ev.Error != nil {
				res.ErrorCode = ev.Error.Code
				res.HTTPStatus = ev.Error.HTTPStatus
				msg := strings.TrimSpace(ev.Error.Message)
				if msg == "" {
					msg = ev.Error.Code
				}
				res.Error = msg
			}
		}
		return nil
	}

	started := time.Now()
	inferErr := eng.Infer(runCtx, req, emit)
	res.ElapsedMs = time.Since(started).Milliseconds()
	res.Reply = strings.TrimSpace(reply.String())
	res.Thinking = strings.TrimSpace(thinking.String())

	if inferErr != nil {
		switch {
		case errors.Is(inferErr, context.DeadlineExceeded):
			res.Error = fmt.Sprintf("测试超时（%d 秒未返回），账号可能不可用", int(slotTestTimeout.Seconds()))
		case errors.Is(inferErr, context.Canceled):
			res.Error = "测试已取消"
		default:
			res.Error = inferErr.Error()
		}
	}
	if res.Error == "" && res.Reply == "" {
		res.Error = "账号返回了空回复"
	}
	if res.Error != "" && cfg.Enabled && (engine.IsAccountSuspendedError(res.Error) || (res.HTTPStatus == 403 && strings.EqualFold(strings.TrimSpace(res.ErrorCode), "authentication_error"))) {
		p.DisableSlotWithReason(slotID, res.Error)
		res.AutoDisabled = true
		res.Note = "检测到账号已被封禁或停用，已自动停用该账号"
	}
	res.OK = res.Error == ""
	return res
}
