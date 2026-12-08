package discovery

import (
	"bufio"
	"bytes"
	"context"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"os"
	"os/exec"
	"path/filepath"
	"sort"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"github.com/codefarmer4GDP/tokendos-worker/internal/auth"
	"github.com/codefarmer4GDP/tokendos-worker/internal/config"
	tdruntime "github.com/codefarmer4GDP/tokendos-worker/internal/runtime"
)

// CodexRPCSession 表示到未修改官方 codex app-server --stdio 的一次原生 JSON-RPC 会话
type CodexRPCSession interface {
	Call(ctx context.Context, method string, params any) (json.RawMessage, error)
	Close() error
}

// CodexRPCResolver 允许优先复用 Pool 中已常驻运行的 codex.Engine，避免重复冷启动子进程
type CodexRPCResolver func(slot config.SlotConfig) (CodexRPCSession, bool)

type codexRPCWireMsg struct {
	JSONRPC string          `json:"jsonrpc"`
	ID      any             `json:"id,omitempty"`
	Method  string          `json:"method,omitempty"`
	Params  json.RawMessage `json:"params,omitempty"`
	Result  json.RawMessage `json:"result,omitempty"`
	Error   *struct {
		Code    int    `json:"code"`
		Message string `json:"message"`
	} `json:"error,omitempty"`
}

type codexRPCPending struct {
	resCh chan json.RawMessage
	errCh chan error
}

type ephemeralCodexSession struct {
	cmd              *exec.Cmd
	stdin            io.WriteCloser
	tmpCodexHome     string
	slotAuthSrcPath  string
	initialAuthHash  string
	slotLockUnlock   func()
	writeMu          sync.Mutex
	mu               sync.Mutex
	closed           bool
	seq              atomic.Int64
	pending          map[string]*codexRPCPending
	lastStderr       atomic.Value
	waitDone         chan struct{}
}

func openCodexRPCSession(ctx context.Context, resolver CodexRPCResolver, basePath string, slot config.SlotConfig) (CodexRPCSession, error) {
	if resolver != nil {
		if sess, ok := resolver(slot); ok && sess != nil {
			return sess, nil
		}
	}
	return openEphemeralCodexSession(ctx, basePath, slot)
}

func openEphemeralCodexSession(ctx context.Context, basePath string, slot config.SlotConfig) (CodexRPCSession, error) {
	bin, extraPathDir, _, _ := tdruntime.ResolveBinary(tdruntime.VendorCodex, slot.CLIBinary)
	if strings.TrimSpace(bin) == "" {
		bin = "codex"
	}

	dirs := candidateHomeDirs(slot.HomeDir, slot.SlotID, basePath)
	lockHome := strings.TrimSpace(slot.HomeDir)
	if lockHome == "" {
		for _, d := range dirs {
			if st, err := os.Stat(d); err == nil && st.IsDir() {
				lockHome = d
				break
			}
		}
	}
	slotLockUnlock, lockErr := tdruntime.AcquireSlotHomeLock(ctx, lockHome)
	if lockErr != nil {
		return nil, lockErr
	}
	releasedLock := false
	releaseOnErr := func() {
		if !releasedLock && slotLockUnlock != nil {
			releasedLock = true
			slotLockUnlock()
		}
	}

	tmpCodexHome, err := os.MkdirTemp("", "tokendos-codex-rpc-*")
	if err != nil {
		releaseOnErr()
		return nil, fmt.Errorf("创建临时 CODEX_HOME 失败: %w", err)
	}
	_ = os.Chmod(tmpCodexHome, 0o700)

	var srcAuthPath, initHash, effectiveHome string
	if len(dirs) > 0 {
		effectiveHome = dirs[0]
	}
	for _, dir := range dirs {
		for _, cand := range []string{
			filepath.Join(dir, ".codex", "auth.json"),
			filepath.Join(dir, "auth.json"),
		} {
			if data, _, rerr := auth.GuardJSONCredentialFile(cand, auth.HasCodexOAuthRT); rerr == nil && len(bytes.TrimSpace(data)) > 0 {
				srcAuthPath = cand
				effectiveHome = dir
				if werr := os.WriteFile(filepath.Join(tmpCodexHome, "auth.json"), data, 0o600); werr == nil {
					sum := sha256.Sum256(data)
					initHash = hex.EncodeToString(sum[:])
				}
				break
			}
		}
		if srcAuthPath != "" {
			break
		}
	}

	args := []string{"app-server", "--stdio"}
	execBin := bin
	if strings.HasSuffix(strings.ToLower(execBin), ".sh") {
		args = append([]string{execBin}, args...)
		execBin = "/bin/sh"
	}

	env := tdruntime.BuildSlotEnv(tdruntime.SlotEnvOptions{
		ExtraPathDir: extraPathDir,
		SlotHome:     effectiveHome,
		ProxyURL:     slot.ProxyURL,
		Provider:     "codex",
		Overrides: []string{
			"CODEX_HOME=" + tmpCodexHome,
			"NO_COLOR=1",
		},
	})

	cmd := exec.Command(execBin, args...)
	cmd.Dir = tmpCodexHome
	cmd.Env = env

	stdin, err := cmd.StdinPipe()
	if err != nil {
		_ = os.RemoveAll(tmpCodexHome)
		releaseOnErr()
		return nil, err
	}
	stdout, err := cmd.StdoutPipe()
	if err != nil {
		_ = stdin.Close()
		_ = os.RemoveAll(tmpCodexHome)
		releaseOnErr()
		return nil, err
	}
	stderr, err := cmd.StderrPipe()
	if err != nil {
		_ = stdin.Close()
		_ = os.RemoveAll(tmpCodexHome)
		releaseOnErr()
		return nil, err
	}

	if err := cmd.Start(); err != nil {
		_ = stdin.Close()
		_ = os.RemoveAll(tmpCodexHome)
		releaseOnErr()
		return nil, fmt.Errorf("启动官方 codex app-server 失败: %w", err)
	}

	sess := &ephemeralCodexSession{
		cmd:             cmd,
		stdin:           stdin,
		tmpCodexHome:    tmpCodexHome,
		slotAuthSrcPath: srcAuthPath,
		initialAuthHash: initHash,
		slotLockUnlock:  slotLockUnlock,
		pending:         make(map[string]*codexRPCPending),
		waitDone:        make(chan struct{}),
	}
	releasedLock = true // 后续交由 sess.Close() 释放

	go sess.readLoop(stdout)
	go sess.drainStderr(stderr)
	go sess.waitExit()

	initParams := map[string]any{
		"clientInfo": map[string]any{
			"name":    "tokendos-worker",
			"title":   "TokenDos Edge Worker",
			"version": "2.0.0",
		},
		"capabilities": map[string]any{
			"experimentalApi": true,
		},
	}
	if _, err := sess.Call(ctx, "initialize", initParams); err != nil {
		_ = sess.Close()
		return nil, fmt.Errorf("codex app-server initialize 握手失败: %w", err)
	}
	_ = sess.sendRaw(map[string]any{
		"jsonrpc": "2.0",
		"method":  "initialized",
	})

	return sess, nil
}

func normalizeCodexRPCID(id any) string {
	switch v := id.(type) {
	case float64:
		return fmt.Sprintf("%.0f", v)
	case int64:
		return fmt.Sprintf("%d", v)
	case int:
		return fmt.Sprintf("%d", v)
	case string:
		return v
	default:
		b, _ := json.Marshal(v)
		return string(b)
	}
}

func (s *ephemeralCodexSession) readLoop(r io.Reader) {
	scanner := bufio.NewScanner(r)
	scanner.Buffer(make([]byte, 0, 64*1024), 4*1024*1024)
	for scanner.Scan() {
		line := strings.TrimSpace(scanner.Text())
		if line == "" {
			continue
		}
		var msg codexRPCWireMsg
		if err := json.Unmarshal([]byte(line), &msg); err != nil {
			continue
		}
		if msg.ID != nil && msg.Method == "" {
			key := normalizeCodexRPCID(msg.ID)
			s.mu.Lock()
			p, ok := s.pending[key]
			if ok {
				delete(s.pending, key)
			}
			s.mu.Unlock()
			if ok {
				if msg.Error != nil {
					p.errCh <- errors.New(msg.Error.Message)
				} else {
					p.resCh <- msg.Result
				}
			}
			continue
		}
		if msg.ID != nil && msg.Method != "" {
			_ = s.sendRaw(map[string]any{
				"jsonrpc": "2.0",
				"id":      msg.ID,
				"error": map[string]any{
					"code":    -32601,
					"message": "Unsupported server request: " + msg.Method,
				},
			})
		}
	}
}

func (s *ephemeralCodexSession) drainStderr(r io.Reader) {
	scanner := bufio.NewScanner(r)
	scanner.Buffer(make([]byte, 0, 16*1024), 256*1024)
	for scanner.Scan() {
		line := strings.TrimSpace(scanner.Text())
		if line != "" {
			s.lastStderr.Store(line)
		}
	}
}

func (s *ephemeralCodexSession) waitExit() {
	err := s.cmd.Wait()
	s.mu.Lock()
	var detail string
	if v := s.lastStderr.Load(); v != nil {
		detail, _ = v.(string)
	}
	exitErr := fmt.Errorf("codex app-server exited: %v", err)
	if detail != "" {
		exitErr = fmt.Errorf("codex app-server exited (%v): %s", err, detail)
	}
	for k, p := range s.pending {
		delete(s.pending, k)
		select {
		case p.errCh <- exitErr:
		default:
		}
	}
	s.mu.Unlock()
	close(s.waitDone)
}

func (s *ephemeralCodexSession) sendRaw(payload any) error {
	data, err := json.Marshal(payload)
	if err != nil {
		return err
	}
	data = append(data, '\n')
	s.writeMu.Lock()
	defer s.writeMu.Unlock()
	if s.stdin == nil {
		return errors.New("codex app-server stdin 不可用")
	}
	_, err = s.stdin.Write(data)
	return err
}

func (s *ephemeralCodexSession) Call(ctx context.Context, method string, params any) (json.RawMessage, error) {
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	id := s.seq.Add(1)
	key := fmt.Sprintf("%d", id)
	p := &codexRPCPending{
		resCh: make(chan json.RawMessage, 1),
		errCh: make(chan error, 1),
	}
	s.mu.Lock()
	if s.closed {
		s.mu.Unlock()
		return nil, errors.New("codex app-server 会话已关闭")
	}
	s.pending[key] = p
	s.mu.Unlock()

	req := map[string]any{
		"jsonrpc": "2.0",
		"id":      id,
		"method":  method,
	}
	if params != nil {
		req["params"] = params
	}
	if err := s.sendRaw(req); err != nil {
		s.mu.Lock()
		delete(s.pending, key)
		s.mu.Unlock()
		return nil, err
	}

	select {
	case res := <-p.resCh:
		return res, nil
	case err := <-p.errCh:
		return nil, err
	case <-ctx.Done():
		s.mu.Lock()
		delete(s.pending, key)
		s.mu.Unlock()
		return nil, ctx.Err()
	}
}

func (s *ephemeralCodexSession) Close() error {
	s.mu.Lock()
	if s.closed {
		s.mu.Unlock()
		return nil
	}
	s.closed = true
	stdin := s.stdin
	s.stdin = nil
	slotUnlock := s.slotLockUnlock
	s.slotLockUnlock = nil
	s.mu.Unlock()

	if stdin != nil {
		_ = stdin.Close()
	}
	if s.cmd != nil && s.cmd.Process != nil {
		select {
		case <-s.waitDone:
		case <-time.After(150 * time.Millisecond):
			_ = s.cmd.Process.Kill()
			select {
			case <-s.waitDone:
			case <-time.After(500 * time.Millisecond):
			}
		}
	}

	// 若官方 codex 在本次 RPC 过程中自动续期了 auth.json，原子回写到槽位目录
	s.syncAuthBack()
	if s.tmpCodexHome != "" {
		_ = os.RemoveAll(s.tmpCodexHome)
	}
	if slotUnlock != nil {
		slotUnlock()
	}
	return nil
}

func (s *ephemeralCodexSession) syncAuthBack() {
	if strings.TrimSpace(s.slotAuthSrcPath) == "" || strings.TrimSpace(s.tmpCodexHome) == "" {
		return
	}
	tmpAuth := filepath.Join(s.tmpCodexHome, "auth.json")
	data, err := os.ReadFile(tmpAuth)
	if err != nil || len(data) == 0 || !json.Valid(data) {
		return
	}
	sum := sha256.Sum256(data)
	nextHash := hex.EncodeToString(sum[:])
	if nextHash == "" || nextHash == s.initialAuthHash {
		return
	}
	if existing, rerr := os.ReadFile(s.slotAuthSrcPath); rerr == nil && len(existing) > 0 {
		exSum := sha256.Sum256(existing)
		exHash := hex.EncodeToString(exSum[:])
		if exHash != s.initialAuthHash {
			return
		}
	}
	if err := auth.WriteFileAtomic0600(s.slotAuthSrcPath, data); err == nil && auth.HasCodexOAuthRT(data) {
		auth.UpdateCredentialBackup(s.slotAuthSrcPath, data)
	}
}

// ── Codex App-Server 原生 JSON-RPC 响应结构与解析器 ──

type codexRPCAccountReadResult struct {
	Account *struct {
		Type     string `json:"type"`
		Email    string `json:"email"`
		PlanType string `json:"planType"`
	} `json:"account"`
	RequiresOpenAIAuth bool `json:"requiresOpenaiAuth"`
}

type codexRPCWindow struct {
	UsedPercent        *float64 `json:"usedPercent"`
	UsedPercentSnake   *float64 `json:"used_percent"`
	WindowDurationMins int64    `json:"windowDurationMins"`
	WindowDurationMinS int64    `json:"window_duration_mins"`
	LimitWindowSeconds int64    `json:"limit_window_seconds"`
	ResetsAt           int64    `json:"resetsAt"`
	ResetAtSnake       int64    `json:"reset_at"`
	ResetAfterSeconds  int64    `json:"reset_after_seconds"`
}

type codexRPCBucket struct {
	LimitID              string          `json:"limitId"`
	LimitName            string          `json:"limitName"`
	PlanType             string          `json:"planType"`
	PlanTypeSnake        string          `json:"plan_type"`
	Primary              *codexRPCWindow `json:"primary"`
	Secondary            *codexRPCWindow `json:"secondary"`
	PrimaryWindowSnake   *codexRPCWindow `json:"primary_window"`
	SecondaryWindowSnake *codexRPCWindow `json:"secondary_window"`
	RateLimitReachedType string          `json:"rateLimitReachedType"`
}

type codexRPCRateLimitsPayload struct {
	RateLimits            *codexRPCBucket            `json:"rateLimits"`
	RateLimitsByLimitID   map[string]*codexRPCBucket `json:"rateLimitsByLimitId"`
	RateLimitResetCredits json.RawMessage            `json:"rateLimitResetCredits"`
}

func selectCodexRPCBucket(payload *codexRPCRateLimitsPayload) *codexRPCBucket {
	if payload == nil {
		return nil
	}
	if payload.RateLimitsByLimitID != nil {
		if b := payload.RateLimitsByLimitID["codex"]; b != nil && (b.Primary != nil || b.Secondary != nil || b.PrimaryWindowSnake != nil || b.SecondaryWindowSnake != nil) {
			return b
		}
	}
	if payload.RateLimits != nil && (payload.RateLimits.Primary != nil || payload.RateLimits.Secondary != nil || payload.RateLimits.PrimaryWindowSnake != nil || payload.RateLimits.SecondaryWindowSnake != nil) {
		return payload.RateLimits
	}
	if len(payload.RateLimitsByLimitID) > 0 {
		keys := make([]string, 0, len(payload.RateLimitsByLimitID))
		for k := range payload.RateLimitsByLimitID {
			keys = append(keys, k)
		}
		sort.Strings(keys)
		for _, k := range keys {
			if b := payload.RateLimitsByLimitID[k]; b != nil && (b.Primary != nil || b.Secondary != nil || b.PrimaryWindowSnake != nil || b.SecondaryWindowSnake != nil) {
				return b
			}
		}
	}
	return payload.RateLimits
}

func parseCodexRPCRateLimits(raw json.RawMessage) (windows []QuotaWindow, planTier string, resetCredits *CodexResetCreditsInfo, err error) {
	if len(bytes.TrimSpace(raw)) == 0 {
		return nil, "", nil, errors.New("codex app-server 返回空配额结果")
	}
	var payload codexRPCRateLimitsPayload
	if err := json.Unmarshal(raw, &payload); err != nil {
		return nil, "", nil, fmt.Errorf("解析 account/rateLimits 响应失败: %w", err)
	}

	bucket := selectCodexRPCBucket(&payload)
	if bucket != nil {
		pt := strings.TrimSpace(bucket.PlanType)
		if pt == "" {
			pt = strings.TrimSpace(bucket.PlanTypeSnake)
		}
		if pt != "" {
			planTier = strings.ToUpper(pt)
		}

		primary := bucket.Primary
		if primary == nil {
			primary = bucket.PrimaryWindowSnake
		}
		secondary := bucket.Secondary
		if secondary == nil {
			secondary = bucket.SecondaryWindowSnake
		}

		type cand struct {
			win      *codexRPCWindow
			fallback string
		}
		seen := make(map[string]bool, 2)
		for _, c := range []cand{
			{win: primary, fallback: "5h"},
			{win: secondary, fallback: "weekly"},
		} {
			if c.win == nil {
				continue
			}
			kind := c.fallback
			mins := c.win.WindowDurationMins
			if mins <= 0 {
				mins = c.win.WindowDurationMinS
			}
			if mins > 0 {
				if mins <= 6*60 {
					kind = "5h"
				} else {
					kind = "weekly"
				}
			} else if c.win.LimitWindowSeconds > 0 {
				if c.win.LimitWindowSeconds <= 6*3600 {
					kind = "5h"
				} else {
					kind = "weekly"
				}
			}
			if seen[kind] {
				continue
			}
			seen[kind] = true

			usedVal := 0.0
			if c.win.UsedPercent != nil {
				usedVal = *c.win.UsedPercent
			} else if c.win.UsedPercentSnake != nil {
				usedVal = *c.win.UsedPercentSnake
			}
			used := clampPercent(usedVal)

			resetUnix := c.win.ResetsAt
			if resetUnix <= 0 {
				resetUnix = c.win.ResetAtSnake
			}

			key, label := "codex-5h", "Codex · 5h"
			if kind == "weekly" {
				key, label = "codex-weekly", "Codex · Weekly"
			}
			windows = append(windows, QuotaWindow{
				Key:              key,
				Label:            label,
				Group:            "Codex",
				Window:           kind,
				RemainingPercent: clampPercent(100 - used),
				UsedPercent:      used,
				ResetAt:          codexResetTimeRFC3339(resetUnix, c.win.ResetAfterSeconds),
			})
		}
		sort.SliceStable(windows, func(i, j int) bool {
			if windows[i].Window == windows[j].Window {
				return false
			}
			return windows[i].Window == "5h"
		})
	}

	rcTrim := bytes.TrimSpace(payload.RateLimitResetCredits)
	if len(rcTrim) > 0 && !bytes.Equal(rcTrim, []byte("null")) {
		if details, perr := parseCodexResetCreditDetails(rcTrim); perr == nil && (details.AvailableCount != nil || details.CreditListPresent) {
			cnt := details.AvailableCreditCount
			if details.AvailableCount != nil {
				cnt = *details.AvailableCount
			}
			if len(details.Credits) > 1 {
				sort.SliceStable(details.Credits, func(i, j int) bool {
					return parseExpiryUnixNano(details.Credits[i].ExpiresAt) < parseExpiryUnixNano(details.Credits[j].ExpiresAt)
				})
			}
			resetCredits = &CodexResetCreditsInfo{
				AvailableCount: &cnt,
				Credits:        details.Credits,
			}
		}
	}

	return windows, planTier, resetCredits, nil
}

type codexAccountReadInfo struct {
	Email              string
	PlanTier           string
	AccountType        string
	HasAccount         bool
	RequiresOpenAIAuth bool
}

func callCodexAccountReadRPC(ctx context.Context, sess CodexRPCSession) (codexAccountReadInfo, error) {
	raw, err := sess.Call(ctx, "account/read", map[string]any{"refreshToken": false})
	if err != nil {
		return codexAccountReadInfo{}, err
	}
	var parsed codexRPCAccountReadResult
	if err := json.Unmarshal(raw, &parsed); err != nil {
		return codexAccountReadInfo{}, err
	}
	info := codexAccountReadInfo{
		RequiresOpenAIAuth: parsed.RequiresOpenAIAuth,
	}
	if parsed.Account == nil {
		return info, nil
	}
	info.HasAccount = true
	info.Email = strings.TrimSpace(parsed.Account.Email)
	info.PlanTier = strings.ToUpper(strings.TrimSpace(parsed.Account.PlanType))
	info.AccountType = strings.TrimSpace(parsed.Account.Type)
	return info, nil
}

func callCodexResetConsumeRPC(ctx context.Context, sess CodexRPCSession, idempotencyKey string) (CodexResetResult, error) {
	raw, err := sess.Call(ctx, "account/rateLimitResetCredit/consume", map[string]any{
		"idempotencyKey": idempotencyKey,
	})
	if err != nil {
		return CodexResetResult{}, fmt.Errorf("codex app-server 重置失败: %w", err)
	}
	var parsed struct {
		Outcome string `json:"outcome"`
	}
	if err := json.Unmarshal(raw, &parsed); err != nil {
		return CodexResetResult{}, fmt.Errorf("解析 account/rateLimitResetCredit/consume 响应失败: %w", err)
	}
	outcome := strings.TrimSpace(parsed.Outcome)
	switch outcome {
	case "reset":
		return CodexResetResult{
			Code:         "reset",
			WindowsReset: 1,
			Credit:       map[string]any{"outcome": "reset"},
		}, nil
	case "alreadyRedeemed":
		return CodexResetResult{
			Code:         "alreadyRedeemed",
			WindowsReset: 1,
			Credit:       map[string]any{"outcome": "alreadyRedeemed"},
		}, nil
	case "nothingToReset":
		return CodexResetResult{}, errors.New("当前没有可重置的限流窗口 (nothingToReset)")
	case "noCredit":
		return CodexResetResult{}, errors.New("当前账号没有可用的限流重置卡 (noCredit)")
	default:
		return CodexResetResult{}, fmt.Errorf("Codex 重置返回未知状态: %q", outcome)
	}
}

func callCodexModelListRPC(ctx context.Context, sess CodexRPCSession) ([]DiscoveredModel, error) {
	var all []DiscoveredModel
	cursor := ""
	for page := 0; page < 10 && len(all) < MaxDiscoveredModels; page++ {
		params := map[string]any{
			"limit":         100,
			"includeHidden": false,
		}
		if cursor != "" {
			params["cursor"] = cursor
		}
		raw, err := sess.Call(ctx, "model/list", params)
		if err != nil {
			return nil, err
		}
		var pageResp struct {
			Data []struct {
				ID          string `json:"id"`
				Model       string `json:"model"`
				DisplayName string `json:"displayName"`
				Hidden      bool   `json:"hidden"`
			} `json:"data"`
			NextCursor string `json:"nextCursor"`
		}
		if err := json.Unmarshal(raw, &pageResp); err != nil {
			return nil, fmt.Errorf("解析 codex model/list 响应失败: %w", err)
		}
		for _, item := range pageResp.Data {
			if item.Hidden {
				continue
			}
			id := strings.TrimSpace(item.ID)
			if id == "" {
				id = strings.TrimSpace(item.Model)
			}
			if id == "" {
				continue
			}
			disp := strings.TrimSpace(item.DisplayName)
			if disp == "" {
				disp = id
			}
			all = append(all, DiscoveredModel{
				ID:          id,
				DisplayName: disp,
				Protocol:    "OPENAI",
			})
		}
		if strings.TrimSpace(pageResp.NextCursor) == "" || strings.TrimSpace(pageResp.NextCursor) == cursor {
			break
		}
		cursor = strings.TrimSpace(pageResp.NextCursor)
	}
	if len(all) == 0 {
		return nil, errors.New("codex model/list 返回模型列表为空")
	}
	return all, nil
}

// parseFlexibleRFC3339 解析 RFC3339 字符串或 Unix 秒/毫秒时间戳并统一输出 RFC3339 UTC
func parseFlexibleRFC3339(raw json.RawMessage) string {
	trimmed := bytes.TrimSpace(raw)
	if len(trimmed) == 0 || bytes.Equal(trimmed, []byte("null")) {
		return ""
	}
	if trimmed[0] == '"' {
		var s string
		if err := json.Unmarshal(trimmed, &s); err != nil {
			return ""
		}
		if norm := normalizeRFC3339Time(s); norm != "" {
			return norm
		}
		if n, err := strconv.ParseInt(strings.TrimSpace(s), 10, 64); err == nil && n > 0 {
			if n >= 1_000_000_000_000 {
				return time.UnixMilli(n).UTC().Format(time.RFC3339)
			}
			return time.Unix(n, 0).UTC().Format(time.RFC3339)
		}
		return ""
	}
	var num float64
	if err := json.Unmarshal(trimmed, &num); err == nil && num > 0 {
		n := int64(num)
		if n >= 1_000_000_000_000 {
			return time.UnixMilli(n).UTC().Format(time.RFC3339)
		}
		return time.Unix(n, 0).UTC().Format(time.RFC3339)
	}
	return ""
}
