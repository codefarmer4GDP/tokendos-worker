package admin

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"errors"
	"fmt"
	"io"
	"os"
	"os/exec"
	"path/filepath"
	"regexp"
	"strings"
	"sync"
	"sync/atomic"
	"time"
	"unicode/utf8"

	tdauth "github.com/codefarmer4GDP/tokendos-worker/internal/auth"
	tdruntime "github.com/codefarmer4GDP/tokendos-worker/internal/runtime"
)

const (
	DefaultLoginSessionTimeout = 15 * time.Minute
	maxLoginRawBytes           = 128 * 1024
	trimmedLoginRawBytes       = 96 * 1024
	maxLoginOutputBytes        = 64 * 1024
	trimmedLoginOutputBytes    = 48 * 1024
)

var (
	oauthURLPattern     = regexp.MustCompile(`https://[^\s"'<>]+`)
	ansiSGRPattern      = regexp.MustCompile(`\x1b\[[0-9;]*m`)
	ansiCSIPattern      = regexp.MustCompile(`\x1b\[[0-9;?]*[ -/]*[@-~]`)
	ansiOSCPattern      = regexp.MustCompile(`\x1b\][^\x07\x1b]*(?:\x07|\x1b\\)`)
	ansiSinglePattern   = regexp.MustCompile(`\x1b[@-Z\\-_]`)
	boxDashRunPattern   = regexp.MustCompile(`─{4,}`)
	multiSpaceRunPat    = regexp.MustCompile(` {8,}`)
	blankLineRunPattern = regexp.MustCompile(`\n{3,}`)
)

// trimIncompleteTrailingEsc 裁剪末尾尚未闭合的 ANSI OSC / CSI / ESC 序列，防止 PTY 分包将长 URL 或转义截断
func trimIncompleteTrailingEsc(raw string) string {
	if raw == "" {
		return ""
	}
	if idx := strings.LastIndex(raw, "\x1b]"); idx >= 0 {
		tail := raw[idx:]
		if !strings.Contains(tail, "\x07") && !strings.Contains(tail, "\x1b\\") {
			raw = raw[:idx]
		}
	}
	if idx := strings.LastIndexByte(raw, '\x1b'); idx >= 0 && len(raw)-idx <= 32 {
		tail := raw[idx:]
		if len(tail) == 1 {
			return raw[:idx]
		}
		if tail[1] == '[' {
			closed := false
			for i := 2; i < len(tail); i++ {
				if tail[i] >= '@' && tail[i] <= '~' {
					closed = true
					break
				}
			}
			if !closed {
				return raw[:idx]
			}
		}
	}
	return raw
}

// sanitizeLoginOutput 清理 CLI/PTY 终端输出的 ANSI 控制序列，并折叠超长横线与多余空行
func sanitizeLoginOutput(raw string) string {
	if raw == "" {
		return ""
	}
	s := ansiOSCPattern.ReplaceAllString(raw, "")
	s = ansiSGRPattern.ReplaceAllString(s, "")
	s = ansiCSIPattern.ReplaceAllString(s, " ")
	s = ansiSinglePattern.ReplaceAllString(s, "")
	s = strings.ReplaceAll(s, "\r\n", "\n")
	s = strings.ReplaceAll(s, "\r", "\n")
	s = boxDashRunPattern.ReplaceAllString(s, "────")

	lines := strings.Split(s, "\n")
	for i, line := range lines {
		line = strings.TrimRight(line, " \t")
		line = multiSpaceRunPat.ReplaceAllString(line, "  ")
		lines[i] = line
	}
	s = strings.Join(lines, "\n")
	s = blankLineRunPattern.ReplaceAllString(s, "\n\n")
	return s
}

func pickPreferredOAuthURL(current, text string, requireTerminated bool) string {
	idxs := oauthURLPattern.FindAllStringIndex(text, -1)
	best := current
	for _, pair := range idxs {
		start, end := pair[0], pair[1]
		if requireTerminated && end >= len(text) {
			// URL 紧贴输出流最末尾，说明可能还有后续分包未到，暂不认为完整
			continue
		}
		cleaned := strings.TrimRight(text[start:end], ".,;)")
		if cleaned == "" {
			continue
		}
		if strings.HasPrefix(cleaned, "https://accounts.google.com/") ||
			strings.HasPrefix(cleaned, "https://auth.openai.com/") ||
			strings.HasPrefix(cleaned, "https://claude.ai/") ||
			strings.HasPrefix(cleaned, "https://platform.claude.com/") {
			return cleaned
		}
		if best == "" {
			best = cleaned
		}
	}
	return best
}

func trimToValidUTF8Tail(s string, maxBytes int) string {
	if len(s) <= maxBytes {
		return s
	}
	tail := s[len(s)-maxBytes:]
	if idx := strings.IndexByte(tail, '\n'); idx >= 0 && idx+1 < len(tail) {
		tail = tail[idx+1:]
	}
	for len(tail) > 0 && !utf8.ValidString(tail) {
		tail = tail[1:]
	}
	return tail
}

// LoginStartRequest 拉起本地官方 CLI 登录请求参数
type LoginStartRequest struct {
	Provider   string `json:"provider"`
	SlotID     string `json:"slot_id"`
	HomeDir    string `json:"home_dir,omitempty"`
	ProxyURL   string `json:"proxy_url,omitempty"`
	CLIBinary  string `json:"cli_binary,omitempty"`
	Method     string `json:"method,omitempty"`
	DeviceAuth bool   `json:"device_auth,omitempty"`
}

// LoginSessionSnapshot OAuth 登录会话状态快照
type LoginSessionSnapshot struct {
	SessionID   string `json:"session_id"`
	Provider    string `json:"provider"`
	SlotID      string `json:"slot_id"`
	HomeDir     string `json:"home_dir"`
	Status      string `json:"status"` // RUNNING | SUCCEEDED | FAILED | CANCELED
	OAuthURL    string `json:"oauth_url"`
	Output      string `json:"output"`
	Email       string `json:"email,omitempty"`
	Error       string `json:"error,omitempty"`
	AuthError   string `json:"auth_error,omitempty"`
	NeedsInput  bool   `json:"needs_input,omitempty"`
	InputPrompt string `json:"input_prompt,omitempty"`
}

type loginSession struct {
	mu               sync.RWMutex
	sessionID        string
	provider         string
	slotID           string
	homeDir          string
	status           string
	oauthURL         string
	rawBuf           strings.Builder
	outputBuf        strings.Builder
	errMsg           string
	authErr          string
	needsInput       bool
	inputPrompt      string
	cmd              *exec.Cmd
	stdin            io.WriteCloser
	ptyMaster        *os.File
	isPTY            bool
	agyLoginSubcmd   bool
	autoSelectOnce   sync.Once
	autoExitOnce     sync.Once
	tokenWatchOnce   sync.Once
	inputSubmitted   bool
	loginVerified    bool
	preInputTokenSig string
	afterInputBuf    strings.Builder
	procExitedCh     chan struct{}
	cancel           context.CancelFunc
	readyCh          chan struct{}
	readyOnce        sync.Once
}

var agyLoginSubcmdCache sync.Map // key: resolvedPath|mtime|size -> bool

func supportsAgyLoginNoBrowser(bin string) bool {
	trimmed := strings.TrimSpace(bin)
	if trimmed == "" || strings.HasSuffix(strings.ToLower(trimmed), ".sh") {
		return false
	}
	resolved, err := exec.LookPath(trimmed)
	if err != nil {
		if info, serr := os.Stat(trimmed); serr == nil && !info.IsDir() {
			resolved = trimmed
		} else {
			return false
		}
	}
	info, err := os.Stat(resolved)
	if err != nil || info.IsDir() {
		return false
	}
	cacheKey := fmt.Sprintf("%s|%d|%d", resolved, info.ModTime().UnixNano(), info.Size())
	if v, ok := agyLoginSubcmdCache.Load(cacheKey); ok {
		b, _ := v.(bool)
		return b
	}
	ctx, cancel := context.WithTimeout(context.Background(), 4*time.Second)
	defer cancel()
	cmd := exec.CommandContext(ctx, resolved, "login", "--help")
	cmd.Stdin = nil
	out, runErr := cmd.CombinedOutput()
	supported := runErr == nil && strings.Contains(string(out), "--no-browser")
	agyLoginSubcmdCache.Store(cacheKey, supported)
	return supported
}

func readAgyTokenSignature(homeDir string) string {
	for _, tokenPath := range tdauth.AgyTokenFilePaths(homeDir) {
		if tokenPath == "" {
			continue
		}
		info, err := os.Stat(tokenPath)
		if err != nil || info.IsDir() || info.Size() == 0 {
			continue
		}
		raw, err := os.ReadFile(tokenPath)
		if err != nil || !tdauth.HasAgyRefreshToken(raw) {
			continue
		}
		sum := sha256.Sum256(raw)
		return fmt.Sprintf("%s:%d:%s", filepath.Base(tokenPath), info.ModTime().UnixNano(), hex.EncodeToString(sum[:8]))
	}
	return ""
}

func (ls *loginSession) markReady() {
	ls.readyOnce.Do(func() {
		close(ls.readyCh)
	})
}

func (ls *loginSession) triggerAgyAutoExit() {
	ls.autoExitOnce.Do(func() {
		go func() {
			time.Sleep(350 * time.Millisecond)
			ls.mu.RLock()
			stdin := ls.stdin
			cmd := ls.cmd
			master := ls.ptyMaster
			exitedCh := ls.procExitedCh
			cancelFn := ls.cancel
			stillRunning := ls.status == "RUNNING"
			ls.mu.RUnlock()
			if !stillRunning {
				return
			}
			if stdin != nil {
				_, _ = io.WriteString(stdin, "\x04")
				time.Sleep(80 * time.Millisecond)
				_, _ = io.WriteString(stdin, "\x04")
			}
			if exitedCh == nil {
				return
			}
			select {
			case <-exitedCh:
				return
			case <-time.After(600 * time.Millisecond):
			}
			signalLoginProcess(cmd, false)
			select {
			case <-exitedCh:
				return
			case <-time.After(600 * time.Millisecond):
			}
			signalLoginProcess(cmd, true)
			if master != nil {
				_ = master.Close()
			}
			if cancelFn != nil {
				cancelFn()
			}
		}()
	})
}

func (ls *loginSession) startAgyTokenWatcher() {
	ls.tokenWatchOnce.Do(func() {
		go func() {
			ticker := time.NewTicker(250 * time.Millisecond)
			defer ticker.Stop()
			for range ticker.C {
				ls.mu.RLock()
				stillRunning := ls.status == "RUNNING"
				alreadyVerified := ls.loginVerified
				submitted := ls.inputSubmitted
				hasAuthErr := ls.authErr != ""
				homeDir := ls.homeDir
				preSig := ls.preInputTokenSig
				exitedCh := ls.procExitedCh
				ls.mu.RUnlock()

				if !stillRunning || alreadyVerified {
					return
				}
				if exitedCh != nil {
					select {
					case <-exitedCh:
						return
					default:
					}
				}
				if submitted && !hasAuthErr {
					if curSig := readAgyTokenSignature(homeDir); curSig != "" && curSig != preSig {
						ls.mu.Lock()
						if ls.status == "RUNNING" && !ls.loginVerified && ls.authErr == "" {
							ls.loginVerified = true
							ls.mu.Unlock()
							ls.triggerAgyAutoExit()
							return
						}
						ls.mu.Unlock()
					}
				}
			}
		}()
	})
}

func (ls *loginSession) Write(p []byte) (int, error) {
	if len(p) == 0 {
		return 0, nil
	}
	rawChunk := string(p)

	var triggerAutoSelect bool
	var triggerAutoExit bool

	ls.mu.Lock()
	prevClean := ls.outputBuf.String()
	ls.rawBuf.WriteString(rawChunk)
	if ls.rawBuf.Len() > maxLoginRawBytes {
		trimmedRaw := trimToValidUTF8Tail(ls.rawBuf.String(), trimmedLoginRawBytes)
		ls.rawBuf.Reset()
		ls.rawBuf.WriteString(trimmedRaw)
	}

	completeRaw := trimIncompleteTrailingEsc(ls.rawBuf.String())
	merged := sanitizeLoginOutput(completeRaw)
	if len(merged) > maxLoginOutputBytes {
		merged = trimToValidUTF8Tail(merged, trimmedLoginOutputBytes)
	}
	ls.outputBuf.Reset()
	ls.outputBuf.WriteString(merged)

	if nextURL := pickPreferredOAuthURL(ls.oauthURL, merged, true); nextURL != "" && nextURL != ls.oauthURL {
		ls.oauthURL = nextURL
		ls.markReady()
	}

	if ls.provider == "antigravity" && (ls.isPTY || ls.agyLoginSubcmd) {
		if ls.isPTY && ls.oauthURL == "" && (strings.Contains(merged, "Select login method") || strings.Contains(merged, "Google OAuth")) {
			triggerAutoSelect = true
		}
		if ls.inputSubmitted && ls.status == "RUNNING" {
			var delta string
			if len(merged) >= len(prevClean) && strings.HasPrefix(merged, prevClean) {
				delta = merged[len(prevClean):]
			} else {
				delta = sanitizeLoginOutput(rawChunk)
			}
			ls.afterInputBuf.WriteString(delta)
			if ls.afterInputBuf.Len() > maxLoginOutputBytes {
				trimmedAfter := trimToValidUTF8Tail(ls.afterInputBuf.String(), trimmedLoginOutputBytes)
				ls.afterInputBuf.Reset()
				ls.afterInputBuf.WriteString(trimmedAfter)
			}
			afterLower := strings.ToLower(ls.afterInputBuf.String())
			hasErr := strings.Contains(afterLower, "invalid_grant") ||
				strings.Contains(afterLower, "error exchanging") ||
				strings.Contains(afterLower, "authentication failed") ||
				strings.Contains(afterLower, "try again") ||
				strings.Contains(afterLower, "failed to sign in") ||
				strings.Contains(afterLower, "invalid authorization code") ||
				strings.Contains(afterLower, "oauth2:")
			needsPlanInput := strings.Contains(afterLower, "enter plan number") ||
				strings.Contains(afterLower, "select a plan")
			invalidSelection := strings.Contains(afterLower, "invalid selection")
			hasReadySignal := strings.Contains(afterLower, "welcome to antigravity cli") ||
				strings.Contains(afterLower, "choose your color scheme") ||
				strings.Contains(afterLower, "terms of service") ||
				strings.Contains(afterLower, "/help") ||
				strings.Contains(afterLower, "shift+tab") ||
				strings.Contains(afterLower, "ask anything") ||
				strings.Contains(afterLower, "type a message") ||
				strings.Contains(afterLower, "signed in") ||
				strings.Contains(afterLower, "successfully authenticated") ||
				strings.Contains(afterLower, "already authenticated as") ||
				strings.Contains(afterLower, "logged in") ||
				strings.Contains(afterLower, "shortcuts")
			if hasErr {
				ls.authErr = "授权码校验失败，请检查授权码是否完整或已过期后重试"
				ls.needsInput = false
				ls.inputPrompt = ""
			} else if ls.agyLoginSubcmd {
				// agy login --no-browser 会在完成 CommitUnifiedPlan 后自行退出，绝不提前强杀子进程
				if invalidSelection {
					ls.needsInput = true
					ls.inputPrompt = "计划序号无效，请重新输入下方列表中的数字序号（如 1）"
				} else if needsPlanInput && !hasReadySignal {
					ls.needsInput = true
					ls.inputPrompt = "检测到多个可用订阅计划，请查看下方列表并输入计划序号（如 1）后发送"
				} else if hasReadySignal {
					ls.authErr = ""
					ls.needsInput = false
					ls.inputPrompt = ""
					ls.loginVerified = true
				}
			} else if hasReadySignal && !needsPlanInput {
				ls.authErr = ""
				ls.needsInput = false
				ls.inputPrompt = ""
				ls.loginVerified = true
				triggerAutoExit = true
			} else if needsPlanInput && !hasReadySignal {
				ls.needsInput = true
				ls.inputPrompt = "检测到订阅计划选择界面，请按提示完成选择"
			}
		} else if ls.agyLoginSubcmd && ls.status == "RUNNING" && strings.Contains(strings.ToLower(merged), "already authenticated as ") {
			ls.loginVerified = true
		}
	}
	ls.mu.Unlock()

	if triggerAutoSelect {
		ls.autoSelectOnce.Do(func() {
			go func() {
				time.Sleep(150 * time.Millisecond)
				ls.mu.RLock()
				stdin := ls.stdin
				needSelect := ls.status == "RUNNING" && ls.oauthURL == ""
				ls.mu.RUnlock()
				if needSelect && stdin != nil {
					_, _ = io.WriteString(stdin, "\r")
				}
			}()
		})
	}

	if triggerAutoExit {
		ls.triggerAgyAutoExit()
	}

	return len(p), nil
}

func (ls *loginSession) snapshot() LoginSessionSnapshot {
	ls.mu.RLock()
	defer ls.mu.RUnlock()
	return LoginSessionSnapshot{
		SessionID:   ls.sessionID,
		Provider:    ls.provider,
		SlotID:      ls.slotID,
		HomeDir:     ls.homeDir,
		Status:      ls.status,
		OAuthURL:    ls.oauthURL,
		Output:      ls.outputBuf.String(),
		Error:       ls.errMsg,
		AuthError:   ls.authErr,
		NeedsInput:  ls.needsInput,
		InputPrompt: ls.inputPrompt,
	}
}

// LoginSessionManager 管理本机异步 codex login / claude login / agy (Remote SSH) 子进程会话
type LoginSessionManager struct {
	mu              sync.RWMutex
	sessions        map[string]*loginSession
	seq             atomic.Uint64
	timeout         time.Duration
	overrideBinary  string
	overrideArgs    []string
	defaultBasePath string
	onSucceeded     func(LoginSessionSnapshot)
}

func NewLoginSessionManager() *LoginSessionManager {
	return &LoginSessionManager{
		sessions: make(map[string]*loginSession),
		timeout:  DefaultLoginSessionTimeout,
	}
}

// SetOnSucceeded 设置 CLI 登录成功回调（用于通知调度池立即热重载对应槽位的常驻引擎与配额，无需停用再启用）
func (m *LoginSessionManager) SetOnSucceeded(fn func(LoginSessionSnapshot)) {
	m.mu.Lock()
	defer m.mu.Unlock()
	m.onSucceeded = fn
}

// SetCommandOverride 供单元测试覆盖登录 CLI 二进制及参数（例如注入 mock shell 脚本）
func (m *LoginSessionManager) SetCommandOverride(binary string, args ...string) {
	m.mu.Lock()
	defer m.mu.Unlock()
	m.overrideBinary = binary
	m.overrideArgs = append([]string(nil), args...)
}

// SetTimeout 供单元测试覆盖登录会话超时时间
func (m *LoginSessionManager) SetTimeout(d time.Duration) {
	m.mu.Lock()
	defer m.mu.Unlock()
	if d > 0 {
		m.timeout = d
	}
}

// SetDefaultBasePath 供单元测试覆盖未指定 home_dir 时的默认账号根目录
func (m *LoginSessionManager) SetDefaultBasePath(base string) {
	m.mu.Lock()
	defer m.mu.Unlock()
	m.defaultBasePath = base
}

// Start 启动一个新的异步 CLI 登录子进程并返回会话快照
func (m *LoginSessionManager) Start(req LoginStartRequest) (LoginSessionSnapshot, error) {
	provider := strings.ToLower(strings.TrimSpace(req.Provider))
	if provider == "agy" {
		provider = "antigravity"
	}
	if provider != "codex" && provider != "claude" && provider != "antigravity" {
		return LoginSessionSnapshot{}, fmt.Errorf("不支持的 provider %q，仅支持 codex, claude 或 antigravity", req.Provider)
	}
	slotID := strings.TrimSpace(req.SlotID)
	if slotID == "" {
		return LoginSessionSnapshot{}, errors.New("slot_id 不能为空")
	}

	m.mu.RLock()
	timeout := m.timeout
	overrideBin := m.overrideBinary
	overrideArgs := append([]string(nil), m.overrideArgs...)
	basePath := m.defaultBasePath
	m.mu.RUnlock()

	targetHome := strings.TrimSpace(req.HomeDir)
	if targetHome != "" && strings.HasPrefix(targetHome, "~/") {
		if uh, err := os.UserHomeDir(); err == nil {
			targetHome = filepath.Join(uh, targetHome[2:])
		}
	}
	if targetHome == "" {
		if basePath != "" {
			targetHome = filepath.Join(basePath, slotID)
		} else {
			targetHome = filepath.Join("/data/accounts", slotID)
		}
	}
	if err := os.MkdirAll(targetHome, 0o700); err != nil {
		// 若在非 root / macOS 环境无法写入 /data/accounts，回退到用户目录或临时目录下的隔离路径
		if strings.TrimSpace(req.HomeDir) == "" && basePath == "" {
			fallbackRoot := os.TempDir()
			if uh, uerr := os.UserHomeDir(); uerr == nil && uh != "" {
				fallbackRoot = filepath.Join(uh, ".tokendos", "accounts")
			} else {
				fallbackRoot = filepath.Join(fallbackRoot, "tokendos-accounts")
			}
			targetHome = filepath.Join(fallbackRoot, slotID)
			if err2 := os.MkdirAll(targetHome, 0o700); err2 != nil {
				return LoginSessionSnapshot{}, fmt.Errorf("创建隔离 HOME 目录 %s 失败: %w", targetHome, err2)
			}
		} else {
			return LoginSessionSnapshot{}, fmt.Errorf("创建隔离 HOME 目录 %s 失败: %w", targetHome, err)
		}
	}

	resolvedBin, extraPathDir, _, _ := tdruntime.ResolveBinary(provider, req.CLIBinary)
	bin := resolvedBin
	useDeviceAuth := req.DeviceAuth || strings.EqualFold(strings.TrimSpace(req.Method), "device_auth")
	useAgyLoginSubcmd := false
	var cmdArgs []string
	switch provider {
	case "codex":
		if useDeviceAuth {
			cmdArgs = []string{"login", "--device-auth"}
		} else {
			cmdArgs = []string{"login"}
		}
	case "claude":
		// 官方 Claude Code CLI 登录子命令为 claude auth login
		cmdArgs = []string{"auth", "login"}
	case "antigravity":
		// agy >= 1.5.28 支持纯文本 `agy login --no-browser`（可完整执行 unified OAuth + plan commit 并自动退出）；
		// 旧版 agy 回退为空参 PTY + SSH_CONNECTION 触发 Remote SSH 交互登录流。
		if overrideBin == "" && supportsAgyLoginNoBrowser(bin) {
			useAgyLoginSubcmd = true
			cmdArgs = []string{"login", "--no-browser"}
		} else {
			cmdArgs = nil
		}
	}

	if overrideBin != "" {
		bin = overrideBin
		if len(overrideArgs) > 0 {
			cmdArgs = overrideArgs
		}
	} else if strings.HasSuffix(strings.ToLower(bin), ".sh") {
		cmdArgs = append([]string{bin}, cmdArgs...)
		bin = "/bin/sh"
	}

	var envOverrides []string
	switch provider {
	case "codex":
		codexHome := filepath.Join(targetHome, ".codex")
		_ = os.MkdirAll(codexHome, 0o700)
		envOverrides = append(envOverrides, "CODEX_HOME="+codexHome)
	case "claude":
		claudeDir := filepath.Join(targetHome, ".claude")
		_ = os.MkdirAll(claudeDir, 0o700)
		hostHome, _ := os.UserHomeDir()
		if hostHome == "" || filepath.Clean(targetHome) != filepath.Clean(hostHome) {
			envOverrides = append(envOverrides, "CLAUDE_CONFIG_DIR="+claudeDir)
		}
	case "antigravity":
		_ = os.MkdirAll(filepath.Join(targetHome, ".gemini", "antigravity-cli"), 0o700)
		if _, exists := os.LookupEnv("AGY_CLI_DISABLE_AUTO_UPDATE"); !exists {
			envOverrides = append(envOverrides, "AGY_CLI_DISABLE_AUTO_UPDATE=true")
		}
		envOverrides = append(envOverrides,
			"AGY_CLI_FORCE_FILE_TOKEN_STORAGE=true",
			"SSH_CONNECTION=127.0.0.1 12345 127.0.0.1 22",
			"TERM=xterm-256color",
		)
		if useAgyLoginSubcmd {
			envOverrides = append(envOverrides, "NO_COLOR=1")
		}
	}
	env := tdruntime.BuildSlotEnv(tdruntime.SlotEnvOptions{
		ExtraPathDir: extraPathDir,
		SlotHome:     targetHome,
		ProxyURL:     req.ProxyURL,
		Provider:     provider,
		Overrides:    envOverrides,
	})

	ctx, cancel := context.WithTimeout(context.Background(), timeout)
	cmd := exec.CommandContext(ctx, bin, cmdArgs...)
	cmd.Dir = targetHome
	cmd.Env = env

	sessID := fmt.Sprintf("login-%d-%d", time.Now().UnixMilli(), m.seq.Add(1))
	sess := &loginSession{
		sessionID:      sessID,
		provider:       provider,
		slotID:         slotID,
		homeDir:        targetHome,
		status:         "RUNNING",
		cmd:            cmd,
		agyLoginSubcmd: useAgyLoginSubcmd,
		procExitedCh:   make(chan struct{}),
		cancel:         cancel,
		readyCh:        make(chan struct{}),
	}

	usePTY := provider == "antigravity" && overrideBin == "" && !useAgyLoginSubcmd
	var ptySlave *os.File
	var pipeStdin io.WriteCloser
	var ptyReadDone chan struct{}

	if usePTY {
		master, slave, ptyErr := openPTY(40, 1000)
		if ptyErr == nil {
			attachPTY(cmd, slave)
			sess.isPTY = true
			sess.stdin = master
			sess.ptyMaster = master
			ptySlave = slave
			ptyReadDone = make(chan struct{})
		} else {
			usePTY = false
		}
	}

	if !usePTY {
		var err error
		pipeStdin, err = cmd.StdinPipe()
		if err != nil {
			cancel()
			return LoginSessionSnapshot{}, fmt.Errorf("创建 %s 登录 stdin 管道失败: %w", provider, err)
		}
		sess.stdin = pipeStdin
		cmd.Stdout = sess
		cmd.Stderr = sess
	}

	releaseLoginActive := tdruntime.MarkSlotLoginActive(targetHome)
	if err := cmd.Start(); err != nil {
		releaseLoginActive()
		if ptySlave != nil {
			_ = ptySlave.Close()
		}
		if sess.ptyMaster != nil {
			_ = sess.ptyMaster.Close()
		}
		if pipeStdin != nil {
			_ = pipeStdin.Close()
		}
		cancel()
		return LoginSessionSnapshot{}, fmt.Errorf("启动 %s 登录进程失败: %w", provider, err)
	}

	if ptySlave != nil {
		_ = ptySlave.Close()
	}
	if sess.isPTY && sess.ptyMaster != nil {
		go func(mFile *os.File, done chan struct{}) {
			defer close(done)
			_, _ = io.Copy(sess, mFile)
		}(sess.ptyMaster, ptyReadDone)
	}

	m.mu.Lock()
	m.sessions[sessID] = sess
	m.mu.Unlock()

	// 等待子进程结束并更新最终状态
	go func() {
		defer releaseLoginActive()
		waitErr := cmd.Wait()
		close(sess.procExitedCh)
		if ptyReadDone != nil {
			select {
			case <-ptyReadDone:
			case <-time.After(150 * time.Millisecond):
			}
		}

		sess.mu.Lock()
		master := sess.ptyMaster
		sess.ptyMaster = nil
		stdin := sess.stdin
		sess.stdin = nil
		sess.mu.Unlock()

		if master != nil {
			_ = master.Close()
		} else if stdin != nil {
			_ = stdin.Close()
		}
		cancel()

		sess.mu.Lock()
		// 进程已结束时，允许从末尾未跟换行的输出中也兜底提取完整 URL
		finalClean := sanitizeLoginOutput(sess.rawBuf.String())
		if finalClean != "" {
			if len(finalClean) > maxLoginOutputBytes {
				finalClean = trimToValidUTF8Tail(finalClean, trimmedLoginOutputBytes)
			}
			sess.outputBuf.Reset()
			sess.outputBuf.WriteString(finalClean)
			if u := pickPreferredOAuthURL(sess.oauthURL, finalClean, false); u != "" {
				sess.oauthURL = u
			}
		}
		if sess.status == "CANCELED" {
			sess.mu.Unlock()
			sess.markReady()
			return
		}
		loginVerified := sess.loginVerified
		if !loginVerified && sess.provider == "antigravity" && sess.inputSubmitted && sess.authErr == "" {
			if curSig := readAgyTokenSignature(sess.homeDir); curSig != "" && curSig != sess.preInputTokenSig {
				loginVerified = true
				sess.loginVerified = true
			}
		}
		if waitErr != nil && !loginVerified {
			if errors.Is(ctx.Err(), context.DeadlineExceeded) {
				sess.status = "FAILED"
				sess.errMsg = "登录超时（15 分钟未完成授权）"
			} else if errors.Is(ctx.Err(), context.Canceled) {
				sess.status = "CANCELED"
			} else {
				sess.status = "FAILED"
				sess.errMsg = waitErr.Error()
			}
			sess.mu.Unlock()
			sess.markReady()
			return
		}

		// 先在释放锁后触发热重载回调，确保前端轮询到 SUCCEEDED 时槽位引擎已完成凭据重载并可直接测试
		m.mu.RLock()
		onSucceeded := m.onSucceeded
		m.mu.RUnlock()
		snap := LoginSessionSnapshot{
			SessionID: sess.sessionID,
			Provider:  sess.provider,
			SlotID:    sess.slotID,
			HomeDir:   sess.homeDir,
			Status:    "SUCCEEDED",
			OAuthURL:  sess.oauthURL,
			Output:    sess.outputBuf.String(),
		}
		sess.mu.Unlock()

		if onSucceeded != nil {
			releaseLoginActive()
			onSucceeded(snap)
		}

		sess.mu.Lock()
		if sess.status != "CANCELED" {
			sess.status = "SUCCEEDED"
		}
		sess.mu.Unlock()
		sess.markReady()
	}()

	// agy 登录模式放宽首次等待上限至 3s，以便尽快拿到 Google OAuth 链接
	waitReady := 150 * time.Millisecond
	if provider == "antigravity" && (sess.isPTY || sess.agyLoginSubcmd) {
		waitReady = 3 * time.Second
	}
	select {
	case <-sess.readyCh:
	case <-time.After(waitReady):
	}

	return sess.snapshot(), nil
}

// SendInput 向运行中的 CLI 登录会话 stdin 写入交互输入（如 agy Remote SSH 授权码）
func (m *LoginSessionManager) SendInput(sessionID, input string) (LoginSessionSnapshot, error) {
	m.mu.RLock()
	sess, ok := m.sessions[strings.TrimSpace(sessionID)]
	m.mu.RUnlock()
	if !ok || sess == nil {
		return LoginSessionSnapshot{}, fmt.Errorf("登录会话 %s 已失效（Worker 重启或超时会清除会话），请重新点击「启动 agy 远程登录」获取新的授权链接", sessionID)
	}

	trimmed := strings.TrimSpace(input)
	if trimmed == "" {
		return LoginSessionSnapshot{}, errors.New("输入内容不能为空")
	}

	sess.mu.Lock()
	if sess.status != "RUNNING" {
		st := sess.status
		sess.mu.Unlock()
		return sess.snapshot(), fmt.Errorf("登录会话当前状态为 %s，无法接收输入", st)
	}
	stdin := sess.stdin
	isPTY := sess.isPTY
	provider := sess.provider
	homeDir := sess.homeDir
	if isPTY || provider == "antigravity" {
		sess.inputSubmitted = true
		sess.authErr = ""
		sess.needsInput = false
		sess.inputPrompt = ""
		sess.afterInputBuf.Reset()
		if provider == "antigravity" {
			sess.preInputTokenSig = readAgyTokenSignature(homeDir)
		}
	}
	sess.mu.Unlock()

	if stdin == nil {
		return sess.snapshot(), errors.New("登录会话 stdin 管道已关闭")
	}
	suffix := "\n"
	if isPTY {
		suffix = "\r"
	}
	if _, err := io.WriteString(stdin, trimmed+suffix); err != nil {
		return sess.snapshot(), fmt.Errorf("写入登录会话 stdin 失败: %w", err)
	}
	if isPTY && provider == "antigravity" {
		sess.startAgyTokenWatcher()
	}

	// 短暂等待子进程处理输入后更新输出状态
	time.Sleep(50 * time.Millisecond)
	return sess.snapshot(), nil
}

// Get 查询指定登录会话的最新状态快照
func (m *LoginSessionManager) Get(sessionID string) (LoginSessionSnapshot, bool) {
	m.mu.RLock()
	sess, ok := m.sessions[strings.TrimSpace(sessionID)]
	m.mu.RUnlock()
	if !ok || sess == nil {
		return LoginSessionSnapshot{}, false
	}
	return sess.snapshot(), true
}

// Cancel 取消并终止指定的登录会话子进程
func (m *LoginSessionManager) Cancel(sessionID string) bool {
	m.mu.RLock()
	sess, ok := m.sessions[strings.TrimSpace(sessionID)]
	m.mu.RUnlock()
	if !ok || sess == nil {
		return false
	}
	sess.mu.Lock()
	if sess.status == "RUNNING" {
		sess.status = "CANCELED"
	}
	cmd := sess.cmd
	master := sess.ptyMaster
	sess.ptyMaster = nil
	stdin := sess.stdin
	sess.stdin = nil
	cancelFn := sess.cancel
	sess.mu.Unlock()
	if master != nil {
		_ = master.Close()
	} else if stdin != nil {
		_ = stdin.Close()
	}
	signalLoginProcess(cmd, true)
	if cancelFn != nil {
		cancelFn()
	}
	sess.markReady()
	return true
}

// CloseAll 终止所有仍在运行的登录子进程
func (m *LoginSessionManager) CloseAll() {
	m.mu.RLock()
	ids := make([]string, 0, len(m.sessions))
	for id := range m.sessions {
		ids = append(ids, id)
	}
	m.mu.RUnlock()
	for _, id := range ids {
		m.Cancel(id)
	}
}
