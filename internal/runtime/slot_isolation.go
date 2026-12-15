package runtime

import (
	"context"
	"os"
	"path/filepath"
	"runtime"
	"strings"
	"sync"
)

// SlotEnvOptions 描述为单个隔离账号槽位构造子进程环境变量的参数。
type SlotEnvOptions struct {
	ExtraPathDir  string
	SlotHome      string
	ProxyURL      string
	Provider      string
	KeepHostProxy bool
	Overrides     []string
}

// BuildSlotEnv 基于当前进程环境构造强隔离的槽位子进程环境变量：
// 1. 剥离宿主机代理环境变量（防止直连槽位或槽位专属代理被重复键/继承值覆盖）；
// 2. 在绑定独立 SlotHome 时剥离宿主机 XDG_*、D-Bus 与 Keyring 变量，避免跨槽位读取或写入宿主机目录/钥匙串；
// 3. 剥离同厂商冲突凭据环境变量（如 OPENAI_API_KEY / ANTHROPIC_API_KEY / GEMINI_API_KEY），确保显式槽位配置生效；
// 4. 按需注入 ExtraPathDir、HOME、代理变量与 Overrides，且不产生重复键。
func BuildSlotEnv(opts SlotEnvOptions) []string {
	slotHome := strings.TrimSpace(opts.SlotHome)
	cleanSlotHome := ""
	if slotHome != "" {
		cleanSlotHome = filepath.Clean(slotHome)
	}
	hostHome, _ := os.UserHomeDir()
	isolatedHome := cleanSlotHome != "" && (strings.TrimSpace(hostHome) == "" || cleanSlotHome != filepath.Clean(hostHome))

	strip := make(map[string]bool, 32)
	addStrip := func(keys ...string) {
		for _, k := range keys {
			k = strings.TrimSpace(k)
			if k == "" {
				continue
			}
			if runtime.GOOS == "windows" {
				strip[strings.ToUpper(k)] = true
			} else {
				strip[k] = true
			}
		}
	}

	if !opts.KeepHostProxy {
		addStrip("HTTPS_PROXY", "HTTP_PROXY", "ALL_PROXY", "https_proxy", "http_proxy", "all_proxy")
	}
	if cleanSlotHome != "" {
		addStrip("HOME")
	}
	if isolatedHome {
		addStrip(
			"XDG_CONFIG_HOME",
			"XDG_DATA_HOME",
			"XDG_STATE_HOME",
			"XDG_CACHE_HOME",
			"DBUS_SESSION_BUS_ADDRESS",
			"GNOME_KEYRING_CONTROL",
			"GNOME_KEYRING_PID",
		)
	}

	switch strings.ToLower(strings.TrimSpace(opts.Provider)) {
	case "codex", "openai", "codex_app_server":
		addStrip("CODEX_HOME", "OPENAI_API_KEY", "CODEX_API_KEY", "OPENAI_AUTH_JSON")
	case "claude", "anthropic", "claude_cli":
		addStrip("CLAUDE_CONFIG_DIR", "ANTHROPIC_API_KEY", "ANTHROPIC_AUTH_TOKEN", "CLAUDE_CODE_OAUTH_TOKEN")
	case "antigravity", "agy", "antigravity_cli":
		addStrip("GEMINI_API_KEY", "GOOGLE_API_KEY", "AGY_ADC_AUTH", "GOOGLE_CLOUD_QUOTA_PROJECT", "AGY_CLI_FORCE_FILE_TOKEN_STORAGE")
	}

	hasOverrideKey := func(target string) bool {
		for _, kv := range opts.Overrides {
			if idx := strings.IndexByte(kv, '='); idx > 0 {
				k := strings.TrimSpace(kv[:idx])
				if runtime.GOOS == "windows" {
					if strings.EqualFold(k, target) {
						return true
					}
				} else if k == target {
					return true
				}
			}
		}
		return false
	}

	for _, kv := range opts.Overrides {
		if idx := strings.IndexByte(kv, '='); idx > 0 {
			addStrip(kv[:idx])
		}
	}

	rawEnv := os.Environ()
	env := make([]string, 0, len(rawEnv)+12+len(opts.Overrides))
	for _, kv := range rawEnv {
		idx := strings.IndexByte(kv, '=')
		if idx <= 0 {
			continue
		}
		key := kv[:idx]
		lookupKey := key
		if runtime.GOOS == "windows" {
			lookupKey = strings.ToUpper(key)
		}
		if strip[lookupKey] {
			continue
		}
		env = append(env, kv)
	}

	env = InjectExtraPath(env, opts.ExtraPathDir)
	if cleanSlotHome != "" {
		env = append(env, "HOME="+slotHome)
	}
	if p := strings.TrimSpace(opts.ProxyURL); p != "" && !strings.EqualFold(p, "direct") {
		env = append(env,
			"HTTPS_PROXY="+p,
			"HTTP_PROXY="+p,
			"ALL_PROXY="+p,
			"https_proxy="+p,
			"http_proxy="+p,
			"all_proxy="+p,
		)
	}
	for _, kv := range opts.Overrides {
		if strings.TrimSpace(kv) == "" {
			continue
		}
		env = append(env, kv)
	}
	if isolatedHome && !hasOverrideKey("AGY_CLI_FORCE_FILE_TOKEN_STORAGE") {
		switch strings.ToLower(strings.TrimSpace(opts.Provider)) {
		case "antigravity", "agy", "antigravity_cli":
			env = append(env, "AGY_CLI_FORCE_FILE_TOKEN_STORAGE=true")
		}
	}
	return env
}

type slotLockEntry struct {
	ch   chan struct{}
	refs int
}

var (
	slotHomeLocksMu sync.Mutex
	slotHomeLocks   = make(map[string]*slotLockEntry)

	activeLoginMu    sync.Mutex
	activeSlotLogins = make(map[string]int)
)

// AcquireSlotHomeLock 获取针对指定槽位 HOME 目录的进程内 + 跨进程文件锁，
// 用于串行化多子进程对同一账号本地令牌文件（如 antigravity-oauth-token、.credentials.json、auth.json）的并发刷新与读写。
func AcquireSlotHomeLock(ctx context.Context, homeDir string) (func(), error) {
	trimmed := strings.TrimSpace(homeDir)
	if trimmed == "" {
		return func() {}, nil
	}
	if ctx == nil {
		ctx = context.Background()
	}
	clean := filepath.Clean(trimmed)

	slotHomeLocksMu.Lock()
	entry := slotHomeLocks[clean]
	if entry == nil {
		entry = &slotLockEntry{ch: make(chan struct{}, 1)}
		slotHomeLocks[clean] = entry
	}
	entry.refs++
	slotHomeLocksMu.Unlock()

	releaseSem := func() {
		<-entry.ch
		slotHomeLocksMu.Lock()
		entry.refs--
		if entry.refs <= 0 && slotHomeLocks[clean] == entry {
			delete(slotHomeLocks, clean)
		}
		slotHomeLocksMu.Unlock()
	}

	select {
	case entry.ch <- struct{}{}:
	case <-ctx.Done():
		slotHomeLocksMu.Lock()
		entry.refs--
		if entry.refs <= 0 && slotHomeLocks[clean] == entry {
			delete(slotHomeLocks, clean)
		}
		slotHomeLocksMu.Unlock()
		return nil, ctx.Err()
	}

	fileUnlock, err := acquireSlotFileLock(ctx, filepath.Join(clean, ".tokendos.lock"))
	if err != nil {
		releaseSem()
		return nil, err
	}

	var once sync.Once
	return func() {
		once.Do(func() {
			if fileUnlock != nil {
				fileUnlock()
			}
			releaseSem()
		})
	}, nil
}

// MarkSlotLoginActive 标记指定槽位目录正在执行交互式 CLI 登录，通知后台余量巡检避让，防止并发争抢正在写入的凭据。
func MarkSlotLoginActive(homeDir string) func() {
	trimmed := strings.TrimSpace(homeDir)
	if trimmed == "" {
		return func() {}
	}
	clean := filepath.Clean(trimmed)
	activeLoginMu.Lock()
	activeSlotLogins[clean]++
	activeLoginMu.Unlock()

	var once sync.Once
	return func() {
		once.Do(func() {
			activeLoginMu.Lock()
			if cur := activeSlotLogins[clean]; cur <= 1 {
				delete(activeSlotLogins, clean)
			} else {
				activeSlotLogins[clean] = cur - 1
			}
			activeLoginMu.Unlock()
		})
	}
}

// IsSlotLoginActive 判断指定槽位目录当前是否有交互式 CLI 登录进程正在运行。
func IsSlotLoginActive(homeDir string) bool {
	trimmed := strings.TrimSpace(homeDir)
	if trimmed == "" {
		return false
	}
	clean := filepath.Clean(trimmed)
	activeLoginMu.Lock()
	n := activeSlotLogins[clean]
	activeLoginMu.Unlock()
	return n > 0
}
