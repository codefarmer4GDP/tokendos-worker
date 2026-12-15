package runtime

import (
	"bufio"
	"context"
	"fmt"
	"io"
	"net/http"
	"net/url"
	"os"
	"os/exec"
	"path/filepath"
	"regexp"
	"runtime"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"github.com/codefarmer4GDP/tokendos-worker/internal/config"
)

const (
	VendorCodex       = "codex"
	VendorClaude      = "claude"
	VendorAntigravity = "antigravity"

	PortableNodeVersion = "v22.14.0"

	MirrorNpmmirror = "npmmirror"
	MirrorOfficial  = "official"

	NodeDistMirrorNpmmirror = "https://npmmirror.com/mirrors/node"
	NodeDistMirrorOfficial  = "https://nodejs.org/dist"

	NpmRegistryNpmmirror = "https://registry.npmmirror.com"
	NpmRegistryOfficial  = "https://registry.npmjs.org"

	AntigravityInstallScriptUnix = "https://antigravity.google/cli/install.sh"
	AntigravityInstallScriptWin  = "https://antigravity.google/cli/install.ps1"

	SourceManaged = "managed"
	SourceSystem  = "system"
	SourceCustom  = "custom"

	ActionInstall   = "install"
	ActionUpdate    = "update"
	ActionUninstall = "uninstall"
)

var (
	versionRegex = regexp.MustCompile(`\d+\.\d+\.\d+(?:[-+][0-9A-Za-z.-]+)?`)

	homeOverrideMu sync.RWMutex
	homeOverride   string
)

// SetHomeDirOverride 仅供单元测试覆盖默认用户主目录（留空恢复 os.UserHomeDir）
func SetHomeDirOverride(dir string) {
	homeOverrideMu.Lock()
	defer homeOverrideMu.Unlock()
	homeOverride = strings.TrimSpace(dir)
}

func currentHomeDir() string {
	homeOverrideMu.RLock()
	ov := homeOverride
	homeOverrideMu.RUnlock()
	if ov != "" {
		return ov
	}
	if h, err := os.UserHomeDir(); err == nil && h != "" {
		return h
	}
	return os.TempDir()
}

// ManagedRuntimesRoot 返回共享运行时托管根目录 (~/.tokendos/runtimes)
func ManagedRuntimesRoot(baseHome ...string) string {
	home := currentHomeDir()
	if len(baseHome) > 0 && strings.TrimSpace(baseHome[0]) != "" {
		home = strings.TrimSpace(baseHome[0])
	}
	return filepath.Join(home, ".tokendos", "runtimes")
}

// PortableNodeCurrentDir 返回便携 Node.js current 目录 (~/.tokendos/runtimes/node/current)
func PortableNodeCurrentDir(baseHome ...string) string {
	return filepath.Join(ManagedRuntimesRoot(baseHome...), "node", "current")
}

// PortableNodeBin 返回便携 Node.js 可执行文件路径（若存在）
func PortableNodeBin(baseHome ...string) (string, bool) {
	cur := PortableNodeCurrentDir(baseHome...)
	candidates := []string{
		filepath.Join(cur, "bin", "node"),
		filepath.Join(cur, "node.exe"),
	}
	if runtime.GOOS == "windows" {
		candidates = []string{
			filepath.Join(cur, "node.exe"),
			filepath.Join(cur, "bin", "node"),
		}
	}
	for _, c := range candidates {
		if isExecutableFile(c) {
			return c, true
		}
	}
	return "", false
}

// PortableNpmCliJS 返回便携 Node.js 内置的 npm-cli.js 路径（若存在）
func PortableNpmCliJS(baseHome ...string) (string, bool) {
	cur := PortableNodeCurrentDir(baseHome...)
	candidates := []string{
		filepath.Join(cur, "lib", "node_modules", "npm", "bin", "npm-cli.js"),
		filepath.Join(cur, "node_modules", "npm", "bin", "npm-cli.js"),
	}
	for _, c := range candidates {
		if info, err := os.Stat(c); err == nil && !info.IsDir() {
			return c, true
		}
	}
	return "", false
}

// PortableNodeBinDir 返回便携 Node.js 的 bin 目录（不存在则返回空串）
func PortableNodeBinDir(baseHome ...string) string {
	if bin, ok := PortableNodeBin(baseHome...); ok {
		return filepath.Dir(bin)
	}
	return ""
}

// InjectExtraPath 将 extraPathDir 前置注入到环境变量列表的 PATH 中
func InjectExtraPath(env []string, extraPathDir string) []string {
	dir := strings.TrimSpace(extraPathDir)
	if dir == "" {
		return env
	}
	out := make([]string, 0, len(env)+1)
	found := false
	for _, kv := range env {
		eq := strings.IndexByte(kv, '=')
		if eq <= 0 {
			out = append(out, kv)
			continue
		}
		key := kv[:eq]
		val := kv[eq+1:]
		if strings.EqualFold(key, "PATH") {
			found = true
			if val == "" {
				out = append(out, key+"="+dir)
			} else if !strings.Contains(val, dir) {
				out = append(out, key+"="+dir+string(os.PathListSeparator)+val)
			} else {
				out = append(out, kv)
			}
		} else {
			out = append(out, kv)
		}
	}
	if !found {
		out = append(out, "PATH="+dir)
	}
	return out
}

// RuntimeEntry 单个终端运行时检测状态（严格对齐契约 C1.1）
type RuntimeEntry struct {
	Vendor          string `json:"vendor"`
	DisplayName     string `json:"display_name"`
	EngineType      string `json:"engine_type"`
	Installed       bool   `json:"installed"`
	Version         string `json:"version"`
	LatestVersion   string `json:"latest_version,omitempty"`
	UpdateAvailable bool   `json:"update_available,omitempty"`
	CheckedAt       string `json:"checked_at,omitempty"`
	CheckError      string `json:"check_error,omitempty"`
	BinaryPath      string `json:"binary_path"`
	Source          string `json:"source"` // "managed" | "system" | "custom" | ""
	InstallDir      string `json:"install_dir"`
	PackageOrURL    string `json:"package_or_url"`
}

// PortableNodeStatus 便携版 Node.js 状态
type PortableNodeStatus struct {
	Installed bool   `json:"installed"`
	Version   string `json:"version"`
	BinDir    string `json:"bin_dir"`
}

// RuntimesReport 所有供应方终端运行时与便携 Node 检测报告（严格对齐契约 C1.1）
type RuntimesReport struct {
	Runtimes               []RuntimeEntry     `json:"runtimes"`
	PortableNode           PortableNodeStatus `json:"portable_node"`
	UpdateCount            int                `json:"update_count,omitempty"`
	LastUpdateCheckAt      string             `json:"last_update_check_at,omitempty"`
	UpdateCheckIntervalSec int                `json:"update_check_interval_sec,omitempty"`
}

// InstallRequest 终端运行时一键安装/更新/卸载请求参数
type InstallRequest struct {
	Vendor   string `json:"vendor"`
	Action   string `json:"action,omitempty"` // "install" (默认) | "update" | "uninstall"
	Mirror   string `json:"mirror,omitempty"` // "npmmirror" (默认) | "official"
	ProxyURL string `json:"proxy_url,omitempty"`
}

// InstallTaskSnapshot 异步安装/更新任务状态快照
type InstallTaskSnapshot struct {
	TaskID     string   `json:"task_id"`
	Vendor     string   `json:"vendor"`
	Action     string   `json:"action,omitempty"`
	Mirror     string   `json:"mirror"`
	Status     string   `json:"status"` // "running" | "succeeded" | "failed"
	Logs       []string `json:"logs"`
	BinaryPath string   `json:"binary_path,omitempty"`
	Version    string   `json:"version,omitempty"`
	Error      string   `json:"error,omitempty"`
}

func vendorMeta(vendor, home string) (displayName, engineType, exeName, installDir, pkgOrURL string, err error) {
	root := ManagedRuntimesRoot(home)
	switch strings.ToLower(strings.TrimSpace(vendor)) {
	case VendorCodex:
		return "OpenAI Codex CLI", config.EngineCodexAppServer, "codex", filepath.Join(root, VendorCodex), "@openai/codex", nil
	case VendorClaude:
		return "Claude Code CLI", config.EngineClaudeCLI, "claude", filepath.Join(root, VendorClaude), "@anthropic-ai/claude-code", nil
	case VendorAntigravity, "agy":
		instDir := filepath.Join(home, ".local", "bin")
		pkgURL := AntigravityInstallScriptUnix
		if runtime.GOOS == "windows" {
			if localAppData := os.Getenv("LOCALAPPDATA"); localAppData != "" {
				instDir = filepath.Join(localAppData, "agy", "bin")
			}
			pkgURL = AntigravityInstallScriptWin
		}
		return "Google Antigravity CLI (agy)", config.EngineAntigravityCLI, "agy", instDir, pkgURL, nil
	default:
		return "", "", "", "", "", fmt.Errorf("不支持的终端类型 %q（仅支持 codex, claude, antigravity）", vendor)
	}
}

func isExecutableFile(p string) bool {
	if strings.TrimSpace(p) == "" {
		return false
	}
	info, err := os.Stat(p)
	if err != nil || info.IsDir() {
		return false
	}
	return true
}

// ResolveBinary 解析指定终端的可执行二进制路径：
// 依次检查 customPath → ~/.tokendos/runtimes/<vendor> 托管目录 → 官方脚本默认路径(agy) → 系统 PATH / 常见安装位置。
// 若存在便携 Node，同时返回 extraPathDir 以便子进程注入 PATH。
func ResolveBinary(vendor, customPath string) (binPath string, extraPathDir string, source string, found bool) {
	return ResolveBinaryInHome(currentHomeDir(), vendor, customPath)
}

// ResolveBinaryInHome 在指定主目录下解析终端可执行文件路径
func ResolveBinaryInHome(home, vendor, customPath string) (binPath string, extraPathDir string, source string, found bool) {
	if strings.TrimSpace(home) == "" {
		home = currentHomeDir()
	}
	v := strings.ToLower(strings.TrimSpace(vendor))
	if v == "agy" {
		v = VendorAntigravity
	}
	_, _, exeName, _, _, err := vendorMeta(v, home)
	if err != nil {
		exeName = v
	}

	extraPathDir = PortableNodeBinDir(home)

	// 1. 检查显式指定的 customPath（非默认裸命令名时优先按 custom 处理）
	trimmedCustom := strings.TrimSpace(customPath)
	if trimmedCustom != "" && trimmedCustom != v && trimmedCustom != exeName {
		expanded := trimmedCustom
		if strings.HasPrefix(expanded, "~/") {
			expanded = filepath.Join(home, expanded[2:])
		}
		if isExecutableFile(expanded) {
			return expanded, extraPathDir, SourceCustom, true
		}
		if lp, err := exec.LookPath(expanded); err == nil && isExecutableFile(lp) {
			return lp, extraPathDir, SourceCustom, true
		}
		return expanded, extraPathDir, SourceCustom, false
	}

	// 2. 优先检查 ~/.tokendos/runtimes/<vendor> 托管目录 (source = "managed")，确保一键安装/更新的最新版不被旧版系统 PATH 遮挡
	root := ManagedRuntimesRoot(home)
	var managedCandidates []string
	switch v {
	case VendorCodex, VendorClaude:
		binDir := filepath.Join(root, v, "node_modules", ".bin")
		if runtime.GOOS == "windows" {
			managedCandidates = []string{
				filepath.Join(binDir, v+".cmd"),
				filepath.Join(binDir, v+".exe"),
				filepath.Join(binDir, v),
			}
		} else {
			managedCandidates = []string{
				filepath.Join(binDir, v),
				filepath.Join(binDir, v+".cmd"),
			}
		}
	case VendorAntigravity:
		managedCandidates = []string{
			filepath.Join(root, VendorAntigravity, "agy"),
			filepath.Join(root, VendorAntigravity, "agy.exe"),
			filepath.Join(root, VendorAntigravity, "bin", "agy"),
			filepath.Join(root, VendorAntigravity, "bin", "agy.exe"),
		}
	}
	for _, c := range managedCandidates {
		if isExecutableFile(c) {
			return c, extraPathDir, SourceManaged, true
		}
	}

	// 3. 对于 Antigravity CLI，在系统 PATH 之前优先检查官方脚本默认安装/更新目录（~/.local/bin/agy 等），返回 SourceSystem
	if v == VendorAntigravity {
		agyDefaultCandidates := []string{
			filepath.Join(home, ".local", "bin", "agy"),
			filepath.Join(home, ".local", "bin", "agy.exe"),
		}
		if localAppData := os.Getenv("LOCALAPPDATA"); localAppData != "" {
			agyDefaultCandidates = append(agyDefaultCandidates, filepath.Join(localAppData, "agy", "bin", "agy.exe"))
		}
		for _, c := range agyDefaultCandidates {
			if isExecutableFile(c) {
				return c, extraPathDir, SourceSystem, true
			}
		}
	}

	// 4. 检查系统 PATH 与其他常见安装位置 (source = "system")
	if homeOverride == "" {
		if lp, err := exec.LookPath(exeName); err == nil && isExecutableFile(lp) {
			src := SourceSystem
			if strings.Contains(filepath.ToSlash(lp), "/.tokendos/runtimes/") {
				src = SourceManaged
			}
			return lp, extraPathDir, src, true
		}
	}

	var sysCandidates []string
	switch v {
	case VendorCodex:
		sysCandidates = []string{
			filepath.Join(home, ".local", "bin", "codex"),
			filepath.Join(home, ".npm-global", "bin", "codex"),
		}
		if homeOverride == "" {
			sysCandidates = append(sysCandidates,
				"/usr/local/bin/codex",
				"/opt/homebrew/bin/codex",
				"/Applications/ChatGPT.app/Contents/Resources/codex",
				"/Applications/Codex.app/Contents/Resources/codex",
			)
		}
	case VendorClaude:
		sysCandidates = []string{
			filepath.Join(home, ".local", "bin", "claude"),
			filepath.Join(home, ".npm-global", "bin", "claude"),
		}
		if homeOverride == "" {
			sysCandidates = append(sysCandidates,
				"/usr/local/bin/claude",
				"/opt/homebrew/bin/claude",
			)
		}
	case VendorAntigravity:
		if homeOverride == "" {
			sysCandidates = append(sysCandidates,
				"/usr/local/bin/agy",
				"/opt/homebrew/bin/agy",
				"/Applications/Antigravity.app/Contents/Resources/app/bin/agy",
			)
		}
	}
	for _, c := range sysCandidates {
		if isExecutableFile(c) {
			return c, extraPathDir, SourceSystem, true
		}
	}

	return exeName, extraPathDir, "", false
}

// DetectRuntime 探测单个 vendor 的运行时状态
func DetectRuntime(ctx context.Context, vendor string, baseHome ...string) (RuntimeEntry, error) {
	home := currentHomeDir()
	if len(baseHome) > 0 && strings.TrimSpace(baseHome[0]) != "" {
		home = strings.TrimSpace(baseHome[0])
	}
	v := strings.ToLower(strings.TrimSpace(vendor))
	if v == "agy" {
		v = VendorAntigravity
	}
	displayName, engineType, _, installDir, pkgOrURL, err := vendorMeta(v, home)
	if err != nil {
		return RuntimeEntry{}, err
	}

	entry := RuntimeEntry{
		Vendor:       v,
		DisplayName:  displayName,
		EngineType:   engineType,
		Installed:    false,
		Version:      "",
		BinaryPath:   "",
		Source:       "",
		InstallDir:   installDir,
		PackageOrURL: pkgOrURL,
	}

	binPath, extraPath, source, found := ResolveBinaryInHome(home, v, "")
	if !found {
		return entry, nil
	}

	entry.Installed = true
	entry.BinaryPath = binPath
	entry.Source = source
	entry.Version = probeBinaryVersion(ctx, binPath, extraPath)
	return entry, nil
}

// DetectAll 检测全部三大供应方终端（codex, claude, antigravity）及便携 Node.js 状态（严格遵循契约 C1.1）
func DetectAll(ctx context.Context, baseHome ...string) RuntimesReport {
	home := currentHomeDir()
	if len(baseHome) > 0 && strings.TrimSpace(baseHome[0]) != "" {
		home = strings.TrimSpace(baseHome[0])
	}

	vendors := []string{VendorCodex, VendorClaude, VendorAntigravity}
	entries := make([]RuntimeEntry, 0, len(vendors))
	for _, v := range vendors {
		if e, err := DetectRuntime(ctx, v, home); err == nil {
			entries = append(entries, e)
		}
	}

	pNode := PortableNodeStatus{}
	if nodeBin, ok := PortableNodeBin(home); ok {
		pNode.Installed = true
		pNode.BinDir = filepath.Dir(nodeBin)
		pNode.Version = probeBinaryVersion(ctx, nodeBin, pNode.BinDir)
		if pNode.Version == "" {
			pNode.Version = PortableNodeVersion
		}
	}

	return RuntimesReport{
		Runtimes:     entries,
		PortableNode: pNode,
	}
}

func probeBinaryVersion(ctx context.Context, binPath, extraPathDir string) string {
	cctx, cancel := context.WithTimeout(ctx, 3*time.Second)
	defer cancel()

	var cmd *exec.Cmd
	if runtime.GOOS == "windows" && strings.HasSuffix(strings.ToLower(binPath), ".cmd") {
		cmd = exec.CommandContext(cctx, "cmd.exe", "/d", "/s", "/c", binPath, "--version")
	} else {
		cmd = exec.CommandContext(cctx, binPath, "--version")
	}
	cmd.Env = InjectExtraPath(os.Environ(), extraPathDir)
	out, err := cmd.CombinedOutput()
	raw := strings.TrimSpace(string(out))
	if raw == "" {
		if err != nil {
			return ""
		}
		return "installed"
	}
	firstLine := strings.TrimSpace(strings.Split(raw, "\n")[0])
	if m := versionRegex.FindString(firstLine); m != "" {
		return m
	}
	return firstLine
}

// Install 执行终端运行时一键安装/更新/卸载（支持 npmmirror / official 镜像源、便携 Node 自动下载及 Antigravity 官方脚本安装）
func Install(ctx context.Context, req InstallRequest, logFn func(string)) (*RuntimeEntry, error) {
	return InstallInHome(ctx, currentHomeDir(), req, logFn, "")
}

// Uninstall 执行终端运行时卸载
func Uninstall(ctx context.Context, req InstallRequest, logFn func(string)) (*RuntimeEntry, error) {
	return UninstallInHome(ctx, currentHomeDir(), req, logFn)
}

func normalizeAction(raw string) string {
	switch strings.ToLower(strings.TrimSpace(raw)) {
	case ActionUpdate:
		return ActionUpdate
	case ActionUninstall:
		return ActionUninstall
	default:
		return ActionInstall
	}
}

func actionVerb(action string) string {
	switch action {
	case ActionUpdate:
		return "更新"
	case ActionUninstall:
		return "卸载"
	default:
		return "安装"
	}
}

// InstallInHome 支持在指定主目录与自定义 Node 下载源基地址下执行安装、更新或卸载（方便单元测试使用 httptest.Server）
func InstallInHome(ctx context.Context, home string, req InstallRequest, logFn func(string), overrideNodeDistBaseURL string) (*RuntimeEntry, error) {
	if logFn == nil {
		logFn = func(string) {}
	}
	if strings.TrimSpace(home) == "" {
		home = currentHomeDir()
	}

	action := normalizeAction(req.Action)
	if action == ActionUninstall {
		return UninstallInHome(ctx, home, req, logFn)
	}

	v := strings.ToLower(strings.TrimSpace(req.Vendor))
	if v == "agy" {
		v = VendorAntigravity
	}
	_, _, _, installDir, pkgOrURL, err := vendorMeta(v, home)
	if err != nil {
		return nil, err
	}

	verb := actionVerb(action)

	mirror := strings.ToLower(strings.TrimSpace(req.Mirror))
	if mirror == "" {
		mirror = MirrorNpmmirror
	}
	if mirror != MirrorNpmmirror && mirror != MirrorOfficial {
		return nil, fmt.Errorf("不支持的镜像源 %q（仅支持 npmmirror 或 official）", req.Mirror)
	}

	switch v {
	case VendorCodex, VendorClaude:
		if err := installNpmVendor(ctx, home, v, action, installDir, pkgOrURL, mirror, req.ProxyURL, overrideNodeDistBaseURL, logFn); err != nil {
			return nil, err
		}
	case VendorAntigravity:
		if err := installAntigravityCLI(ctx, home, action, req.ProxyURL, logFn); err != nil {
			return nil, err
		}
	}

	detected, err := DetectRuntime(ctx, v, home)
	if err != nil {
		return nil, err
	}
	if !detected.Installed {
		return nil, fmt.Errorf("%s %s命令已结束，但未在预期路径检测到可执行二进制文件", v, verb)
	}
	logFn(fmt.Sprintf("✔ %s %s成功: %s (版本: %s)", detected.DisplayName, verb, detected.BinaryPath, detected.Version))
	return &detected, nil
}

// UninstallInHome 在指定主目录下卸载指定供应方终端 CLI（不会删除账号凭据或便携 Node）
func UninstallInHome(ctx context.Context, home string, req InstallRequest, logFn func(string)) (*RuntimeEntry, error) {
	if logFn == nil {
		logFn = func(string) {}
	}
	if strings.TrimSpace(home) == "" {
		home = currentHomeDir()
	}

	v := strings.ToLower(strings.TrimSpace(req.Vendor))
	if v == "agy" {
		v = VendorAntigravity
	}
	displayName, _, _, _, pkgOrURL, err := vendorMeta(v, home)
	if err != nil {
		return nil, err
	}

	before, err := DetectRuntime(ctx, v, home)
	if err != nil {
		return nil, err
	}

	managedDir := filepath.Join(ManagedRuntimesRoot(home), v)
	_, managedStatErr := os.Stat(managedDir)
	hasManagedDir := managedStatErr == nil

	if !before.Installed && !hasManagedDir {
		logFn(fmt.Sprintf("ℹ %s 当前未安装，无需卸载", displayName))
		return &before, nil
	}

	if hasManagedDir {
		logFn(fmt.Sprintf("正在清理托管目录: %s", managedDir))
		if err := os.RemoveAll(managedDir); err != nil {
			return nil, fmt.Errorf("删除托管目录 %s 失败: %w", managedDir, err)
		}
	}

	if before.Installed && before.Source == SourceSystem {
		slashPath := filepath.ToSlash(before.BinaryPath)
		if strings.Contains(slashPath, ".app/") {
			return &before, fmt.Errorf("%s 位于桌面应用包内 (%s)，无法通过 Worker 卸载，请卸载对应桌面应用", displayName, before.BinaryPath)
		}

		switch v {
		case VendorAntigravity:
			logFn(fmt.Sprintf("正在移除 Antigravity CLI 可执行文件: %s", before.BinaryPath))
			if err := os.Remove(before.BinaryPath); err != nil && !os.IsNotExist(err) {
				return &before, fmt.Errorf("移除 %s 失败: %w", before.BinaryPath, err)
			}
			_ = os.Remove(before.BinaryPath + ".update-bak")
		case VendorCodex, VendorClaude:
			if homeOverride == "" {
				if sysNpm, err := exec.LookPath("npm"); err == nil && sysNpm != "" {
					logFn(fmt.Sprintf("检测到系统路径 %s，尝试执行 npm uninstall -g %s...", before.BinaryPath, pkgOrURL))
					if uerr := runCommandStreaming(ctx, sysNpm, []string{"uninstall", "-g", pkgOrURL}, home, req.ProxyURL, logFn); uerr != nil {
						logFn(fmt.Sprintf("npm uninstall -g 执行返回错误 (%v)，继续检查本地文件...", uerr))
					}
				}
			}
			if isPathWithin(before.BinaryPath, home) {
				if _, lerr := os.Lstat(before.BinaryPath); lerr == nil {
					logFn(fmt.Sprintf("正在移除用户目录可执行文件: %s", before.BinaryPath))
					if err := os.Remove(before.BinaryPath); err != nil && !os.IsNotExist(err) {
						return &before, fmt.Errorf("移除 %s 失败: %w", before.BinaryPath, err)
					}
				}
			}
		}
	}

	after, err := DetectRuntime(ctx, v, home)
	if err != nil {
		return nil, err
	}

	if before.Source == SourceSystem && after.Installed {
		return &after, fmt.Errorf("未能完全卸载 %s，当前仍检测到系统路径: %s（若由 Homebrew 或桌面应用安装，请使用对应方式卸载）", displayName, after.BinaryPath)
	}

	if after.Installed {
		logFn(fmt.Sprintf("✔ 已移除托管版 %s，当前仍检测到系统路径: %s", displayName, after.BinaryPath))
	} else {
		logFn(fmt.Sprintf("✔ %s 卸载成功", displayName))
	}
	return &after, nil
}

func isPathWithin(target, baseDir string) bool {
	absTarget, err1 := filepath.Abs(target)
	absBase, err2 := filepath.Abs(baseDir)
	if err1 != nil || err2 != nil {
		return false
	}
	rel, err := filepath.Rel(absBase, absTarget)
	if err != nil {
		return false
	}
	return rel != ".." && !strings.HasPrefix(rel, ".."+string(os.PathSeparator))
}

func installNpmVendor(ctx context.Context, home, vendor, action, installDir, pkgName, mirror, proxyURL, overrideNodeDistURL string, logFn func(string)) error {
	if err := os.MkdirAll(installDir, 0o755); err != nil {
		return fmt.Errorf("创建安装目录 %s 失败: %w", installDir, err)
	}

	registry := NpmRegistryNpmmirror
	if mirror == MirrorOfficial {
		registry = NpmRegistryOfficial
	}

	var cmdName string
	var cmdArgs []string

	// 1. 优先检查便携 Node 或系统 npm
	if nodeBin, ok1 := PortableNodeBin(home); ok1 {
		if npmCli, ok2 := PortableNpmCliJS(home); ok2 {
			cmdName = nodeBin
			cmdArgs = []string{npmCli}
			logFn(fmt.Sprintf("使用便携版 Node.js 执行 npm %s: %s", actionVerb(action), nodeBin))
		}
	}
	if cmdName == "" && homeOverride == "" {
		if sysNpm, err := exec.LookPath("npm"); err == nil && sysNpm != "" {
			cmdName = sysNpm
			logFn(fmt.Sprintf("使用系统 npm 执行%s: %s", actionVerb(action), sysNpm))
		}
	}

	// 2. 若系统无 npm 且尚未安装便携 Node，则按 mirror 下载便携版 Node 22 LTS
	if cmdName == "" {
		nodeBin, npmCli, err := ensurePortableNode(ctx, home, mirror, proxyURL, overrideNodeDistURL, logFn)
		if err != nil {
			return err
		}
		cmdName = nodeBin
		cmdArgs = []string{npmCli}
	}

	pkgTarget := pkgName + "@latest"
	npmInstallArgs := []string{
		"install",
		"--prefix", installDir,
		"--registry", registry,
		"--no-audit",
		"--no-fund",
		pkgTarget,
	}
	cmdArgs = append(cmdArgs, npmInstallArgs...)

	logFn(fmt.Sprintf("正在%s %s 到 %s (源: %s)...", actionVerb(action), pkgTarget, installDir, registry))
	return runCommandStreaming(ctx, cmdName, cmdArgs, home, proxyURL, logFn)
}

func ensurePortableNode(ctx context.Context, home, mirror, proxyURL, overrideNodeDistURL string, logFn func(string)) (string, string, error) {
	if nodeBin, ok1 := PortableNodeBin(home); ok1 {
		if npmCli, ok2 := PortableNpmCliJS(home); ok2 {
			return nodeBin, npmCli, nil
		}
	}

	plat := nodeDistPlatform()
	arch := nodeDistArch()
	ext := "tar.gz"
	if plat == "win" {
		ext = "zip"
	}
	folderName := fmt.Sprintf("node-%s-%s-%s", PortableNodeVersion, plat, arch)
	fileName := fmt.Sprintf("%s.%s", folderName, ext)

	var mirrors []string
	if strings.TrimSpace(overrideNodeDistURL) != "" {
		mirrors = []string{strings.TrimRight(strings.TrimSpace(overrideNodeDistURL), "/")}
	} else if mirror == MirrorOfficial {
		mirrors = []string{NodeDistMirrorOfficial, NodeDistMirrorNpmmirror}
	} else {
		mirrors = []string{NodeDistMirrorNpmmirror, NodeDistMirrorOfficial}
	}

	nodeRoot := filepath.Join(ManagedRuntimesRoot(home), "node")
	downloadDir := filepath.Join(nodeRoot, "download")
	verDir := filepath.Join(nodeRoot, PortableNodeVersion)
	if err := os.MkdirAll(downloadDir, 0o755); err != nil {
		return "", "", fmt.Errorf("创建便携 Node 下载目录失败: %w", err)
	}
	archivePath := filepath.Join(downloadDir, fileName)

	var downloaded bool
	var lastErr error
	for _, base := range mirrors {
		dlURL := fmt.Sprintf("%s/%s/%s", base, PortableNodeVersion, fileName)
		logFn(fmt.Sprintf("正在下载便携版 Node.js %s: %s", PortableNodeVersion, dlURL))
		if err := downloadFileWithProxy(ctx, dlURL, archivePath, proxyURL, logFn); err != nil {
			lastErr = err
			logFn(fmt.Sprintf("从 %s 下载失败: %v", base, err))
			continue
		}
		downloaded = true
		break
	}
	if !downloaded {
		return "", "", fmt.Errorf("下载便携版 Node.js 失败: %v", lastErr)
	}

	_ = os.RemoveAll(verDir)
	if err := os.MkdirAll(verDir, 0o755); err != nil {
		return "", "", err
	}

	logFn(fmt.Sprintf("正在解压 %s...", fileName))
	if err := extractArchive(ctx, archivePath, verDir); err != nil {
		return "", "", fmt.Errorf("解压便携版 Node.js 失败: %w", err)
	}

	extractedDir := filepath.Join(verDir, folderName)
	if _, err := os.Stat(extractedDir); err != nil {
		// 若归档顶层即为 bin/node 或其他单子目录，尝试定位
		entries, _ := os.ReadDir(verDir)
		if len(entries) == 1 && entries[0].IsDir() {
			extractedDir = filepath.Join(verDir, entries[0].Name())
		} else {
			extractedDir = verDir
		}
	}

	currentDir := PortableNodeCurrentDir(home)
	_ = os.RemoveAll(currentDir)
	if err := os.MkdirAll(filepath.Dir(currentDir), 0o755); err != nil {
		return "", "", err
	}
	if err := os.Rename(extractedDir, currentDir); err != nil {
		return "", "", fmt.Errorf("就位便携版 Node.js 目录失败: %w", err)
	}
	_ = os.RemoveAll(downloadDir)

	nodeBin, ok1 := PortableNodeBin(home)
	npmCli, ok2 := PortableNpmCliJS(home)
	if !ok1 || !ok2 {
		return "", "", fmt.Errorf("便携版 Node.js 解压完成但缺失 node 或 npm-cli.js 组件 (dir=%s)", currentDir)
	}
	logFn(fmt.Sprintf("✔ 便携版 Node.js %s 已就绪: %s", PortableNodeVersion, nodeBin))
	return nodeBin, npmCli, nil
}

func installAntigravityCLI(ctx context.Context, home, action, proxyURL string, logFn func(string)) error {
	verb := actionVerb(action)
	var existingBin, existingSource string
	var existingFound bool
	if action == "update" {
		existingBin, _, existingSource, existingFound = ResolveBinaryInHome(home, VendorAntigravity, "")
		if existingFound && isExecutableFile(existingBin) {
			logFn(fmt.Sprintf("检测到已安装的 Antigravity CLI (%s)，优先执行 agy update 原地升级...", existingBin))
			if err := runCommandStreaming(ctx, existingBin, []string{"update"}, home, proxyURL, logFn); err == nil {
				return nil
			} else {
				logFn(fmt.Sprintf("agy update 原地升级失败 (%v)，回退至官方安装脚本覆盖重装...", err))
			}
		}
	}

	if runtime.GOOS == "windows" {
		targetDir := filepath.Join(home, ".local", "bin")
		if localAppData := os.Getenv("LOCALAPPDATA"); localAppData != "" {
			targetDir = filepath.Join(localAppData, "agy", "bin")
		}
		targetBin := filepath.Join(targetDir, "agy.exe")
		restoreBackup, cleanupBackup, bakErr := prepareAntigravityReinstallBackup(action, targetBin, logFn)
		if bakErr != nil {
			return bakErr
		}
		psCmd := fmt.Sprintf("irm %s | iex", AntigravityInstallScriptWin)
		logFn(fmt.Sprintf("正在通过官方 PowerShell 脚本%s Antigravity CLI (agy)...", verb))
		err := runCommandStreaming(ctx, "powershell", []string{"-NoProfile", "-NonInteractive", "-Command", psCmd}, home, proxyURL, logFn)
		if err != nil || !isExecutableFile(targetBin) {
			restoreBackup()
			if err != nil {
				return err
			}
			return fmt.Errorf("官方 PowerShell 脚本%s结束，但未生成 %s", verb, targetBin)
		}
		cleanupBackup()
		return nil
	}

	targetDir := filepath.Join(home, ".local", "bin")
	if action == "update" && existingFound && existingSource == SourceManaged && strings.TrimSpace(existingBin) != "" {
		targetDir = filepath.Dir(existingBin)
	}
	if err := os.MkdirAll(targetDir, 0o755); err != nil {
		return fmt.Errorf("创建安装目录 %s 失败: %w", targetDir, err)
	}
	targetBin := filepath.Join(targetDir, "agy")
	restoreBackup, cleanupBackup, bakErr := prepareAntigravityReinstallBackup(action, targetBin, logFn)
	if bakErr != nil {
		return bakErr
	}

	shCmd := fmt.Sprintf("curl -fsSL %s | bash -s -- --dir %q", AntigravityInstallScriptUnix, targetDir)
	logFn(fmt.Sprintf("正在通过官方安装脚本%s Antigravity CLI (agy)...", verb))
	err := runCommandStreaming(ctx, "bash", []string{"-c", shCmd}, home, proxyURL, logFn)
	if err != nil || !isExecutableFile(targetBin) {
		restoreBackup()
		if err != nil {
			return err
		}
		return fmt.Errorf("官方安装脚本%s结束，但未生成 %s", verb, targetBin)
	}
	cleanupBackup()
	return nil
}

// prepareAntigravityReinstallBackup 在回退至官方 install.sh/install.ps1 重装前将旧版 agy 移至备份路径，
// 避免官方脚本因 `if [ -f "$BINARY_PATH" ]` 直接跳过安装；若重装失败则自动回滚恢复旧二进制。
func prepareAntigravityReinstallBackup(action, targetBin string, logFn func(string)) (restore func(), cleanup func(), err error) {
	noop := func() {}
	if action != "update" || !isExecutableFile(targetBin) {
		return noop, noop, nil
	}
	backupBin := targetBin + ".update-bak"
	_ = os.Remove(backupBin)
	if err := os.Rename(targetBin, backupBin); err != nil {
		return noop, noop, fmt.Errorf("备份旧版 Antigravity CLI (%s) 失败: %w", targetBin, err)
	}
	if logFn != nil {
		logFn(fmt.Sprintf("已暂存旧版二进制至 %s，准备通过官方脚本重新安装最新版...", backupBin))
	}
	restore = func() {
		if _, statErr := os.Stat(backupBin); statErr == nil {
			_ = os.Remove(targetBin)
			if rerr := os.Rename(backupBin, targetBin); rerr == nil && logFn != nil {
				logFn(fmt.Sprintf("覆盖安装未成功，已自动回滚恢复原二进制: %s", targetBin))
			}
		}
	}
	cleanup = func() {
		_ = os.Remove(backupBin)
	}
	return restore, cleanup, nil
}

func runCommandStreaming(ctx context.Context, bin string, args []string, home, proxyURL string, logFn func(string)) error {
	var cmd *exec.Cmd
	if runtime.GOOS == "windows" && strings.HasSuffix(strings.ToLower(bin), ".cmd") {
		fullArgs := append([]string{"/d", "/s", "/c", bin}, args...)
		cmd = exec.CommandContext(ctx, "cmd.exe", fullArgs...)
	} else {
		cmd = exec.CommandContext(ctx, bin, args...)
	}

	rawEnv := os.Environ()
	env := make([]string, 0, len(rawEnv)+10)
	for _, kv := range rawEnv {
		if eq := strings.IndexByte(kv, '='); eq > 0 {
			k := kv[:eq]
			if strings.EqualFold(k, "AGY_CLI_DISABLE_AUTO_UPDATE") {
				continue
			}
			if strings.TrimSpace(home) != "" && strings.EqualFold(k, "HOME") {
				continue
			}
		}
		env = append(env, kv)
	}
	if strings.TrimSpace(home) != "" {
		env = append(env, "HOME="+home)
	}
	env = append(env, "NO_COLOR=1")
	env = InjectExtraPath(env, PortableNodeBinDir(home))
	if p := strings.TrimSpace(proxyURL); p != "" {
		env = append(env,
			"HTTPS_PROXY="+p,
			"HTTP_PROXY="+p,
			"ALL_PROXY="+p,
			"https_proxy="+p,
			"http_proxy="+p,
			"all_proxy="+p,
			"npm_config_proxy="+p,
			"npm_config_https_proxy="+p,
		)
	}
	cmd.Env = env

	pr, pw := io.Pipe()
	cmd.Stdout = pw
	cmd.Stderr = pw

	if err := cmd.Start(); err != nil {
		_ = pw.Close()
		return fmt.Errorf("启动命令 %s 失败: %w", bin, err)
	}

	doneRead := make(chan struct{})
	go func() {
		defer close(doneRead)
		scanner := bufio.NewScanner(pr)
		for scanner.Scan() {
			line := strings.TrimSpace(scanner.Text())
			if line != "" {
				logFn(line)
			}
		}
	}()

	waitErr := cmd.Wait()
	_ = pw.Close()
	<-doneRead

	if waitErr != nil {
		return fmt.Errorf("命令执行失败 (%s): %w", bin, waitErr)
	}
	return nil
}

func downloadFileWithProxy(ctx context.Context, rawURL, destPath, proxyURL string, logFn func(string)) error {
	transport := &http.Transport{}
	if p := strings.TrimSpace(proxyURL); p != "" {
		parsed, err := url.Parse(p)
		if err != nil {
			return fmt.Errorf("无效的代理 URL: %w", err)
		}
		transport.Proxy = http.ProxyURL(parsed)
	}
	client := &http.Client{
		Transport: transport,
		Timeout:   180 * time.Second,
	}

	req, err := http.NewRequestWithContext(ctx, http.MethodGet, rawURL, nil)
	if err != nil {
		return err
	}
	req.Header.Set("User-Agent", "tokendos-worker/2.0")

	resp, err := client.Do(req)
	if err != nil {
		return err
	}
	defer resp.Body.Close()

	if resp.StatusCode < 200 || resp.StatusCode >= 300 {
		return fmt.Errorf("HTTP %d", resp.StatusCode)
	}

	if err := os.MkdirAll(filepath.Dir(destPath), 0o755); err != nil {
		return err
	}
	tmpPath := destPath + ".part"
	f, err := os.OpenFile(tmpPath, os.O_CREATE|os.O_WRONLY|os.O_TRUNC, 0o644)
	if err != nil {
		return err
	}

	total := resp.ContentLength
	var received int64
	lastMilestone := -1
	buf := make([]byte, 32*1024)
	for {
		n, rerr := resp.Body.Read(buf)
		if n > 0 {
			if _, werr := f.Write(buf[:n]); werr != nil {
				_ = f.Close()
				return werr
			}
			received += int64(n)
			if total > 0 {
				pct := int((received * 100) / total)
				milestone := pct / 25
				if milestone > lastMilestone {
					lastMilestone = milestone
					logFn(fmt.Sprintf("下载进度: %d%% (%d/%d bytes)", pct, received, total))
				}
			}
		}
		if rerr == io.EOF {
			break
		}
		if rerr != nil {
			_ = f.Close()
			return rerr
		}
	}
	if err := f.Close(); err != nil {
		return err
	}
	return os.Rename(tmpPath, destPath)
}

func extractArchive(ctx context.Context, archivePath, destDir string) error {
	cmd := exec.CommandContext(ctx, "tar", "-xf", archivePath, "-C", destDir)
	out, err := cmd.CombinedOutput()
	if err == nil {
		return nil
	}
	if runtime.GOOS == "windows" && strings.HasSuffix(strings.ToLower(archivePath), ".zip") {
		ps := fmt.Sprintf("Expand-Archive -LiteralPath '%s' -DestinationPath '%s' -Force", archivePath, destDir)
		out2, err2 := exec.CommandContext(ctx, "powershell", "-NoProfile", "-NonInteractive", "-Command", ps).CombinedOutput()
		if err2 != nil {
			return fmt.Errorf("%v (%s)", err2, strings.TrimSpace(string(out2)))
		}
		return nil
	}
	return fmt.Errorf("%v (%s)", err, strings.TrimSpace(string(out)))
}

func nodeDistPlatform() string {
	switch runtime.GOOS {
	case "darwin":
		return "darwin"
	case "windows":
		return "win"
	default:
		return "linux"
	}
}

func nodeDistArch() string {
	switch runtime.GOARCH {
	case "arm64":
		return "arm64"
	case "arm":
		return "armv7l"
	default:
		return "x64"
	}
}

// --- 异步安装任务管理器 (InstallManager) ---

// InstallRunnerFunc 可注入的安装执行函数签名（方便单元测试）
type InstallRunnerFunc func(ctx context.Context, req InstallRequest, logFn func(string)) (*RuntimeEntry, error)

type installTask struct {
	mu         sync.RWMutex
	taskID     string
	vendor     string
	action     string
	mirror     string
	status     string // "running" | "succeeded" | "failed"
	logs       []string
	binaryPath string
	version    string
	errMsg     string
}

func (t *installTask) appendLog(line string) {
	trimmed := strings.TrimSpace(line)
	if trimmed == "" {
		return
	}
	t.mu.Lock()
	if len(t.logs) < 500 {
		t.logs = append(t.logs, trimmed)
	}
	t.mu.Unlock()
}

func (t *installTask) snapshot() InstallTaskSnapshot {
	t.mu.RLock()
	defer t.mu.RUnlock()
	logsCopy := make([]string, len(t.logs))
	copy(logsCopy, t.logs)
	return InstallTaskSnapshot{
		TaskID:     t.taskID,
		Vendor:     t.vendor,
		Action:     t.action,
		Mirror:     t.mirror,
		Status:     t.status,
		Logs:       logsCopy,
		BinaryPath: t.binaryPath,
		Version:    t.version,
		Error:      t.errMsg,
	}
}

// InstallManager 管理终端运行时的异步安装任务与实时日志查询
type InstallManager struct {
	mu          sync.RWMutex
	tasks       map[string]*installTask
	seq         atomic.Uint64
	runner      InstallRunnerFunc
	onCompleted func(InstallTaskSnapshot)
	timeout     time.Duration
}

func NewInstallManager() *InstallManager {
	return &InstallManager{
		tasks:   make(map[string]*installTask),
		runner:  Install,
		timeout: 10 * time.Minute,
	}
}

// SetInstallRunner 供单元测试注入自定义安装执行器
func (m *InstallManager) SetInstallRunner(fn InstallRunnerFunc) {
	m.mu.Lock()
	defer m.mu.Unlock()
	if fn != nil {
		m.runner = fn
	} else {
		m.runner = Install
	}
}

// SetOnCompleted 注册异步安装/更新/卸载任务结束回调
func (m *InstallManager) SetOnCompleted(fn func(InstallTaskSnapshot)) {
	m.mu.Lock()
	defer m.mu.Unlock()
	m.onCompleted = fn
}

// StartInstall 启动异步终端安装/更新/卸载任务并立即返回任务快照
func (m *InstallManager) StartInstall(req InstallRequest) (InstallTaskSnapshot, error) {
	v := strings.ToLower(strings.TrimSpace(req.Vendor))
	if v == "agy" {
		v = VendorAntigravity
	}
	if v != VendorCodex && v != VendorClaude && v != VendorAntigravity {
		return InstallTaskSnapshot{}, fmt.Errorf("不支持的 vendor %q，仅支持 codex, claude, antigravity", req.Vendor)
	}
	action := normalizeAction(req.Action)
	mirror := strings.ToLower(strings.TrimSpace(req.Mirror))
	if action != ActionUninstall {
		if mirror == "" {
			mirror = MirrorNpmmirror
		}
		if mirror != MirrorNpmmirror && mirror != MirrorOfficial {
			return InstallTaskSnapshot{}, fmt.Errorf("不支持的 mirror %q，仅支持 npmmirror 或 official", req.Mirror)
		}
	}
	req.Vendor = v
	req.Action = action
	req.Mirror = mirror
	verb := actionVerb(req.Action)

	m.mu.RLock()
	runner := m.runner
	onCompleted := m.onCompleted
	timeout := m.timeout
	m.mu.RUnlock()

	startLog := fmt.Sprintf("开始%s %s (mirror=%s)...", verb, v, mirror)
	if action == ActionUninstall {
		startLog = fmt.Sprintf("开始%s %s...", verb, v)
	}

	taskID := fmt.Sprintf("inst-%d-%d", time.Now().UnixMilli(), m.seq.Add(1))
	t := &installTask{
		taskID: taskID,
		vendor: v,
		action: req.Action,
		mirror: mirror,
		status: "running",
		logs:   []string{startLog},
	}

	m.mu.Lock()
	m.tasks[taskID] = t
	m.mu.Unlock()

	go func() {
		ctx, cancel := context.WithTimeout(context.Background(), timeout)
		defer cancel()

		entry, err := runner(ctx, req, t.appendLog)
		t.mu.Lock()
		if err != nil {
			t.status = "failed"
			t.errMsg = err.Error()
			t.logs = append(t.logs, fmt.Sprintf("❌ %s失败: %s", verb, err.Error()))
		} else {
			t.status = "succeeded"
			if entry != nil {
				t.binaryPath = entry.BinaryPath
				t.version = entry.Version
			}
			t.logs = append(t.logs, fmt.Sprintf("✔ %s任务完成", verb))
		}
		t.mu.Unlock()
		if onCompleted != nil {
			onCompleted(t.snapshot())
		}
	}()

	return t.snapshot(), nil
}

// GetTask 查询指定异步安装任务的最新进度日志与状态
func (m *InstallManager) GetTask(taskID string) (InstallTaskSnapshot, bool) {
	m.mu.RLock()
	t, ok := m.tasks[strings.TrimSpace(taskID)]
	m.mu.RUnlock()
	if !ok || t == nil {
		return InstallTaskSnapshot{}, false
	}
	return t.snapshot(), true
}
