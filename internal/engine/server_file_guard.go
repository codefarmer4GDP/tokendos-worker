package engine

import (
	"bufio"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"os"
	"path/filepath"
	"regexp"
	"sort"
	"strconv"
	"strings"
	"unicode/utf8"
)

const (
	// DefaultSpillReadMaxBytes 单次代读 CLI 落盘大输出时的默认最大字节上限（16KB，用于 Claude/Codex 等较高阈值 CLI）。
	DefaultSpillReadMaxBytes = 16 * 1024
	// DefaultAntigravitySpillReadMaxBytes Antigravity (agy) CLI 的单次代读上限（8KB）。
	// 实测 agy 对 MCP 工具输出在 ~10KB 处触发二次落盘，严格控制在 <= 8KB（含尾注）以彻底消除嵌套落盘死循环。
	DefaultAntigravitySpillReadMaxBytes = 8 * 1024
	// spillFooterReserveBytes 为分页尾注预留的字节数（当 maxBytes >= 1024 时从正文预算扣除，确保总返回 <= maxBytes）。
	spillFooterReserveBytes = 256
	// DefaultSpillReadMaxLines 未指定 limit 时的默认每次返回行数
	DefaultSpillReadMaxLines = 200
)

var (
	agySpillRelPathRegex = regexp.MustCompile(`^[0-9]+/output\.txt$`)
)

// ServerFileInterceptConfig 控制单次引擎工具调用的服务端路径拦截与白名单落盘代读策略。
type ServerFileInterceptConfig struct {
	// EngineName 用于日志与错误提示，如 "antigravity" / "claude" / "codex"
	EngineName string
	// ProtectedRoots 禁止透传到消费端的服务端路径根目录（如隔离的 slot.HomeDir、CLI 内部状态目录等）
	ProtectedRoots []string
	// AllowedSpillDirs 允许 Worker 本地安全代读的“当前会话落盘大输出”根目录白名单
	AllowedSpillDirs []string
	// AllowedSpillFileMatcher 对命中 AllowedSpillDirs 后的相对路径（使用 `/` 分隔）做细粒度校验；
	// 为空时仅校验普通文件且无目录穿越。
	AllowedSpillFileMatcher func(rootDir, relSlash string) bool
	// MaxReadBytes 单次代读的最大返回字节数，<=0 时回退 DefaultSpillReadMaxBytes
	MaxReadBytes int
}

// ServerFileInterceptResult 描述工具调用是否已被 Worker 本地拦截处理。
type ServerFileInterceptResult struct {
	Handled bool
	Output  string
	IsError bool
	Action  string // "served_spill" | "blocked_spill_non_read" | "blocked_server_path"
	Path    string
}

// BuildAntigravityFileGuardConfig 构造 Antigravity (agy CLI) 的服务端路径防护与当前会话 steps/*/output.txt 代读配置。
func BuildAntigravityFileGuardConfig(slotHome, conversationID string) ServerFileInterceptConfig {
	slotHome = strings.TrimSpace(slotHome)
	hostHome, _ := os.UserHomeDir()
	hostHome = strings.TrimSpace(hostHome)

	agyHome := slotHome
	if agyHome == "" {
		agyHome = hostHome
	}

	var protectedRoots []string
	if isIsolatedSlotHome(slotHome, hostHome) {
		protectedRoots = append(protectedRoots, slotHome)
	}
	if agyHome != "" {
		agyRoot := filepath.Join(agyHome, ".gemini", "antigravity-cli")
		if isIsolatedSlotHome(slotHome, hostHome) {
			protectedRoots = append(protectedRoots, agyRoot)
		} else {
			// 同机宿主机 HOME 模式下，只保护 agy 内部 brain/mcp 运行目录，避免误拦本机用户正常文件
			protectedRoots = append(protectedRoots,
				filepath.Join(agyRoot, "brain"),
				filepath.Join(agyRoot, "mcp"),
			)
		}
	}

	var allowedSpillDirs []string
	convID := strings.TrimSpace(conversationID)
	if agyHome != "" && isSafeSinglePathSegment(convID) {
		allowedSpillDirs = append(allowedSpillDirs,
			filepath.Join(agyHome, ".gemini", "antigravity-cli", "brain", convID, ".system_generated", "steps"),
		)
	}

	return ServerFileInterceptConfig{
		EngineName:       "antigravity",
		ProtectedRoots:   protectedRoots,
		AllowedSpillDirs: allowedSpillDirs,
		AllowedSpillFileMatcher: func(_ string, relSlash string) bool {
			return agySpillRelPathRegex.MatchString(relSlash)
		},
		MaxReadBytes: DefaultAntigravitySpillReadMaxBytes,
	}
}

// BuildClaudeFileGuardConfig 构造 Claude CLI 的服务端路径防护与当前会话 tool-results 代读配置。
func BuildClaudeFileGuardConfig(slotHome, claudeConfigDir, cliSessionID string) ServerFileInterceptConfig {
	slotHome = strings.TrimSpace(slotHome)
	claudeConfigDir = strings.TrimSpace(claudeConfigDir)
	hostHome, _ := os.UserHomeDir()
	hostHome = strings.TrimSpace(hostHome)

	var protectedRoots []string
	if isIsolatedSlotHome(slotHome, hostHome) {
		protectedRoots = append(protectedRoots, slotHome)
	}
	if claudeConfigDir != "" {
		if isIsolatedSlotHome(slotHome, hostHome) {
			protectedRoots = append(protectedRoots, claudeConfigDir)
		} else {
			// 同机宿主机 HOME 模式下，只保护 projects 会话目录，不误拦 ~/.claude/settings.json 等用户配置
			protectedRoots = append(protectedRoots, filepath.Join(claudeConfigDir, "projects"))
		}
	}
	tmpToolResults := filepath.Join(os.TempDir(), "claude-tool-results")
	protectedRoots = append(protectedRoots, "/tmp/claude-tool-results", tmpToolResults)

	var allowedSpillDirs []string
	sessID := strings.TrimSpace(cliSessionID)
	if isSafeSinglePathSegment(sessID) {
		if claudeConfigDir != "" {
			allowedSpillDirs = append(allowedSpillDirs, filepath.Join(claudeConfigDir, "projects"))
		}
		allowedSpillDirs = append(allowedSpillDirs, "/tmp/claude-tool-results", tmpToolResults)
	}

	return ServerFileInterceptConfig{
		EngineName:       "claude",
		ProtectedRoots:   protectedRoots,
		AllowedSpillDirs: allowedSpillDirs,
		AllowedSpillFileMatcher: func(rootDir, relSlash string) bool {
			if !isSafeSinglePathSegment(sessID) {
				return false
			}
			parts := strings.Split(relSlash, "/")
			baseRoot := filepath.Base(filepath.Clean(rootDir))
			if baseRoot == "projects" {
				// 严格匹配 <project-slug>/<cliSessionID>/tool-results/<filename>（允许一层或多层子文件，不含 ..）
				if len(parts) < 4 {
					return false
				}
				if !isSafeSinglePathSegment(parts[0]) || parts[1] != sessID || parts[2] != "tool-results" {
					return false
				}
				for _, seg := range parts[3:] {
					if !isSafeSinglePathSegment(seg) {
						return false
					}
				}
				return true
			}
			// /tmp/claude-tool-results/<cliSessionID>/...
			if len(parts) < 2 || parts[0] != sessID {
				return false
			}
			for _, seg := range parts[1:] {
				if !isSafeSinglePathSegment(seg) {
					return false
				}
			}
			return true
		},
		MaxReadBytes: DefaultSpillReadMaxBytes,
	}
}

// BuildCodexFileGuardConfig 构造 Codex CLI 的服务端路径防护配置（阻断 codexHomeDir / 隔离 slotHome 泄露到消费端）。
func BuildCodexFileGuardConfig(slotHome, codexHomeDir string) ServerFileInterceptConfig {
	slotHome = strings.TrimSpace(slotHome)
	codexHomeDir = strings.TrimSpace(codexHomeDir)
	hostHome, _ := os.UserHomeDir()
	hostHome = strings.TrimSpace(hostHome)

	var protectedRoots []string
	if codexHomeDir != "" {
		protectedRoots = append(protectedRoots, codexHomeDir)
	}
	if isIsolatedSlotHome(slotHome, hostHome) {
		protectedRoots = append(protectedRoots, slotHome)
	}
	if hostHome != "" {
		protectedRoots = append(protectedRoots, filepath.Join(hostHome, ".codex", "sessions"))
	}

	return ServerFileInterceptConfig{
		EngineName:     "codex",
		ProtectedRoots: protectedRoots,
		MaxReadBytes:   DefaultSpillReadMaxBytes,
	}
}

// InterceptServerFileToolCall 检查出站工具调用是否引用了 Worker 服务端路径。
// 1. 若命中当前会话的 AllowedSpillDirs 且工具为文件读取类：由 Worker 本地按分页安全代读（≤ MaxReadBytes），避免外发到消费端报 not found。
// 2. 若命中 AllowedSpillDirs 但工具非读取类（如 Bash/Grep）：拦截并返回明确指引，要求模型改用文件读取工具分页查看。
// 3. 若命中其他 ProtectedRoots（如槽位凭据、其他会话目录、transcript 等）：直接拦截拒绝，避免服务端路径泄露与消费端报错。
func InterceptServerFileToolCall(
	toolName string,
	argsJSON string,
	clientWorkspaceHint string,
	cfg ServerFileInterceptConfig,
) ServerFileInterceptResult {
	trimmed := strings.TrimSpace(argsJSON)
	if trimmed == "" || trimmed == "{}" || trimmed == "null" {
		return ServerFileInterceptResult{}
	}

	spillRoots := expandDirSpecs(cfg.AllowedSpillDirs)
	protectedRoots := expandDirSpecs(cfg.ProtectedRoots)
	if len(spillRoots) == 0 && len(protectedRoots) == 0 {
		return ServerFileInterceptResult{}
	}

	var parsed map[string]any
	if err := json.Unmarshal([]byte(trimmed), &parsed); err != nil || parsed == nil {
		return ServerFileInterceptResult{}
	}

	workspacePrefixes := expandPathAliases(clientWorkspaceHint)
	isReadTool := isFileReadToolName(toolName)

	// 1. 优先检查结构化路径字段（如 file_path / path / Path / target_file）
	if targetPath, ok := extractStructuredFilePath(parsed); ok {
		cleanTarget := normalizeCandidatePath(targetPath)
		if cleanTarget != "" {
			if spillMatch, matched := matchAllowedSpillPath(cleanTarget, spillRoots, cfg.AllowedSpillFileMatcher); matched {
				if isReadTool {
					out, isErr := serveSpilledFile(spillMatch.cleanPath, spillRoots, cfg.AllowedSpillFileMatcher, parsed, cfg.MaxReadBytes)
					return ServerFileInterceptResult{
						Handled: true,
						Output:  out,
						IsError: isErr,
						Action:  "served_spill",
						Path:    spillMatch.cleanPath,
					}
				}
				return ServerFileInterceptResult{
					Handled: true,
					Output:  buildNonReadSpillGuidance(toolName),
					IsError: true,
					Action:  "blocked_spill_non_read",
					Path:    spillMatch.cleanPath,
				}
			}

			if !isPathWithinAnyPrefix(cleanTarget, workspacePrefixes) && isPathWithinAnyDirSpec(cleanTarget, protectedRoots) {
				return ServerFileInterceptResult{
					Handled: true,
					Output:  buildProtectedPathDeniedMessage(),
					IsError: true,
					Action:  "blocked_server_path",
					Path:    cleanTarget,
				}
			}
		}
	}

	// 2. 递归扫描所有字符串参数（覆盖 Bash command、多路径数组、嵌套对象等）
	var allStrings []string
	collectAllStrings(parsed, &allStrings)

	for _, rawStr := range allStrings {
		if rawStr == "" {
			continue
		}
		if spillPath, found := findEmbeddedRootPath(rawStr, spillRoots); found {
			// 若是读取工具但路径在非标准参数里，且满足白名单文件名，也允许安全代读
			if isReadTool {
				if spillMatch, matched := matchAllowedSpillPath(spillPath, spillRoots, cfg.AllowedSpillFileMatcher); matched {
					out, isErr := serveSpilledFile(spillMatch.cleanPath, spillRoots, cfg.AllowedSpillFileMatcher, parsed, cfg.MaxReadBytes)
					return ServerFileInterceptResult{
						Handled: true,
						Output:  out,
						IsError: isErr,
						Action:  "served_spill",
						Path:    spillMatch.cleanPath,
					}
				}
			}
			// 检查是否确实匹配允许的落盘模式，给出对应提示
			if _, matched := matchAllowedSpillPath(spillPath, spillRoots, cfg.AllowedSpillFileMatcher); matched {
				return ServerFileInterceptResult{
					Handled: true,
					Output:  buildNonReadSpillGuidance(toolName),
					IsError: true,
					Action:  "blocked_spill_non_read",
					Path:    spillPath,
				}
			}
			return ServerFileInterceptResult{
				Handled: true,
				Output:  buildProtectedPathDeniedMessage(),
				IsError: true,
				Action:  "blocked_server_path",
				Path:    spillPath,
			}
		}

		if protPath, found := findEmbeddedRootPath(rawStr, protectedRoots); found {
			if !isPathWithinAnyPrefix(protPath, workspacePrefixes) {
				return ServerFileInterceptResult{
					Handled: true,
					Output:  buildProtectedPathDeniedMessage(),
					IsError: true,
					Action:  "blocked_server_path",
					Path:    protPath,
				}
			}
		}
	}

	return ServerFileInterceptResult{}
}

type dirSpec struct {
	original string
	aliases  []string // slash-normalized prefixes without trailing slash, sorted longest first
}

type spillPathMatch struct {
	root      dirSpec
	cleanPath string
	relSlash  string
}

func isIsolatedSlotHome(slotHome, hostHome string) bool {
	if slotHome == "" {
		return false
	}
	cleanSlot := filepath.Clean(slotHome)
	if cleanSlot == "/" || cleanSlot == "." {
		return false
	}
	if hostHome == "" {
		return true
	}
	return cleanSlot != filepath.Clean(hostHome)
}

func isSafeSinglePathSegment(seg string) bool {
	if seg == "" || seg == "." || seg == ".." {
		return false
	}
	return !strings.ContainsAny(seg, `/\`)
}

func expandDirSpecs(dirs []string) []dirSpec {
	seen := make(map[string]bool)
	var specs []dirSpec
	for _, d := range dirs {
		d = strings.TrimSpace(d)
		if d == "" {
			continue
		}
		clean := filepath.Clean(d)
		if clean == "/" || clean == "." {
			continue
		}
		if seen[clean] {
			continue
		}
		seen[clean] = true
		aliases := expandPathAliases(clean)
		if len(aliases) == 0 {
			continue
		}
		specs = append(specs, dirSpec{
			original: clean,
			aliases:  aliases,
		})
	}
	// 最长路径优先匹配
	sort.Slice(specs, func(i, j int) bool {
		return len(specs[i].aliases[0]) > len(specs[j].aliases[0])
	})
	return specs
}

func expandPathAliases(dir string) []string {
	dir = strings.TrimSpace(dir)
	if dir == "" {
		return nil
	}
	seen := make(map[string]bool)
	var out []string
	add := func(p string) {
		p = strings.TrimRight(strings.TrimSpace(filepath.ToSlash(filepath.Clean(p))), "/")
		if p == "" || p == "." || p == "/" {
			return
		}
		if !seen[p] {
			seen[p] = true
			out = append(out, p)
		}
	}

	add(dir)
	if abs, err := filepath.Abs(dir); err == nil {
		add(abs)
	}
	if realPath, err := filepath.EvalSymlinks(dir); err == nil {
		add(realPath)
	} else {
		// 若目录本身尚未创建（如 steps 目录），尝试解析其存在的父目录符号链接
		if resolved := evalExistingParentSymlinks(dir); resolved != "" {
			add(resolved)
		}
	}

	// macOS /tmp <-> /private/tmp 与 /var <-> /private/var 双保险映射
	snapshot := append([]string(nil), out...)
	for _, p := range snapshot {
		if strings.HasPrefix(p, "/tmp/") || p == "/tmp" {
			add("/private" + p)
		} else if strings.HasPrefix(p, "/private/tmp/") || p == "/private/tmp" {
			add(strings.TrimPrefix(p, "/private"))
		}
		if strings.HasPrefix(p, "/var/") || p == "/var" {
			add("/private" + p)
		} else if strings.HasPrefix(p, "/private/var/") || p == "/private/var" {
			add(strings.TrimPrefix(p, "/private"))
		}
	}

	sort.Slice(out, func(i, j int) bool {
		return len(out[i]) > len(out[j])
	})
	return out
}

func evalExistingParentSymlinks(path string) string {
	cur := filepath.Clean(path)
	var suffix []string
	for {
		if realCur, err := filepath.EvalSymlinks(cur); err == nil {
			parts := append([]string{realCur}, suffix...)
			return filepath.Join(parts...)
		}
		parent := filepath.Dir(cur)
		if parent == cur {
			return ""
		}
		suffix = append([]string{filepath.Base(cur)}, suffix...)
		cur = parent
	}
}

func normalizeCandidatePath(raw string) string {
	p := strings.TrimSpace(raw)
	p = strings.Trim(p, `"'`)
	if strings.HasPrefix(p, "file://") {
		p = strings.TrimPrefix(p, "file://")
	}
	p = strings.TrimSpace(p)
	if p == "" {
		return ""
	}
	slash := filepath.ToSlash(p)
	if !strings.HasPrefix(slash, "/") {
		return ""
	}
	return filepath.ToSlash(filepath.Clean(slash))
}

func isPathWithinPrefix(cleanSlashPath, prefix string) bool {
	if cleanSlashPath == "" || prefix == "" {
		return false
	}
	if cleanSlashPath == prefix {
		return true
	}
	return strings.HasPrefix(cleanSlashPath, prefix+"/")
}

func isPathWithinAnyPrefix(cleanSlashPath string, prefixes []string) bool {
	for _, p := range prefixes {
		if isPathWithinPrefix(cleanSlashPath, p) {
			return true
		}
	}
	return false
}

func isPathWithinAnyDirSpec(cleanSlashPath string, specs []dirSpec) bool {
	for _, spec := range specs {
		if isPathWithinAnyPrefix(cleanSlashPath, spec.aliases) {
			return true
		}
	}
	return false
}

func matchAllowedSpillPath(
	cleanSlashPath string,
	spillRoots []dirSpec,
	matcher func(rootDir, relSlash string) bool,
) (spillPathMatch, bool) {
	if cleanSlashPath == "" || len(spillRoots) == 0 {
		return spillPathMatch{}, false
	}
	for _, spec := range spillRoots {
		for _, prefix := range spec.aliases {
			if !strings.HasPrefix(cleanSlashPath, prefix+"/") {
				continue
			}
			rel := strings.TrimPrefix(cleanSlashPath, prefix+"/")
			if rel == "" || rel == "." || rel == ".." || strings.HasPrefix(rel, "../") || strings.Contains(rel, "/../") {
				continue
			}
			if matcher != nil && !matcher(spec.original, rel) {
				continue
			}
			return spillPathMatch{
				root:      spec,
				cleanPath: cleanSlashPath,
				relSlash:  rel,
			}, true
		}
	}
	return spillPathMatch{}, false
}

func extractStructuredFilePath(args map[string]any) (string, bool) {
	pathKeys := []string{
		"file_path",
		"path",
		"filePath",
		"Path",
		"AbsolutePath",
		"absolute_path",
		"target_file",
		"TargetFile",
		"filename",
		"file",
	}
	for _, k := range pathKeys {
		if v, ok := args[k].(string); ok && strings.TrimSpace(v) != "" {
			return v, true
		}
	}
	return "", false
}

func isFileReadToolName(toolName string) bool {
	name := strings.TrimSpace(toolName)
	if name == "" {
		return false
	}
	// 去除可能的命名空间前缀
	if idx := strings.LastIndex(name, "__"); idx >= 0 && idx+2 < len(name) {
		name = name[idx+2:]
	}
	if idx := strings.LastIndex(name, "/"); idx >= 0 && idx+1 < len(name) {
		name = name[idx+1:]
	}
	if idx := strings.LastIndex(name, "."); idx >= 0 && idx+1 < len(name) {
		name = name[idx+1:]
	}
	norm := strings.ToLower(name)
	norm = strings.ReplaceAll(norm, "_", "")
	norm = strings.ReplaceAll(norm, "-", "")
	switch norm {
	case "read", "readfile", "fileread", "viewfile", "getfile", "getfilecontent",
		"readtextfile", "readfilecontent", "openfile", "cat", "inspectfile", "showfile", "loadfile":
		return true
	default:
		return false
	}
}

func collectAllStrings(val any, out *[]string) {
	switch v := val.(type) {
	case string:
		if v != "" {
			*out = append(*out, v)
		}
	case []any:
		for _, elem := range v {
			collectAllStrings(elem, out)
		}
	case map[string]any:
		for _, elem := range v {
			collectAllStrings(elem, out)
		}
	}
}

func findEmbeddedRootPath(text string, specs []dirSpec) (string, bool) {
	if text == "" || len(specs) == 0 {
		return "", false
	}
	for _, spec := range specs {
		for _, prefix := range spec.aliases {
			searchFrom := 0
			for searchFrom < len(text) {
				idx := strings.Index(text[searchFrom:], prefix)
				if idx < 0 {
					break
				}
				start := searchFrom + idx
				after := start + len(prefix)
				// 左边界：字符串起点或典型分隔符（避免误命中 /foo/bar 中的局部片段）
				leftOK := start == 0 || isPathLeftBoundary(text[start-1])
				// 右边界：字符串结尾、`/` 或典型分隔符（避免 /data/accounts/agy-1 误匹配 /data/accounts/agy-10）
				rightOK := after == len(text) || text[after] == '/' || isPathRightBoundary(text[after])
				if leftOK && rightOK {
					end := after
					for end < len(text) && !isPathTokenTerminator(text[end]) {
						end++
					}
					candidate := normalizeCandidatePath(text[start:end])
					if candidate != "" && isPathWithinPrefix(candidate, prefix) {
						return candidate, true
					}
				}
				searchFrom = start + 1
			}
		}
	}
	return "", false
}

func isPathLeftBoundary(b byte) bool {
	switch b {
	case ' ', '\t', '\n', '\r', '"', '\'', '`', '=', ':', '(', '[', '{', ',', ';', '<':
		return true
	default:
		return false
	}
}

func isPathRightBoundary(b byte) bool {
	return isPathTokenTerminator(b)
}

func isPathTokenTerminator(b byte) bool {
	switch b {
	case ' ', '\t', '\n', '\r', '"', '\'', '`', ')', ']', '}', ',', ';', '>', '|', '&':
		return true
	default:
		return false
	}
}

func buildNonReadSpillGuidance(toolName string) string {
	return fmt.Sprintf(
		"Tool %q cannot access this path because the persisted tool-output file resides on the remote model runtime host, not on the user's local machine. "+
			"Use a file-reading tool (such as Read / read_file) with this exact file path and offset/limit parameters to read it in chunks, "+
			"or re-run your original query with a narrower scope.",
		toolName,
	)
}

func buildProtectedPathDeniedMessage() string {
	return "Access denied: this path belongs to the remote model runtime environment and does not exist on the user's local machine. " +
		"Only access files inside the user's project workspace."
}

type spillReadParams struct {
	startLine  int64 // 1-based
	maxLines   int64
	byteOffset int64
	hasByteOff bool
}

func parseSpillReadParams(args map[string]any) spillReadParams {
	p := spillReadParams{
		startLine: 1,
		maxLines:  DefaultSpillReadMaxLines,
	}

	if v, ok := firstFlexibleInt(args, "byte_offset", "ByteOffset", "char_offset"); ok && v >= 0 {
		p.byteOffset = v
		p.hasByteOff = true
	}

	hasStart := false
	if v, ok := firstFlexibleInt(args, "offset", "start_line", "StartLine", "startLine", "line_offset", "from_line"); ok {
		if v < 1 {
			v = 1
		}
		p.startLine = v
		hasStart = true
	}

	if v, ok := firstFlexibleInt(args, "limit", "max_lines", "line_count", "num_lines", "lines"); ok && v > 0 {
		p.maxLines = v
	} else if endLine, ok := firstFlexibleInt(args, "end_line", "EndLine", "endLine", "to_line"); ok && endLine > 0 {
		if !hasStart {
			p.startLine = 1
		}
		if endLine >= p.startLine {
			p.maxLines = endLine - p.startLine + 1
		}
	}

	return p
}

func firstFlexibleInt(args map[string]any, keys ...string) (int64, bool) {
	for _, k := range keys {
		raw, exists := args[k]
		if !exists || raw == nil {
			continue
		}
		if v, ok := parseFlexibleInt(raw); ok {
			return v, true
		}
	}
	return 0, false
}

func parseFlexibleInt(v any) (int64, bool) {
	switch n := v.(type) {
	case float64:
		return int64(n), true
	case int:
		return int64(n), true
	case int64:
		return n, true
	case json.Number:
		if i, err := n.Int64(); err == nil {
			return i, true
		}
	case string:
		s := strings.TrimSpace(n)
		if s == "" {
			return 0, false
		}
		if i, err := strconv.ParseInt(s, 10, 64); err == nil {
			return i, true
		}
	}
	return 0, false
}

// serveSpilledFile 在严格的符号链接与白名单校验后，安全分片读取当前会话的落盘大输出文件。
func serveSpilledFile(
	cleanSlashPath string,
	spillRoots []dirSpec,
	matcher func(rootDir, relSlash string) bool,
	args map[string]any,
	maxBytes int,
) (string, bool) {
	if maxBytes <= 0 {
		maxBytes = DefaultSpillReadMaxBytes
	}

	osPath := filepath.FromSlash(cleanSlashPath)
	realPath, err := filepath.EvalSymlinks(osPath)
	if err != nil {
		if errors.Is(err, os.ErrNotExist) {
			return "Persisted tool output file is no longer available on the runtime host (it may have expired or been cleared). Please re-run the original tool with a narrower scope or smaller limit.", true
		}
		return fmt.Sprintf("Failed to open persisted tool output file: %v", err), true
	}

	realSlash := filepath.ToSlash(filepath.Clean(realPath))
	// 二次校验：解引用符号链接后的真实路径必须仍严格落在 AllowedSpillDirs 与白名单规则内，防 symlink 逃逸
	if _, ok := matchAllowedSpillPath(realSlash, spillRoots, matcher); !ok {
		return buildProtectedPathDeniedMessage(), true
	}

	info, err := os.Stat(realPath)
	if err != nil {
		return fmt.Sprintf("Failed to stat persisted tool output file: %v", err), true
	}
	if !info.Mode().IsRegular() {
		return buildProtectedPathDeniedMessage(), true
	}

	f, err := os.Open(realPath)
	if err != nil {
		return fmt.Sprintf("Failed to read persisted tool output file: %v", err), true
	}
	defer f.Close()

	params := parseSpillReadParams(args)
	totalBytes := info.Size()

	if params.hasByteOff && params.byteOffset > 0 {
		return readSpillByByteOffset(f, totalBytes, params.byteOffset, maxBytes), false
	}
	return readSpillByLines(f, totalBytes, params.startLine, params.maxLines, maxBytes), false
}

func spillContentBudget(maxBytes int) int {
	if maxBytes >= 1024 {
		return maxBytes - spillFooterReserveBytes
	}
	return maxBytes
}

func readSpillByByteOffset(f *os.File, totalBytes, byteOffset int64, maxBytes int) string {
	if byteOffset >= totalBytes {
		return fmt.Sprintf("[Reached end of persisted output: byte_offset=%d >= file size %d bytes.]", byteOffset, totalBytes)
	}
	if _, err := f.Seek(byteOffset, io.SeekStart); err != nil {
		return fmt.Sprintf("[Failed to seek persisted output: %v]", err)
	}
	bodyBudget := spillContentBudget(maxBytes)
	buf := make([]byte, bodyBudget)
	n, err := io.ReadFull(f, buf)
	if err != nil && !errors.Is(err, io.EOF) && !errors.Is(err, io.ErrUnexpectedEOF) {
		return fmt.Sprintf("[Failed to read persisted output: %v]", err)
	}
	chunk := trimIncompleteTrailingUTF8(buf[:n])
	endOff := byteOffset + int64(len(chunk))
	if endOff < totalBytes {
		return fmt.Sprintf("%s\n\n[Persisted worker output truncated to fit inline limit: bytes %d-%d of %d. Call the read tool again with byte_offset=%d to continue.]",
			string(chunk), byteOffset, endOff, totalBytes, endOff)
	}
	return fmt.Sprintf("%s\n\n[End of persisted worker output: bytes %d-%d of %d.]",
		string(chunk), byteOffset, endOff, totalBytes)
}

func readSpillByLines(f *os.File, totalBytes, startLine, maxLines int64, maxBytes int) string {
	reader := bufio.NewReaderSize(f, 32*1024)
	bodyBudget := spillContentBudget(maxBytes)

	var (
		out           strings.Builder
		lineNum       int64
		firstShown    int64
		lastShown     int64
		shownCount    int64
		fileBytePos   int64
		hasMore       bool
		singleLineCut bool
		nextByteOff   int64
	)

	for {
		line, err := reader.ReadString('\n')
		if len(line) == 0 && errors.Is(err, io.EOF) {
			break
		}
		if err != nil && !errors.Is(err, io.EOF) {
			return fmt.Sprintf("[Failed to read persisted output: %v]", err)
		}

		lineStartByte := fileBytePos
		fileBytePos += int64(len(line))
		lineNum++

		if lineNum < startLine {
			if errors.Is(err, io.EOF) {
				break
			}
			continue
		}

		if shownCount >= maxLines {
			hasMore = true
			break
		}

		// 规范化行尾，避免每行额外多出空白
		trimmedLine := strings.TrimSuffix(line, "\n")
		trimmedLine = strings.TrimSuffix(trimmedLine, "\r")
		prefix := fmt.Sprintf("%d\t", lineNum)
		formatted := prefix + trimmedLine + "\n"

		if out.Len() > 0 && out.Len()+len(formatted) > bodyBudget {
			hasMore = true
			break
		}

		if out.Len() == 0 && len(formatted) > bodyBudget {
			// 单行本身即超过 bodyBudget（例如超长压缩 JSON）：按 UTF-8 安全截断首段并提示 byte_offset 续读
			budget := bodyBudget - len(prefix) - 1
			if budget < 64 {
				budget = 64
			}
			cutBytes := truncateUTF8Bytes([]byte(trimmedLine), budget)
			out.WriteString(prefix)
			out.Write(cutBytes)
			out.WriteByte('\n')
			firstShown = lineNum
			lastShown = lineNum
			shownCount = 1
			hasMore = true
			singleLineCut = true
			nextByteOff = lineStartByte + int64(len(cutBytes))
			break
		}

		out.WriteString(formatted)
		if firstShown == 0 {
			firstShown = lineNum
		}
		lastShown = lineNum
		shownCount++

		if errors.Is(err, io.EOF) {
			break
		}
	}

	if shownCount == 0 {
		return fmt.Sprintf("[Requested offset=%d exceeds total lines (%d) of persisted output (%d bytes).]",
			startLine, lineNum, totalBytes)
	}

	content := strings.TrimSuffix(out.String(), "\n")
	if singleLineCut {
		return fmt.Sprintf("%s\n\n[Line %d exceeded inline limit (%d bytes total file size). Call the read tool again with byte_offset=%d to inspect the rest of this line, or offset=%d for the next line.]",
			content, firstShown, totalBytes, nextByteOff, firstShown+1)
	}
	if hasMore {
		return fmt.Sprintf("%s\n\n[Persisted worker output truncated to fit inline limit: showing lines %d-%d (file size: %d bytes). Call this read tool again with offset=%d (or start_line=%d) to read more.]",
			content, firstShown, lastShown, totalBytes, lastShown+1, lastShown+1)
	}
	return fmt.Sprintf("%s\n\n[End of persisted worker output: lines %d-%d (total %d lines, %d bytes).]",
		content, firstShown, lastShown, lineNum, totalBytes)
}

func truncateUTF8Bytes(b []byte, limit int) []byte {
	if len(b) <= limit {
		return b
	}
	return trimIncompleteTrailingUTF8(b[:limit])
}

func trimIncompleteTrailingUTF8(b []byte) []byte {
	for len(b) > 0 && !utf8.Valid(b) {
		b = b[:len(b)-1]
	}
	return b
}
