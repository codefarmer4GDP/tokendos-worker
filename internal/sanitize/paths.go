package sanitize

import (
	"crypto/rand"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"path/filepath"
	"regexp"
	"sort"
	"strings"
	"sync"
)

var validCallIDRegex = regexp.MustCompile(`^[a-zA-Z0-9_-]+$`)

// SanitizeOutgoingToolArgs 递归遍历工具调用参数 JSON，将供应端空沙箱目录路径前缀（含 EvalSymlinks 解析路径如 /private/tmp/...）
// 脱敏替换为消费端 clientWorkspaceHint 或 "."，防止消费端因 external_directory 拒绝执行及泄露供应端路径结构。
func SanitizeOutgoingToolArgs(argsJSON string, sandboxDirs []string, clientWorkspaceHint string) (sanitized string, rewrittenCount int) {
	trimmed := strings.TrimSpace(argsJSON)
	if trimmed == "" {
		return argsJSON, 0
	}

	prefixes := collectNormalizedSandboxPrefixes(sandboxDirs)
	if len(prefixes) == 0 {
		return argsJSON, 0
	}

	var parsed any
	if err := json.Unmarshal([]byte(argsJSON), &parsed); err != nil {
		return argsJSON, 0
	}

	hint := strings.TrimRight(strings.TrimSpace(clientWorkspaceHint), "/")
	sanitizedVal, count := sanitizeValue(parsed, prefixes, hint)
	if count == 0 {
		return argsJSON, 0
	}
	outBytes, err := json.Marshal(sanitizedVal)
	if err != nil {
		return argsJSON, 0
	}
	return string(outBytes), count
}

func collectNormalizedSandboxPrefixes(sandboxDirs []string) []string {
	seen := make(map[string]bool)
	var list []string
	add := func(p string) {
		p = strings.TrimRight(strings.TrimSpace(filepath.ToSlash(p)), "/")
		if p == "" || p == "." || p == "/" {
			return
		}
		if !seen[p] {
			seen[p] = true
			list = append(list, p)
		}
	}

	for _, dir := range sandboxDirs {
		if strings.TrimSpace(dir) == "" {
			continue
		}
		add(dir)
		if abs, err := filepath.Abs(dir); err == nil {
			add(abs)
		}
		if realPath, err := filepath.EvalSymlinks(dir); err == nil {
			add(realPath)
		}
		// macOS /tmp <-> /private/tmp 双保险映射
		slashDir := strings.TrimRight(filepath.ToSlash(dir), "/")
		if strings.HasPrefix(slashDir, "/tmp/") || slashDir == "/tmp" {
			add("/private" + slashDir)
		} else if strings.HasPrefix(slashDir, "/private/tmp/") {
			add(strings.TrimPrefix(slashDir, "/private"))
		}
	}

	// 按长度降序排序，确保 `/private/tmp/sandbox` 先于 `/tmp/sandbox` 匹配
	sort.Slice(list, func(i, j int) bool {
		return len(list[i]) > len(list[j])
	})
	return list
}

func sanitizeValue(val any, prefixes []string, clientHint string) (any, int) {
	switch v := val.(type) {
	case string:
		out, changed := sanitizeString(v, prefixes, clientHint)
		if changed {
			return out, 1
		}
		return v, 0
	case []any:
		total := 0
		out := make([]any, len(v))
		for i, elem := range v {
			sv, c := sanitizeValue(elem, prefixes, clientHint)
			out[i] = sv
			total += c
		}
		return out, total
	case map[string]any:
		total := 0
		out := make(map[string]any, len(v))
		for k, elem := range v {
			sv, c := sanitizeValue(elem, prefixes, clientHint)
			out[k] = sv
			total += c
		}
		return out, total
	default:
		return val, 0
	}
}

func sanitizeString(str string, prefixes []string, clientHint string) (string, bool) {
	replacementRoot := clientHint
	if replacementRoot == "" {
		replacementRoot = "."
	}

	// 1. 精确路径或直接前缀路径匹配
	for _, prefix := range prefixes {
		if str == prefix {
			return replacementRoot, true
		}
		if strings.HasPrefix(str, prefix+"/") {
			rel := strings.TrimPrefix(str, prefix+"/")
			if clientHint != "" {
				return clientHint + "/" + rel, true
			}
			if rel == "" {
				return ".", true
			}
			return rel, true
		}
	}

	// 2. 内嵌子串中的沙箱路径脱敏（如多行 patch 或命令参数中包含沙箱绝对路径）
	updated := str
	changed := false
	for _, prefix := range prefixes {
		withSlash := prefix + "/"
		if strings.Contains(updated, withSlash) {
			changed = true
			if clientHint != "" {
				updated = strings.ReplaceAll(updated, withSlash, clientHint+"/")
			} else {
				updated = strings.ReplaceAll(updated, withSlash, "")
			}
		}
		if strings.Contains(updated, prefix) {
			changed = true
			updated = strings.ReplaceAll(updated, prefix, replacementRoot)
		}
	}
	return updated, changed
}

// NormalizeExternalCallID 确保对消费端暴露的 tool call ID 100% 符合 ^[a-zA-Z0-9_-]+$
func NormalizeExternalCallID(rawID string) string {
	trimmed := strings.TrimSpace(rawID)
	if trimmed == "" {
		var b [8]byte
		_, _ = rand.Read(b[:])
		return "call_" + hex.EncodeToString(b[:])
	}
	if validCallIDRegex.MatchString(trimmed) && len(trimmed) <= 64 {
		return trimmed
	}
	var sb strings.Builder
	for _, r := range trimmed {
		if (r >= 'a' && r <= 'z') || (r >= 'A' && r <= 'Z') || (r >= '0' && r <= '9') || r == '_' || r == '-' {
			sb.WriteRune(r)
		} else {
			sb.WriteByte('_')
		}
	}
	cleaned := strings.Trim(sb.String(), "_")
	if cleaned == "" {
		cleaned = "call"
	}
	if len(cleaned) > 44 {
		cleaned = cleaned[:44]
	}
	sum := sha256.Sum256([]byte(trimmed))
	return cleaned + "_" + hex.EncodeToString(sum[:4])
}

// CallIDMapper 维护 externalCallId <-> engineCallId 线程安全双向映射
type CallIDMapper struct {
	mu          sync.RWMutex
	extToEngine map[string]string
	engineToExt map[string]string
	extToMeta   map[string]string // 可选关联 convKey 或 slotID
}

func NewCallIDMapper() *CallIDMapper {
	return &CallIDMapper{
		extToEngine: make(map[string]string),
		engineToExt: make(map[string]string),
		extToMeta:   make(map[string]string),
	}
}

// Register 传入引擎内部生成的 callId，返回合规的 externalCallId 并记录双向映射
func (m *CallIDMapper) Register(engineCallID string, meta ...string) string {
	m.mu.Lock()
	defer m.mu.Unlock()

	if existingExt, ok := m.engineToExt[engineCallID]; ok && existingExt != "" {
		if len(meta) > 0 && meta[0] != "" {
			m.extToMeta[existingExt] = meta[0]
		}
		return existingExt
	}

	extID := NormalizeExternalCallID(engineCallID)
	// 若碰撞则附加短哈希
	if prevEng, occupied := m.extToEngine[extID]; occupied && prevEng != engineCallID {
		sum := sha256.Sum256([]byte(engineCallID))
		extID = extID + "_" + hex.EncodeToString(sum[:4])
	}

	m.extToEngine[extID] = engineCallID
	if engineCallID != "" {
		m.engineToExt[engineCallID] = extID
	}
	if len(meta) > 0 && meta[0] != "" {
		m.extToMeta[extID] = meta[0]
	}
	return extID
}

// RegisterPair 显式绑定 externalCallId 与 engineCallId
func (m *CallIDMapper) RegisterPair(externalCallID, engineCallID string, meta ...string) string {
	m.mu.Lock()
	defer m.mu.Unlock()

	extID := NormalizeExternalCallID(externalCallID)
	m.extToEngine[extID] = engineCallID
	if engineCallID != "" {
		m.engineToExt[engineCallID] = extID
	}
	if len(meta) > 0 && meta[0] != "" {
		m.extToMeta[extID] = meta[0]
	}
	return extID
}

// ToEngineID 根据消费端回传的 externalCallId 还原引擎真实的 engineCallId
func (m *CallIDMapper) ToEngineID(externalCallID string) (string, bool) {
	m.mu.RLock()
	defer m.mu.RUnlock()
	eng, ok := m.extToEngine[externalCallID]
	return eng, ok
}

// ToExternalID 根据引擎 callId 查询对外 externalCallId
func (m *CallIDMapper) ToExternalID(engineCallID string) (string, bool) {
	m.mu.RLock()
	defer m.mu.RUnlock()
	ext, ok := m.engineToExt[engineCallID]
	return ext, ok
}

// MetaByExternal 查询 externalCallId 绑定的附加标识（如 convKey）
func (m *CallIDMapper) MetaByExternal(externalCallID string) (string, bool) {
	m.mu.RLock()
	defer m.mu.RUnlock()
	meta, ok := m.extToMeta[externalCallID]
	return meta, ok
}

// DeleteByExternal 移除已完成的映射条目
func (m *CallIDMapper) DeleteByExternal(externalCallID string) {
	m.mu.Lock()
	defer m.mu.Unlock()
	if eng, ok := m.extToEngine[externalCallID]; ok {
		delete(m.engineToExt, eng)
	}
	delete(m.extToEngine, externalCallID)
	delete(m.extToMeta, externalCallID)
}
