package engine

import (
	"fmt"
	"strings"

	edgepb "github.com/codefarmer4GDP/tokendos-worker/internal/proto"
)

// SanitizeMCPToolName 将客户端工具名规整为虚拟 MCP Server 可暴露的合法名称。
func SanitizeMCPToolName(name string) string {
	trimmed := strings.TrimSpace(name)
	if trimmed == "" {
		return ""
	}
	var b strings.Builder
	b.Grow(len(trimmed))
	for i := 0; i < len(trimmed); i++ {
		c := trimmed[i]
		switch {
		case (c >= 'a' && c <= 'z') || (c >= 'A' && c <= 'Z') || (c >= '0' && c <= '9') || c == '_' || c == '-':
			b.WriteByte(c)
		case c == '/' || c == ':':
			b.WriteString("__")
		default:
			b.WriteByte('_')
		}
	}
	return b.String()
}

// BuildVirtualMCPToolWireNames 为客户端声明的工具生成虚拟 MCP Server 暴露名，
// 返回数组与 tools 下标一一对应（无效工具返回空串）。
//
// 不同 namespace 下可能存在同名子工具（例如 Codex 的 mcp__cua_repl.js 与
// mcp__node_repl.js 都叫 js）；虚拟 MCP Server 会按扁平工具名暴露，
// 若直接输出同名项，agy/Claude 等消费端会解析出多个 mcp_td_js 并拒绝构造 executor。
// 因此仅在基础名冲突时引入 namespace 前缀消歧，必要时追加数字后缀。
func BuildVirtualMCPToolWireNames(tools []*edgepb.ToolDef) []string {
	wire := make([]string, len(tools))
	bases := make([]string, len(tools))
	baseCount := make(map[string]int, len(tools))
	for i, t := range tools {
		if t == nil {
			continue
		}
		base := SanitizeMCPToolName(t.Name)
		if base == "" {
			continue
		}
		bases[i] = base
		baseCount[base]++
	}

	used := make(map[string]bool, len(tools))
	// 第一轮：无冲突的基础名原样保留，避免无谓改名影响既有会话与 prompt 缓存。
	for i := range tools {
		base := bases[i]
		if base == "" || baseCount[base] > 1 {
			continue
		}
		wire[i] = base
		used[base] = true
	}

	// 第二轮：冲突项优先用 namespace 前缀消歧，仍冲突则追加 _2/_3 后缀。
	for i, t := range tools {
		base := bases[i]
		if base == "" || wire[i] != "" {
			continue
		}
		candidate := base
		if ns := SanitizeMCPToolName(t.NamespaceName); ns != "" {
			candidate = ns + "__" + base
		}
		available := func(cand string) bool {
			if used[cand] {
				return false
			}
			// 不抢占其它工具的基础名（即使该基础名本身也冲突，后续项会继续消歧）。
			if cand != base && baseCount[cand] > 0 {
				return false
			}
			return true
		}
		if !available(candidate) {
			for n := 2; ; n++ {
				cand := fmt.Sprintf("%s_%d", candidate, n)
				if available(cand) {
					candidate = cand
					break
				}
			}
		}
		wire[i] = candidate
		used[candidate] = true
	}
	return wire
}

// ResolveVirtualMCPTool 将虚拟 MCP Server 收到的工具名解析回客户端声明的原始工具定义。
// 优先精确匹配虚拟暴露名；未命中时兼容历史带前缀写法（mcp__td__/mcp_td_/td/ 等），
// 最后回退到按未消歧 sanitize 名匹配。
func ResolveVirtualMCPTool(tools []*edgepb.ToolDef, rawName string) *edgepb.ToolDef {
	raw := strings.TrimSpace(rawName)
	if raw == "" || len(tools) == 0 {
		return nil
	}
	wire := BuildVirtualMCPToolWireNames(tools)
	for i, name := range wire {
		if name != "" && name == raw {
			return tools[i]
		}
	}

	trimmed := raw
	trimmed = strings.TrimPrefix(trimmed, "mcp__td__")
	trimmed = strings.TrimPrefix(trimmed, "mcp_td_")
	trimmed = strings.TrimPrefix(trimmed, "td/")
	trimmed = strings.TrimPrefix(trimmed, "td_")
	trimmed = strings.TrimPrefix(trimmed, "td:")
	for i, name := range wire {
		if name != "" && name == trimmed {
			return tools[i]
		}
	}
	for _, t := range tools {
		if t != nil && SanitizeMCPToolName(t.Name) == trimmed {
			return t
		}
	}
	return nil
}
