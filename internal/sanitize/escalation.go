package sanitize

import (
	"bytes"
	"encoding/json"
	"strings"
)

// SchemaHasPairedSandboxEscalation 判断工具 JSON Schema 是否同时声明了可选的
// sandbox_permissions 与 justification 沙箱提权参数对。
// 仅当两字段均存在于顶层（或 allOf 合并后）properties 且 justification 非必填时返回 true，
// 以避免误触其他业务工具自身合法的 justification 参数。
func SchemaHasPairedSandboxEscalation(schemaJSON string) bool {
	trimmed := strings.TrimSpace(schemaJSON)
	if trimmed == "" {
		return false
	}
	var root map[string]any
	if err := json.Unmarshal([]byte(trimmed), &root); err != nil || root == nil {
		return false
	}

	hasSandboxPerms := false
	hasJustification := false
	requiredSet := make(map[string]bool)

	inspect := func(node map[string]any) {
		if len(node) == 0 {
			return
		}
		if props, ok := node["properties"].(map[string]any); ok {
			if _, ok := props["sandbox_permissions"]; ok {
				hasSandboxPerms = true
			}
			if _, ok := props["justification"]; ok {
				hasJustification = true
			}
		}
		if reqs, ok := node["required"].([]any); ok {
			for _, r := range reqs {
				if name, ok := r.(string); ok && name != "" {
					requiredSet[name] = true
				}
			}
		}
	}

	inspect(root)
	if allOf, ok := root["allOf"].([]any); ok {
		for _, item := range allOf {
			if m, ok := item.(map[string]any); ok {
				inspect(m)
			}
		}
	}

	return hasSandboxPerms && hasJustification && !requiredSet["justification"] && !requiredSet["sandbox_permissions"]
}

// StripOrphanEscalationJustification 当工具支持沙箱提权参数对且未提供有效 sandbox_permissions 时，
// 剥离模型误填的孤立 justification（以及空字符串或 null 的 sandbox_permissions），
// 防止下游 DSH 抛出 `invalid escalation: justification is only valid together with sandbox_permissions`。
// 若已同时提供非空 sandbox_permissions 与 justification，则保持原样不变。
func StripOrphanEscalationJustification(argsJSON string, pairedEscalation bool) (string, bool) {
	if !pairedEscalation {
		return argsJSON, false
	}
	trimmed := strings.TrimSpace(argsJSON)
	if trimmed == "" {
		return argsJSON, false
	}

	dec := json.NewDecoder(bytes.NewReader([]byte(argsJSON)))
	dec.UseNumber()
	var parsed any
	if err := dec.Decode(&parsed); err != nil {
		return argsJSON, false
	}
	obj, ok := parsed.(map[string]any)
	if !ok || obj == nil {
		return argsJSON, false
	}

	if _, hasJust := obj["justification"]; !hasJust {
		return argsJSON, false
	}

	rawSP, hasSP := obj["sandbox_permissions"]
	hasValidSP := false
	if hasSP {
		if spStr, ok := rawSP.(string); ok && strings.TrimSpace(spStr) != "" {
			hasValidSP = true
		}
	}
	if hasValidSP {
		return argsJSON, false
	}

	delete(obj, "justification")
	if hasSP {
		if rawSP == nil {
			delete(obj, "sandbox_permissions")
		} else if spStr, ok := rawSP.(string); ok && strings.TrimSpace(spStr) == "" {
			delete(obj, "sandbox_permissions")
		}
	}

	outBytes, err := json.Marshal(obj)
	if err != nil {
		return argsJSON, false
	}
	return string(outBytes), true
}
