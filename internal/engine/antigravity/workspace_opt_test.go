package antigravity

import (
	"encoding/json"
	"os"
	"path/filepath"
	"strings"
	"testing"

	edgepb "github.com/codefarmer4GDP/tokendos-worker/internal/proto"
)

func TestWriteSessionDefaultAgentFiles(t *testing.T) {
	tmp := t.TempDir()
	slotHome := filepath.Join(tmp, "home")
	sandbox := filepath.Join(tmp, "sandbox")

	// 模拟账号 HOME 下动态存在额外 builtin skill
	extraSkillDir := filepath.Join(slotHome, ".gemini", "antigravity-cli", "builtin", "skills", "custom_future_skill")
	if err := os.MkdirAll(extraSkillDir, 0o755); err != nil {
		t.Fatal(err)
	}
	// 预先放置残留 .agents/agents 目录，验证会被清理防止触发 4x
	staleAgentDir := filepath.Join(sandbox, ".agents", "agents")
	if err := os.MkdirAll(staleAgentDir, 0o755); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(staleAgentDir, "old.md"), []byte("stale"), 0o644); err != nil {
		t.Fatal(err)
	}

	if err := writeSessionDefaultAgentFiles(sandbox, slotHome, true); err != nil {
		t.Fatalf("writeSessionDefaultAgentFiles failed: %v", err)
	}

	if _, err := os.Stat(staleAgentDir); !os.IsNotExist(err) {
		t.Fatalf("expected stale .agents/agents dir to be removed")
	}

	skillsRaw, err := os.ReadFile(filepath.Join(sandbox, ".agents", "skills.json"))
	if err != nil {
		t.Fatalf("read skills.json: %v", err)
	}
	var parsed struct {
		Exclude []string `json:"exclude"`
	}
	if err := json.Unmarshal(skillsRaw, &parsed); err != nil {
		t.Fatalf("unmarshal skills.json: %v", err)
	}
	hasDefault, hasDynamic := false, false
	for _, s := range parsed.Exclude {
		if s == "antigravity_guide" {
			hasDefault = true
		}
		if s == "custom_future_skill" {
			hasDynamic = true
		}
	}
	if !hasDefault || !hasDynamic {
		t.Fatalf("expected both static and dynamic bundled skills excluded, got %v", parsed.Exclude)
	}

	agentsMD, err := os.ReadFile(filepath.Join(sandbox, "AGENTS.md"))
	if err != nil {
		t.Fatalf("read AGENTS.md: %v", err)
	}
	if !strings.Contains(string(agentsMD), `ServerName="td"`) {
		t.Fatalf("expected tool-enabled AGENTS.md to mention td MCP server, got %q", string(agentsMD))
	}

	// 无工具模式切换时 AGENTS.md 同步更新为纯文本指令
	if err := writeSessionDefaultAgentFiles(sandbox, slotHome, false); err != nil {
		t.Fatalf("writeSessionDefaultAgentFiles(no tools) failed: %v", err)
	}
	agentsMDNoTools, _ := os.ReadFile(filepath.Join(sandbox, "AGENTS.md"))
	if !strings.Contains(string(agentsMDNoTools), "do not call any tool") {
		t.Fatalf("expected no-tool AGENTS.md instruction, got %q", string(agentsMDNoTools))
	}
}

func TestFormatCompactMCPTools(t *testing.T) {
	longDesc := "Execute shell command safely in workspace.\n\nExamples:\n" + strings.Repeat("Example usage line with verbose explanation.\n", 80)
	longPropDesc := "Shell command to execute.\n\nExamples:\n" + strings.Repeat("ls -la /some/very/long/path\n", 40)

	var tools []*edgepb.ToolDef
	for i := 0; i < 20; i++ {
		tools = append(tools, &edgepb.ToolDef{
			Name:        "Tool_" + string(rune('A'+i)),
			Description: longDesc,
			InputSchemaJSON: `{
				"$schema": "https://json-schema.org/draft/2020-12/schema",
				"title": "VerboseTitle",
				"type": "object",
				"required": ["command"],
				"properties": {
					"command": {
						"type": "string",
						"title": "CommandTitle",
						"examples": ["echo hi"],
						"description": ` + mustJSONString(t, longPropDesc) + `
					},
					"mode": {
						"type": "string",
						"enum": ["fast", "safe"]
					}
				}
			}`,
		})
	}

	// 给定紧预算（2500 tokens），验证自动瘦身但不丢任何工具或必填字段/枚举
	formatted := FormatCompactMCPTools(tools, 2500)
	if len(formatted) != len(tools) {
		t.Fatalf("expected all %d tools preserved, got %d", len(tools), len(formatted))
	}
	if tok := estimateToolsTokens(formatted); tok > 2500 {
		t.Fatalf("expected formatted tools <= 2500 tokens, got %d", tok)
	}

	first := formatted[0]
	schema := first["inputSchema"].(map[string]any)
	if _, has := schema["$schema"]; has {
		t.Fatalf("expected $schema stripped")
	}
	if _, has := schema["title"]; has {
		t.Fatalf("expected title stripped")
	}
	props := schema["properties"].(map[string]any)
	cmdProp := props["command"].(map[string]any)
	if _, has := cmdProp["examples"]; has {
		t.Fatalf("expected examples stripped")
	}
	if cmdProp["type"] != "string" {
		t.Fatalf("expected command type preserved, got %v", cmdProp["type"])
	}
	modeProp := props["mode"].(map[string]any)
	if enumVal, ok := modeProp["enum"].([]any); !ok || len(enumVal) != 2 {
		t.Fatalf("expected enum preserved, got %v", modeProp["enum"])
	}
}

func mustJSONString(t *testing.T, s string) string {
	t.Helper()
	b, err := json.Marshal(s)
	if err != nil {
		t.Fatal(err)
	}
	return string(b)
}

func TestFormatCompactMCPToolsPreservesEscalationConstraint(t *testing.T) {
	var tools []*edgepb.ToolDef
	tools = append(tools, &edgepb.ToolDef{
		Name:        "bash",
		Description: strings.Repeat("Execute bash command in sandbox. ", 25),
		InputSchemaJSON: `{
			"type": "object",
			"required": ["command", "description"],
			"properties": {
				"command": {"type": "string", "description": "Shell command to run."},
				"description": {"type": "string", "description": "Short summary."},
				"sandbox_permissions": {"type": "string", "enum": ["workspace-write", "danger-full-access"]},
				"justification": {
					"type": "string",
					"description": "Required with sandbox_permissions: one sentence for the user explaining why this exact command needs the wider access."
				}
			}
		}`,
	})
	for i := 0; i < 15; i++ {
		tools = append(tools, &edgepb.ToolDef{
			Name:        "Filler_" + string(rune('A'+i)),
			Description: strings.Repeat("Long filler description to exhaust MCP token budget. ", 20),
			InputSchemaJSON: `{
				"type": "object",
				"properties": {
					"arg": {"type": "string", "description": "` + strings.Repeat("Verbose prop description ", 10) + `"}
				}
			}`,
		})
	}

	// 强制触发 propLimit=0 极限压缩档位，仍应保留 justification 的 "Required with sandbox_permissions" 约束
	formatted := FormatCompactMCPTools(tools, 1200)
	bashSchema := formatted[0]["inputSchema"].(map[string]any)
	props := bashSchema["properties"].(map[string]any)
	justProp := props["justification"].(map[string]any)
	justDesc, _ := justProp["description"].(string)
	if !strings.Contains(justDesc, "Required with sandbox_permissions") {
		t.Fatalf("expected escalation constraint preserved under budget pressure, got %q", justDesc)
	}
	cmdProp := props["command"].(map[string]any)
	if _, has := cmdProp["description"]; has {
		t.Fatalf("expected non-contract property description stripped under tight budget, got %v", cmdProp["description"])
	}
}

func TestFormatCompactMCPToolsSanitizesNamesAndGeminiSchemas(t *testing.T) {
	tools := []*edgepb.ToolDef{
		{
			Name:        "mcp/td:read.file",
			Description: "Read file",
			InputSchemaJSON: `{
				"type": "OBJECT",
				"properties": {
					"path": {"type": "STRING", "description": null},
					"nullable": {"type": null},
					"union": {"type": ["INTEGER", "null"]}
				}
			}`,
		},
	}

	formatted := FormatCompactMCPTools(tools, DefaultMCPToolTokenBudget)
	if len(formatted) != 1 {
		t.Fatalf("expected 1 tool, got %d", len(formatted))
	}
	if formatted[0]["name"] != "mcp__td__read_file" {
		t.Fatalf("unexpected sanitized tool name: %v", formatted[0]["name"])
	}
	schema := formatted[0]["inputSchema"].(map[string]any)
	if schema["type"] != "object" {
		t.Fatalf("expected lowercase object type, got %v", schema["type"])
	}
	props := schema["properties"].(map[string]any)
	pathProp := props["path"].(map[string]any)
	if pathProp["type"] != "string" {
		t.Fatalf("expected lowercase string type, got %v", pathProp["type"])
	}
	if _, hasNullDesc := pathProp["description"]; hasNullDesc {
		t.Fatalf("expected null description removed, got %v", pathProp["description"])
	}
	if props["nullable"].(map[string]any)["type"] != "string" {
		t.Fatalf("expected null type normalized to string, got %v", props["nullable"])
	}
	if props["union"].(map[string]any)["type"] != "integer" {
		t.Fatalf("expected union type normalized to integer, got %v", props["union"])
	}
}

func TestFormatCompactMCPToolsDisambiguatesNamespaceCollisions(t *testing.T) {
	tools := []*edgepb.ToolDef{
		{Name: "js", NamespaceName: "mcp__artifact_session", InputSchemaJSON: `{"type":"object"}`},
		{Name: "js", NamespaceName: "mcp__cua_repl", InputSchemaJSON: `{"type":"object"}`},
		{Name: "js", NamespaceName: "mcp__node_repl", InputSchemaJSON: `{"type":"object"}`},
		{Name: "Read", InputSchemaJSON: `{"type":"object"}`},
	}
	formatted := FormatCompactMCPTools(tools, DefaultMCPToolTokenBudget)
	if len(formatted) != 4 {
		t.Fatalf("expected 4 tools, got %d", len(formatted))
	}
	got := make([]string, 0, len(formatted))
	seen := make(map[string]bool)
	for _, entry := range formatted {
		name, _ := entry["name"].(string)
		if name == "" {
			t.Fatalf("empty tool name in %v", formatted)
		}
		if seen[name] {
			t.Fatalf("duplicate MCP tool name %q (agy/Claude resolves it as mcp_td_%s twice)", name, name)
		}
		seen[name] = true
		got = append(got, name)
	}
	want := []string{"mcp__artifact_session__js", "mcp__cua_repl__js", "mcp__node_repl__js", "Read"}
	for i, w := range want {
		if got[i] != w {
			t.Fatalf("formatted[%d]=%q, want %q (all=%v)", i, got[i], w, got)
		}
	}
}
