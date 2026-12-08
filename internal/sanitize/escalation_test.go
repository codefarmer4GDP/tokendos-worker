package sanitize

import (
	"encoding/json"
	"strings"
	"testing"
)

func TestSchemaHasPairedSandboxEscalation(t *testing.T) {
	dshBashSchema := `{
		"type": "object",
		"required": ["command", "description"],
		"properties": {
			"command": {"type": "string"},
			"description": {"type": "string"},
			"sandbox_permissions": {"type": "string", "enum": ["workspace-write", "danger-full-access"]},
			"justification": {"type": "string"}
		}
	}`
	if !SchemaHasPairedSandboxEscalation(dshBashSchema) {
		t.Fatal("expected DSH bash schema to be detected as paired sandbox escalation")
	}

	allOfSchema := `{
		"type": "object",
		"allOf": [
			{"properties": {"command": {"type": "string"}}, "required": ["command"]},
			{"properties": {"sandbox_permissions": {"type": "string"}, "justification": {"type": "string"}}}
		]
	}`
	if !SchemaHasPairedSandboxEscalation(allOfSchema) {
		t.Fatal("expected allOf schema with both optional fields to be detected")
	}

	unrelatedToolSchema := `{
		"type": "object",
		"required": ["amount"],
		"properties": {
			"amount": {"type": "number"},
			"justification": {"type": "string"}
		}
	}`
	if SchemaHasPairedSandboxEscalation(unrelatedToolSchema) {
		t.Fatal("must not match tool without sandbox_permissions")
	}

	requiredJustificationSchema := `{
		"type": "object",
		"required": ["justification"],
		"properties": {
			"sandbox_permissions": {"type": "string"},
			"justification": {"type": "string"}
		}
	}`
	if SchemaHasPairedSandboxEscalation(requiredJustificationSchema) {
		t.Fatal("must not match when justification is required")
	}

	if SchemaHasPairedSandboxEscalation("") || SchemaHasPairedSandboxEscalation("{not-json") {
		t.Fatal("must return false for empty or invalid schema JSON")
	}
}

func TestStripOrphanEscalationJustification(t *testing.T) {
	// 1. 无 sandbox_permissions 时剥离孤立 justification，并保留整数精度
	in1 := `{"command":"go test ./...","description":"Run unit tests","justification":"Need to verify worker tests","timeoutMs":5000}`
	out1, stripped1 := StripOrphanEscalationJustification(in1, true)
	if !stripped1 {
		t.Fatalf("expected orphan justification stripped, got %s", out1)
	}
	var m1 map[string]any
	if err := json.Unmarshal([]byte(out1), &m1); err != nil {
		t.Fatal(err)
	}
	if _, has := m1["justification"]; has {
		t.Fatalf("expected justification deleted, got %s", out1)
	}
	if !strings.Contains(out1, `"timeoutMs":5000`) {
		t.Fatalf("expected integer timeoutMs preserved cleanly, got %s", out1)
	}

	// 2. sandbox_permissions 为 null 或空白字符串时，一并剥离无效提权字段
	for _, raw := range []string{
		`{"file_path":"a.go","content":"x","sandbox_permissions":null,"justification":"Create file"}`,
		`{"file_path":"a.go","content":"x","sandbox_permissions":"   ","justification":"Create file"}`,
	} {
		out, stripped := StripOrphanEscalationJustification(raw, true)
		if !stripped {
			t.Fatalf("expected invalid escalation fields stripped for %s", raw)
		}
		var m map[string]any
		if err := json.Unmarshal([]byte(out), &m); err != nil {
			t.Fatal(err)
		}
		if _, has := m["justification"]; has {
			t.Fatalf("expected justification deleted, got %s", out)
		}
		if _, has := m["sandbox_permissions"]; has {
			t.Fatalf("expected empty/null sandbox_permissions deleted, got %s", out)
		}
	}

	// 3. 合法成对提权必须原样保留
	valid := `{"command":"rm -rf /tmp/out","description":"Clean","sandbox_permissions":"danger-full-access","justification":"Remove temp output outside workspace"}`
	outValid, strippedValid := StripOrphanEscalationJustification(valid, true)
	if strippedValid || outValid != valid {
		t.Fatalf("expected paired escalation untouched, got stripped=%v out=%s", strippedValid, outValid)
	}

	// 4. 仅有 sandbox_permissions 缺 justification 时不伪造也不删除，交由下游拒绝
	onlySP := `{"command":"ls","description":"List","sandbox_permissions":"danger-full-access"}`
	outOnlySP, strippedOnlySP := StripOrphanEscalationJustification(onlySP, true)
	if strippedOnlySP || outOnlySP != onlySP {
		t.Fatalf("expected sandbox_permissions-only untouched, got stripped=%v out=%s", strippedOnlySP, outOnlySP)
	}

	// 5. 未启用 pairedEscalation 时不处理任何工具参数
	outDisabled, strippedDisabled := StripOrphanEscalationJustification(in1, false)
	if strippedDisabled || outDisabled != in1 {
		t.Fatalf("expected untouched when pairedEscalation=false, got stripped=%v out=%s", strippedDisabled, outDisabled)
	}
}
