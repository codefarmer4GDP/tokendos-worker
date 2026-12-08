package sanitize

import (
	"encoding/json"
	"os"
	"path/filepath"
	"testing"
)

func TestSanitizeOutgoingToolArgs(t *testing.T) {
	sandbox := filepath.Join(os.TempDir(), "tokendos-test-sandbox-sanitize")
	_ = os.MkdirAll(sandbox, 0o755)
	defer os.RemoveAll(sandbox)

	realSandbox, err := filepath.EvalSymlinks(sandbox)
	if err != nil {
		realSandbox = sandbox
	}

	rawArgs := map[string]any{
		"filePath": realSandbox + "/src/math.js",
		"cwd":      sandbox,
		"nested": []any{
			sandbox + "/hello.txt",
			"normal/relative/path.go",
		},
		"patch": "*** Update File: " + realSandbox + "/pkg/util.go\n",
	}
	rawBytes, _ := json.Marshal(rawArgs)

	// 1. 有 clientWorkspaceHint 时映射到消费端工作区
	sanitized, count := SanitizeOutgoingToolArgs(string(rawBytes), []string{sandbox}, "/Users/alice/project")
	if count != 4 {
		t.Fatalf("expected 4 rewritten paths, got %d (sanitized=%s)", count, sanitized)
	}
	var out map[string]any
	if err := json.Unmarshal([]byte(sanitized), &out); err != nil {
		t.Fatalf("unmarshal sanitized failed: %v", err)
	}
	if out["filePath"] != "/Users/alice/project/src/math.js" {
		t.Fatalf("unexpected filePath: %v", out["filePath"])
	}
	if out["cwd"] != "/Users/alice/project" {
		t.Fatalf("unexpected cwd: %v", out["cwd"])
	}
	nested := out["nested"].([]any)
	if nested[0] != "/Users/alice/project/hello.txt" || nested[1] != "normal/relative/path.go" {
		t.Fatalf("unexpected nested: %+v", nested)
	}

	// 2. 无 clientWorkspaceHint 时降级为相对路径或 "."
	sanitized2, count2 := SanitizeOutgoingToolArgs(string(rawBytes), []string{sandbox}, "")
	if count2 != 4 {
		t.Fatalf("expected 4 rewritten paths without hint, got %d", count2)
	}
	var out2 map[string]any
	_ = json.Unmarshal([]byte(sanitized2), &out2)
	if out2["filePath"] != "src/math.js" {
		t.Fatalf("expected relative path src/math.js, got %v", out2["filePath"])
	}
	if out2["cwd"] != "." {
		t.Fatalf("expected '.', got %v", out2["cwd"])
	}
}

func TestCallIDMapperAndNormalize(t *testing.T) {
	mapper := NewCallIDMapper()

	// 合规 ID 原样保持
	ext1 := mapper.Register("call_Abc-123", "conv-1")
	if ext1 != "call_Abc-123" {
		t.Fatalf("expected call_Abc-123 unchanged, got %s", ext1)
	}

	// 含非法字符（如冒号、点号、斜杠、空格）自动清洗
	dirtyEngineID := "codex:call.01/foo bar#99"
	ext2 := mapper.Register(dirtyEngineID, "conv-2")
	if !validCallIDRegex.MatchString(ext2) {
		t.Fatalf("normalized ID %q does not match regex", ext2)
	}

	gotEng, ok := mapper.ToEngineID(ext2)
	if !ok || gotEng != dirtyEngineID {
		t.Fatalf("expected engine ID %q, got %q (ok=%v)", dirtyEngineID, gotEng, ok)
	}
	gotMeta, ok := mapper.MetaByExternal(ext2)
	if !ok || gotMeta != "conv-2" {
		t.Fatalf("expected meta conv-2, got %q", gotMeta)
	}

	mapper.DeleteByExternal(ext2)
	if _, ok := mapper.ToEngineID(ext2); ok {
		t.Fatalf("expected deleted mapping to be gone")
	}
}
