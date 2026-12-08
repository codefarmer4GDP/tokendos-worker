package engine

import (
	"encoding/json"
	"fmt"
	"os"
	"path/filepath"
	"strings"
	"testing"
)

func TestInterceptServerFileToolCall_AntigravitySpillReadAndPagination(t *testing.T) {
	tmp := t.TempDir()
	slotHome := filepath.Join(tmp, "agy-055fd6")
	convID := "e096fd6f-d426-436c-b801-4105af2ca0a8"
	stepDir := filepath.Join(slotHome, ".gemini", "antigravity-cli", "brain", convID, ".system_generated", "steps", "27")
	if err := os.MkdirAll(stepDir, 0o755); err != nil {
		t.Fatalf("mkdir stepDir: %v", err)
	}
	spillFile := filepath.Join(stepDir, "output.txt")

	var lines []string
	for i := 1; i <= 50; i++ {
		lines = append(lines, fmt.Sprintf("line-%02d: payload content abcdefghijklmnopqrstuvwxyz", i))
	}
	if err := os.WriteFile(spillFile, []byte(strings.Join(lines, "\n")+"\n"), 0o600); err != nil {
		t.Fatalf("write spillFile: %v", err)
	}

	cfg := BuildAntigravityFileGuardConfig(slotHome, convID)
	cfg.MaxReadBytes = 512 // 缩小单次上限验证自动分页截断

	// 1. 首次读取（无 offset/limit），应命中白名单并安全截断在 MaxReadBytes 内
	args1, _ := json.Marshal(map[string]any{"file_path": spillFile})
	res1 := InterceptServerFileToolCall("Read", string(args1), "/Users/dev/myproj", cfg)
	if !res1.Handled || res1.IsError || res1.Action != "served_spill" {
		t.Fatalf("expected served_spill success, got %+v", res1)
	}
	if !strings.Contains(res1.Output, "1\tline-01:") {
		t.Fatalf("expected line 1 in output, got %q", res1.Output)
	}
	if !strings.Contains(res1.Output, "Persisted worker output truncated") {
		t.Fatalf("expected truncation hint, got %q", res1.Output)
	}

	// 2. 带 offset/limit 读取尾段，应到达文件末尾
	args2, _ := json.Marshal(map[string]any{"path": spillFile, "offset": 46, "limit": 10})
	res2 := InterceptServerFileToolCall("read_file", string(args2), "/Users/dev/myproj", cfg)
	if !res2.Handled || res2.IsError || res2.Action != "served_spill" {
		t.Fatalf("expected served_spill tail success, got %+v", res2)
	}
	if !strings.Contains(res2.Output, "46\tline-46:") || !strings.Contains(res2.Output, "50\tline-50:") {
		t.Fatalf("expected lines 46-50, got %q", res2.Output)
	}
	if !strings.Contains(res2.Output, "End of persisted worker output") {
		t.Fatalf("expected end marker, got %q", res2.Output)
	}

	// 3. Antigravity 风格 StartLine/EndLine 参数同样兼容
	args3, _ := json.Marshal(map[string]any{"Path": spillFile, "StartLine": 10, "EndLine": 12})
	res3 := InterceptServerFileToolCall("view_file", string(args3), "/Users/dev/myproj", cfg)
	if !res3.Handled || res3.IsError {
		t.Fatalf("expected StartLine/EndLine success, got %+v", res3)
	}
	if !strings.Contains(res3.Output, "10\tline-10:") || !strings.Contains(res3.Output, "12\tline-12:") || strings.Contains(res3.Output, "13\tline-13:") {
		t.Fatalf("unexpected StartLine/EndLine range: %q", res3.Output)
	}

	// 4. 非读取工具（如 Bash cat）引用落盘路径，必须拦截并引导使用读取工具，绝不转发到客户端
	bashArgs, _ := json.Marshal(map[string]any{"command": fmt.Sprintf("cat %q | head -n 20", spillFile)})
	resBash := InterceptServerFileToolCall("Bash", string(bashArgs), "/Users/dev/myproj", cfg)
	if !resBash.Handled || !resBash.IsError || resBash.Action != "blocked_spill_non_read" {
		t.Fatalf("expected blocked_spill_non_read, got %+v", resBash)
	}
	if !strings.Contains(resBash.Output, "Read / read_file") {
		t.Fatalf("expected guidance to use read tool, got %q", resBash.Output)
	}
}

func TestInterceptServerFileToolCall_AntigravitySecurityIsolation(t *testing.T) {
	tmp := t.TempDir()
	slotHome := filepath.Join(tmp, "agy-055fd6")
	convID := "conv-current"
	otherConvID := "conv-other"

	stepsDir := filepath.Join(slotHome, ".gemini", "antigravity-cli", "brain", convID, ".system_generated", "steps", "5")
	otherStepsDir := filepath.Join(slotHome, ".gemini", "antigravity-cli", "brain", otherConvID, ".system_generated", "steps", "1")
	logsDir := filepath.Join(slotHome, ".gemini", "antigravity-cli", "brain", convID, ".system_generated", "logs")
	for _, d := range []string{stepsDir, otherStepsDir, logsDir} {
		if err := os.MkdirAll(d, 0o755); err != nil {
			t.Fatalf("mkdir %s: %v", d, err)
		}
	}

	credFile := filepath.Join(slotHome, ".gemini", "antigravity-cli", "oauth_credentials.json")
	_ = os.WriteFile(credFile, []byte(`{"secret":"top-secret"}`), 0o600)
	otherFile := filepath.Join(otherStepsDir, "output.txt")
	_ = os.WriteFile(otherFile, []byte("other-session-data"), 0o600)
	transcriptFile := filepath.Join(logsDir, "transcript.jsonl")
	_ = os.WriteFile(transcriptFile, []byte(`{"log":1}`), 0o600)

	// 构造符号链接逃逸：steps/5/output.txt -> oauth_credentials.json
	symlinkSpill := filepath.Join(stepsDir, "output.txt")
	if err := os.Symlink(credFile, symlinkSpill); err != nil {
		t.Fatalf("symlink: %v", err)
	}

	cfg := BuildAntigravityFileGuardConfig(slotHome, convID)

	blockedCases := []struct {
		name string
		path string
	}{
		{"credentials", credFile},
		{"cross-conversation spill", otherFile},
		{"transcript jsonl", transcriptFile},
		{"path traversal", filepath.Join(stepsDir, "..", "..", "..", "..", "..", "oauth_credentials.json")},
		{"symlink escape", symlinkSpill},
	}

	for _, tc := range blockedCases {
		t.Run(tc.name, func(t *testing.T) {
			rawArgs, _ := json.Marshal(map[string]any{"file_path": tc.path})
			res := InterceptServerFileToolCall("Read", string(rawArgs), "/Users/dev/myproj", cfg)
			if !res.Handled || !res.IsError {
				t.Fatalf("case %s: expected blocked error, got %+v", tc.name, res)
			}
			if strings.Contains(res.Output, "top-secret") || strings.Contains(res.Output, "other-session-data") {
				t.Fatalf("case %s: leaked sensitive content: %q", tc.name, res.Output)
			}
		})
	}
}

func TestInterceptServerFileToolCall_SingleHugeLineAndByteOffset(t *testing.T) {
	tmp := t.TempDir()
	slotHome := filepath.Join(tmp, "agy-huge")
	convID := "conv-huge"
	stepDir := filepath.Join(slotHome, ".gemini", "antigravity-cli", "brain", convID, ".system_generated", "steps", "9")
	_ = os.MkdirAll(stepDir, 0o755)
	spillFile := filepath.Join(stepDir, "output.txt")

	// 单行中文超长内容，验证 UTF-8 截断不乱码且支持 byte_offset 续读
	hugeLine := strings.Repeat("中文测试数据1234", 200)
	_ = os.WriteFile(spillFile, []byte(hugeLine), 0o600)

	cfg := BuildAntigravityFileGuardConfig(slotHome, convID)
	cfg.MaxReadBytes = 256

	args1, _ := json.Marshal(map[string]any{"file_path": spillFile})
	res1 := InterceptServerFileToolCall("Read", string(args1), "/client/ws", cfg)
	if !res1.Handled || res1.IsError {
		t.Fatalf("expected handled huge line read, got %+v", res1)
	}
	if !strings.Contains(res1.Output, "byte_offset=") {
		t.Fatalf("expected byte_offset continuation hint, got %q", res1.Output)
	}

	args2, _ := json.Marshal(map[string]any{"file_path": spillFile, "byte_offset": 200})
	res2 := InterceptServerFileToolCall("Read", string(args2), "/client/ws", cfg)
	if !res2.Handled || res2.IsError {
		t.Fatalf("expected byte_offset continuation success, got %+v", res2)
	}
	if !strings.Contains(res2.Output, "bytes 200-") {
		t.Fatalf("expected byte range footer, got %q", res2.Output)
	}
}

func TestInterceptServerFileToolCall_ClaudeAndCodex(t *testing.T) {
	tmp := t.TempDir()

	// Claude: 当前会话 projects/<slug>/<sessionID>/tool-results/<file> 允许代读，跨会话与凭据拦截
	claudeHome := filepath.Join(tmp, "claude-slot-1")
	claudeCfg := filepath.Join(claudeHome, ".claude")
	sessID := "sess-abc-123"
	spillDir := filepath.Join(claudeCfg, "projects", "-tmp-tokendos-claude-sandbox-s1", sessID, "tool-results")
	otherSpillDir := filepath.Join(claudeCfg, "projects", "-tmp-tokendos-claude-sandbox-s1", "sess-other", "tool-results")
	_ = os.MkdirAll(spillDir, 0o755)
	_ = os.MkdirAll(otherSpillDir, 0o755)

	claudeSpill := filepath.Join(spillDir, "mcp-td-Read-1.txt")
	_ = os.WriteFile(claudeSpill, []byte("claude spilled content line 1\nclaude spilled content line 2\n"), 0o600)
	otherClaudeSpill := filepath.Join(otherSpillDir, "mcp-td-Read-1.txt")
	_ = os.WriteFile(otherClaudeSpill, []byte("other session secret"), 0o600)

	ccGuard := BuildClaudeFileGuardConfig(claudeHome, claudeCfg, sessID)

	argsOK, _ := json.Marshal(map[string]any{"file_path": claudeSpill})
	resOK := InterceptServerFileToolCall("Read", string(argsOK), "/Users/client/app", ccGuard)
	if !resOK.Handled || resOK.IsError || !strings.Contains(resOK.Output, "claude spilled content line 1") {
		t.Fatalf("expected claude spill read success, got %+v", resOK)
	}

	argsOther, _ := json.Marshal(map[string]any{"file_path": otherClaudeSpill})
	resOther := InterceptServerFileToolCall("Read", string(argsOther), "/Users/client/app", ccGuard)
	if !resOther.Handled || !resOther.IsError || strings.Contains(resOther.Output, "other session secret") {
		t.Fatalf("expected cross-session claude spill blocked, got %+v", resOther)
	}

	// Codex: codexHomeDir 与隔离 slotHome 必须阻断外泄
	codexSlotHome := filepath.Join(tmp, "codex-slot-1")
	codexHomeDir := filepath.Join(tmp, "codex-home")
	_ = os.MkdirAll(codexHomeDir, 0o700)
	codexAuth := filepath.Join(codexHomeDir, "auth.json")
	_ = os.WriteFile(codexAuth, []byte(`{"token":"secret"}`), 0o600)

	codexGuard := BuildCodexFileGuardConfig(codexSlotHome, codexHomeDir)
	argsCodex, _ := json.Marshal(map[string]any{"file_path": codexAuth})
	resCodex := InterceptServerFileToolCall("Read", string(argsCodex), "/Users/client/app", codexGuard)
	if !resCodex.Handled || !resCodex.IsError || resCodex.Action != "blocked_server_path" {
		t.Fatalf("expected codex auth.json blocked, got %+v", resCodex)
	}
}

func TestInterceptServerFileToolCall_NoFalsePositiveOnLocalWorkspace(t *testing.T) {
	hostHome, err := os.UserHomeDir()
	if err != nil || hostHome == "" {
		t.Skip("no user home dir")
	}

	// 同机运行模式（slotHome 为空，使用宿主机 HOME），正常项目文件与 ~/.claude/settings.json 不应被误拦
	localProj := filepath.Join(hostHome, "Projects", "demo-app")
	normalFile := filepath.Join(localProj, "README.md")
	argsNormal, _ := json.Marshal(map[string]any{"file_path": normalFile})

	agyGuard := BuildAntigravityFileGuardConfig("", "conv-local")
	if res := InterceptServerFileToolCall("Read", string(argsNormal), localProj, agyGuard); res.Handled {
		t.Fatalf("antigravity guard falsely intercepted local project file: %+v", res)
	}

	ccGuard := BuildClaudeFileGuardConfig("", filepath.Join(hostHome, ".claude"), "sess-local")
	if res := InterceptServerFileToolCall("Read", string(argsNormal), localProj, ccGuard); res.Handled {
		t.Fatalf("claude guard falsely intercepted local project file: %+v", res)
	}

	settingsArgs, _ := json.Marshal(map[string]any{"file_path": filepath.Join(hostHome, ".claude", "settings.json")})
	if res := InterceptServerFileToolCall("Read", string(settingsArgs), localProj, ccGuard); res.Handled {
		t.Fatalf("claude guard falsely intercepted ~/.claude/settings.json on host home: %+v", res)
	}
}

func TestInterceptServerFileToolCall_AntigravityDefaultCapPreventsNestedSpill(t *testing.T) {
	tmp := t.TempDir()
	slotHome := filepath.Join(tmp, "agy-cap")
	convID := "conv-cap-8k"
	stepDir := filepath.Join(slotHome, ".gemini", "antigravity-cli", "brain", convID, ".system_generated", "steps", "14")
	if err := os.MkdirAll(stepDir, 0o755); err != nil {
		t.Fatalf("mkdir stepDir: %v", err)
	}

	cfg := BuildAntigravityFileGuardConfig(slotHome, convID)
	if cfg.MaxReadBytes != DefaultAntigravitySpillReadMaxBytes {
		t.Fatalf("expected Antigravity default MaxReadBytes=%d, got %d", DefaultAntigravitySpillReadMaxBytes, cfg.MaxReadBytes)
	}
	if cfg.MaxReadBytes > 8*1024 {
		t.Fatalf("Antigravity MaxReadBytes must stay <= 8KB (below agy ~10KB spill threshold), got %d", cfg.MaxReadBytes)
	}

	// 1. 多行 20KB 文件：默认配置下每一页含尾注总字节数必须严格 <= DefaultAntigravitySpillReadMaxBytes
	multiLineFile := filepath.Join(stepDir, "output.txt")
	var lines []string
	for i := 1; i <= 260; i++ {
		lines = append(lines, fmt.Sprintf("nginx-rule-line-%03d: location ~* \\.(env|git|bak)$ { return 444; } // padding-%020d", i, i))
	}
	if err := os.WriteFile(multiLineFile, []byte(strings.Join(lines, "\n")+"\n"), 0o600); err != nil {
		t.Fatalf("write multiLineFile: %v", err)
	}

	args1, _ := json.Marshal(map[string]any{"file_path": multiLineFile})
	res1 := InterceptServerFileToolCall("Read", string(args1), "/Users/dev/myproj", cfg)
	if !res1.Handled || res1.IsError || res1.Action != "served_spill" {
		t.Fatalf("expected served_spill success, got %+v", res1)
	}
	if len(res1.Output) > DefaultAntigravitySpillReadMaxBytes {
		t.Fatalf("multi-line spill read exceeded 8KB cap (would trigger agy nested re-spill): len=%d > %d",
			len(res1.Output), DefaultAntigravitySpillReadMaxBytes)
	}
	if !strings.Contains(res1.Output, "Persisted worker output truncated") {
		t.Fatalf("expected truncation footer on 20KB file, got tail: %q", res1.Output[max(0, len(res1.Output)-200):])
	}

	// 2. 单行 20KB 超长内容（含首段与 byte_offset 续读）：同样必须严格 <= DefaultAntigravitySpillReadMaxBytes
	stepDir2 := filepath.Join(slotHome, ".gemini", "antigravity-cli", "brain", convID, ".system_generated", "steps", "15")
	if err := os.MkdirAll(stepDir2, 0o755); err != nil {
		t.Fatalf("mkdir stepDir2: %v", err)
	}
	hugeSingleFile := filepath.Join(stepDir2, "output.txt")
	if err := os.WriteFile(hugeSingleFile, []byte(strings.Repeat("中文配置片段0123456789", 800)), 0o600); err != nil {
		t.Fatalf("write hugeSingleFile: %v", err)
	}

	argsSingle1, _ := json.Marshal(map[string]any{"file_path": hugeSingleFile})
	resSingle1 := InterceptServerFileToolCall("Read", string(argsSingle1), "/Users/dev/myproj", cfg)
	if !resSingle1.Handled || resSingle1.IsError || len(resSingle1.Output) > DefaultAntigravitySpillReadMaxBytes {
		t.Fatalf("single-line spill read failed or exceeded 8KB cap: handled=%v isErr=%v len=%d",
			resSingle1.Handled, resSingle1.IsError, len(resSingle1.Output))
	}

	argsSingle2, _ := json.Marshal(map[string]any{"file_path": hugeSingleFile, "byte_offset": 7000})
	resSingle2 := InterceptServerFileToolCall("Read", string(argsSingle2), "/Users/dev/myproj", cfg)
	if !resSingle2.Handled || resSingle2.IsError || len(resSingle2.Output) > DefaultAntigravitySpillReadMaxBytes {
		t.Fatalf("byte_offset spill read failed or exceeded 8KB cap: handled=%v isErr=%v len=%d",
			resSingle2.Handled, resSingle2.IsError, len(resSingle2.Output))
	}
}
