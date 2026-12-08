package runtime

import (
	"archive/tar"
	"bytes"
	"compress/gzip"
	"context"
	"errors"
	"fmt"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"runtime"
	"strings"
	"testing"
	"time"

	"github.com/codefarmer4GDP/tokendos-worker/internal/config"
)

func writeMockExecutable(t *testing.T, path, versionOutput string) {
	t.Helper()
	if err := os.MkdirAll(filepath.Dir(path), 0o755); err != nil {
		t.Fatalf("mkdir failed: %v", err)
	}
	script := fmt.Sprintf("#!/bin/sh\necho %q\n", versionOutput)
	if err := os.WriteFile(path, []byte(script), 0o755); err != nil {
		t.Fatalf("write executable failed: %v", err)
	}
}

func TestResolveBinaryAndDetectAll(t *testing.T) {
	if runtime.GOOS == "windows" {
		t.Skip("unix shell mock script test")
	}
	fakeHome := t.TempDir()
	SetHomeDirOverride(fakeHome)
	defer SetHomeDirOverride("")

	// 1. 准备便携 Node (~/.tokendos/runtimes/node/current/bin/node)
	nodeBin := filepath.Join(fakeHome, ".tokendos", "runtimes", "node", "current", "bin", "node")
	writeMockExecutable(t, nodeBin, "v22.14.0")

	// 2. 准备托管 Codex (~/.tokendos/runtimes/codex/node_modules/.bin/codex)
	codexManaged := filepath.Join(fakeHome, ".tokendos", "runtimes", "codex", "node_modules", ".bin", "codex")
	writeMockExecutable(t, codexManaged, "codex-cli 0.161.0")

	// 3. 准备系统安装位置的 Antigravity (~/.local/bin/agy)
	agySystem := filepath.Join(fakeHome, ".local", "bin", "agy")
	writeMockExecutable(t, agySystem, "Antigravity CLI 1.5.7")

	// 验证 ResolveBinary: codex (managed)
	binPath, extraPath, src, found := ResolveBinary(VendorCodex, "")
	if !found || src != SourceManaged || binPath != codexManaged {
		t.Fatalf("expected managed codex at %s, got found=%v src=%s path=%s", codexManaged, found, src, binPath)
	}
	if extraPath != filepath.Dir(nodeBin) {
		t.Fatalf("expected portable node extraPathDir %s, got %s", filepath.Dir(nodeBin), extraPath)
	}

	// 验证 ResolveBinary: customPath 优先
	customClaude := filepath.Join(fakeHome, "custom-bin", "my-claude")
	writeMockExecutable(t, customClaude, "2.1.299 (Claude Code)")
	cBin, _, cSrc, cFound := ResolveBinary(VendorClaude, customClaude)
	if !cFound || cSrc != SourceCustom || cBin != customClaude {
		t.Fatalf("expected custom claude, got found=%v src=%s path=%s", cFound, cSrc, cBin)
	}

	// 验证 DetectAll 严格满足契约 C1.1
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	report := DetectAll(ctx, fakeHome)

	if !report.PortableNode.Installed || report.PortableNode.Version != "22.14.0" {
		t.Fatalf("unexpected portable_node status: %+v", report.PortableNode)
	}
	if len(report.Runtimes) != 3 {
		t.Fatalf("expected 3 runtimes in report, got %d", len(report.Runtimes))
	}

	byVendor := make(map[string]RuntimeEntry)
	for _, rt := range report.Runtimes {
		byVendor[rt.Vendor] = rt
	}
	if !byVendor[VendorCodex].Installed || byVendor[VendorCodex].EngineType != config.EngineCodexAppServer || byVendor[VendorCodex].Version != "0.161.0" || byVendor[VendorCodex].Source != SourceManaged {
		t.Fatalf("unexpected codex runtime entry: %+v", byVendor[VendorCodex])
	}
	if byVendor[VendorClaude].Installed || byVendor[VendorClaude].EngineType != config.EngineClaudeCLI {
		t.Fatalf("expected claude uninstalled in default paths, got: %+v", byVendor[VendorClaude])
	}
	if !byVendor[VendorAntigravity].Installed || byVendor[VendorAntigravity].EngineType != config.EngineAntigravityCLI || byVendor[VendorAntigravity].Version != "1.5.7" || byVendor[VendorAntigravity].Source != SourceSystem {
		t.Fatalf("unexpected antigravity runtime entry: %+v", byVendor[VendorAntigravity])
	}

	// 验证 InjectExtraPath
	env := InjectExtraPath([]string{"HOME=" + fakeHome, "PATH=/usr/bin:/bin"}, extraPath)
	var pathVal string
	for _, kv := range env {
		if strings.HasPrefix(kv, "PATH=") {
			pathVal = strings.TrimPrefix(kv, "PATH=")
		}
	}
	if !strings.HasPrefix(pathVal, extraPath+string(os.PathListSeparator)) {
		t.Fatalf("expected extraPath prefixed in PATH, got %s", pathVal)
	}
}

func TestEnsurePortableNodeAndNpmInstall(t *testing.T) {
	if runtime.GOOS == "windows" {
		t.Skip("unix tar.gz portable node test")
	}
	fakeHome := t.TempDir()
	SetHomeDirOverride(fakeHome)
	defer SetHomeDirOverride("")

	plat := nodeDistPlatform()
	arch := nodeDistArch()
	folderName := fmt.Sprintf("node-%s-%s-%s", PortableNodeVersion, plat, arch)

	// 构建内存 tar.gz 便携 Node 归档，内含 bin/node 和 lib/node_modules/npm/bin/npm-cli.js
	// 当 bin/node 执行 npm-cli.js install --prefix <dir> ... <pkg> 时，自动在 <dir>/node_modules/.bin/ 创建可执行文件
	var tarBuf bytes.Buffer
	gz := gzip.NewWriter(&tarBuf)
	tw := tar.NewWriter(gz)

	nodeScript := `#!/bin/sh
if [ "$1" = "--version" ]; then
  echo "v22.14.0"
  exit 0
fi
# 模拟执行 npm-cli.js install --prefix <installDir> ...
PREFIX=""
while [ $# -gt 0 ]; do
  if [ "$1" = "--prefix" ]; then
    PREFIX="$2"
    shift 2
  else
    shift 1
  fi
done
if [ -n "$PREFIX" ]; then
  mkdir -p "$PREFIX/node_modules/.bin"
  cat << 'EOF' > "$PREFIX/node_modules/.bin/claude"
#!/bin/sh
echo "2.1.299 (Claude Code)"
EOF
  chmod +x "$PREFIX/node_modules/.bin/claude"
  echo "added 1 package in 0.1s"
  exit 0
fi
exit 1
`
	files := map[string]struct {
		body string
		mode int64
	}{
		folderName + "/bin/node":                            {body: nodeScript, mode: 0o755},
		folderName + "/lib/node_modules/npm/bin/npm-cli.js": {body: "// mock npm-cli.js\n", mode: 0o644},
	}
	for name, f := range files {
		hdr := &tar.Header{
			Name: name,
			Mode: f.mode,
			Size: int64(len(f.body)),
		}
		if err := tw.WriteHeader(hdr); err != nil {
			t.Fatalf("tar WriteHeader: %v", err)
		}
		if _, err := tw.Write([]byte(f.body)); err != nil {
			t.Fatalf("tar Write: %v", err)
		}
	}
	_ = tw.Close()
	_ = gz.Close()
	archiveBytes := tarBuf.Bytes()

	ts := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "application/gzip")
		w.Header().Set("Content-Length", fmt.Sprintf("%d", len(archiveBytes)))
		_, _ = w.Write(archiveBytes)
	}))
	defer ts.Close()

	var logs []string
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()

	entry, err := InstallInHome(ctx, fakeHome, InstallRequest{
		Vendor: VendorClaude,
		Mirror: MirrorNpmmirror,
	}, func(line string) {
		logs = append(logs, line)
	}, ts.URL)
	if err != nil {
		t.Fatalf("InstallInHome failed: %v (logs=%v)", err, logs)
	}
	if !entry.Installed || entry.Vendor != VendorClaude || entry.Version != "2.1.299" || entry.Source != SourceManaged {
		t.Fatalf("unexpected installed runtime entry: %+v", entry)
	}
}

func TestInstallManagerAsyncLifecycle(t *testing.T) {
	mgr := NewInstallManager()
	mgr.SetInstallRunner(func(ctx context.Context, req InstallRequest, logFn func(string)) (*RuntimeEntry, error) {
		logFn("step 1: checking environment")
		time.Sleep(30 * time.Millisecond)
		if req.Mirror == "official" && req.Vendor == VendorAntigravity {
			return nil, errors.New("simulated network error")
		}
		logFn("step 2: installing package")
		return &RuntimeEntry{
			Vendor:     req.Vendor,
			Installed:  true,
			Version:    "0.161.0",
			BinaryPath: "/mock/path/" + req.Vendor,
			Source:     SourceManaged,
		}, nil
	})

	// 1. 成功任务
	snap, err := mgr.StartInstall(InstallRequest{Vendor: VendorCodex, Mirror: MirrorNpmmirror})
	if err != nil {
		t.Fatalf("StartInstall failed: %v", err)
	}
	if snap.TaskID == "" {
		t.Fatalf("expected non-empty task_id")
	}

	var finalSnap InstallTaskSnapshot
	for i := 0; i < 50; i++ {
		s, ok := mgr.GetTask(snap.TaskID)
		if !ok {
			t.Fatalf("task not found")
		}
		if s.Status == "succeeded" || s.Status == "failed" {
			finalSnap = s
			break
		}
		time.Sleep(15 * time.Millisecond)
	}
	if finalSnap.Status != "succeeded" || finalSnap.Version != "0.161.0" || len(finalSnap.Logs) < 3 {
		t.Fatalf("unexpected final task snapshot: %+v", finalSnap)
	}

	// 2. 失败任务
	failSnap, err := mgr.StartInstall(InstallRequest{Vendor: VendorAntigravity, Mirror: MirrorOfficial})
	if err != nil {
		t.Fatalf("StartInstall failed: %v", err)
	}
	for i := 0; i < 50; i++ {
		s, _ := mgr.GetTask(failSnap.TaskID)
		if s.Status == "failed" {
			failSnap = s
			break
		}
		time.Sleep(15 * time.Millisecond)
	}
	if failSnap.Status != "failed" || !strings.Contains(failSnap.Error, "simulated network error") {
		t.Fatalf("expected failed task snapshot, got: %+v", failSnap)
	}
}

func TestUpdateAntigravityUsesNativeUpdateAndBackupHelper(t *testing.T) {
	if runtime.GOOS == "windows" {
		t.Skip("unix shell mock script test")
	}
	fakeHome := t.TempDir()
	SetHomeDirOverride(fakeHome)
	defer SetHomeDirOverride("")

	agyBin := filepath.Join(fakeHome, ".local", "bin", "agy")
	verFile := filepath.Join(fakeHome, "agy-ver.txt")
	if err := os.MkdirAll(filepath.Dir(agyBin), 0o755); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(verFile, []byte("1.5.20\n"), 0o644); err != nil {
		t.Fatal(err)
	}
	// 模拟 agy：--version 读取版本文件，update 将版本升级为 1.5.22 并确认 AGY_CLI_DISABLE_AUTO_UPDATE 未被透传
	script := fmt.Sprintf(`#!/bin/sh
if [ "$1" = "--version" ]; then
  cat %q
  exit 0
fi
if [ "$1" = "update" ]; then
  if [ -n "$AGY_CLI_DISABLE_AUTO_UPDATE" ]; then
    echo "unexpected AGY_CLI_DISABLE_AUTO_UPDATE=$AGY_CLI_DISABLE_AUTO_UPDATE" >&2
    exit 1
  fi
  echo "1.5.22" > %q
  echo "Updated to 1.5.22"
  exit 0
fi
exit 1
`, verFile, verFile)
	if err := os.WriteFile(agyBin, []byte(script), 0o755); err != nil {
		t.Fatal(err)
	}

	t.Setenv("AGY_CLI_DISABLE_AUTO_UPDATE", "true")

	var logs []string
	entry, err := InstallInHome(context.Background(), fakeHome, InstallRequest{
		Vendor: VendorAntigravity,
		Action: "update",
		Mirror: MirrorOfficial,
	}, func(line string) {
		logs = append(logs, line)
	}, "")
	if err != nil {
		t.Fatalf("update antigravity failed: %v (logs=%v)", err, logs)
	}
	if !entry.Installed || entry.Version != "1.5.22" || entry.BinaryPath != agyBin {
		t.Fatalf("expected updated agy 1.5.22 at %s, got %+v", agyBin, entry)
	}

	// 验证 prepareAntigravityReinstallBackup 的备份与失败回滚 / 成功清理逻辑
	target := filepath.Join(fakeHome, "backup-test", "agy")
	writeMockExecutable(t, target, "1.5.20")
	restore, _, err := prepareAntigravityReinstallBackup("update", target, nil)
	if err != nil {
		t.Fatalf("prepareAntigravityReinstallBackup failed: %v", err)
	}
	if _, statErr := os.Stat(target); !os.IsNotExist(statErr) {
		t.Fatalf("expected target moved aside before reinstall, statErr=%v", statErr)
	}
	restore()
	if !isExecutableFile(target) {
		t.Fatalf("expected target restored after failed reinstall")
	}

	restore2, cleanup2, err := prepareAntigravityReinstallBackup("update", target, nil)
	if err != nil {
		t.Fatalf("second prepareAntigravityReinstallBackup failed: %v", err)
	}
	_ = restore2
	writeMockExecutable(t, target, "1.5.22")
	cleanup2()
	if _, statErr := os.Stat(target + ".update-bak"); !os.IsNotExist(statErr) {
		t.Fatalf("expected backup removed after cleanup, statErr=%v", statErr)
	}
}

func TestUninstallInHomeAndManager(t *testing.T) {
	if runtime.GOOS == "windows" {
		t.Skip("unix shell mock script test")
	}
	fakeHome := t.TempDir()
	SetHomeDirOverride(fakeHome)
	defer SetHomeDirOverride("")

	// 准备便携 Node、账号凭据与无关用户工具，确认卸载 CLI 时不会误删
	nodeBin := filepath.Join(fakeHome, ".tokendos", "runtimes", "node", "current", "bin", "node")
	writeMockExecutable(t, nodeBin, "v22.14.0")
	codexCred := filepath.Join(fakeHome, ".codex", "auth.json")
	if err := os.MkdirAll(filepath.Dir(codexCred), 0o755); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(codexCred, []byte(`{"token":"keep"}`), 0o600); err != nil {
		t.Fatal(err)
	}
	otherTool := filepath.Join(fakeHome, ".local", "bin", "other-tool")
	writeMockExecutable(t, otherTool, "1.0.0")

	// 1. 卸载托管目录安装的 Codex CLI
	codexManaged := filepath.Join(fakeHome, ".tokendos", "runtimes", "codex", "node_modules", ".bin", "codex")
	writeMockExecutable(t, codexManaged, "codex-cli 0.161.0")
	var logs []string
	res, err := UninstallInHome(context.Background(), fakeHome, InstallRequest{
		Vendor: VendorCodex,
		Action: ActionUninstall,
	}, func(line string) {
		logs = append(logs, line)
	})
	if err != nil {
		t.Fatalf("UninstallInHome codex failed: %v (logs=%v)", err, logs)
	}
	if res.Installed {
		t.Fatalf("expected codex uninstalled, got %+v", res)
	}
	if _, statErr := os.Stat(filepath.Join(fakeHome, ".tokendos", "runtimes", "codex")); !os.IsNotExist(statErr) {
		t.Fatalf("expected managed codex dir removed, statErr=%v", statErr)
	}
	if !isExecutableFile(nodeBin) {
		t.Fatalf("expected portable node preserved")
	}
	if _, statErr := os.Stat(codexCred); statErr != nil {
		t.Fatalf("expected codex credentials preserved, err=%v", statErr)
	}

	// 2. 通过 InstallInHome(action="uninstall") 卸载 ~/.local/bin/agy 及其备份文件
	agyBin := filepath.Join(fakeHome, ".local", "bin", "agy")
	agyBak := agyBin + ".update-bak"
	writeMockExecutable(t, agyBin, "Antigravity CLI 1.5.22")
	writeMockExecutable(t, agyBak, "Antigravity CLI 1.5.20")
	resAgy, err := InstallInHome(context.Background(), fakeHome, InstallRequest{
		Vendor: "agy",
		Action: ActionUninstall,
	}, nil, "")
	if err != nil {
		t.Fatalf("InstallInHome uninstall agy failed: %v", err)
	}
	if resAgy.Installed {
		t.Fatalf("expected agy uninstalled, got %+v", resAgy)
	}
	if _, statErr := os.Stat(agyBak); !os.IsNotExist(statErr) {
		t.Fatalf("expected agy backup file removed, statErr=%v", statErr)
	}
	if !isExecutableFile(otherTool) {
		t.Fatalf("expected unrelated tool in ~/.local/bin preserved")
	}

	// 3. 卸载用户目录内的 Claude CLI (~/.local/bin/claude)
	claudeBin := filepath.Join(fakeHome, ".local", "bin", "claude")
	writeMockExecutable(t, claudeBin, "2.1.299 (Claude Code)")
	resClaude, err := UninstallInHome(context.Background(), fakeHome, InstallRequest{Vendor: VendorClaude}, nil)
	if err != nil {
		t.Fatalf("UninstallInHome claude failed: %v", err)
	}
	if resClaude.Installed {
		t.Fatalf("expected claude uninstalled, got %+v", resClaude)
	}

	// 4. 幂等：重复卸载未安装的 CLI 不报错
	resAgain, err := UninstallInHome(context.Background(), fakeHome, InstallRequest{Vendor: VendorClaude}, nil)
	if err != nil || resAgain.Installed {
		t.Fatalf("expected idempotent uninstall success, err=%v res=%+v", err, resAgain)
	}

	// 5. InstallManager 异步卸载任务生命周期
	mgr := NewInstallManager()
	mgr.SetInstallRunner(func(ctx context.Context, req InstallRequest, logFn func(string)) (*RuntimeEntry, error) {
		if req.Action != ActionUninstall {
			return nil, fmt.Errorf("unexpected action %q", req.Action)
		}
		logFn("removing " + req.Vendor)
		return &RuntimeEntry{Vendor: req.Vendor, Installed: false}, nil
	})
	snap, err := mgr.StartInstall(InstallRequest{Vendor: VendorCodex, Action: ActionUninstall})
	if err != nil {
		t.Fatalf("StartInstall uninstall failed: %v", err)
	}
	if snap.Action != ActionUninstall || snap.Mirror != "" {
		t.Fatalf("unexpected uninstall task snapshot: %+v", snap)
	}
	var finalSnap InstallTaskSnapshot
	for i := 0; i < 40; i++ {
		s, ok := mgr.GetTask(snap.TaskID)
		if ok && s.Status != "running" {
			finalSnap = s
			break
		}
		time.Sleep(15 * time.Millisecond)
	}
	if finalSnap.Status != "succeeded" || finalSnap.Action != ActionUninstall {
		t.Fatalf("expected succeeded uninstall task, got %+v", finalSnap)
	}
}
