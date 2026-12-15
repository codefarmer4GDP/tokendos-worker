package admin

import (
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"
)

func TestSanitizeLoginOutputAndExtractURL(t *testing.T) {
	wideRule := strings.Repeat("─", 1000)
	raw := "\x1b[?25l\x1b[38;5;39m⣷ Signing in...\x1b[0m Open the URL below in your browser:\r\n" +
		wideRule + "\r\n" +
		"https://accounts.google.com/o/oauth2/auth?access_type=offline&client_id=test&state=abc123\r\n" +
		wideRule + "\r\n" +
		"\x1b]0;Antigravity CLI\x07After authenticating, copy the code displayed in the browser:"

	clean := sanitizeLoginOutput(raw)
	if strings.Contains(clean, "\x1b") {
		t.Fatalf("expected ANSI escape sequences stripped, got: %q", clean)
	}
	if strings.Contains(clean, strings.Repeat("─", 10)) {
		t.Fatalf("expected long box rule collapsed, got: %q", clean)
	}
	if !strings.Contains(clean, "────") {
		t.Fatalf("expected collapsed rule preserved, got: %q", clean)
	}

	gotURL := pickPreferredOAuthURL("", clean, true)
	wantURL := "https://accounts.google.com/o/oauth2/auth?access_type=offline&client_id=test&state=abc123"
	if gotURL != wantURL {
		t.Fatalf("pickPreferredOAuthURL = %q, want %q", gotURL, wantURL)
	}
}

func TestLoginSessionChunkedOSC8OAuthURL(t *testing.T) {
	sess := &loginSession{
		provider: "antigravity",
		status:   "RUNNING",
		isPTY:    true,
		readyCh:  make(chan struct{}),
	}

	fullURL := "https://accounts.google.com/o/oauth2/auth?access_type=offline&client_id=1071.apps.googleusercontent.com&redirect_uri=https%3A%2F%2Fantigravity.google%2Foauth-callback&response_type=code&scope=openid&state=XYZ123"
	chunk1 := "\x1b[34;4m\x1b]8;id=abc;https://accounts.google.com/o/oauth2/auth?access_type=offline&redirect_uri=https%3A%2F%2Fantigravity.google%2Foauth-callb"
	chunk2 := "ack&state=XYZ123\x07" + fullURL + "\x1b]8;;\x07\r\n" + strings.Repeat("─", 500) + "\r\n"

	_, _ = sess.Write([]byte(chunk1))
	snap1 := sess.snapshot()
	if snap1.OAuthURL != "" {
		t.Fatalf("expected truncated OSC8 chunk NOT to emit partial oauth_url, got: %q", snap1.OAuthURL)
	}

	_, _ = sess.Write([]byte(chunk2))
	snap2 := sess.snapshot()
	if snap2.OAuthURL != fullURL {
		t.Fatalf("expected full oauth_url after complete chunk, got %q, want %q", snap2.OAuthURL, fullURL)
	}
}

func TestLoginSessionSkipsDirectProxyEnv(t *testing.T) {
	t.Setenv("HTTPS_PROXY", "http://host-proxy:8080")
	t.Setenv("XDG_CONFIG_HOME", "/tmp/host-xdg")
	t.Setenv("DBUS_SESSION_BUS_ADDRESS", "unix:path=/tmp/host-dbus")

	tmpDir := t.TempDir()
	mockScript := filepath.Join(tmpDir, "dump-env.sh")
	scriptBody := "#!/bin/sh\necho \"HTTPS_PROXY=$HTTPS_PROXY XDG=$XDG_CONFIG_HOME DBUS=$DBUS_SESSION_BUS_ADDRESS\"\nexit 0\n"
	if err := os.WriteFile(mockScript, []byte(scriptBody), 0o755); err != nil {
		t.Fatalf("write script failed: %v", err)
	}

	mgr := NewLoginSessionManager()
	mgr.SetCommandOverride("/bin/sh", mockScript)
	snap, err := mgr.Start(LoginStartRequest{
		Provider: "codex",
		SlotID:   "direct-test",
		HomeDir:  filepath.Join(tmpDir, "home"),
		ProxyURL: "direct",
	})
	if err != nil {
		t.Fatalf("Start failed: %v", err)
	}
	if !strings.Contains(snap.Output, "HTTPS_PROXY= XDG= DBUS=") {
		t.Fatalf("expected direct proxy_url and host XDG/DBUS stripped, got output: %q", snap.Output)
	}
}

func TestLoginSessionCodexDeviceAuthAndClaudeAuthLoginArgs(t *testing.T) {
	tmpDir := t.TempDir()
	echoArgs := filepath.Join(tmpDir, "echo-args.sh")
	scriptBody := "#!/bin/sh\necho \"ARGS=$*\"\necho \"Open https://auth.openai.com/codex/device\"\nexit 0\n"
	if err := os.WriteFile(echoArgs, []byte(scriptBody), 0o755); err != nil {
		t.Fatalf("write script failed: %v", err)
	}

	mgr := NewLoginSessionManager()

	// Codex device_auth 应调用 codex login --device-auth
	snapCodex, err := mgr.Start(LoginStartRequest{
		Provider:   "codex",
		SlotID:     "codex-dev",
		HomeDir:    filepath.Join(tmpDir, "codex-home"),
		CLIBinary:  echoArgs,
		DeviceAuth: true,
	})
	if err != nil {
		t.Fatalf("codex device_auth start failed: %v", err)
	}
	if !strings.Contains(snapCodex.Output, "ARGS=login --device-auth") {
		t.Fatalf("expected codex login --device-auth args, got: %q", snapCodex.Output)
	}
	if snapCodex.OAuthURL != "https://auth.openai.com/codex/device" {
		t.Fatalf("expected openai device oauth url extracted, got: %q", snapCodex.OAuthURL)
	}

	// Claude cli_login 应调用 claude auth login
	snapClaude, err := mgr.Start(LoginStartRequest{
		Provider:  "claude",
		SlotID:    "claude-dev",
		HomeDir:   filepath.Join(tmpDir, "claude-home"),
		CLIBinary: echoArgs,
	})
	if err != nil {
		t.Fatalf("claude cli_login start failed: %v", err)
	}
	if !strings.Contains(snapClaude.Output, "ARGS=auth login") {
		t.Fatalf("expected claude auth login args, got: %q", snapClaude.Output)
	}
}

func TestLoginSessionAuthErrorDetectionAndReset(t *testing.T) {
	sess := &loginSession{
		provider: "antigravity",
		status:   "RUNNING",
		isPTY:    true,
		readyCh:  make(chan struct{}),
	}
	sess.mu.Lock()
	sess.inputSubmitted = true
	sess.mu.Unlock()

	_, _ = sess.Write([]byte("Error exchanging authorization code: invalid_grant\r\nPlease try again:\r\n"))
	snapErr := sess.snapshot()
	if snapErr.AuthError == "" {
		t.Fatalf("expected AuthError populated on invalid_grant after input submission")
	}

	// 重试输入新授权码应清理旧 AuthError 与缓冲，收到就绪信号后触发退出并保持无 AuthError
	sess.mu.Lock()
	sess.authErr = ""
	sess.afterInputBuf.Reset()
	sess.mu.Unlock()

	_, _ = sess.Write([]byte("Signed in! Type a message or /help for commands\r\n"))
	snapOK := sess.snapshot()
	if snapOK.AuthError != "" {
		t.Fatalf("expected AuthError cleared on ready signal, got %q", snapOK.AuthError)
	}
}

func TestLoginSessionAgyOnboardingScreenCompletesAndTerminatesStubbornPTY(t *testing.T) {
	tmpDir := t.TempDir()
	slotHome := filepath.Join(tmpDir, "agy-home")
	mockAgy := filepath.Join(tmpDir, "mock-agy-onboarding.sh")
	scriptBody := `#!/bin/sh
echo "Open https://accounts.google.com/o/oauth2/auth?client_id=test&state=xyz"
IFS= read -r code
echo "Welcome to Antigravity CLI!"
echo "Choose your color scheme:"
echo "  > terminal"
while :; do
  sleep 1
done
`
	if err := os.WriteFile(mockAgy, []byte(scriptBody), 0o755); err != nil {
		t.Fatalf("write mock agy script failed: %v", err)
	}

	mgr := NewLoginSessionManager()
	defer mgr.CloseAll()

	snap, err := mgr.Start(LoginStartRequest{
		Provider:  "antigravity",
		SlotID:    "agy-onboard",
		HomeDir:   slotHome,
		CLIBinary: mockAgy,
	})
	if err != nil {
		t.Fatalf("Start failed: %v", err)
	}
	if !strings.HasPrefix(snap.OAuthURL, "https://accounts.google.com/") {
		t.Fatalf("expected google oauth url, got %q", snap.OAuthURL)
	}

	if _, err := mgr.SendInput(snap.SessionID, "4/0AfMockAuthCode"); err != nil {
		t.Fatalf("SendInput failed: %v", err)
	}

	deadline := time.Now().Add(4 * time.Second)
	for time.Now().Before(deadline) {
		cur, ok := mgr.Get(snap.SessionID)
		if !ok {
			t.Fatalf("session disappeared")
		}
		if cur.Status == "SUCCEEDED" {
			return
		}
		if cur.Status == "FAILED" || cur.Status == "CANCELED" {
			t.Fatalf("unexpected terminal status %s (err=%q auth_err=%q)", cur.Status, cur.Error, cur.AuthError)
		}
		time.Sleep(50 * time.Millisecond)
	}
	cur, _ := mgr.Get(snap.SessionID)
	t.Fatalf("expected session to reach SUCCEEDED after onboarding screen, still %s (output=%q)", cur.Status, cur.Output)
}

func TestLoginSessionAgyTokenFileWatcherCompletesSession(t *testing.T) {
	tmpDir := t.TempDir()
	slotHome := filepath.Join(tmpDir, "agy-token-watch")
	mockAgy := filepath.Join(tmpDir, "mock-agy-token-only.sh")
	scriptBody := `#!/bin/sh
echo "Open https://accounts.google.com/o/oauth2/auth?client_id=test&state=tok"
IFS= read -r code
mkdir -p "$HOME/.gemini/antigravity-cli"
cat > "$HOME/.gemini/antigravity-cli/antigravity-oauth-token" <<'EOF'
{"token":{"access_token":"at-new","refresh_token":"1//rt-new"},"auth_method":"consumer"}
EOF
echo "Custom unrecognized TUI banner"
while :; do
  sleep 1
done
`
	if err := os.WriteFile(mockAgy, []byte(scriptBody), 0o755); err != nil {
		t.Fatalf("write mock agy script failed: %v", err)
	}

	mgr := NewLoginSessionManager()
	defer mgr.CloseAll()

	snap, err := mgr.Start(LoginStartRequest{
		Provider:  "antigravity",
		SlotID:    "agy-watch",
		HomeDir:   slotHome,
		CLIBinary: mockAgy,
	})
	if err != nil {
		t.Fatalf("Start failed: %v", err)
	}

	if _, err := mgr.SendInput(snap.SessionID, "4/0AfMockAuthCode"); err != nil {
		t.Fatalf("SendInput failed: %v", err)
	}

	deadline := time.Now().Add(4 * time.Second)
	for time.Now().Before(deadline) {
		cur, ok := mgr.Get(snap.SessionID)
		if !ok {
			t.Fatalf("session disappeared")
		}
		if cur.Status == "SUCCEEDED" {
			return
		}
		if cur.Status == "FAILED" || cur.Status == "CANCELED" {
			t.Fatalf("unexpected terminal status %s (err=%q auth_err=%q)", cur.Status, cur.Error, cur.AuthError)
		}
		time.Sleep(50 * time.Millisecond)
	}
	cur, _ := mgr.Get(snap.SessionID)
	t.Fatalf("expected token watcher to mark session SUCCEEDED, still %s (output=%q)", cur.Status, cur.Output)
}

func TestLoginSessionAgyLoginNoBrowserPlanPromptAndUnifiedToken(t *testing.T) {
	tmpDir := t.TempDir()
	slotHome := filepath.Join(tmpDir, "agy-unified-login")

	// 1. readAgyTokenSignature 识别 antigravity-oauth-token-unified
	agyDir := filepath.Join(slotHome, ".gemini", "antigravity-cli")
	if err := os.MkdirAll(agyDir, 0o700); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(agyDir, "antigravity-oauth-token-unified"), []byte(`{"token":{"refresh_token":"1//rt-uni"},"id_token_email":"u@gmail.com","unified":true}`), 0o600); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(agyDir, "antigravity-oauth-token-unified-session"), []byte("1\n"), 0o600); err != nil {
		t.Fatal(err)
	}
	if sig := readAgyTokenSignature(slotHome); !strings.HasPrefix(sig, "antigravity-oauth-token-unified:") {
		t.Fatalf("expected unified token signature, got %q", sig)
	}

	// 2. agy login --no-browser 输出与多计划交互提示解析（不提前误杀子进程）
	sess := &loginSession{
		provider:       "antigravity",
		status:         "RUNNING",
		agyLoginSubcmd: true,
		readyCh:        make(chan struct{}),
	}
	_, _ = sess.Write([]byte("Open this URL in a browser to sign in with Google:\n\n  https://accounts.google.com/o/oauth2/auth?client_id=test&state=uni\n\nPaste the authorization code (or full callback URL) and press Enter:\n"))
	snapURL := sess.snapshot()
	if snapURL.OAuthURL != "https://accounts.google.com/o/oauth2/auth?client_id=test&state=uni" {
		t.Fatalf("unexpected oauth url: %q", snapURL.OAuthURL)
	}

	sess.mu.Lock()
	sess.inputSubmitted = true
	sess.mu.Unlock()

	_, _ = sess.Write([]byte("Select a plan for u@gmail.com:\n  1. Personal\n  2. Business\nEnter plan number (1-2, or q to cancel): "))
	snapPlan := sess.snapshot()
	if !snapPlan.NeedsInput || snapPlan.InputPrompt == "" || sess.loginVerified {
		t.Fatalf("expected NeedsInput=true and loginVerified=false during plan prompt, got %+v verified=%v", snapPlan, sess.loginVerified)
	}

	_, _ = sess.Write([]byte("Signed in as u@gmail.com (Personal).\n"))
	snapDone := sess.snapshot()
	if snapDone.NeedsInput || snapDone.AuthError != "" || !sess.loginVerified {
		t.Fatalf("expected NeedsInput cleared and loginVerified=true after Signed in, got %+v verified=%v", snapDone, sess.loginVerified)
	}
}

