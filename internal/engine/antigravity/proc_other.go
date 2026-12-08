//go:build !unix

package antigravity

import "os/exec"

func configureAgyCmdProcessGroup(cmd *exec.Cmd) {}

func killAgyCmdProcess(cmd *exec.Cmd) {
	if cmd == nil || cmd.Process == nil {
		return
	}
	_ = cmd.Process.Kill()
}
