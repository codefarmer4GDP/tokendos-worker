//go:build !linux && !darwin

package admin

import (
	"errors"
	"os"
	"os/exec"
)

func openPTY(rows, cols uint16) (*os.File, *os.File, error) {
	return nil, nil, errors.New("当前平台暂不支持 PTY 伪终端")
}

func attachPTY(cmd *exec.Cmd, slave *os.File) {}

func signalLoginProcess(cmd *exec.Cmd, forceKill bool) {
	if cmd == nil || cmd.Process == nil {
		return
	}
	if forceKill {
		_ = cmd.Process.Kill()
		return
	}
	_ = cmd.Process.Signal(os.Interrupt)
}
