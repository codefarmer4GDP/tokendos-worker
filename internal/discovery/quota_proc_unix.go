//go:build unix

package discovery

import (
	"os/exec"
	"syscall"
)

// configureQuotaCmdProcessGroup 将短时配额查询子进程放入独立进程组，
// 避免超时取消时只杀父进程而遗留 agy 派生出的 language server 等孤儿子进程。
func configureQuotaCmdProcessGroup(cmd *exec.Cmd) {
	if cmd == nil {
		return
	}
	cmd.SysProcAttr = &syscall.SysProcAttr{Setpgid: true}
	cmd.Cancel = func() error {
		if cmd.Process != nil && cmd.Process.Pid > 0 {
			if err := syscall.Kill(-cmd.Process.Pid, syscall.SIGKILL); err == nil {
				return nil
			}
			return cmd.Process.Kill()
		}
		return nil
	}
}
