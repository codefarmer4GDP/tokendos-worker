//go:build !unix

package discovery

import "os/exec"

func configureQuotaCmdProcessGroup(cmd *exec.Cmd) {}
