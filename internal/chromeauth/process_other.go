//go:build !windows

package chromeauth

import (
	"errors"
	"os/exec"
	"syscall"
)

type isolatedProcHandle struct{}

func configureIsolatedProcess(cmd *exec.Cmd) {
	cmd.SysProcAttr = &syscall.SysProcAttr{Setpgid: true}
}

func attachIsolatedProcess(*exec.Cmd) (isolatedProcHandle, error) {
	return isolatedProcHandle{}, nil
}

func terminateIsolatedProcess(cmd *exec.Cmd, _ isolatedProcHandle) {
	if cmd == nil || cmd.Process == nil {
		return
	}
	err := syscall.Kill(-cmd.Process.Pid, syscall.SIGKILL)
	if err != nil && !errors.Is(err, syscall.ESRCH) {
		_ = cmd.Process.Kill()
	}
}

func releaseIsolatedProcess(isolatedProcHandle) {}
