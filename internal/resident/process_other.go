//go:build !windows

package resident

import (
	"errors"
	"os"
	"os/exec"
	"runtime"
	"syscall"
)

type procHandle struct{}

func configureResidentProcess(cmd *exec.Cmd) {
	cmd.SysProcAttr = &syscall.SysProcAttr{Setpgid: true}
}

func attachResidentProcess(*exec.Cmd) procHandle {
	return procHandle{}
}

func terminateResidentProcess(cmd *exec.Cmd, _ procHandle) {
	if cmd == nil || cmd.Process == nil {
		return
	}
	err := syscall.Kill(-cmd.Process.Pid, syscall.SIGKILL)
	if err != nil && !errors.Is(err, syscall.ESRCH) {
		_ = cmd.Process.Kill()
	}
}

func releaseResidentProcess(procHandle) {}

func needsNoSandboxFlag() bool {
	return runtime.GOOS == "linux" && os.Geteuid() == 0
}
