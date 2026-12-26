//go:build windows

package chromeauth

import (
	"os/exec"
	"strconv"
	"syscall"
	"unsafe"

	"golang.org/x/sys/windows"
)

type isolatedProcHandle windows.Handle

func configureIsolatedProcess(cmd *exec.Cmd) {
	cmd.SysProcAttr = &syscall.SysProcAttr{
		CreationFlags: windows.CREATE_NEW_PROCESS_GROUP,
	}
}

func attachIsolatedProcess(cmd *exec.Cmd) (isolatedProcHandle, error) {
	if cmd == nil || cmd.Process == nil {
		return 0, nil
	}
	job, err := windows.CreateJobObject(nil, nil)
	if err != nil {
		return 0, nil
	}
	info := windows.JOBOBJECT_EXTENDED_LIMIT_INFORMATION{}
	info.BasicLimitInformation.LimitFlags = windows.JOB_OBJECT_LIMIT_KILL_ON_JOB_CLOSE
	_, _ = windows.SetInformationJobObject(
		job,
		windows.JobObjectExtendedLimitInformation,
		uintptr(unsafe.Pointer(&info)),
		uint32(unsafe.Sizeof(info)),
	)
	proc, err := windows.OpenProcess(windows.PROCESS_SET_QUOTA|windows.PROCESS_TERMINATE, false, uint32(cmd.Process.Pid))
	if err != nil {
		_ = windows.CloseHandle(job)
		return 0, nil
	}
	defer windows.CloseHandle(proc)
	if err := windows.AssignProcessToJobObject(job, proc); err != nil {
		_ = windows.CloseHandle(job)
		return 0, nil
	}
	return isolatedProcHandle(job), nil
}

func terminateIsolatedProcess(cmd *exec.Cmd, handle isolatedProcHandle) {
	if handle != 0 {
		_ = windows.TerminateJobObject(windows.Handle(handle), 1)
		return
	}
	if cmd != nil && cmd.Process != nil {
		_ = exec.Command("taskkill", "/F", "/T", "/PID", strconv.Itoa(cmd.Process.Pid)).Run()
		_ = cmd.Process.Kill()
	}
}

func releaseIsolatedProcess(handle isolatedProcHandle) {
	if handle != 0 {
		_ = windows.CloseHandle(windows.Handle(handle))
	}
}
