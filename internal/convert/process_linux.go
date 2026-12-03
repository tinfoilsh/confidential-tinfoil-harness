package convert

import "syscall"

// converterProcess has the kernel kill the converter if the harness dies
// first, so no conversion outlives the harness that asked for it.
func converterProcess() *syscall.SysProcAttr {
	return &syscall.SysProcAttr{Pdeathsig: syscall.SIGKILL}
}
