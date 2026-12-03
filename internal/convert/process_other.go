//go:build !linux

package convert

import "syscall"

// converterProcess is the converter's process as any child's elsewhere: only
// Linux, where the harness runs, kills a child whose parent died.
func converterProcess() *syscall.SysProcAttr { return nil }
