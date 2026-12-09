package main

import "syscall"

// confine holds the process to hardMemoryBytes of data and cpuSeconds of CPU.
// The data limit counts the memory the runtime maps for use; an address-space
// limit would also count the address space the runtime reserves on start,
// which no limit near a photo's needs leaves room for. The runtime ignores
// SIGXCPU, so the CPU limit's soft and hard values are the same, at which the
// kernel sends SIGKILL.
func confine() error {
	if err := syscall.Setrlimit(syscall.RLIMIT_DATA, &syscall.Rlimit{Cur: hardMemoryBytes, Max: hardMemoryBytes}); err != nil {
		return err
	}
	return syscall.Setrlimit(syscall.RLIMIT_CPU, &syscall.Rlimit{Cur: cpuSeconds, Max: cpuSeconds})
}
