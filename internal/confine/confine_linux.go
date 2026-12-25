//go:build linux

package confine

import (
	"fmt"
	"os"
	"strconv"

	"github.com/landlock-lsm/go-landlock/landlock"
	llsys "github.com/landlock-lsm/go-landlock/landlock/syscall"
	"golang.org/x/sys/unix"
)

const (
	// enclaveDir is mounted read-only in every container of a Tinfoil CVM.
	// Its presence requires the kernel's full scoped Landlock ABI.
	enclaveDir         = "/tinfoil"
	enclaveLandlockABI = 6
	minimumLandlockABI = 4

	oomScore = "1000"

	// lastClock is the highest clock id that does not read another process's
	// or thread's processor time.
	lastClock = unix.CLOCK_TAI

	// fcntlSetOwnEx directs descriptor signals to a chosen process or thread.
	fcntlSetOwnEx = 15

	ioctlFIONREAD = 0x541b
	ioctlFIONBIO  = 0x5421
	ioctlFIONCLEX = 0x5450
	ioctlFIOCLEX  = 0x5451
)

// allowedIoctls are the non-device ioctl requests the Go runtime and standard
// library issue on descriptors they already hold.
var allowedIoctls = []uint32{
	unix.TCGETS,
	unix.TIOCGWINSZ,
	ioctlFIONREAD,
	ioctlFIONBIO,
	ioctlFIONCLEX,
	ioctlFIOCLEX,
}

// Undumpable keeps other processes running as the same user from reading this
// process's memory, descriptors and environment through /proc.
func Undumpable() error {
	return unix.Prctl(unix.PR_SET_DUMPABLE, 0, 0, 0, 0)
}

// DieWithParent asks the kernel to send SIGKILL to this process if parent, the
// process that started it, dies. Calling it after a credential change restores
// the signal the kernel clears on setuid.
func DieWithParent(parent int) error {
	if err := unix.Prctl(unix.PR_SET_PDEATHSIG, uintptr(unix.SIGKILL), 0, 0, 0); err != nil {
		return fmt.Errorf("set parent-death signal: %w", err)
	}
	if parent > 0 && os.Getppid() != parent {
		_ = unix.Kill(os.Getpid(), unix.SIGKILL)
	}
	return nil
}

// CloseExtraFiles closes every open descriptor except standard input, standard
// output, standard error, Go's runtime poller descriptors and keep. Call it
// before Landlock closes /proc.
func CloseExtraFiles(keep ...int) {
	kept := map[int]bool{0: true, 1: true, 2: true}
	for _, fd := range keep {
		kept[fd] = true
	}
	entries, err := os.ReadDir("/proc/self/fd")
	if err != nil {
		return
	}
	for _, entry := range entries {
		fd, err := strconv.Atoi(entry.Name())
		if err != nil || kept[fd] {
			continue
		}
		target, err := os.Readlink("/proc/self/fd/" + entry.Name())
		if err != nil || target == "anon_inode:[eventpoll]" || target == "anon_inode:[eventfd]" {
			continue
		}
		_ = unix.Close(fd)
	}
}

// lockSpeculation permanently disables speculative store bypass and indirect
// branch speculation on CPUs that expose the control.
func lockSpeculation() {
	for _, feature := range []uintptr{unix.PR_SPEC_STORE_BYPASS, unix.PR_SPEC_INDIRECT_BRANCH} {
		_ = unix.Prctl(unix.PR_SET_SPECULATION_CTRL, feature, unix.PR_SPEC_FORCE_DISABLE, 0, 0)
	}
}

func setLimit(resource int, value uint64) error {
	var current unix.Rlimit
	if err := unix.Getrlimit(resource, &current); err != nil {
		return fmt.Errorf("read resource limit %d: %w", resource, err)
	}
	if current.Max != unix.RLIM_INFINITY && value > current.Max {
		value = current.Max
	}
	if err := unix.Setrlimit(resource, &unix.Rlimit{Cur: value, Max: value}); err != nil {
		return fmt.Errorf("set resource limit %d: %w", resource, err)
	}
	return nil
}

func prepareProcess(parent int, dataBytes, cpuSeconds, maxFiles, maxThreads uint64) error {
	if err := os.WriteFile("/proc/self/oom_score_adj", []byte(oomScore), 0); err != nil {
		return fmt.Errorf("set oom_score_adj: %w", err)
	}
	if err := DieWithParent(parent); err != nil {
		return err
	}
	if err := Undumpable(); err != nil {
		return fmt.Errorf("make the process undumpable: %w", err)
	}
	lockSpeculation()
	if err := unix.Prctl(unix.PR_SET_MDWE, unix.PR_MDWE_REFUSE_EXEC_GAIN, 0, 0, 0); err != nil {
		return fmt.Errorf("refuse executable memory: %w", err)
	}
	if err := setLimit(unix.RLIMIT_CORE, 0); err != nil {
		return err
	}
	if err := setLimit(unix.RLIMIT_NOFILE, maxFiles); err != nil {
		return err
	}
	if err := setLimit(unix.RLIMIT_DATA, dataBytes); err != nil {
		return err
	}
	if cpuSeconds > 0 {
		if err := setLimit(unix.RLIMIT_CPU, cpuSeconds); err != nil {
			return err
		}
	}
	if os.Getuid() >= FirstWorkerUID && maxThreads > 0 {
		if err := setLimit(unix.RLIMIT_NPROC, maxThreads); err != nil {
			return err
		}
	}
	return nil
}

func requiredLandlockABI() int {
	if _, err := os.Stat(enclaveDir); err == nil {
		return enclaveLandlockABI
	}
	return minimumLandlockABI
}

func applyLandlock(rules ...landlock.Rule) error {
	abi, err := llsys.LandlockGetABIVersion()
	if err != nil {
		return fmt.Errorf("get kernel Landlock ABI: %w", err)
	}
	if required := requiredLandlockABI(); abi < required {
		return fmt.Errorf("kernel Landlock ABI is %d, need at least %d", abi, required)
	}
	if err := landlock.V6.BestEffort().Restrict(rules...); err != nil {
		return fmt.Errorf("apply Landlock: %w", err)
	}
	return nil
}

// Converter confines an image-convert process to standard input and output
// alone, with no filesystem access, no sockets, and hard memory and CPU bounds.
func Converter(dataBytes, cpuSeconds uint64) error {
	parent := os.Getppid()
	CloseExtraFiles()
	if err := prepareProcess(parent, dataBytes, cpuSeconds, ConverterMaxFiles, ConverterMaxThreads); err != nil {
		return err
	}
	if err := applyLandlock(); err != nil {
		return err
	}
	return applySeccomp(false, false)
}

func baseNetworkRules(tcpPorts ...uint16) []landlock.Rule {
	rules := []landlock.Rule{
		landlock.ROFiles("/etc/resolv.conf", "/etc/hosts", "/etc/nsswitch.conf", "/proc/meminfo").IgnoreIfMissing(),
		landlock.RODirs("/etc/ssl/certs").IgnoreIfMissing(),
	}
	seen := map[uint16]bool{}
	for _, port := range tcpPorts {
		if port > 0 && !seen[port] {
			seen[port] = true
			rules = append(rules, landlock.ConnectTCP(port))
		}
	}
	return rules
}

// Archive confines a single-use archive worker to its own isolated scratch
// directory and the TCP ports of the storage services it reaches.
func Archive(scratchDir string, tcpPorts ...uint16) error {
	parent := os.Getppid()
	if err := prepareProcess(parent, ArchiveDataBytes, 0, ArchiveMaxFiles, ArchiveMaxThreads); err != nil {
		return err
	}
	rules := append(baseNetworkRules(tcpPorts...), landlock.RWDirs(scratchDir))
	if err := applyLandlock(rules...); err != nil {
		return err
	}
	return applySeccomp(true, true)
}

// Worker confines a per-caller harness worker: no writable filesystem paths,
// no /tmp or /proc/<pid> visibility, and TCP connections restricted to tcpPorts.
func Worker(tcpPorts ...uint16) error {
	parent := os.Getppid()
	if err := prepareProcess(parent, WorkerDataBytes, 0, WorkerMaxFiles, WorkerMaxThreads); err != nil {
		return err
	}
	if err := applyLandlock(baseNetworkRules(tcpPorts...)...); err != nil {
		return err
	}
	return applySeccomp(true, false)
}
