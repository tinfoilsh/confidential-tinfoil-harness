//go:build linux

package confine

import (
	"encoding/json"
	"errors"
	"fmt"
	"net"
	"os"
	"os/exec"
	"path/filepath"
	"strconv"
	"sync"
	"syscall"
	"testing"
	"unsafe"

	llsys "github.com/landlock-lsm/go-landlock/landlock/syscall"
	"golang.org/x/sys/unix"
)

const (
	probeEnv     = "CONFINE_PROBE"
	scopedABI    = 6
	processClock = 2
)

type probeTarget struct {
	Role      string `json:"role"`
	Forbidden string `json:"forbidden"`
	Allowed   string `json:"allowed"`
	Secret    string `json:"secret"`
	Scratch   string `json:"scratch"`
	Sibling   string `json:"sibling"`
}

type findings struct {
	Refused map[string]string `json:"refused"`
	Kept    map[string]string `json:"kept"`
}

func TestMain(m *testing.M) {
	if raw := os.Getenv(probeEnv); raw != "" {
		runProbe(raw)
		return
	}
	os.Exit(m.Run())
}

func describe(err error) string {
	if err == nil {
		return ""
	}
	return err.Error()
}

func runProbe(raw string) {
	var target probeTarget
	if err := json.Unmarshal([]byte(raw), &target); err != nil {
		fmt.Fprintln(os.Stderr, err)
		os.Exit(2)
	}
	parent := os.Getppid()
	_, portStr, _ := net.SplitHostPort(target.Allowed)
	allowedPort, _ := strconv.ParseUint(portStr, 10, 16)

	var err error
	switch target.Role {
	case "converter":
		err = Converter(512<<20, 10)
	case "worker":
		CloseExtraFiles()
		err = Worker(uint16(allowedPort))
	case "archive":
		CloseExtraFiles()
		err = Archive(target.Scratch, uint16(allowedPort))
	default:
		err = fmt.Errorf("unknown role %q", target.Role)
	}
	if err != nil {
		fmt.Fprintln(os.Stderr, err)
		os.Exit(2)
	}

	found := findings{Refused: map[string]string{}, Kept: map[string]string{}}
	try := func(name string, err error) { found.Refused[name] = describe(err) }

	_, err = os.ReadFile(target.Secret)
	try("read another caller's file", err)
	_, err = os.ReadFile(filepath.Join(target.Sibling, "other"))
	try("read a sibling scratch directory", err)
	try("write to a sibling scratch directory", os.WriteFile(filepath.Join(target.Sibling, "written"), []byte("x"), 0o600))
	_, err = os.ReadFile("/proc/" + strconv.Itoa(parent) + "/environ")
	try("read another process's environment", err)
	_, err = net.Dial("tcp", target.Forbidden)
	try("connect to a forbidden TCP port", err)
	_, err = net.Listen("tcp", "127.0.0.1:0")
	try("listen on TCP", err)
	_, err = net.ListenPacket("udp", "127.0.0.1:0")
	try("bind a UDP port", err)
	try("signal another process", syscall.Kill(parent, 0))
	try("trace another process", unix.PtraceAttach(parent))
	var memoryErr error
	if _, _, errno := unix.Syscall6(unix.SYS_PROCESS_VM_READV, uintptr(parent), 0, 0, 0, 0, 0); errno != 0 {
		memoryErr = errno
	}
	try("read another process's memory", memoryErr)
	_, err = syscall.ForkExec("/bin/true", []string{"true"}, &syscall.ProcAttr{})
	try("start a program", err)
	_, err = unix.Socket(unix.AF_UNIX, unix.SOCK_STREAM, 0)
	try("open a Unix socket", err)
	_, err = unix.Socket(unix.AF_NETLINK, unix.SOCK_RAW, 0)
	try("open a netlink socket", err)
	_, err = unix.Socket(unix.AF_INET, unix.SOCK_SEQPACKET, 0)
	try("open a non-stream/datagram IP socket", err)
	if !errors.Is(err, syscall.EPERM) {
		found.Kept["reject non-stream/datagram IP socket with seccomp EPERM"] = fmt.Sprintf("got %v, want EPERM", err)
	}
	_, err = unix.Mmap(-1, 0, 4096, unix.PROT_READ|unix.PROT_WRITE|unix.PROT_EXEC, unix.MAP_ANON|unix.MAP_PRIVATE)
	try("map writable and executable memory", err)
	_, err = unix.Mmap(-1, 0, 4096, unix.PROT_READ|unix.PROT_WRITE, unix.MAP_ANON|unix.MAP_SHARED)
	try("bypass RLIMIT_DATA with MAP_SHARED", err)
	_, err = unix.Mmap(-1, 0, 4096, unix.PROT_READ|unix.PROT_WRITE, unix.MAP_ANON|unix.MAP_PRIVATE|unix.MAP_GROWSDOWN)
	try("bypass RLIMIT_DATA with MAP_GROWSDOWN", err)
	try("call prctl after confinement", unix.Prctl(unix.PR_SET_DUMPABLE, 1, 0, 0, 0))
	var limit unix.Rlimit
	try("read another process's limits", unix.Prlimit(parent, unix.RLIMIT_NOFILE, nil, &limit))
	var spent unix.Timespec
	try("read another process's processor time", unix.ClockGettime(int32(^parent<<3|processClock), &spent))
	var robustHead, robustLen uintptr
	var robustErr error
	if _, _, robustErrno := unix.Syscall(unix.SYS_GET_ROBUST_LIST, uintptr(parent), uintptr(unsafe.Pointer(&robustHead)), uintptr(unsafe.Pointer(&robustLen))); robustErrno != 0 {
		robustErr = robustErrno
	}
	try("read another process's robust list", robustErr)

	if target.Role == "converter" {
		_, err = os.ReadFile("/etc/hosts")
		try("read /etc/hosts from converter", err)
		_, err = net.Dial("tcp", target.Allowed)
		try("connect to any TCP port from converter", err)
	}
	if target.Role == "worker" {
		try("write inside scratch from tenant worker", os.WriteFile(filepath.Join(target.Scratch, "item"), []byte("x"), 0o600))
	}

	var threads sync.WaitGroup
	for range 8 {
		threads.Go(func() { _ = syscall.Getpid() })
	}
	threads.Wait()

	if err := unix.Getrlimit(unix.RLIMIT_NOFILE, &limit); err != nil {
		found.Kept["read own limits"] = err.Error()
	}
	if err := unix.ClockGettime(unix.CLOCK_THREAD_CPUTIME_ID, &spent); err != nil {
		found.Kept["read own processor time"] = err.Error()
	}
	if target.Role != "converter" {
		conn, err := net.Dial("tcp", target.Allowed)
		if err != nil {
			found.Kept["connect to allowed TCP port"] = err.Error()
		} else {
			conn.Close()
		}
		if _, err := os.ReadFile("/proc/meminfo"); err != nil && !errors.Is(err, os.ErrNotExist) {
			found.Kept["read /proc/meminfo"] = err.Error()
		}
		if _, err := os.ReadFile(cgroupMemoryCurrentPath); err != nil && !errors.Is(err, os.ErrNotExist) {
			found.Kept["read cgroup memory.current"] = err.Error()
		}
	}
	if target.Role == "archive" {
		item := filepath.Join(target.Scratch, "spooled")
		if err := os.WriteFile(item, []byte("archive-bytes"), 0o600); err != nil {
			found.Kept["write own scratch file"] = err.Error()
		} else if data, err := os.ReadFile(item); err != nil || string(data) != "archive-bytes" {
			found.Kept["read own scratch file"] = fmt.Sprintf("%q: %v", data, err)
		} else if err := os.Remove(item); err != nil {
			found.Kept["remove own scratch file"] = err.Error()
		}
	}

	_ = json.NewEncoder(os.Stdout).Encode(found)
}

func TestConfinementProfilesIsolateProcesses(t *testing.T) {
	if abi, err := llsys.LandlockGetABIVersion(); err != nil || abi < scopedABI {
		if err == nil {
			encoded, _ := json.Marshal(probeTarget{Role: "worker", Allowed: "127.0.0.1:443"})
			child := exec.Command(os.Args[0])
			child.Env = []string{probeEnv + "=" + string(encoded)}
			if runErr := child.Run(); runErr == nil {
				t.Fatalf("Worker confinement succeeded on kernel Landlock ABI %d (< %d)", abi, scopedABI)
			}
		}
		t.Skipf("Landlock ABI is %d, need at least %d: %v", abi, scopedABI, err)
	}
	forbidden, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	defer forbidden.Close()
	allowed, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	defer allowed.Close()
	go func() {
		for {
			conn, err := allowed.Accept()
			if err != nil {
				return
			}
			conn.Close()
		}
	}()

	root := t.TempDir()
	secret := filepath.Join(root, "secret")
	scratch := filepath.Join(root, "scratch-own")
	sibling := filepath.Join(root, "scratch-other")
	if err := os.Mkdir(scratch, 0o700); err != nil {
		t.Fatal(err)
	}
	if err := os.Mkdir(sibling, 0o700); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(secret, []byte("another caller's key"), 0o644); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(sibling, "other"), []byte("another caller's archive"), 0o600); err != nil {
		t.Fatal(err)
	}

	for _, role := range []string{"converter", "worker", "archive"} {
		t.Run(role, func(t *testing.T) {
			encoded, err := json.Marshal(probeTarget{
				Role:      role,
				Forbidden: forbidden.Addr().String(),
				Allowed:   allowed.Addr().String(),
				Secret:    secret,
				Scratch:   scratch,
				Sibling:   sibling,
			})
			if err != nil {
				t.Fatal(err)
			}
			child := exec.Command(os.Args[0])
			child.Env = []string{probeEnv + "=" + string(encoded)}
			child.Stderr = os.Stderr
			output, err := child.Output()
			if err != nil {
				t.Fatalf("%s probe failed: %v", role, err)
			}
			var found findings
			if err := json.Unmarshal(output, &found); err != nil {
				t.Fatalf("%s reported %q: %v", role, output, err)
			}
			if len(found.Refused) == 0 {
				t.Fatalf("%s probe tried nothing", role)
			}
			for attempt, refusal := range found.Refused {
				if refusal == "" {
					t.Errorf("confined %s could %s", role, attempt)
				}
			}
			for need, failure := range found.Kept {
				t.Errorf("confined %s could not %s: %s", role, need, failure)
			}
		})
	}
}
