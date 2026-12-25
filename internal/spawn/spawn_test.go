package spawn

import (
	"encoding/json"
	"errors"
	"os"
	"path/filepath"
	"strconv"
	"strings"
	"sync"
	"syscall"
	"testing"
	"time"
)

const (
	testWorkerArg  = "spawn-test-worker"
	testArchiveArg = "spawn-test-archive"
	testCleanupArg = "spawn-test-cleanup"
	testWait       = 10 * time.Second
)

type workerReport struct {
	Pid     int    `json:"pid"`
	Uid     int    `json:"uid"`
	Gid     int    `json:"gid"`
	Groups  []int  `json:"groups"`
	Scratch string `json:"scratch,omitempty"`
}

func TestMain(m *testing.M) {
	if len(os.Args) >= 2 {
		switch os.Args[1] {
		case testWorkerArg:
			os.Exit(runTestChild(""))
		case testArchiveArg:
			if len(os.Args) != 3 {
				os.Exit(2)
			}
			os.Exit(runTestChild(os.Args[2]))
		case testCleanupArg:
			if len(os.Args) != 3 || CleanScratch(os.Args[2]) != nil {
				os.Exit(2)
			}
			os.Exit(0)
		}
	}
	os.Exit(m.Run())
}

func runTestChild(scratch string) int {
	link, err := OpenPacketConn(os.NewFile(3, "link"))
	if err != nil {
		return 2
	}
	defer link.Close()
	helper, err := OpenPacketConn(os.NewFile(4, "helper"))
	if err != nil {
		return 2
	}
	defer helper.Close()

	if scratch != "" {
		if err := os.Mkdir(scratch, 0o700); err != nil {
			return 3
		}
		if err := os.WriteFile(filepath.Join(scratch, "data"), []byte("secret"), 0o600); err != nil {
			return 4
		}
	}
	groups, _ := os.Getgroups()
	body, _ := json.Marshal(workerReport{
		Pid:     os.Getpid(),
		Uid:     os.Getuid(),
		Gid:     os.Getgid(),
		Groups:  groups,
		Scratch: scratch,
	})
	if err := link.Send(1, body); err != nil {
		return 2
	}
	for {
		_, payload, _, err := link.Receive()
		if err != nil {
			select {}
		}
		msg := string(payload)
		switch {
		case msg == "exit":
			return 0
		case strings.HasPrefix(msg, "signal "):
			pid, _ := strconv.Atoi(strings.TrimPrefix(msg, "signal "))
			res := "delivered"
			if err := syscall.Kill(pid, 0); err != nil {
				res = err.Error()
			}
			_ = link.Send(2, []byte(res))
		}
	}
}

func startTestSpawner(t *testing.T, identities bool, scratchRoot string) *Client {
	t.Helper()
	self, err := os.Executable()
	if err != nil {
		t.Fatal(err)
	}
	if identities {
		// go test places its compiled binary under a 0700 /tmp/go-build* dir that
		// unprivileged worker UIDs cannot traverse without CAP_DAC_OVERRIDE.
		exeBytes, err := os.ReadFile(self)
		if err != nil {
			t.Fatal(err)
		}
		sharedExe, err := os.CreateTemp("/tmp", "spawn-test-bin-*")
		if err != nil {
			t.Fatal(err)
		}
		self = sharedExe.Name()
		t.Cleanup(func() { _ = os.Remove(self) })
		if _, err := sharedExe.Write(exeBytes); err != nil {
			sharedExe.Close()
			t.Fatal(err)
		}
		if err := sharedExe.Chmod(0o755); err != nil {
			sharedExe.Close()
			t.Fatal(err)
		}
		if err := sharedExe.Close(); err != nil {
			t.Fatal(err)
		}
	}
	spawnerFile, clientFile, err := RawPair()
	if err != nil {
		t.Fatal(err)
	}
	done := make(chan error, 1)
	go func() {
		done <- Serve(spawnerFile, Commands{
			Self:        self,
			WorkerArg:   testWorkerArg,
			ArchiveArg:  testArchiveArg,
			CleanupArg:  testCleanupArg,
			ScratchRoot: scratchRoot,
		}, identities)
	}()
	client, err := NewClient(clientFile)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() {
		client.Close()
		select {
		case err := <-done:
			if err != nil {
				t.Errorf("spawner ended with %v", err)
			}
		case <-time.After(testWait):
			t.Error("spawner did not stop after client closed")
		}
	})
	return client
}

func alive(pid int) bool {
	err := syscall.Kill(pid, 0)
	return err == nil || errors.Is(err, syscall.EPERM)
}

func TestPacketConnPreservesDescriptorBoundariesUnderConcurrency(t *testing.T) {
	near, farFile, err := SocketPair()
	if err != nil {
		t.Fatal(err)
	}
	defer near.Close()
	far, err := OpenPacketConn(farFile)
	if err != nil {
		t.Fatal(err)
	}
	defer far.Close()

	const total = 24
	var wg sync.WaitGroup
	for i := range total {
		wg.Go(func() {
			r, w, err := os.Pipe()
			if err != nil {
				t.Error(err)
				return
			}
			defer r.Close()
			tag := strconv.Itoa(i)
			if err := near.Send(7, []byte(tag), w); err != nil {
				w.Close()
				t.Error(err)
				return
			}
			w.Close()
			buf := make([]byte, 32)
			n, err := r.Read(buf)
			if err != nil || string(buf[:n]) != "ack-"+tag {
				t.Errorf("pipe %s read %q: %v", tag, buf[:n], err)
			}
		})
	}
	for range total {
		kind, payload, files, err := far.Receive()
		if err != nil || kind != 7 || len(files) != 1 {
			t.Fatalf("received kind %d len(files)=%d: %v", kind, len(files), err)
		}
		_, writeErr := files[0].WriteString("ack-" + string(payload))
		files[0].Close()
		if writeErr != nil {
			t.Fatal(writeErr)
		}
	}
	wg.Wait()
}

func TestSpawnerStartsAndStopsWorkersAndCleansArchiveScratch(t *testing.T) {
	scratchRoot := t.TempDir()
	client := startTestSpawner(t, false, scratchRoot)

	linkNear, linkFar, err := SocketPair()
	if err != nil {
		t.Fatal(err)
	}
	defer linkNear.Close()
	helperNear, helperFar, err := SocketPair()
	if err != nil {
		t.Fatal(err)
	}
	defer helperNear.Close()

	scratchName := ScratchPrefix + "job1"
	proc, err := client.StartArchive(scratchName, linkFar, helperFar)
	linkFar.Close()
	helperFar.Close()
	if err != nil {
		t.Fatal(err)
	}
	_, payload, _, err := linkNear.Receive()
	if err != nil {
		t.Fatal(err)
	}
	var report workerReport
	if err := json.Unmarshal(payload, &report); err != nil {
		t.Fatal(err)
	}
	scratchPath := filepath.Join(scratchRoot, scratchName)
	if _, err := os.Stat(filepath.Join(scratchPath, "data")); err != nil {
		t.Fatalf("archive worker did not populate scratch directory: %v", err)
	}

	proc.Stop()
	select {
	case <-proc.Gone:
	case <-time.After(testWait):
		t.Fatal("archive worker did not stop")
	}
	if alive(report.Pid) {
		t.Fatalf("process %d still alive after Stop", report.Pid)
	}
	if _, err := os.Stat(scratchPath); !errors.Is(err, os.ErrNotExist) {
		t.Fatalf("scratch directory %s remained after worker exit: %v", scratchPath, err)
	}

	// A rejected or failed spawn must close the lease immediately so the caller
	// receives an error rather than waiting forever for a PID.
	badLinkNear, badLinkFar, err := SocketPair()
	if err != nil {
		t.Fatal(err)
	}
	defer badLinkNear.Close()
	badHelperNear, badHelperFar, err := SocketPair()
	if err != nil {
		t.Fatal(err)
	}
	defer badHelperNear.Close()
	_, badErr := client.StartArchive("../escape", badLinkFar, badHelperFar)
	badLinkFar.Close()
	badHelperFar.Close()
	if badErr == nil {
		t.Fatal("expected StartArchive to reject traversal scratch name")
	}
}

func TestUniqueWorkerIDsIsolateProcessesAndCleanOwnedScratch(t *testing.T) {
	if err := Check(65532, 65532); err != nil {
		t.Skipf("not running as capability-restricted spawner: %v", err)
	}
	// Make a world-writable sticky scratch root like /tmp in the enclave.
	scratchRoot, err := os.MkdirTemp("/tmp", "spawn-sticky-")
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = os.RemoveAll(scratchRoot) })
	if err := os.Chmod(scratchRoot, 0o1777|os.ModeSticky); err != nil {
		t.Fatal(err)
	}

	client := startTestSpawner(t, true, scratchRoot)

	startOne := func(archiveName string) (*Process, *PacketConn, workerReport) {
		linkNear, linkFar, err := SocketPair()
		if err != nil {
			t.Fatal(err)
		}
		t.Cleanup(func() { linkNear.Close() })
		helperNear, helperFar, err := SocketPair()
		if err != nil {
			t.Fatal(err)
		}
		t.Cleanup(func() { helperNear.Close() })
		var proc *Process
		if archiveName == "" {
			proc, err = client.StartWorker(linkFar, helperFar)
		} else {
			proc, err = client.StartArchive(archiveName, linkFar, helperFar)
		}
		linkFar.Close()
		helperFar.Close()
		if err != nil {
			t.Fatal(err)
		}
		_, payload, _, err := linkNear.Receive()
		if err != nil {
			t.Fatal(err)
		}
		var r workerReport
		if err := json.Unmarshal(payload, &r); err != nil {
			t.Fatal(err)
		}
		return proc, linkNear, r
	}

	procA, linkA, repA := startOne("")
	t.Cleanup(func() { procA.Stop(); <-procA.Gone })
	procB, _, repB := startOne(ScratchPrefix + "owned")

	for _, r := range []workerReport{repA, repB} {
		if r.Uid < FirstID || r.Uid != r.Gid || len(r.Groups) != 0 {
			t.Fatalf("unexpected worker identity: %+v", r)
		}
	}
	if repA.Uid == repB.Uid {
		t.Fatalf("two workers shared uid %d", repA.Uid)
	}

	if err := linkA.Send(2, []byte("signal "+strconv.Itoa(repB.Pid))); err != nil {
		t.Fatal(err)
	}
	_, sigRes, _, err := linkA.Receive()
	if err != nil || string(sigRes) != syscall.EPERM.Error() {
		t.Fatalf("worker A signaling worker B got %q (%v), want %q", sigRes, err, syscall.EPERM.Error())
	}

	scratchPath := filepath.Join(scratchRoot, ScratchPrefix+"owned")
	procB.Stop()
	select {
	case <-procB.Gone:
	case <-time.After(testWait):
		t.Fatal("worker B did not stop")
	}
	if _, err := os.Stat(scratchPath); !errors.Is(err, os.ErrNotExist) {
		t.Fatalf("unique-uid archive scratch %s was not cleaned up: %v", scratchPath, err)
	}
}
