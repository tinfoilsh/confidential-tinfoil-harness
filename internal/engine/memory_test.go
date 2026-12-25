package engine

import (
	"strings"
	"testing"
)

// /proc/meminfo gives kibibytes, and a kernel without MemAvailable must not
// read as having no memory left, which would refuse every turn.
func TestMeminfoIsReadInBytesAndNeedsMemAvailable(t *testing.T) {
	available, total, err := readMeminfo(strings.NewReader("MemTotal:       65536000 kB\nMemFree:         1024000 kB\nMemAvailable:   32768000 kB\nBuffers:          102400 kB\n"))
	if err != nil || available != 32768000*1024 || total != 65536000*1024 {
		t.Fatalf("read %d of %d bytes available (%v)", available, total, err)
	}
	if _, _, err := readMeminfo(strings.NewReader("MemTotal:       65536000 kB\nMemFree:         1024000 kB\n")); err == nil {
		t.Fatal("meminfo without MemAvailable was read")
	}
}

func TestTightenWithCgroupRespectsStricterContainerLimit(t *testing.T) {
	const (
		hostTotal   = 64 << 30
		cgroupLimit = 48 << 30
	)
	avail, total := tightenWithCgroup(14<<30, hostTotal, "51539607552\n", "47244640256\n")
	if avail != 4<<30 || total != cgroupLimit {
		t.Fatalf("cgroup tighter: got %d of %d, want %d of %d", avail, total, uint64(4<<30), uint64(cgroupLimit))
	}
	eng := &Engine{Memory: func() (uint64, uint64, error) { return avail, total, nil }}
	if !eng.lowOnMemory() {
		t.Fatal("expected lowOnMemory when cgroup has 4 GiB left of 48 GiB")
	}

	avail, total = tightenWithCgroup(5<<30, hostTotal, "51539607552\n", "10737418240\n")
	if avail != 5<<30 || total != hostTotal {
		t.Fatalf("host tighter: got %d of %d, want %d of %d", avail, total, uint64(5<<30), uint64(hostTotal))
	}
	if !eng.lowOnMemory() {
		t.Fatal("expected lowOnMemory when host has 5 GiB left of 64 GiB")
	}

	avail, total = tightenWithCgroup(14<<30, hostTotal, "max\n", "10737418240\n")
	if avail != 14<<30 || total != hostTotal {
		t.Fatalf("unlimited cgroup altered readings: %d of %d", avail, total)
	}
}
