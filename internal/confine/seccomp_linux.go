//go:build linux && (amd64 || arm64)

package confine

import (
	"fmt"
	"os"
	"runtime"
	"slices"
	"unsafe"

	"golang.org/x/net/bpf"
	"golang.org/x/sys/unix"
)

const (
	seccompNrOffset   = 0
	seccompArchOffset = 4
	seccompArgOffset  = 16

	auditArchX86_64  = 0xc000003e
	auditArchAArch64 = 0xc00000b7
	x32SyscallBit    = 0x40000000

	seccompRetKillProcess = 0x80000000
	seccompRetErrno       = 0x00050000
	seccompRetAllow       = 0x7fff0000

	seccompSetModeFilter   = 1
	seccompFilterFlagTSync = 1
)

func argLo(index uint32) uint32 { return seccompArgOffset + 8*index }
func argHi(index uint32) uint32 { return seccompArgOffset + 8*index + 4 }

func nativeAuditArch() (uint32, error) {
	switch runtime.GOARCH {
	case "amd64":
		return auditArchX86_64, nil
	case "arm64":
		return auditArchAArch64, nil
	default:
		return 0, fmt.Errorf("unsupported seccomp architecture %q", runtime.GOARCH)
	}
}

// bpfBuilder assembles forward-jumping classic BPF programs with named labels.
// Every conditional syscall handler ends in an explicit return instruction, so
// loading an argument into the accumulator never clobbers a later syscall check.
type bpfBuilder struct {
	steps []bpfStep
}

type bpfStep struct {
	label   string
	inst    bpf.Instruction
	cond    bpf.JumpTest
	val     uint32
	ifTrue  string
	ifFalse string
	isJump  bool
}

func (b *bpfBuilder) mark(label string) {
	b.steps = append(b.steps, bpfStep{label: label})
}

func (b *bpfBuilder) emit(inst bpf.Instruction) {
	b.steps = append(b.steps, bpfStep{inst: inst})
}

func (b *bpfBuilder) jumpIf(cond bpf.JumpTest, val uint32, ifTrue, ifFalse string) {
	b.steps = append(b.steps, bpfStep{isJump: true, cond: cond, val: val, ifTrue: ifTrue, ifFalse: ifFalse})
}

func (b *bpfBuilder) assemble() ([]bpf.RawInstruction, error) {
	labels := map[string]int{}
	pc := 0
	for _, s := range b.steps {
		if s.label != "" {
			labels[s.label] = pc
			continue
		}
		pc++
	}
	// If any conditional jump exceeds 255 instructions, trampoline through an
	// unconditional Jump inserted right after the conditional jump.
	var expanded []bpf.Instruction
	// Recompute in two passes when long jumps need trampolines.
	type resolvedStep struct {
		label string
		raw   bpfStep
		longT bool
		longF bool
	}
	work := make([]resolvedStep, len(b.steps))
	for i, s := range b.steps {
		work[i] = resolvedStep{label: s.label, raw: s}
	}
	for {
		labels = map[string]int{}
		pc = 0
		for _, w := range work {
			if w.label != "" {
				labels[w.label] = pc
				continue
			}
			pc++
			if w.longT {
				pc++
			}
			if w.longF {
				pc++
			}
		}
		changed := false
		pc = 0
		for i := range work {
			w := &work[i]
			if w.label != "" {
				continue
			}
			next := pc + 1
			if w.longT {
				next++
			}
			if w.longF {
				next++
			}
			if w.raw.isJump {
				if w.raw.ifTrue != "" && !w.longT {
					dist := labels[w.raw.ifTrue] - next
					if dist < 0 {
						return nil, fmt.Errorf("backward jump to %s", w.raw.ifTrue)
					}
					if dist > 255 {
						w.longT = true
						changed = true
					}
				}
				if w.raw.ifFalse != "" && !w.longF {
					dist := labels[w.raw.ifFalse] - next
					if dist < 0 {
						return nil, fmt.Errorf("backward jump to %s", w.raw.ifFalse)
					}
					if dist > 255 {
						w.longF = true
						changed = true
					}
				}
			}
			pc = next
		}
		if !changed {
			break
		}
	}

	pc = 0
	for _, w := range work {
		if w.label != "" {
			continue
		}
		if !w.raw.isJump {
			expanded = append(expanded, w.raw.inst)
			pc++
			continue
		}
		switch {
		case !w.longT && !w.longF:
			var st, sf uint8
			if w.raw.ifTrue != "" {
				st = uint8(labels[w.raw.ifTrue] - (pc + 1))
			}
			if w.raw.ifFalse != "" {
				sf = uint8(labels[w.raw.ifFalse] - (pc + 1))
			}
			expanded = append(expanded, bpf.JumpIf{Cond: w.raw.cond, Val: w.raw.val, SkipTrue: st, SkipFalse: sf})
			pc++
		case w.longT && !w.longF:
			// True takes the trampoline at pc+1; false skips over it (or to ifFalse).
			sf := uint8(1)
			if w.raw.ifFalse != "" {
				sf = uint8(labels[w.raw.ifFalse] - (pc + 1))
			}
			expanded = append(expanded,
				bpf.JumpIf{Cond: w.raw.cond, Val: w.raw.val, SkipTrue: 0, SkipFalse: sf},
				bpf.Jump{Skip: uint32(labels[w.raw.ifTrue] - (pc + 2))},
			)
			pc += 2
		case !w.longT && w.longF:
			st := uint8(1)
			if w.raw.ifTrue != "" {
				st = uint8(labels[w.raw.ifTrue] - (pc + 1))
			}
			expanded = append(expanded,
				bpf.JumpIf{Cond: w.raw.cond, Val: w.raw.val, SkipTrue: st, SkipFalse: 0},
				bpf.Jump{Skip: uint32(labels[w.raw.ifFalse] - (pc + 2))},
			)
			pc += 2
		default:
			expanded = append(expanded,
				bpf.JumpIf{Cond: w.raw.cond, Val: w.raw.val, SkipTrue: 0, SkipFalse: 1},
				bpf.Jump{Skip: uint32(labels[w.raw.ifTrue] - (pc + 2))},
				bpf.Jump{Skip: uint32(labels[w.raw.ifFalse] - (pc + 3))},
			)
			pc += 3
		}
	}
	return bpf.Assemble(expanded)
}

func applySeccomp(allowNet, allowScratchWrite bool) error {
	auditArch, err := nativeAuditArch()
	if err != nil {
		return err
	}
	pid := uint32(os.Getpid())

	var b bpfBuilder
	b.emit(bpf.LoadAbsolute{Off: seccompArchOffset, Size: 4})
	b.jumpIf(bpf.JumpEqual, auditArch, "arch_ok", "kill")
	b.mark("arch_ok")
	b.emit(bpf.LoadAbsolute{Off: seccompNrOffset, Size: 4})
	if runtime.GOARCH == "amd64" {
		b.jumpIf(bpf.JumpGreaterOrEqual, x32SyscallBit, "deny", "")
	}

	b.jumpIf(bpf.JumpEqual, unix.SYS_CLONE3, "enosys", "")

	// Conditional syscalls each jump to a dedicated check block.
	b.jumpIf(bpf.JumpEqual, unix.SYS_MMAP, "check_mmap", "")
	b.jumpIf(bpf.JumpEqual, unix.SYS_FCNTL, "check_fcntl", "")
	b.jumpIf(bpf.JumpEqual, unix.SYS_CLOCK_GETTIME, "check_clock_gettime", "")
	b.jumpIf(bpf.JumpEqual, unix.SYS_CLONE, "check_clone", "")
	b.jumpIf(bpf.JumpEqual, unix.SYS_PRLIMIT64, "check_prlimit64", "")
	b.jumpIf(bpf.JumpEqual, unix.SYS_SCHED_GETAFFINITY, "check_sched_getaffinity", "")
	b.jumpIf(bpf.JumpEqual, unix.SYS_TGKILL, "check_own_pid", "")
	b.jumpIf(bpf.JumpEqual, unix.SYS_KILL, "check_own_pid", "")
	b.jumpIf(bpf.JumpEqual, unix.SYS_IOCTL, "check_ioctl", "")
	if allowNet {
		b.jumpIf(bpf.JumpEqual, unix.SYS_SOCKET, "check_socket", "")
		b.jumpIf(bpf.JumpEqual, unix.SYS_SENDTO, "check_sendto", "")
		b.jumpIf(bpf.JumpEqual, unix.SYS_SENDMSG, "check_sendmsg", "")
		b.jumpIf(bpf.JumpEqual, unix.SYS_SENDMMSG, "check_sendto", "")
	}

	allowed := slices.Clone(unconditionalBaseSyscalls())
	if allowNet {
		allowed = append(allowed, unconditionalNetSyscalls()...)
	}
	if allowScratchWrite {
		allowed = append(allowed, unconditionalScratchSyscalls()...)
	}
	slices.Sort(allowed)
	allowed = slices.Compact(allowed)
	for _, nr := range allowed {
		b.jumpIf(bpf.JumpEqual, nr, "allow", "")
	}
	b.emit(bpf.RetConstant{Val: seccompRetErrno | uint32(unix.EPERM)})

	// mmap: refuse MAP_SHARED and MAP_GROWSDOWN, which Linux excludes from RLIMIT_DATA.
	b.mark("check_mmap")
	b.emit(bpf.LoadAbsolute{Off: argLo(3), Size: 4})
	b.jumpIf(bpf.JumpBitsSet, uint32(unix.MAP_SHARED|unix.MAP_GROWSDOWN), "deny", "allow")

	// fcntl: refuse signal-routing commands that can target other processes.
	b.mark("check_fcntl")
	b.emit(bpf.LoadAbsolute{Off: argHi(1), Size: 4})
	b.jumpIf(bpf.JumpNotEqual, 0, "deny", "")
	b.emit(bpf.LoadAbsolute{Off: argLo(1), Size: 4})
	b.jumpIf(bpf.JumpEqual, unix.F_SETOWN, "deny", "")
	b.jumpIf(bpf.JumpEqual, unix.F_SETSIG, "deny", "")
	b.jumpIf(bpf.JumpEqual, fcntlSetOwnEx, "deny", "allow")

	// clock_gettime: refuse dynamic per-PID/TID processor clocks (> CLOCK_TAI).
	b.mark("check_clock_gettime")
	b.emit(bpf.LoadAbsolute{Off: argHi(0), Size: 4})
	b.jumpIf(bpf.JumpNotEqual, 0, "deny", "")
	b.emit(bpf.LoadAbsolute{Off: argLo(0), Size: 4})
	b.jumpIf(bpf.JumpGreaterThan, lastClock, "deny", "allow")

	// clone: threads within this process only.
	b.mark("check_clone")
	b.emit(bpf.LoadAbsolute{Off: argLo(0), Size: 4})
	b.jumpIf(bpf.JumpBitsSet, unix.CLONE_THREAD, "allow", "deny")

	// prlimit64: pid == 0 (this process) only.
	b.mark("check_prlimit64")
	b.emit(bpf.LoadAbsolute{Off: argHi(0), Size: 4})
	b.jumpIf(bpf.JumpNotEqual, 0, "deny", "")
	b.emit(bpf.LoadAbsolute{Off: argLo(0), Size: 4})
	b.jumpIf(bpf.JumpEqual, 0, "allow", "deny")

	// sched_getaffinity: pid == 0 or own pid.
	b.mark("check_sched_getaffinity")
	b.emit(bpf.LoadAbsolute{Off: argHi(0), Size: 4})
	b.jumpIf(bpf.JumpNotEqual, 0, "deny", "")
	b.emit(bpf.LoadAbsolute{Off: argLo(0), Size: 4})
	b.jumpIf(bpf.JumpEqual, 0, "allow", "")
	b.jumpIf(bpf.JumpEqual, pid, "allow", "deny")

	// tgkill / kill: own thread group only.
	b.mark("check_own_pid")
	b.emit(bpf.LoadAbsolute{Off: argHi(0), Size: 4})
	b.jumpIf(bpf.JumpNotEqual, 0, "deny", "")
	b.emit(bpf.LoadAbsolute{Off: argLo(0), Size: 4})
	b.jumpIf(bpf.JumpEqual, pid, "allow", "deny")

	// ioctl: non-device descriptor queries only.
	b.mark("check_ioctl")
	b.emit(bpf.LoadAbsolute{Off: argHi(1), Size: 4})
	b.jumpIf(bpf.JumpNotEqual, 0, "deny", "")
	b.emit(bpf.LoadAbsolute{Off: argLo(1), Size: 4})
	for _, req := range allowedIoctls {
		b.jumpIf(bpf.JumpEqual, req, "allow", "")
	}
	b.emit(bpf.RetConstant{Val: seccompRetErrno | uint32(unix.EPERM)})

	if allowNet {
		// socket: AF_INET or AF_INET6 stream (TCP) or datagram (UDP) only.
		b.mark("check_socket")
		b.emit(bpf.LoadAbsolute{Off: argHi(0), Size: 4})
		b.jumpIf(bpf.JumpNotEqual, 0, "deny", "")
		b.emit(bpf.LoadAbsolute{Off: argLo(0), Size: 4})
		b.jumpIf(bpf.JumpEqual, unix.AF_INET, "check_socket_type", "")
		b.jumpIf(bpf.JumpEqual, unix.AF_INET6, "check_socket_type", "deny")

		b.mark("check_socket_type")
		b.emit(bpf.LoadAbsolute{Off: argHi(1), Size: 4})
		b.jumpIf(bpf.JumpNotEqual, 0, "deny", "")
		b.emit(bpf.LoadAbsolute{Off: argLo(1), Size: 4})
		b.emit(bpf.ALUOpConstant{Op: bpf.ALUOpAnd, Val: ^uint32(unix.SOCK_CLOEXEC | unix.SOCK_NONBLOCK)})
		b.jumpIf(bpf.JumpEqual, unix.SOCK_STREAM, "check_stream_proto", "")
		b.jumpIf(bpf.JumpEqual, unix.SOCK_DGRAM, "check_dgram_proto", "deny")

		b.mark("check_stream_proto")
		b.emit(bpf.LoadAbsolute{Off: argHi(2), Size: 4})
		b.jumpIf(bpf.JumpNotEqual, 0, "deny", "")
		b.emit(bpf.LoadAbsolute{Off: argLo(2), Size: 4})
		b.jumpIf(bpf.JumpEqual, 0, "allow", "")
		b.jumpIf(bpf.JumpEqual, unix.IPPROTO_TCP, "allow", "deny")

		b.mark("check_dgram_proto")
		b.emit(bpf.LoadAbsolute{Off: argHi(2), Size: 4})
		b.jumpIf(bpf.JumpNotEqual, 0, "deny", "")
		b.emit(bpf.LoadAbsolute{Off: argLo(2), Size: 4})
		b.jumpIf(bpf.JumpEqual, 0, "allow", "")
		b.jumpIf(bpf.JumpEqual, unix.IPPROTO_UDP, "allow", "deny")

		// sendto / sendmmsg: refuse MSG_FASTOPEN (arg 3), which opens TCP connections outside connect().
		b.mark("check_sendto")
		b.emit(bpf.LoadAbsolute{Off: argLo(3), Size: 4})
		b.jumpIf(bpf.JumpBitsSet, unix.MSG_FASTOPEN, "deny", "allow")

		// sendmsg: refuse MSG_FASTOPEN (arg 2).
		b.mark("check_sendmsg")
		b.emit(bpf.LoadAbsolute{Off: argLo(2), Size: 4})
		b.jumpIf(bpf.JumpBitsSet, unix.MSG_FASTOPEN, "deny", "allow")
	}

	b.mark("allow")
	b.emit(bpf.RetConstant{Val: seccompRetAllow})
	b.mark("deny")
	b.emit(bpf.RetConstant{Val: seccompRetErrno | uint32(unix.EPERM)})
	b.mark("enosys")
	b.emit(bpf.RetConstant{Val: seccompRetErrno | uint32(unix.ENOSYS)})
	b.mark("kill")
	b.emit(bpf.RetConstant{Val: seccompRetKillProcess})

	raw, err := b.assemble()
	if err != nil {
		return fmt.Errorf("assemble seccomp filter: %w", err)
	}
	filters := make([]unix.SockFilter, len(raw))
	for i, inst := range raw {
		filters[i] = unix.SockFilter{Code: inst.Op, Jt: inst.Jt, Jf: inst.Jf, K: inst.K}
	}
	prog := unix.SockFprog{Len: uint16(len(filters)), Filter: &filters[0]}
	if err := unix.Prctl(unix.PR_SET_NO_NEW_PRIVS, 1, 0, 0, 0); err != nil {
		return fmt.Errorf("set no_new_privs: %w", err)
	}
	if tid, _, errno := unix.Syscall(unix.SYS_SECCOMP, seccompSetModeFilter, seccompFilterFlagTSync, uintptr(unsafe.Pointer(&prog))); errno != 0 {
		return fmt.Errorf("apply seccomp: %w", errno)
	} else if tid != 0 {
		return fmt.Errorf("apply seccomp: failed to synchronize thread %d", tid)
	}
	return nil
}
