//go:build linux

package spawn

import (
	"errors"
	"fmt"
	"os"
	"syscall"

	"golang.org/x/sys/unix"
)

const neededCapabilities = 1<<unix.CAP_KILL | 1<<unix.CAP_SETGID | 1<<unix.CAP_SETUID

// Check reports why the calling process cannot act as a privilege-separated
// spawner that runs the front under frontUID:frontGID.
func Check(frontUID, frontGID uint32) error {
	if frontUID == 0 || frontGID == 0 {
		return errors.New("the front process must run as a non-root user and group")
	}
	if frontUID >= FirstID || frontGID >= FirstID {
		return fmt.Errorf("the front user %d:%d overlaps the worker id range", frontUID, frontGID)
	}
	header := unix.CapUserHeader{Version: unix.LINUX_CAPABILITY_VERSION_3}
	var sets [2]unix.CapUserData
	if err := unix.Capget(&header, &sets[0]); err != nil {
		return fmt.Errorf("read capabilities: %w", err)
	}
	if os.Getuid() != 0 || os.Geteuid() != 0 ||
		sets[0].Effective != neededCapabilities || sets[0].Permitted != neededCapabilities || sets[0].Inheritable != 0 ||
		sets[1].Effective != 0 || sets[1].Permitted != 0 || sets[1].Inheritable != 0 {
		return fmt.Errorf("a user id per worker requires root with KILL, SETGID and SETUID only; got uid %d euid %d eff %#x prm %#x", os.Getuid(), os.Geteuid(), sets[0].Effective, sets[0].Permitted)
	}
	return nil
}

// FrontProcAttr drops the front process to frontUID:frontGID with no
// supplementary groups and terminates it if the spawner dies.
func FrontProcAttr(frontUID, frontGID uint32) *syscall.SysProcAttr {
	return &syscall.SysProcAttr{
		Credential: &syscall.Credential{Uid: frontUID, Gid: frontGID},
		Pdeathsig:  syscall.SIGKILL,
	}
}

func childProcAttr(uid uint32) *syscall.SysProcAttr {
	attr := &syscall.SysProcAttr{Pdeathsig: syscall.SIGKILL}
	if uid > 0 {
		attr.Credential = &syscall.Credential{Uid: uid, Gid: uid}
	}
	return attr
}
