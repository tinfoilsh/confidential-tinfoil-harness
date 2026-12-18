package bunker

import (
	"strconv"
	"strings"
	"time"
)

// MaxOutput bounds each of a command's stdout and stderr as RunCommand
// returns them, as engine.MaxToolOutput bounds what a tool returns: past
// it, the middle is cut and the start and end kept (cappedBuffer).
const MaxOutput = 30000

// maxDrained bounds what RunCommand reads from either stream before it stops
// the command: past MaxOutput the output is dropped, but a command that
// writes without end would otherwise stream until its timeout.
const maxDrained = 8 << 20

// sandboxGrace is how much longer than CommandTimeout a command may run in
// the Bunker, whose own timeout ends it when the harness cannot, such as
// after the SSH connection is lost.
const sandboxGrace = 10 * time.Second

// bwrapPath is where the Bunker image's Nix toolchain pack provides
// bubblewrap. workspace-prepare links the pack's default profile at
// /nix/var/nix/profiles/default before sshd starts; only login shells put
// its bin directory on PATH (/etc/profile.d/nix.sh), and an SSH exec session
// is not one, so the wrapper names it by path and falls back to PATH.
//
// Assumed, not yet checked against a real pack: that the profile's bin holds
// bwrap under that name, and that the VM's kernel lets an unprivileged user
// create user namespaces, without which bubblewrap cannot run at all. Either
// one wrong fails closed: the wrapper finds no bubblewrap, or bubblewrap
// refuses to start, and every command fails rather than running outside the
// sandbox.
const bwrapPath = "/nix/var/nix/profiles/default/bin/bwrap"

// sandboxPath is PATH within the sandbox, which starts with an empty
// environment: the pack's tools first, then the image's.
const sandboxPath = "/nix/var/nix/profiles/default/bin:/usr/local/sbin:/usr/local/bin:/usr/sbin:/usr/bin:/sbin:/bin"

// sandboxRoot are the paths of the Bunker the sandbox sees, read-only:
// the programs and their libraries and configuration (/usr, the merged
// /bin, /sbin and /lib links, /etc, /opt), and the Nix toolchain pack, by
// its store and profiles and the pack itself, which the default profile
// links into. Nothing else of the machine is there: not /mnt (the disk,
// with every chat, home and keys), /workspace (only the chat's own
// directory is bound), /home, /root, /run or /var (whose sockets include
// Docker's, the owner channel's and systemd's), nor the rest of /nix, which
// is the workspace volume. A path the image lacks is skipped.
var sandboxRoot = []string{"/usr", "/bin", "/sbin", "/lib", "/lib32", "/lib64", "/etc", "/opt", "/nix/store", "/nix/var/nix/profiles", "/tinfoil/models/nix"}

// SandboxArgs are bubblewrap's arguments for a command in the chat's
// sandbox: every namespace unshared, including the network, no
// capabilities, so sudo cannot work, and an empty environment but for PATH,
// HOME and LANG, which --clearenv leaves out and without which the pack's
// tools are unreachable or read non-ASCII text as bytes. Its root is a tmpfs
// holding only sandboxRoot, read-only, a fresh /proc and /dev, empty tmpfs
// /tmp, /var (with /var/tmp), /run and /home, and the chat's own directory,
// the only place it writes that outlives it, unless writable is false,
// which binds it read-only. HOME is the sandbox's /tmp, so programs'
// dotfiles do not land among the chat's files. The command after "--" ends
// the script, read from stdin, at timeout.
func SandboxArgs(chatID string, timeout time.Duration, writable bool) ([]string, error) {
	dir, err := ChatDir(chatID)
	if err != nil {
		return nil, err
	}
	seconds := int((timeout + time.Second - 1) / time.Second)
	if seconds < 1 {
		seconds = 1
	}
	args := []string{
		"--unshare-all", "--unshare-user", "--die-with-parent", "--new-session", "--disable-userns", "--cap-drop", "ALL",
		"--clearenv", "--setenv", "PATH", sandboxPath, "--setenv", "HOME", "/tmp", "--setenv", "LANG", "C.UTF-8",
	}
	for _, path := range sandboxRoot {
		args = append(args, "--ro-bind-try", path, path)
	}
	bind := "--bind"
	if !writable {
		bind = "--ro-bind"
	}
	return append(args,
		"--proc", "/proc", "--dev", "/dev",
		"--tmpfs", "/tmp", "--tmpfs", "/var", "--dir", "/var/tmp", "--tmpfs", "/run", "--tmpfs", "/home",
		bind, dir, dir, "--chdir", dir,
		"--", "/usr/bin/timeout", "-s", "KILL", strconv.Itoa(seconds), "/bin/bash", "-s",
	), nil
}

// sandboxCommand is the command line an SSH exec session runs for a command
// in the chat's sandbox: bubblewrap found as bwrapPath says, then exec'd
// with SandboxArgs, so that a signal the session sends reaches it and the
// sandbox dies with it, ending the script at CommandTimeout and
// sandboxGrace. The script is never on it; it goes on stdin.
func sandboxCommand(chatID string, writable bool) (string, error) {
	args, err := SandboxArgs(chatID, CommandTimeout+sandboxGrace, writable)
	if err != nil {
		return "", err
	}
	return sandboxPrelude + "exec \"$b\" " + shellQuote(args...), nil
}

// sandboxPrelude finds bubblewrap, or ends the session with 127 as a shell
// does for a missing command.
const sandboxPrelude = `b=` + bwrapPath + `; [ -x "$b" ] || b=$(command -v bwrap) || { echo "bunker: bubblewrap is not installed" >&2; exit 127; }; `

// shellQuote quotes each word for a POSIX shell, in single quotes.
func shellQuote(words ...string) string {
	quoted := make([]string, len(words))
	for i, w := range words {
		quoted[i] = "'" + strings.ReplaceAll(w, "'", `'\''`) + "'"
	}
	return strings.Join(quoted, " ")
}
