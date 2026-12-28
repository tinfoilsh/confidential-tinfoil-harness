package bunker

import (
	"bufio"
	"context"
	"errors"
	"io"
	"strings"

	"golang.org/x/crypto/ssh"
)

// Hold the lock on the workspace itself, across workers and harness replicas.
// Read the queue only after acquiring it: a delayed cleaner must never replay
// an acknowledged deletion against a chat restored with the same ID.
const cleanupScript = `remove() { ` + removeTree + `; }
echo ready
while IFS= read -r id; do
    if [ -n "$id" ]; then
        remove "$1/$id" "$2/$id" "$4/$id"
    else
        sync -f "$3" || exit 1
        echo ready
    fi
done`

const workspaceRoot = "/workspace/."

func (r *Remote) cleanWorkspace(ctx context.Context, conn *ssh.Client, caller Caller, token, containerID string) error {
	stop := closeOnDone(ctx, conn)
	defer stop()
	cmd, err := conn.NewSession()
	if err != nil {
		return err
	}
	defer cmd.Close()
	in, err := cmd.StdinPipe()
	if err != nil {
		return err
	}
	out, err := cmd.StdoutPipe()
	if err != nil {
		return err
	}
	if err := cmd.Start("flock -x " + shellQuote(workspaceRoot, "sh", "-c", cleanupScript, "sh", ChatsDir, ResearchSourcesDir, workspaceRoot, ChatInputsDir)); err != nil {
		return err
	}
	ready := bufio.NewScanner(out)
	var ack []int64
	for ready.Scan() && ready.Text() == "ready" {
		batch, err := r.cfg.Controlplane.BunkerDeletions(ctx, caller.Account, token, containerID, ack)
		if err != nil {
			return err
		}
		if len(batch) == 0 {
			if err := in.Close(); err != nil {
				return err
			}
			return cmd.Wait()
		}
		ack = ack[:0]
		var ids strings.Builder
		for _, deletion := range batch {
			if deletion.DeletionID <= 0 || CheckChatID(deletion.ChatID) != nil {
				return errors.New("bunker: invalid directory deletion")
			}
			ack = append(ack, deletion.DeletionID)
			ids.WriteString(deletion.ChatID)
			ids.WriteByte('\n')
		}
		// Only a complete batch receives a reply. A disconnect leaves it
		// pending, and removal of an absent directory is idempotent.
		ids.WriteByte('\n')
		if _, err := io.WriteString(in, ids.String()); err != nil {
			return err
		}
	}
	return errors.New("bunker: workspace cleanup did not complete")
}
