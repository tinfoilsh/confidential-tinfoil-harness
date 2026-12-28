package engine

import (
	"context"
	"errors"
	"log/slog"
	"slices"
	"time"

	"github.com/tinfoilsh/confidential-tinfoil-harness/internal/api"
	"github.com/tinfoilsh/confidential-tinfoil-harness/internal/auth"
	"github.com/tinfoilsh/confidential-tinfoil-harness/internal/controlplane"
)

// notifyTimeout bounds telling the control plane that a run ended.
const notifyTimeout = 10 * time.Second

// errNotifySignedOut refuses a signed-out caller a notification, which the
// control plane sends to the browsers an account registered.
var errNotifySignedOut = api.Err(401, "UNAUTHENTICATED", "Notifications require an account").WithAction(api.ActionStop)

// NotifyThread has a run's caller notified once it ends, under the tag the
// request names and on the device it names. A run asked about again is
// notified under the latest tag, on the latest request's device.
func (eng *Engine) NotifyThread(ctx context.Context, p *auth.Principal, _ auth.ContentKey, in *NotifyRequest) (any, error) {
	if p.Anonymous {
		return nil, errNotifySignedOut
	}
	key, err := auth.RequestKey(in.Key)
	if err != nil {
		return nil, err
	}
	defer clear(key[:])
	r, err := eng.authorizedRun(p, key, in.ThreadID, in.RunID)
	if err != nil {
		return nil, err
	}
	eng.Live.mu.Lock()
	defer eng.Live.mu.Unlock()
	// A turn that ended since it was found is neither running nor queued.
	if r.ending || r.Thread.Active != r && !slices.Contains(r.Thread.Queue, r) {
		return nil, api.Err(409, "RUN_IN_FLIGHT", "This run is no longer active")
	}
	r.notifyTag = in.Tag
	r.notifyDevice = in.Device
	return struct{}{}, nil
}

// notice is what the control plane is told of a run's end for the caller
// who asked to be notified of it: who they are, the tag they chose and the
// device they asked from, and nothing else of the run.
type notice struct{ user, tag, device string }

// takeNotice is the notice a run that is ending owes its caller, or nil
// when it owes none: nobody asked, the run was stopped, its chat was
// deleted, or the service is stopping. live.mu is held. A notice is taken
// once, so a run's end is told once, and the service waits for one taken to
// be sent before it stops.
func (eng *Engine) takeNotice(r *Run) *notice {
	tag, device := r.notifyTag, r.notifyDevice
	r.notifyTag, r.notifyDevice = "", ""
	if tag == "" || r.cancelled || r.Thread.deleted || eng.Live.closing {
		return nil
	}
	eng.Live.working.Add(1)
	eng.Live.activeWork.Add(1)
	return &notice{user: r.Principal.ID, tag: tag, device: device}
}

// sendNotice tells the control plane that a run ended, once its terminal
// frame is framed, without holding up what follows the run. A notice that
// fails is let go: the control plane may have notified the caller before it
// failed, and a second notification of one reply is worse than none. A nil
// notice sends nothing.
func (eng *Engine) sendNotice(n *notice, failed bool) {
	if n == nil {
		return
	}
	outcome := controlplane.ReplyOutcome{ClerkUserID: n.user, Status: controlplane.ReplyOutcomeCompleted, Tag: n.tag, Device: n.device}
	if failed {
		outcome.Status = controlplane.ReplyOutcomeFailed
	}
	go func() {
		defer eng.Live.activeWork.Add(-1)
		defer eng.Live.working.Done()
		defer func() { api.Rescued("reply notification", recover()) }()
		ctx, cancel := context.WithTimeout(context.Background(), notifyTimeout)
		defer cancel()
		err := eng.Store.Controlplane.NotifyReplyOutcome(ctx, outcome)
		// A refusal's body is the control plane's to word, so only its
		// status is logged.
		var refused *controlplane.Error
		switch {
		case errors.As(err, &refused):
			slog.Warn("the control plane refused a reply notification", "status", refused.StatusCode)
		case err != nil:
			slog.Warn("reply notification failed", "error", err)
		}
	}()
}
