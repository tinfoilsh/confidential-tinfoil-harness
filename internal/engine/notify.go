package engine

import (
	"context"
	"slices"

	"github.com/tinfoilsh/confidential-tinfoil-harness/internal/api"
	"github.com/tinfoilsh/confidential-tinfoil-harness/internal/auth"
)

// errNotifySignedOut refuses a signed-out caller a notification, which the
// control plane sends to the browsers an account registered.
var errNotifySignedOut = api.Err(401, "UNAUTHENTICATED", "Notifications require an account").WithAction(api.ActionStop)

// NotifyThread has a run's caller notified once it ends, under the tag the
// request names. A run asked about again is notified under the latest tag.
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
	return struct{}{}, nil
}
