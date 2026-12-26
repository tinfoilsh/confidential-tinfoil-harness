package engine

import (
	"context"
	"errors"
	"log/slog"
	"net/http"
	"time"

	"github.com/tinfoilsh/confidential-tinfoil-harness/internal/api"
	"github.com/tinfoilsh/confidential-tinfoil-harness/internal/auth"
	"github.com/tinfoilsh/confidential-tinfoil-harness/internal/controlplane"
	"github.com/tinfoilsh/confidential-tinfoil-harness/internal/store"
)

const (
	// Two attempts fit inside the control plane's three-minute lease.
	replyRenewInterval = time.Minute
	replyRenewFailures = 2
	replyLeaseTimeout  = 5 * time.Second
)

type replyLease struct {
	client *controlplane.Client
	caller controlplane.Caller
	access *auth.Access
	id     string
	stop   context.CancelCauseFunc
	done   chan struct{}
}

func (l *replyLease) call(ctx context.Context, action string) error {
	ctx, cancel := context.WithTimeout(ctx, replyLeaseTimeout)
	defer cancel()
	return l.client.ChatReply(ctx, l.caller, string(l.access.Current()), l.id, action)
}

func (eng *Engine) reserveReply(ctx context.Context, r *Run, p *auth.Principal) (*replyLease, error) {
	l := &replyLease{
		client: eng.Store.Controlplane, caller: controlplane.Caller{UserID: p.ID, OrgID: p.Org},
		access: r.access, id: r.usageID,
	}
	if err := l.call(ctx, controlplane.ChatReplyStart); err != nil {
		var refusal *controlplane.Error
		if !errors.As(err, &refusal) || refusal.StatusCode >= http.StatusInternalServerError {
			// An unanswered start may have committed.
			l.release()
		}
		return nil, store.FromControlplane(err)
	}
	return l, nil
}

// A reply continues without a client attached. Only the run's own lifetime
// governs its lease, including time waiting on tools or user input.
func (l *replyLease) keep(stopped context.Context) context.Context {
	ctx, stop := context.WithCancelCause(stopped)
	l.stop, l.done = stop, make(chan struct{})
	go func() {
		defer close(l.done)
		defer func() {
			if err := api.Rescued("chat reply lease", recover()); err != nil {
				stop(err)
			}
		}()
		tick := time.NewTicker(replyRenewInterval)
		defer tick.Stop()
		failures := 0
		for {
			select {
			case <-ctx.Done():
				return
			case <-tick.C:
				err := l.call(ctx, controlplane.ChatReplyRenew)
				if err == nil {
					failures = 0
					continue
				}
				if ctx.Err() != nil {
					return
				}
				failures++
				var refused *controlplane.Error
				if failures >= replyRenewFailures || errors.As(err, &refused) && refused.StatusCode == http.StatusConflict {
					stop(api.Err(http.StatusServiceUnavailable, "SERVICE_BUSY", "The reply could not keep its slot. Please try again."))
					return
				}
				slog.Warn("could not renew chat reply lease", "error", err)
			}
		}
	}()
	return ctx
}

func (l *replyLease) release() {
	if l == nil {
		return
	}
	if l.stop != nil {
		l.stop(nil)
		<-l.done
	}
	if err := l.call(context.Background(), controlplane.ChatReplyRelease); err != nil {
		slog.Warn("could not release chat reply lease", "error", err)
	}
}
