package engine

import (
	"context"
	"errors"
	"log/slog"
	"net/http"

	"github.com/tinfoilsh/confidential-tinfoil-harness/internal/api"
	"github.com/tinfoilsh/confidential-tinfoil-harness/internal/auth"
	"github.com/tinfoilsh/confidential-tinfoil-harness/internal/controlplane"
	"github.com/tinfoilsh/confidential-tinfoil-harness/internal/store"
)

// Reserve only when the turn starts: a queued turn can outlive the
// allowance it saw, and following an existing run must not spend a turn.
func (eng *Engine) reserveFreeTurn(ctx context.Context, r *Run, p *auth.Principal) error {
	left, err := eng.Store.Controlplane.FreeChatTurn(ctx, p.ID, string(r.credential.FreeKey), r.usageID, false)
	if err != nil {
		var refused *controlplane.Error
		if errors.As(err, &refused) {
			switch refused.StatusCode {
			case http.StatusTooManyRequests:
				return api.QuotaExhausted(auth.Exhausted(p, r.credential.Limit))
			case http.StatusNotFound:
				return api.Err(401, "UNAUTHENTICATED", "The chat key is unknown or expired")
			}
		}
		// A lost response may have committed. Release is idempotent.
		eng.releaseFreeTurn(r, p.ID)
		return store.FromControlplane(err)
	}
	// The run reports the balance before its own debit until a model
	// accepts the turn. Its terminal snapshot then deducts one.
	if held := r.credential.Limit.Remaining; held != nil {
		r.credential.Limit.Remaining = new(min(*held, left+1))
	}
	return nil
}

func (eng *Engine) releaseFreeTurn(r *Run, userID string) {
	ctx, cancel := context.WithTimeout(context.Background(), CommitTimeout)
	defer cancel()
	if _, err := eng.Store.Controlplane.FreeChatTurn(ctx, userID, string(r.credential.FreeKey), r.usageID, true); err != nil {
		slog.Warn("could not return unused free chat turn")
	}
}
