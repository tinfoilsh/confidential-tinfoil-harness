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

// A free model call is bounded on both sides, so the call that crosses the
// free key's daily spend limit cannot run far past it.
const (
	freePromptTokens     = 16_384
	freeCompletionTokens = 8_192
)

func freeChatTooLong() error {
	return api.FreeChatError(http.StatusRequestEntityTooLarge, "CONTEXT_TOO_LARGE", "This chat is too long for the free plan. Start a new chat to keep going for free.")
}

// freePromptTooLarge refuses a free prompt over the free cap for its latest
// question, when that alone does not fit, and otherwise for the chat, as when
// a reply being continued fills it.
func freePromptTooLarge(req *Request, fixed int) error {
	latest := fixed
	if question := req.latestQuestion(); question >= 0 {
		latest += req.groupCosts()[question]
	}
	if latest > req.limit() {
		return api.FreeChatError(http.StatusRequestEntityTooLarge, "CONTEXT_TOO_LARGE", "This message is too long for the free plan. Send a shorter message or a smaller file.")
	}
	return freeChatTooLong()
}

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

const (
	freeTurnReleaseAttempts = 3
	freeTurnReleaseTimeout  = 3 * time.Second
	freeTurnReleaseBackoff  = 100 * time.Millisecond
)

func (eng *Engine) releaseFreeTurn(r *Run, userID string) {
	for attempt := range freeTurnReleaseAttempts {
		if attempt > 0 {
			time.Sleep(freeTurnReleaseBackoff << (attempt - 1))
		}
		ctx, cancel := context.WithTimeout(context.Background(), freeTurnReleaseTimeout)
		_, err := eng.Store.Controlplane.FreeChatTurn(ctx, userID, string(r.credential.FreeKey), r.usageID, true)
		cancel()
		if err == nil {
			return
		}
		var refused *controlplane.Error
		if errors.As(err, &refused) && refused.StatusCode < http.StatusInternalServerError &&
			refused.StatusCode != http.StatusRequestTimeout && refused.StatusCode != http.StatusTooManyRequests {
			break
		}
	}
	slog.Warn("could not return unused free chat turn")
}
