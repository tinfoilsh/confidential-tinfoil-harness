package store

import (
	"errors"
	"net/http"
	"strconv"

	"github.com/tinfoilsh/confidential-tinfoil-harness/internal/api"
	"github.com/tinfoilsh/confidential-tinfoil-harness/internal/controlplane"
	"github.com/tinfoilsh/confidential-tinfoil-harness/internal/seal"
)

var (
	// errRunScope refuses an operation outside what a grant covers. The
	// harness only asks within its grants, so this names a bug, not a
	// condition a client can act on.
	errRunScope = errors.New("store: the operation is outside the grant's storage scope")
	// ErrRowNotFetched is a row the control plane could not serve twice
	// running. A later request may fetch it.
	ErrRowNotFetched = api.Err(502, "UPSTREAM_REFUSED", "The storage service could not fetch the data in time")
	// errRowUnreadable is a row the control plane holds in no format this
	// harness opens: an envelope it does not know, or one that fails its
	// authentication.
	errRowUnreadable = api.Err(502, "UPSTREAM_REFUSED", "The stored row cannot be opened")
)

// Unopenable is whether a row failed to open in a way that reading it again
// under the same key repeats: it is sealed under another key, or held in no
// format this harness opens.
func Unopenable(err error) bool {
	return errors.Is(err, errRowUnreadable) || api.AsError(err).Code == "KEY_MISMATCH"
}

// refusedByControlplane is whether the control plane answered the request
// with a refusal of its own, which proves it wrote nothing for it.
func refusedByControlplane(err error) bool {
	var cpe *controlplane.Error
	return errors.As(err, &cpe) && cpe.StatusCode/100 == 4
}

// ResearchLimit refuses a deep research its caller started another of within
// the hour, until resetsAt.
func ResearchLimit(resetsAt string, retryAfter int64) *api.Error {
	e := api.Err(429, "RESEARCH_LIMIT_REACHED", "A deep research was already started within the hour")
	e.ResetsAt, e.RetryAfter = resetsAt, int(retryAfter)
	return e
}

// SeatRequired refuses an organization's workspace whose user no longer
// holds an active Tinfoil Chat seat there, which its client leaves.
func SeatRequired() *api.Error {
	return api.Err(403, "SEAT_REQUIRED", "This organization's Tinfoil Chat seat is not active")
}

// creditsQuota is the kind of quota a chat paid with API credits exhausts.
const creditsQuota = "credits"

// CreditsExhausted ends a run paid with API credits once the account its
// workspace bills can no longer pay. No reset lifts it.
func CreditsExhausted() *api.Error {
	e := api.Err(402, "QUOTA_EXHAUSTED", "API credits can no longer pay for this chat").WithAction(api.ActionStop)
	e.Kind = creditsQuota
	return e
}

// rowTooLarge refuses a row too large to store, or to read back once stored.
func rowTooLarge() *api.Error {
	return api.Err(413, "THREAD_TOO_LARGE", "The chat is too large to store")
}

// FromControlplane is the harness's error for what the control plane, or
// the sealing of a row, refused.
func FromControlplane(err error) *api.Error {
	var known *api.Error
	if errors.As(err, &known) {
		return known
	}
	if errors.Is(err, seal.ErrPlaintextTooLarge) {
		return rowTooLarge()
	}
	var unknown *controlplane.PutBlobOutcomeUnknownError
	if errors.As(err, &unknown) {
		// The write may have been stored. Retrying reapplies the change
		// to a freshly pulled row, so retrying is safe.
		return api.Err(503, "SYNC_OUTCOME_UNKNOWN", "The sync service may not have stored the change")
	}
	var cpe *controlplane.Error
	if !errors.As(err, &cpe) {
		return api.Err(502, "UPSTREAM_REFUSED", "A downstream request failed")
	}
	switch cpe.Code {
	case controlplane.StatusStaleKey, controlplane.StatusExistingDataUnderOtherKey, "UNKNOWN_KEY", "KEY_MISMATCH":
		e := api.Err(409, "KEY_MISMATCH", "The stored data uses another content key")
		e.KeyID = cpe.CurrentKeyID
		return e
	case controlplane.StatusStaleBlob:
		return api.Err(409, "REVISION_CONFLICT", "The stored row changed")
	case controlplane.StatusBundleExists:
		return api.Err(409, "BUNDLE_EXISTS", "The passkey's stored bundle differs, or has another removal verifier, and is never replaced")
	case controlplane.StatusBundleNotFound:
		return api.Err(404, "BUNDLE_NOT_FOUND", "The passkey has no bundle to attach a verifier to")
	case controlplane.StatusBundleProofFailed:
		return api.Err(403, "BUNDLE_PROOF_FAILED", "Removing the bundle takes the removal secret of its passkey")
	case controlplane.StatusMissingAttachment:
		e := api.Err(409, "MISSING_ATTACHMENT", "The chat references attachments that are not stored with it")
		e.Missing = cpe.MissingAttachments
		return e
	case "PAYLOAD_TOO_LARGE":
		return rowTooLarge()
	case controlplane.StatusDeepResearchLimitReached:
		return ResearchLimit(cpe.ResetsAt, cpe.RetryAfterSeconds)
	case controlplane.StatusChatRepliesBusy, controlplane.StatusChatTokenRate:
		display := &api.ErrorDisplay{
			Title:      "Chat token limit reached",
			Suggestion: "Your chats share a token limit that resets at the start of each minute. Try sending your message again after it resets.",
		}
		if cpe.Code == controlplane.StatusChatRepliesBusy {
			display.Title = "Too many replies in progress"
			if cpe.MaxActiveReplies > 0 {
				display.Title = "You already have " + strconv.Itoa(cpe.MaxActiveReplies) + " replies in progress"
			}
			display.Suggestion = "Wait for one to finish or stop a reply in another chat, then resend your message."
		}
		e := api.Err(http.StatusTooManyRequests, "RATE_LIMITED", display.Title+". "+display.Suggestion)
		e.Display = display
		e.RetryAfter = int(cpe.RetryAfterSeconds)
		return e
	case controlplane.StatusChatSeatRequired:
		return SeatRequired()
	}
	switch cpe.StatusCode {
	case http.StatusUnauthorized:
		return api.Err(401, "UNAUTHENTICATED", "Authentication is required")
	case http.StatusNotFound:
		return api.Err(404, "THREAD_NOT_FOUND", "The requested data was not found")
	case http.StatusPreconditionFailed:
		return api.Err(409, "REVISION_CONFLICT", "The stored row changed")
	case http.StatusTooManyRequests:
		e := api.Err(429, "QUOTA_EXHAUSTED", "The request quota is exhausted")
		e.RetryAfter = int(cpe.RetryAfterSeconds)
		return e
	}
	e := api.Err(502, "UPSTREAM_REFUSED", "A downstream service refused the request")
	e.Status = cpe.StatusCode
	api.RefusedAsSent(e, cpe.StatusCode)
	return e
}
