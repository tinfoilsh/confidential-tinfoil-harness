package store

import (
	"context"
	"errors"
	"log/slog"
	"net/http"

	"github.com/tinfoilsh/confidential-tinfoil-harness/internal/api"
	"github.com/tinfoilsh/confidential-tinfoil-harness/internal/auth"
	"github.com/tinfoilsh/confidential-tinfoil-harness/internal/controlplane"
)

// ChatAccess is the chat access the calls of a run, or of a reply read
// aloud, carry. A subscriber's chat token is renewed by the control plane
// for as long as the run or the reading lasts, as the user its client's
// session proved; a free key or an API key is carried as it is.
func (s *Store) ChatAccess(authenticator *auth.Authenticator, p *auth.Principal, credential auth.Credential) *auth.Access {
	if !credential.FirstParty {
		return auth.NewAccess(credential, nil)
	}
	user, org := p.ID, p.Org
	return auth.NewAccess(credential, func(ctx context.Context, held auth.Secret) (auth.Credential, error) {
		token, err := s.Controlplane.RenewChatToken(ctx, user, string(held))
		if err != nil {
			return auth.Credential{}, accessRefused(err)
		}
		fresh, err := authenticator.ChatCredential(user, org, auth.Secret(token))
		if err != nil {
			return auth.Credential{}, accessRefused(err)
		}
		return fresh, nil
	})
}

// InferenceToken trades the chat token userID's client holds, addressed to
// this service alone, for one addressed to inference, which the control
// plane refuses as it refuses a renewal.
func (s *Store) InferenceToken(ctx context.Context, userID, held string) (string, error) {
	token, err := s.Controlplane.RenewChatToken(ctx, userID, held)
	if err != nil {
		return "", accessRefused(err)
	}
	return token, nil
}

// errSubscriptionRequired refuses what only a Tinfoil Chat subscriber may do.
var errSubscriptionRequired = api.Err(403, "SUBSCRIPTION_REQUIRED", "This needs a Tinfoil Chat subscription")

// RequireSubscription refuses a caller whose request carries no chat token
// the control plane minted for them. A token that has expired, as a
// subscriber's does at their hourly cap, is renewed, which the control plane
// refuses once the subscription has ended.
func (s *Store) RequireSubscription(ctx context.Context, authenticator *auth.Authenticator, p *auth.Principal) error {
	if !authenticator.HoldsChatToken(p) {
		return errSubscriptionRequired
	}
	if _, err := authenticator.ChatCredential(p.ID, p.Org, p.InferenceKey); err == nil {
		return nil
	}
	_, err := s.Controlplane.RenewChatToken(ctx, p.ID, string(p.InferenceKey))
	var refused *controlplane.Error
	switch {
	case err == nil:
		return nil
	case !errors.As(err, &refused):
		return accessRefused(err)
	case refused.Code == controlplane.StatusChatCreditsUnavailable:
		// A token paid with API credits that can no longer pay is a
		// subscriber's all the same: the control plane refuses it for its
		// credits only once it has found the subscription.
		return nil
	case refused.StatusCode == http.StatusPaymentRequired && refused.Code != controlplane.StatusChatSeatRequired:
		return errSubscriptionRequired
	}
	// A workspace's seat that has ended is refused as one, which has its
	// client leave the workspace.
	return accessRefused(err)
}

// accessRefused is why chat access was not renewed, which the run or the
// reading it was for ends saying. Only an account that may no longer chat is
// told to stop: an answer the control plane could not give is worth another
// try.
func accessRefused(err error) *api.Error {
	slog.Warn("chat access was not renewed", "error", err)
	var refused *controlplane.Error
	if errors.As(err, &refused) {
		if refused.Code == controlplane.StatusChatSeatRequired {
			return SeatRequired()
		}
		if refused.Code == controlplane.StatusChatCreditsUnavailable {
			return CreditsExhausted()
		}
		switch refused.StatusCode {
		case http.StatusPaymentRequired:
			return api.Err(403, "UPSTREAM_REFUSED", "The Tinfoil Chat subscription has ended").WithAction(api.ActionStop)
		case http.StatusForbidden:
			return api.Err(403, "UPSTREAM_REFUSED", "This account is suspended").WithAction(api.ActionStop)
		}
	}
	return api.Err(503, "UPSTREAM_REFUSED", "Chat access is temporarily unavailable")
}
