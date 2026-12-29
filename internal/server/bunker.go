package server

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"net/http"
	"slices"
	"strconv"

	"github.com/tinfoilsh/confidential-tinfoil-harness/internal/api"
	"github.com/tinfoilsh/confidential-tinfoil-harness/internal/auth"
	"github.com/tinfoilsh/confidential-tinfoil-harness/internal/bunker"
	"github.com/tinfoilsh/confidential-tinfoil-harness/internal/controlplane"
	"github.com/tinfoilsh/confidential-tinfoil-harness/internal/store"
)

// bootBunker offers Bunkers when BUNKER_ENABLED is true. Unset or false,
// the harness offers none, and serves every other route as it did before
// Bunkers. On, it reaches Bunkers through the control plane it stores rows
// through, accepting only Bunkers that run a release of the sandbox,
// verified as tinfoil-cli verifies one.
func (h *harness) bootBunker(getenv func(string) string) error {
	return h.bootBunkerWithDial(getenv, nil)
}

func (h *harness) bootBunkerWithDial(getenv func(string) string, dial bunker.DialFunc) error {
	on := false
	if enabled := getenv("BUNKER_ENABLED"); enabled != "" {
		var err error
		if on, err = strconv.ParseBool(enabled); err != nil {
			return fmt.Errorf("BUNKER_ENABLED %q is neither true nor false", enabled)
		}
	}
	client, err := bunker.NewRemote(bunker.Config{Controlplane: h.store.Controlplane, Dial: dial})
	if err != nil {
		return err
	}
	if !on {
		slog.Warn("Bunkers are off: BUNKER_ENABLED is not true")
		h.bunkerCleanup = client
		return nil
	}
	h.offerBunker(client)
	return nil
}

// offerBunker has the harness, and every layer that reaches a Bunker, offer
// Bunkers through client.
func (h *harness) offerBunker(client bunker.Client) {
	h.bunker = client
	h.bunkerCleanup = client
	if h.engine != nil {
		h.engine.Bunker = client
	}
	if h.attachments != nil {
		h.attachments.Bunker = true
	}
}

// bunkerRefusal is how a route answers a Bunker call that failed: as the
// client refused it, BUNKER_STARTING or BUNKER_UNAVAILABLE, or, for any
// other failure to reach the Bunker, BUNKER_UNAVAILABLE.
func bunkerRefusal(err error) error {
	if e := (*api.Error)(nil); errors.As(err, &e) {
		return err
	}
	slog.Warn("reach the Bunker", "error", err)
	return bunker.ErrUnavailable
}

// Cleanup can open an existing workspace but must never provision one.
func (h *harness) bunkerToDelete(ctx context.Context, p *auth.Principal, key auth.ContentKey, decommissionIDs []string) (bunker.Session, bool, error) {
	defer clear(key[:])
	if h.bunkerCleanup == nil {
		return nil, false, nil
	}
	caller := bunker.Caller{Account: store.CallerOf(p), ChatToken: bunker.HeldToken(p.InferenceKey)}
	session, deferred, err := h.store.PrepareBunkerCleanup(ctx, p, key, h.bunkerCleanup, caller)
	if err != nil {
		var refused *controlplane.Error
		if decommissionIDs != nil && errors.As(err, &refused) && refused.StatusCode == http.StatusPaymentRequired {
			release, reserveErr := h.engine.ReserveAccountDecommission(p)
			if reserveErr != nil {
				return nil, false, reserveErr
			}
			defer release()
			current, listErr := h.store.ChatIDs(ctx, p, "")
			if listErr != nil {
				return nil, false, listErr
			}
			for _, id := range current {
				if !slices.Contains(decommissionIDs, id) {
					return nil, false, bunkerRefusal(err)
				}
			}
			if decommErr := h.bunkerCleanup.Decommission(ctx, caller); decommErr != nil {
				return nil, false, bunkerRefusal(decommErr)
			}
			return nil, false, nil
		}
		return nil, false, bunkerRefusal(err)
	}
	return session, deferred, nil
}

// deleteChatDirectories removes the chats' directories from the Bunker.
// An id that is not one a client gives a chat names no directory.
func deleteChatDirectories(ctx context.Context, session bunker.Session, ids ...string) error {
	for _, id := range ids {
		if bunker.CheckChatID(id) != nil {
			continue
		}
		if err := session.DeleteChat(ctx, id); err != nil {
			return bunkerRefusal(err)
		}
	}
	return nil
}
