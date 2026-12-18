package server

import (
	"context"
	"encoding/base64"
	"encoding/json"
	"errors"
	"fmt"
	"log/slog"
	"net/http"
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
// through, accepting only Bunkers whose attested configuration's template
// is one its measured configuration names (BUNKER_CONFIG_DIGESTS).
func (h *harness) bootBunker(getenv func(string) string) error {
	on := false
	if enabled := getenv("BUNKER_ENABLED"); enabled != "" {
		var err error
		if on, err = strconv.ParseBool(enabled); err != nil {
			return fmt.Errorf("BUNKER_ENABLED %q is neither true nor false", enabled)
		}
	}
	if !on {
		slog.Warn("Bunkers are off: BUNKER_ENABLED is not true")
		return nil
	}
	policy, err := bunker.ParseConfigPolicy(getenv("BUNKER_CONFIG_DIGESTS"))
	if err != nil {
		return fmt.Errorf("BUNKER_CONFIG_DIGESTS: %w", err)
	}
	client, err := bunker.NewRemote(bunker.Config{Controlplane: h.store.Controlplane, Policy: policy})
	if err != nil {
		return err
	}
	h.offerBunker(client)
	return nil
}

// offerBunker has the harness, and every layer that reaches a Bunker, offer
// Bunkers through client.
func (h *harness) offerBunker(client bunker.Client) {
	h.bunker = client
	h.engine.Bunker = client
}

// bunkerRoutes are served only by a harness that offers Bunkers; one that
// offers none answers them as any route it does not serve.
func (h *harness) bunkerRoutes() []routeSpec {
	if h.bunker == nil {
		return nil
	}
	return []routeSpec{
		{"/v1/bunker/keys/current", false, true, h.currentBunkerKeys},
		{"/v1/bunker/ensure", false, true, decoded(h.ensureBunker)},
	}
}

// bunkerKeysRequest is a request that sends the chat account's Bunker keys.
type bunkerKeysRequest struct {
	api.BunkerKeysRequest
}

var errNoBunkerKeys = api.Err(400, "BAD_REQUEST", "bunkerKeys are required")

// keys decodes the request's Bunker keys, which it requires; the caller
// zeroes them.
func (in *bunkerKeysRequest) keys() (*bunker.Keys, error) {
	keys, err := bunker.FromRequest(&in.BunkerKeysRequest)
	in.ClearBunkerKeys()
	if err == nil && keys == nil {
		err = errNoBunkerKeys
	}
	return keys, err
}

// currentBunkerKeys answers the Bunker keys the account's Bunker was
// created with, as its control-plane row keeps them sealed, or none when
// the account has no Bunker.
func (h *harness) currentBunkerKeys(ctx context.Context, p *auth.Principal, key auth.ContentKey, _ json.RawMessage) (any, error) {
	defer clear(key[:])
	b, err := h.store.Controlplane.ChatBunkerStatus(ctx, store.CallerOf(p), string(p.InferenceKey))
	if refused := (*controlplane.Error)(nil); errors.As(err, &refused) && refused.StatusCode == http.StatusNotFound {
		return &bunkerKeysAnswer{}, nil
	}
	if err != nil {
		return nil, bunkerRefusal(err)
	}
	if len(b.SealedKeys) == 0 {
		return &bunkerKeysAnswer{}, nil
	}
	stored, err := h.store.OpenBunkerKeys(p, key, b.SealedKeys)
	if err != nil {
		return nil, err
	}
	return &bunkerKeysAnswer{keys: stored}, nil
}

// bunkerKeysAnswer is the answer of /v1/bunker/keys/current: {bunkerKeys},
// null when there are none. It is written as api.SecretResult, so the keys
// are cleared once sent.
type bunkerKeysAnswer struct {
	keys *bunker.Keys
}

func (a *bunkerKeysAnswer) AppendJSON(b []byte) []byte {
	b = append(b, `{"bunkerKeys":`...)
	if a.keys == nil {
		b = append(b, "null"...)
	} else {
		b = append(b, `{"owner":"`...)
		b = base64.StdEncoding.AppendEncode(b, a.keys.Owner[:])
		b = append(b, `","workspace":"`...)
		b = base64.StdEncoding.AppendEncode(b, a.keys.Workspace[:])
		b = append(b, `"}`...)
	}
	return append(b, "}\n"...)
}

func (a *bunkerKeysAnswer) Clear() { a.keys.Zero() }

// ensureBunker creates or starts the account's Bunker, without waiting for
// it to be ready. A Bunker it creates keeps the keys sent, sealed under the
// content key. Keys other than those the Bunker keeps, as a Bunker created
// by another of the account's devices does, are refused, and the client
// fetches the kept keys (/v1/bunker/keys/current) and adopts them.
func (h *harness) ensureBunker(ctx context.Context, p *auth.Principal, key auth.ContentKey, in *bunkerKeysRequest) (any, error) {
	defer clear(key[:])
	keys, err := in.keys()
	defer keys.Zero()
	if err != nil {
		return nil, err
	}
	sealed, err := h.store.SealBunkerKeys(p, key, keys)
	if err != nil {
		return nil, err
	}
	status, kept, err := h.bunker.Ensure(ctx, bunker.Caller{Account: store.CallerOf(p), ChatToken: bunker.HeldToken(p.InferenceKey)}, keys, sealed)
	if err != nil {
		return nil, bunkerRefusal(err)
	}
	if len(kept) == 0 {
		// A stopping Bunker, which the next ensure starts or creates
		// anew, and whose keys are compared then.
		return bunkerStatus{status}, nil
	}
	stored, err := h.store.OpenBunkerKeys(p, key, kept)
	defer stored.Zero()
	if err != nil {
		return nil, err
	}
	if !keys.Equal(stored) {
		return nil, bunker.ErrKeyMismatch
	}
	return bunkerStatus{status}, nil
}

// bunkerStatus is the answer of /v1/bunker/ensure.
type bunkerStatus struct {
	Status bunker.Status `json:"status"`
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

// bunkerToDelete is a session on the account's Bunker for a delete that
// sent its Bunker keys, or nil when there is nothing to delete there: the
// harness offers no Bunkers, the request sent no keys, or the account has
// no Bunker, which a delete never creates. A Bunker that is starting,
// cannot be reached, or does not open with the keys refuses the delete,
// which then deletes nothing. The caller closes the session.
func (h *harness) bunkerToDelete(ctx context.Context, p *auth.Principal, key auth.ContentKey, in *api.BunkerKeysRequest) (bunker.Session, error) {
	defer clear(key[:])
	defer in.ClearBunkerKeys()
	if h.bunker == nil {
		return nil, nil
	}
	keys, err := bunker.FromRequest(in)
	defer keys.Zero()
	if err != nil || keys == nil {
		return nil, err
	}
	caller := bunker.Caller{Account: store.CallerOf(p), ChatToken: bunker.HeldToken(p.InferenceKey)}
	exists, err := h.bunker.Exists(ctx, caller)
	if err != nil {
		return nil, bunkerRefusal(err)
	}
	if !exists {
		return nil, nil
	}
	sealed, err := h.store.SealBunkerKeys(p, key, keys)
	if err != nil {
		return nil, err
	}
	session, err := h.bunker.Connect(ctx, caller, keys, sealed)
	if err != nil {
		return nil, bunkerRefusal(err)
	}
	return session, nil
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
