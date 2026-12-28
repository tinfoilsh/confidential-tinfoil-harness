package controlplane

import (
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"net/url"
	"time"
)

// ChatBunkerPath is where the control plane keeps each chat account's
// Bunker for the harness: it creates, starts and keeps it alive, and relays
// its attestation. It stops and decommissions Bunkers itself.
const ChatBunkerPath = "/api/sync/bunker/chat"

const DeferredCleanupSuffix = "/deferred"

// HeaderChatToken carries, on a chat Bunker call, the chat token the
// user's request or run holds, expired or not, which proves the user is
// behind the call as the body of a chat token renewal does. Ensure, renew
// and attestation need it; status goes without it when the caller holds
// none, so an account without chat access still learns whether it has a
// Bunker. The control plane names it contract.HeldChatTokenHeader.
const HeaderChatToken = "X-Chat-Token"

// StatusOwnerKeyMismatch refuses to ensure a chat account's Bunker under
// an owner key other than the one it was created with.
const StatusOwnerKeyMismatch = "OWNER_KEY_MISMATCH"

// maxAttestationBytes bounds a relayed attestation document, as the Bunker
// bounds the one it serves.
const maxAttestationBytes = 32 << 20

// maxChatBunkerResponseBytes bounds the control plane's other answers about
// a chat Bunker.
const maxChatBunkerResponseBytes = 64 << 10

// ChatBunker is a chat account's Bunker as the control plane reports it.
type ChatBunker struct {
	ID              string `json:"id"`
	DeferredCleanup bool   `json:"deferred_cleanup"`
	// Status is starting, running, stopping, stopped or failed.
	Status string `json:"status"`
	// Domain is the host the harness opens SSH to, on SSHPort, the port
	// the Bunker's deployment publishes; 0 while it has none.
	Domain  string `json:"domain"`
	SSHPort int    `json:"ssh_port"`
	// InstanceID is the instance the Bunker's launch measured, which its
	// attested configuration must name.
	InstanceID string `json:"instance_id"`
	// LeaseExpiresAt is when the control plane stops it unless renewed;
	// nil when it holds no lease.
	LeaseExpiresAt *time.Time `json:"lease_expires_at"`
	// SealedKeys are the sealed Bunker keys the Bunker was created with,
	// opaque to the control plane.
	SealedKeys []byte `json:"sealed_keys"`
	// Config is the exact configuration the Bunker was deployed with, as
	// JSON text, and ConfigName the name the config registry endorses it
	// under, ending in "/" and its SHA-256. Repo and Tag are the release it
	// was rendered from. They come with SSHPort, once the deployment has
	// settled, and are empty until then. The harness trusts none of them:
	// it checks Config against the release, and the attestation against
	// Config's digest.
	Config     string `json:"config"`
	ConfigName string `json:"config_name"`
	Repo       string `json:"repo"`
	Tag        string `json:"tag"`
}

// EnsureChatBunkerRequest creates a chat account's Bunker under
// OwnerPublicKey, keeping SealedKeys, the account's Bunker keys sealed
// under the content key whose id is KeyID, as the sync blobs name it. An
// existing Bunker ignores SealedKeys and KeyID.
type EnsureChatBunkerRequest struct {
	DeferredCleanup bool   `json:"deferred_cleanup,omitempty"`
	OwnerPublicKey  string `json:"owner_public_key"`
	SealedKeys      []byte `json:"sealed_keys"`
	KeyID           string `json:"key_id"`
}

type BunkerDeletion struct {
	DeletionID int64  `json:"deletion_id"`
	ChatID     string `json:"chat_id"`
}

func (c *Client) BunkerDeletions(ctx context.Context, caller Caller, token, containerID string, ack []int64) ([]BunkerDeletion, error) {
	body, err := json.Marshal(struct {
		ContainerID string  `json:"container_id"`
		Ack         []int64 `json:"ack,omitempty"`
	}{containerID, ack})
	if err != nil {
		return nil, err
	}
	var out struct {
		Deletions []BunkerDeletion `json:"deletions"`
	}
	if err := c.chatBunkerCall(ctx, http.MethodPost, "/deletions", nil, body, caller, token, &out); err != nil {
		return nil, err
	}
	if out.Deletions == nil {
		return nil, fmt.Errorf("controlplane: missing chat Bunker deletion batch")
	}
	return out.Deletions, nil
}

// EnsureChatBunker creates the caller's chat account's Bunker if it has
// none, starts it if it is stopped, and renews its lease, without waiting
// for it to be ready. It is refused with StatusOwnerKeyMismatch when the
// Bunker was created under another owner key.
func (c *Client) EnsureChatBunker(ctx context.Context, caller Caller, chatToken string, in EnsureChatBunkerRequest) (*ChatBunker, error) {
	body, err := json.Marshal(in)
	if err != nil {
		return nil, err
	}
	var out ChatBunker
	if err := c.chatBunkerCall(ctx, http.MethodPost, "/ensure", nil, body, caller, chatToken, &out); err != nil {
		return nil, err
	}
	return &out, nil
}

// ChatBunkerStatus reports the caller's chat account's Bunker; a 404 Error
// when it has none. chatToken may be empty.
func (c *Client) ChatBunkerStatus(ctx context.Context, caller Caller, chatToken string) (*ChatBunker, error) {
	var out ChatBunker
	if err := c.chatBunkerCall(ctx, http.MethodGet, "/status", nil, nil, caller, chatToken, &out); err != nil {
		return nil, err
	}
	return &out, nil
}

// RenewChatBunker extends the lease of the caller's chat account's Bunker
// and returns when it now lapses; a 404 Error when it has none.
func (c *Client) RenewChatBunker(ctx context.Context, caller Caller, chatToken string) (time.Time, error) {
	var out struct {
		LeaseExpiresAt time.Time `json:"lease_expires_at"`
	}
	if err := c.chatBunkerCall(ctx, http.MethodPost, "/renew", nil, nil, caller, chatToken, &out); err != nil {
		return time.Time{}, err
	}
	return out.LeaseExpiresAt, nil
}

// DecommissionChatBunker marks the caller's chat account's Bunker and its
// workspace volume for deletion without starting compute.
func (c *Client) DecommissionChatBunker(ctx context.Context, caller Caller, chatToken string) error {
	return c.chatBunkerCall(ctx, http.MethodPost, "/decommission", nil, nil, caller, chatToken, nil)
}

// ChatBunkerAttestation is the attestation document the caller's chat
// account's Bunker serves for nonce, relayed by the control plane as it
// came. The document is untrusted until verified against nonce.
func (c *Client) ChatBunkerAttestation(ctx context.Context, caller Caller, chatToken string, nonce []byte) ([]byte, error) {
	if len(nonce) != 32 {
		return nil, fmt.Errorf("controlplane: an attestation nonce is 32 bytes, not %d", len(nonce))
	}
	req, err := c.chatBunkerRequest(ctx, http.MethodGet, "/attestation", url.Values{"nonce": {fmt.Sprintf("%x", nonce)}}, nil, caller, chatToken)
	if err != nil {
		return nil, err
	}
	resp, err := c.doRequest(req)
	if err != nil {
		return nil, err
	}
	defer resp.Body.Close()
	if resp.StatusCode/100 != 2 {
		raw, _ := io.ReadAll(io.LimitReader(resp.Body, maxChatBunkerResponseBytes))
		return nil, parseError(resp.StatusCode, raw)
	}
	raw, err := io.ReadAll(io.LimitReader(resp.Body, maxAttestationBytes+1))
	if err != nil {
		return nil, fmt.Errorf("controlplane: read %s/attestation: %w", ChatBunkerPath, err)
	}
	if len(raw) > maxAttestationBytes {
		return nil, fmt.Errorf("controlplane: %s/attestation is over %d bytes", ChatBunkerPath, maxAttestationBytes)
	}
	return raw, nil
}

func (c *Client) chatBunkerRequest(ctx context.Context, method, sub string, query url.Values, body []byte, caller Caller, chatToken string) (*http.Request, error) {
	if caller.UserID == "" {
		return nil, fmt.Errorf("controlplane: clerk user id is required")
	}
	if chatToken == "" && caller.JWT == "" && sub != "/status" {
		return nil, fmt.Errorf("controlplane: a chat Bunker call needs the user's chat token")
	}
	target := c.baseURL + ChatBunkerPath + sub
	if len(query) > 0 {
		target += "?" + query.Encode()
	}
	var reader io.Reader
	if body != nil {
		reader = bytes.NewReader(body)
	}
	req, err := http.NewRequestWithContext(ctx, method, target, reader)
	if err != nil {
		return nil, err
	}
	if body != nil {
		req.Header.Set(HeaderContentType, "application/json")
	}
	c.addAuth(req, caller)
	if chatToken != "" {
		req.Header.Set(HeaderChatToken, chatToken)
	}
	return req, nil
}

func (c *Client) chatBunkerCall(ctx context.Context, method, sub string, query url.Values, body []byte, caller Caller, chatToken string, out any) error {
	req, err := c.chatBunkerRequest(ctx, method, sub, query, body, caller, chatToken)
	if err != nil {
		return err
	}
	resp, err := c.doRequest(req)
	if err != nil {
		return err
	}
	defer resp.Body.Close()
	raw, err := io.ReadAll(io.LimitReader(resp.Body, maxChatBunkerResponseBytes))
	if resp.StatusCode/100 != 2 {
		return parseError(resp.StatusCode, raw)
	}
	if err != nil {
		return fmt.Errorf("controlplane: read %s%s: %w", ChatBunkerPath, sub, err)
	}
	if out == nil {
		return nil
	}
	if err := json.Unmarshal(raw, out); err != nil {
		return fmt.Errorf("controlplane: decode %s%s: %w", ChatBunkerPath, sub, err)
	}
	return nil
}
