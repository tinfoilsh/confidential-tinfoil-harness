package cpstub

import (
	"cmp"
	"encoding/json"
	"net/http"
	"regexp"
	"slices"
	"strings"
	"sync"
	"time"

	"github.com/google/uuid"
	"github.com/tinfoilsh/confidential-tinfoil-harness/internal/controlplane"
)

// ChatBunker is a chat account's Bunker as the stub keeps it.
type ChatBunker struct {
	DeferredCleanup                bool
	Deletions                      []controlplane.BunkerDeletion
	nextDeletion                   int64
	ID, Status, Domain, InstanceID string
	// SSHPort is the port its deployment publishes SSH on; 0 reports none.
	SSHPort int
	// OwnerPublicKey is the key the Bunker was created with, which every
	// later ensure must name; SealedKeys and KeyID are what the ensure that
	// created it sent.
	OwnerPublicKey string
	SealedKeys     []byte
	KeyID          string
	LeaseExpiresAt *time.Time
	// Starts counts creations and starts of a stopped Bunker; Renewals the
	// lease renewals, by ensure or renew.
	Starts, Renewals int
	// Nonces are the nonces its attestation was fetched for, in order.
	Nonces []string
	// TornDown marks a Bunker a start fresh is tearing down: ensure answers
	// it stopping, without sealed keys, whatever owner key it is sent, and
	// the other routes answer 404, until a test deletes it as the reaper
	// would.
	TornDown bool
	// Config, ConfigName, Repo and Tag are the deployment the routes
	// report, as Deploy filled them in.
	Config, ConfigName, Repo, Tag string
}

// ChatBunkers are the chat Bunkers the stub's control plane keeps, one per
// chat account: the personal store's under the user's id and each
// workspace's under the workspace's account, as the workspace gate routes
// a request. A test
// holds Mu while it reads or changes them once the server is up.
type ChatBunkers struct {
	Mu sync.Mutex
	// Bunkers by chat account: the user's id, or the workspace's account.
	Bunkers map[string]*ChatBunker
	// Domain is the host a created Bunker reports, and SSHPort its SSH
	// port, defaultSSHPort when zero.
	Domain  string
	SSHPort int
	// StartAs is the status a created or started Bunker reports; empty is
	// running. A test moves it on with Bunkers[account].Status.
	StartAs string
	// Token decides whether the held chat token a call presents proves user
	// in org; nil accepts any token that is not empty. A refused call is
	// answered 401, as the control plane answers a token it cannot verify.
	Token func(user, org, token string) bool
	// Subscribed decides whether user in org holds an active chat subscription;
	// nil grants access.
	Subscribed func(user, org string) bool
	// Attest answers an attestation fetch for the Bunker and the nonce, as
	// the Bunker would through the control plane's relay; nil answers 502.
	Attest func(b ChatBunker, nonce string) (status int, body []byte)
	// Fail, when not zero, is the status every chat Bunker call is answered
	// with.
	Fail int
	// Deploy fills in a created Bunker's deployment, as the control plane
	// renders its release's template for it; nil leaves it empty.
	Deploy func(b *ChatBunker)
}

// defaultSSHPort is the SSH port a created Bunker reports unless a test
// names one: not 22, as a real Bunker's published port is not.
const defaultSSHPort = 30022

var chatBunkerNonce = regexp.MustCompile(`^[0-9a-f]{64}$`)

// maxSealedKeys bounds the sealed keys an ensure sends.
const maxSealedKeys = 16 << 10

func (s *Store) registerChatBunkerRoutes() {
	s.mux.HandleFunc("POST "+controlplane.ChatBunkerPath+"/deletions", s.chatBunker(true, true, s.handleBunkerDeletions))
	s.mux.HandleFunc("POST "+controlplane.ChatBunkerPath+"/ensure", s.chatBunker(true, true, s.handleEnsureChatBunker))
	s.mux.HandleFunc("GET "+controlplane.ChatBunkerPath+"/status", s.chatBunker(false, false, s.handleChatBunkerStatus))
	s.mux.HandleFunc("POST "+controlplane.ChatBunkerPath+"/renew", s.chatBunker(true, true, s.handleRenewChatBunker))
	s.mux.HandleFunc("GET "+controlplane.ChatBunkerPath+"/attestation", s.chatBunker(true, true, s.handleChatBunkerAttestation))
	s.mux.HandleFunc("POST "+controlplane.ChatBunkerPath+"/decommission", s.chatBunker(true, false, s.handleDecommissionChatBunker))
}

// chatBunker refuses a call with a held chat token Token refuses, or
// without one when the route needs one, as every route but status does,
// and answers Fail when set, before serving it.
func (s *Store) chatBunker(needsToken, needsSubscription bool, serve func(w http.ResponseWriter, r *http.Request, cb *ChatBunkers)) http.HandlerFunc {
	return func(w http.ResponseWriter, r *http.Request) {
		cb := s.ChatBunkers
		token := r.Header.Get(controlplane.HeaderChatToken)
		bearer, hasBearer := strings.CutPrefix(r.Header.Get(controlplane.HeaderAuth), "Bearer ")
		hasBearer = hasBearer && bearer != ""
		user, org := r.Header.Get(controlplane.HeaderClerkUserID), r.Header.Get(controlplane.HeaderClerkOrgID)
		cb.Mu.Lock()
		check, subscribed, fail := cb.Token, cb.Subscribed, cb.Fail
		cb.Mu.Unlock()
		switch {
		case user == "" || needsToken && token == "" && !hasBearer || token != "" && check != nil && !check(user, org, token):
			chatBunkerError(w, http.StatusUnauthorized, "", "the held chat token is required")
		case fail != 0:
			chatBunkerError(w, fail, "", "the chat Bunker call failed")
		case needsSubscription && subscribed != nil && !subscribed(user, org):
			chatBunkerError(w, http.StatusPaymentRequired, "", "an active Tinfoil Chat subscription is required")
		default:
			serve(w, r, cb)
		}
	}
}

func chatBunkerError(w http.ResponseWriter, status int, code, message string) {
	body := map[string]string{"error": message}
	if code != "" {
		body["code"] = code
	}
	writeJSON(w, status, body)
}

func chatBunkerView(b *ChatBunker) controlplane.ChatBunker {
	return controlplane.ChatBunker{ID: b.ID, Status: b.Status, Domain: b.Domain, SSHPort: b.SSHPort, InstanceID: b.InstanceID, LeaseExpiresAt: b.LeaseExpiresAt, SealedKeys: b.SealedKeys,
		DeferredCleanup: b.DeferredCleanup,
		Config:          b.Config, ConfigName: b.ConfigName, Repo: b.Repo, Tag: b.Tag}
}

func (s *Store) handleBunkerDeletions(w http.ResponseWriter, r *http.Request, cb *ChatBunkers) {
	var in struct {
		ContainerID string  `json:"container_id"`
		Ack         []int64 `json:"ack"`
	}
	if err := json.NewDecoder(r.Body).Decode(&in); err != nil {
		w.WriteHeader(http.StatusBadRequest)
		return
	}
	cb.Mu.Lock()
	defer cb.Mu.Unlock()
	b := cb.Bunkers[s.owner(r)]
	if b == nil || b.TornDown || b.ID != in.ContainerID {
		w.WriteHeader(http.StatusNotFound)
		return
	}
	b.Deletions = slices.DeleteFunc(b.Deletions, func(d controlplane.BunkerDeletion) bool {
		return slices.Contains(in.Ack, d.DeletionID)
	})
	pending := append([]controlplane.BunkerDeletion{}, b.Deletions...)
	writeJSON(w, http.StatusOK, map[string]any{"deletions": pending})
}

func (cb *ChatBunkers) renew(b *ChatBunker) {
	const chatBunkerLease = 7 * time.Minute
	lease := time.Now().Add(chatBunkerLease).UTC()
	b.LeaseExpiresAt = &lease
	b.Renewals++
}

func (s *Store) handleEnsureChatBunker(w http.ResponseWriter, r *http.Request, cb *ChatBunkers) {
	var in controlplane.EnsureChatBunkerRequest
	if err := json.NewDecoder(r.Body).Decode(&in); err != nil || in.OwnerPublicKey == "" || len(in.SealedKeys) == 0 || len(in.SealedKeys) > maxSealedKeys || in.KeyID == "" {
		chatBunkerError(w, http.StatusBadRequest, "", "owner_public_key, sealed_keys of at most 16 KiB and key_id are required")
		return
	}
	account := s.owner(r)
	cb.Mu.Lock()
	defer cb.Mu.Unlock()
	start := cb.StartAs
	if start == "" {
		start = "running"
	}
	b := cb.Bunkers[account]
	if b == nil && s.CurrentKeyID != "" && in.KeyID != s.CurrentKeyID {
		// Keys sealed under a content key the account moved off, refused
		// as a sync write's are.
		keyConflict(w, controlplane.StatusStaleKey, map[string]string{"current_key_id": s.CurrentKeyID, "current_etag": FormatETag(s.KeyETag)})
		return
	}
	if b == nil {
		b = &ChatBunker{ID: uuid.NewString(), Status: "stopped", Domain: cb.Domain, SSHPort: cmp.Or(cb.SSHPort, defaultSSHPort), InstanceID: uuid.NewString(), OwnerPublicKey: in.OwnerPublicKey, SealedKeys: in.SealedKeys, KeyID: in.KeyID}
		if cb.Deploy != nil {
			cb.Deploy(b)
		}
		cb.Bunkers[account] = b
	}
	if b.TornDown {
		view := chatBunkerView(b)
		view.Status, view.SealedKeys = "stopping", nil
		writeJSON(w, http.StatusOK, view)
		return
	}
	if b.OwnerPublicKey != in.OwnerPublicKey {
		chatBunkerError(w, http.StatusConflict, controlplane.StatusOwnerKeyMismatch, "the chat Bunker of this account was created with another owner key")
		return
	}
	if b.Status == "stopped" || b.Status == "failed" {
		b.Status = start
		b.Starts++
	}
	cb.renew(b)
	writeJSON(w, http.StatusOK, chatBunkerView(b))
}

func (s *Store) handleChatBunkerStatus(w http.ResponseWriter, r *http.Request, cb *ChatBunkers) {
	cb.Mu.Lock()
	defer cb.Mu.Unlock()
	b := cb.Bunkers[s.owner(r)]
	if b != nil && b.TornDown {
		b = nil
	}
	if b == nil {
		chatBunkerError(w, http.StatusNotFound, "", "this account has no chat Bunker")
		return
	}
	writeJSON(w, http.StatusOK, chatBunkerView(b))
}

func (s *Store) handleRenewChatBunker(w http.ResponseWriter, r *http.Request, cb *ChatBunkers) {
	cb.Mu.Lock()
	defer cb.Mu.Unlock()
	b := cb.Bunkers[s.owner(r)]
	if b != nil && b.TornDown {
		b = nil
	}
	if b == nil {
		chatBunkerError(w, http.StatusNotFound, "", "this account has no chat Bunker")
		return
	}
	cb.renew(b)
	writeJSON(w, http.StatusOK, map[string]any{"lease_expires_at": b.LeaseExpiresAt})
}

func (s *Store) handleDecommissionChatBunker(w http.ResponseWriter, r *http.Request, cb *ChatBunkers) {
	cb.Mu.Lock()
	defer cb.Mu.Unlock()
	if b := cb.Bunkers[s.owner(r)]; b != nil {
		b.TornDown = true
		b.SealedKeys = nil
	}
	w.WriteHeader(http.StatusNoContent)
}

func (s *Store) handleChatBunkerAttestation(w http.ResponseWriter, r *http.Request, cb *ChatBunkers) {
	nonce := r.URL.Query().Get("nonce")
	if !chatBunkerNonce.MatchString(nonce) {
		chatBunkerError(w, http.StatusBadRequest, "", "nonce must be 64 lowercase hex characters")
		return
	}
	cb.Mu.Lock()
	b := cb.Bunkers[s.owner(r)]
	attest := cb.Attest
	var copied ChatBunker
	if b != nil && b.TornDown {
		b = nil
	}
	if b != nil {
		b.Nonces = append(b.Nonces, nonce)
		copied = *b
	}
	cb.Mu.Unlock()
	switch {
	case b == nil:
		chatBunkerError(w, http.StatusNotFound, "", "this account has no chat Bunker")
	case attest == nil:
		chatBunkerError(w, http.StatusBadGateway, "", "attestation unavailable")
	default:
		status, body := attest(copied, nonce)
		w.Header().Set("Content-Type", "application/json")
		w.WriteHeader(status)
		w.Write(body)
	}
}
