package bunker

import (
	"cmp"
	"context"
	"crypto/rand"
	"errors"
	"fmt"
	"log/slog"
	"net"
	"net/http"
	"regexp"
	"strconv"
	"sync"
	"time"

	"github.com/tinfoilsh/bunker-verifier"
	"github.com/tinfoilsh/confidential-tinfoil-harness/internal/api"
	"github.com/tinfoilsh/confidential-tinfoil-harness/internal/controlplane"
	"golang.org/x/crypto/ssh"
)

// Config is how a Remote reaches chat accounts' Bunkers.
type Config struct {
	// Controlplane creates, starts and renews Bunkers, and relays their
	// attestation. Required.
	Controlplane *controlplane.Client
	// Releases fetches the release templates a Bunker's config is checked
	// against, and Provenance verifies who built them and the images they
	// run; GitHub when nil.
	Releases   ReleaseSource
	Provenance ProvenanceVerifier
	// Verifier verifies a Bunker's attestation; TinfoilVerifier when nil.
	Verifier Verifier
	// Unlocker unlocks a Bunker's workspace; WorkspaceUnlock when nil.
	Unlocker Unlocker
	// Dial opens the connections SSH runs over; TCP when nil.
	Dial DialFunc
	// StartWait is how long Connect waits for a starting Bunker before it
	// answers ErrStarting, so the client retries rather than holds the
	// request; defaultStartWait when zero.
	StartWait time.Duration
	// Poll is how often Connect asks whether a starting Bunker is ready;
	// defaultPoll when zero.
	Poll time.Duration
	// ReconnectWait is how long Connect tries to sign in again once the
	// workspace is unlocked and the Bunker restarts its SSH server;
	// defaultReconnectWait when zero.
	ReconnectWait time.Duration
}

const (
	// A cold start typically takes 30 to 40 seconds before the SSH port and
	// attestation endpoint settle.
	defaultStartWait     = 60 * time.Second
	defaultPoll          = 2 * time.Second
	minStartPoll         = 100 * time.Millisecond
	defaultReconnectWait = time.Minute
	defaultAttestWait    = 15 * time.Second
)

// Remote is the bunker.Client that reaches real Bunkers: through the
// control plane, which starts them and relays their attestation, and over
// SSH, to the address and host key the attestation proved.
type Remote struct {
	cfg      Config
	releases *releases
	now      func() time.Time
}

var _ Client = (*Remote)(nil)

var (
	defaultVerifier Verifier = TinfoilVerifier{}
	defaultUnlocker Unlocker = WorkspaceUnlock{}
)

// NewRemote checks cfg and fills in its defaults.
func NewRemote(cfg Config) (*Remote, error) {
	if cfg.Controlplane == nil {
		return nil, errors.New("bunker: a control plane client is required")
	}
	github := NewGitHub()
	if cfg.Releases == nil {
		cfg.Releases = github
	}
	if cfg.Provenance == nil {
		cfg.Provenance = github
	}
	if cfg.Verifier == nil {
		cfg.Verifier = defaultVerifier
	}
	if cfg.Unlocker == nil {
		cfg.Unlocker = defaultUnlocker
	}
	if cfg.Dial == nil {
		cfg.Dial = defaultDial
	}
	cfg.StartWait = cmp.Or(cfg.StartWait, defaultStartWait)
	cfg.Poll = cmp.Or(cfg.Poll, defaultPoll)
	cfg.ReconnectWait = cmp.Or(cfg.ReconnectWait, defaultReconnectWait)
	return &Remote{cfg: cfg, releases: newReleases(cfg.Releases, cfg.Provenance), now: time.Now}, nil
}

// unavailable wraps why a Bunker could not be reached as ErrUnavailable,
// keeping the cause for logs; the client sees ErrUnavailable alone.
func unavailable(cause error) error { return fmt.Errorf("%w: %w", ErrUnavailable, cause) }

// controlplaneError is a refused or failed control plane call as a Bunker
// call answers it: ErrKeyMismatch for a Bunker created under another owner
// key, and otherwise ErrUnavailable. A context that ended stays as it is.
func controlplaneError(err error) error {
	if errors.Is(err, context.Canceled) || errors.Is(err, context.DeadlineExceeded) {
		return err
	}
	if refused := (*controlplane.Error)(nil); errors.As(err, &refused) && refused.Code == controlplane.StatusOwnerKeyMismatch {
		return fmt.Errorf("%w: %w", ErrKeyMismatch, err)
	}
	if refused := (*controlplane.Error)(nil); errors.As(err, &refused) && refused.Code == controlplane.StatusStaleKey {
		// Keys sealed under a content key the account moved off, refused
		// as the store refuses a sync write's.
		stale := api.Err(409, "KEY_MISMATCH", "The stored data uses another content key")
		stale.KeyID = refused.CurrentKeyID
		return stale
	}
	return unavailable(err)
}

// chatToken is the held chat token the caller's control plane calls carry.
// A refusal to give one (a run whose access was not renewed) is returned as
// it is.
func chatToken(ctx context.Context, caller Caller) (string, error) {
	if caller.ChatToken != nil {
		token, err := caller.ChatToken(ctx)
		if err != nil {
			return "", err
		}
		if token != "" {
			return string(token), nil
		}
	}
	if caller.Account.JWT != "" {
		return "", nil
	}
	return "", unavailable(errors.New("bunker: the caller holds no chat token"))
}

// knownStatus is the status the control plane reported, a Bunker that is
// stopping as one starting.
func knownStatus(s string) (Status, error) {
	switch status := Status(s); status {
	case StatusStarting, StatusRunning, StatusStopped, StatusFailed:
		return status, nil
	case "stopping":
		return StatusStarting, nil
	}
	return "", unavailable(fmt.Errorf("bunker: the control plane reported status %q", s))
}

// errNoKeys refuses a call made without the Bunker keys, which its caller
// requires before it calls.
var errNoKeys = errors.New("bunker: the Bunker keys are required")

func (r *Remote) Ensure(ctx context.Context, caller Caller, keys *Keys, sealed SealedKeys) (Status, []byte, error) {
	if keys.IsZero() {
		return "", nil, errNoKeys
	}
	token, err := chatToken(ctx, caller)
	if err != nil {
		return "", nil, err
	}
	b, err := r.cfg.Controlplane.EnsureChatBunker(ctx, caller.Account, token, r.ensureRequest(keys, sealed))
	if err != nil {
		return "", nil, controlplaneError(err)
	}
	status, err := knownStatus(b.Status)
	if b.Status == "stopping" {
		// A stopping Bunker may be one a start fresh is tearing down,
		// whose keys are no longer the account's.
		return status, nil, err
	}
	return status, b.SealedKeys, err
}

func (r *Remote) ensureRequest(keys *Keys, sealed SealedKeys) controlplane.EnsureChatBunkerRequest {
	return controlplane.EnsureChatBunkerRequest{OwnerPublicKey: keys.OwnerPublicKey(), SealedKeys: sealed.Sealed, KeyID: sealed.KeyID, DeferredCleanup: true}
}

func (r *Remote) Renew(ctx context.Context, caller Caller) error {
	token, err := chatToken(ctx, caller)
	if err != nil {
		return err
	}
	if _, err := r.cfg.Controlplane.RenewChatBunker(ctx, caller.Account, token); err != nil {
		return controlplaneError(err)
	}
	return nil
}

func (r *Remote) Exists(ctx context.Context, caller Caller) (bool, error) {
	record, err := r.StoredKeys(ctx, caller)
	return record != nil, err
}

func (r *Remote) StoredKeys(ctx context.Context, caller Caller) (*KeyRecord, error) {
	// An account without chat access may still have a Bunker, and its
	// deletes must find it, so the status goes without a token the caller
	// does not hold.
	token, _ := chatToken(ctx, caller)
	b, err := r.cfg.Controlplane.ChatBunkerStatus(ctx, caller.Account, token)
	if refused := (*controlplane.Error)(nil); errors.As(err, &refused) && refused.StatusCode == http.StatusNotFound {
		return nil, nil
	}
	if err != nil {
		return nil, controlplaneError(err)
	}
	return &KeyRecord{Sealed: b.SealedKeys, DeferredCleanup: b.DeferredCleanup}, nil
}

func (r *Remote) Decommission(ctx context.Context, caller Caller) error {
	token, err := chatToken(ctx, caller)
	if err != nil {
		return err
	}
	if err := r.cfg.Controlplane.DecommissionChatBunker(ctx, caller.Account, token); err != nil {
		return controlplaneError(err)
	}
	return nil
}

// Connect returns a session on the caller's Bunker over a new connection:
// it ensures the Bunker, waits for it to run, verifies its attestation,
// signs in to the attested host key, unlocks the workspace and renews the
// lease. Nothing is sent to the Bunker before its release and attestation
// are verified.
func (r *Remote) Connect(ctx context.Context, caller Caller, keys *Keys, sealed SealedKeys) (Session, error) {
	if keys.IsZero() {
		return nil, errNoKeys
	}
	token, err := chatToken(ctx, caller)
	if err != nil {
		return nil, err
	}
	b, err := r.waitRunning(ctx, caller, token, r.ensureRequest(keys, sealed))
	if err != nil {
		return nil, err
	}
	attested, w, err := r.attest(ctx, caller, token, b, keys.OwnerPublicKey())
	if err != nil {
		return nil, err
	}
	verified := Attestation{ConfigDigest: w.digest, Release: b.Tag, VerifiedAt: r.now().UTC()}
	// The port, like the domain, is the untrusted control plane's routing:
	// whatever answers there must sign in with the host key the
	// attestation named, or the connection is refused.
	conn, err := r.open(ctx, net.JoinHostPort(b.Domain, strconv.Itoa(b.SSHPort)), attested.HostKey, keys)
	if err != nil {
		return nil, err
	}
	if b.DeferredCleanup {
		if err := r.cleanWorkspace(ctx, conn, caller, token, b.ID); err != nil {
			conn.Close()
			return nil, ended(ctx, unavailable(err))
		}
	}
	// Ensuring renewed the lease already; a renewal that fails now leaves
	// the working connection to the next renewal.
	if _, err := r.cfg.Controlplane.RenewChatBunker(ctx, caller.Account, token); err != nil {
		slog.Warn("renew the Bunker's lease once connected", "bunker", b.ID, "error", err)
	}
	return &sshSession{conn: conn, attestation: verified}, nil
}

// Populate only the verifier's cache of signed templates and verified images
// while the guest boots. attest always checks the final running configuration.
func (r *Remote) prepareRelease(ctx context.Context, starting *controlplane.ChatBunker, wg *sync.WaitGroup) context.CancelFunc {
	ctx, cancel := context.WithCancel(ctx)
	wg.Go(func() {
		defer cancel()
		defer func() { api.Rescued("Bunker release preparation", recover()) }()
		if _, err := r.releases.resolveWorkload(ctx, starting); err != nil && ctx.Err() == nil {
			slog.Debug("could not prepare Bunker release during boot")
		}
	})
	return cancel
}

// waitRunning ensures the Bunker and waits for it to run with its SSH port
// published, until StartWait passes or ctx is about to end, then answers
// ErrStarting. A running Bunker reported without a port or a config is one
// whose deployment has not settled, and is waited for as a starting one; a
// port no TCP port can be is refused.
func (r *Remote) waitRunning(ctx context.Context, caller Caller, token string, ensure controlplane.EnsureChatBunkerRequest) (*controlplane.ChatBunker, error) {
	deadline := r.now().Add(r.cfg.StartWait)
	if d, ok := ctx.Deadline(); ok && d.Add(-time.Second).Before(deadline) {
		deadline = d.Add(-time.Second)
	}
	ctx, cancel := context.WithDeadlineCause(ctx, deadline, ErrStarting)
	var preparation sync.WaitGroup
	defer func() {
		cancel()
		preparation.Wait()
	}()
	b, err := r.cfg.Controlplane.EnsureChatBunker(ctx, caller.Account, token, ensure)
	var preparing *controlplane.ChatBunker
	var stopPreparation context.CancelFunc
	for {
		if ctx.Err() != nil {
			return nil, context.Cause(ctx)
		}
		if err != nil {
			return nil, controlplaneError(err)
		}
		status, statusErr := knownStatus(b.Status)
		if statusErr != nil {
			return nil, statusErr
		}
		if preparing != nil && (b.ID != preparing.ID || b.InstanceID != preparing.InstanceID ||
			b.Repo != preparing.Repo || b.Tag != preparing.Tag || b.ConfigName != preparing.ConfigName || b.Config != preparing.Config) {
			stopPreparation()
			preparation.Wait()
			preparing = nil
		}
		switch {
		case status == StatusRunning && b.SSHPort > 0 && b.SSHPort <= 65535 && b.Config != "":
			preparation.Wait()
			return b, nil
		case status == StatusRunning && (b.SSHPort < 0 || b.SSHPort > 65535):
			return nil, unavailable(fmt.Errorf("bunker: the control plane reported SSH port %d", b.SSHPort))
		case status == StatusFailed:
			return nil, unavailable(errors.New("bunker: the Bunker failed to start"))
		}
		if preparing == nil && b.Status == string(StatusStarting) && b.Config != "" {
			preparing = b
			stopPreparation = r.prepareRelease(ctx, b, &preparation)
		}
		// Fit a last status check inside the budget, including the HTTP call.
		remaining := deadline.Sub(r.now())
		select {
		case <-time.After(min(r.cfg.Poll, max(minStartPoll, remaining/2))):
		case <-ctx.Done():
			return nil, context.Cause(ctx)
		}
		// A stopped Bunker is started by ensuring it, and a stopping one,
		// which may be one a start fresh is tearing down and the status
		// route no longer reports, is ensured until it is created anew.
		if b.Status == string(StatusStopped) || b.Status == "stopping" {
			b, err = r.cfg.Controlplane.EnsureChatBunker(ctx, caller.Account, token, ensure)
		} else {
			b, err = r.cfg.Controlplane.ChatBunkerStatus(ctx, caller.Account, token)
		}
	}
}

// domainPattern is a host name or address the harness dials, without a
// port, a path or anything a URL would add.
var domainPattern = regexp.MustCompile(`^[A-Za-z0-9]([A-Za-z0-9.-]{0,251}[A-Za-z0-9])?$`)

// isTransientAttestationError reports whether an attestation relay error is a
// temporary startup or handoff failure worth retrying before giving up.
func isTransientAttestationError(err error) bool {
	if errors.Is(err, context.Canceled) || errors.Is(err, context.DeadlineExceeded) {
		return false
	}
	var cpe *controlplane.Error
	if !errors.As(err, &cpe) {
		return true
	}
	if cpe.Code == controlplane.StatusOwnerKeyMismatch || cpe.Code == controlplane.StatusStaleKey {
		return false
	}
	switch cpe.StatusCode {
	case http.StatusConflict, http.StatusBadGateway, http.StatusServiceUnavailable, http.StatusGatewayTimeout:
		return true
	}
	return false
}

// attest verifies the Bunker before anything is sent to it, as the CLI
// does a bunker it reaches directly: its config is its release's
// (resolveWorkload), it measures this account's owner key, the instance the
// control plane reported and direct SSH (binding), and its attestation for
// a fresh nonce matches the config (attestDirect). Every refusal is logged
// and answered ErrUnavailable.
func (r *Remote) attest(ctx context.Context, caller Caller, token string, b *controlplane.ChatBunker, owner string) (*Attested, *workload, error) {
	refuse := func(err error) (*Attested, *workload, error) {
		if ctx.Err() != nil {
			return nil, nil, ctx.Err()
		}
		slog.Warn("a Bunker was refused", "bunker", b.ID, "repo", b.Repo, "tag", b.Tag, "config_name", b.ConfigName, "error", err)
		return nil, nil, unavailable(err)
	}
	if !domainPattern.MatchString(b.Domain) {
		return refuse(fmt.Errorf("bunker: the control plane reported domain %q", b.Domain))
	}
	w, err := r.releases.resolveWorkload(ctx, b)
	if err != nil {
		return refuse(err)
	}
	if err := binding(w.env, b, owner); err != nil {
		return refuse(err)
	}
	attestWait := min(defaultAttestWait, r.cfg.ReconnectWait)
	deadline := r.now().Add(attestWait)
	wait := min(500*time.Millisecond, r.cfg.Poll)
	var (
		nonce []byte
		doc   []byte
	)
	for {
		nonce = make([]byte, 32)
		rand.Read(nonce)
		doc, err = r.cfg.Controlplane.ChatBunkerAttestation(ctx, caller.Account, token, nonce)
		if err == nil {
			break
		}
		if !isTransientAttestationError(err) || !r.pause(ctx, deadline, wait) {
			return nil, nil, controlplaneError(err)
		}
		wait = min(2*wait, 2*time.Second)
	}
	attested, err := r.cfg.Verifier.Verify(doc, nonce, w.pin)
	if err == nil && (attested == nil || attested.HostKey == nil) {
		err = errUnverified
	}
	if err == nil && !attested.Expires.IsZero() && !r.now().Before(attested.Expires) {
		err = errors.New("bunker: the attestation is no longer fresh")
	}
	if err != nil {
		return refuse(err)
	}
	return attested, w, nil
}

// binding is the CLI's SandboxBinding for a chat Bunker, with the owner key
// check the CLI makes when it opens the Bunker's keys: the measured
// environment names this account's owner key, the instance the control
// plane reported, and NO_MONITOR "1", so SSH goes to the Bunker directly.
// The CLI's ValidateSandboxNetwork is left out: it reads the row's network
// policy, which the control plane reports and no attestation covers.
func binding(env map[string]string, b *controlplane.ChatBunker, owner string) error {
	// The env a chat Bunker's launch measures per instance: the owner key and
	// instance the control plane binds into the release's template, and the
	// direct-SSH switch every chat Bunker sets.
	expected := bunkerverifier.Binding{Owner: owner, Instance: b.InstanceID, Direct: true}
	return expected.Check(env)
}

// open signs in to the Bunker at addr, unlocking its workspace if it is
// locked, and returns a connection only once the Bunker is ready: its
// workspace unlocked, mounted and its full system up (Unlocker.Ready). The
// connection that unlocks is closed at once, as it may be the bootstrap SSH
// server's, which outlives the switch to the full system, and the Bunker is
// signed in to again until it is ready, within ReconnectWait.
func (r *Remote) open(ctx context.Context, addr string, hostKey ssh.PublicKey, keys *Keys) (*ssh.Client, error) {
	deadline := r.now().Add(r.cfg.ReconnectWait)
	unlocked := false
	for {
		conn, err := r.signInRetrying(ctx, addr, hostKey, &keys.Owner, deadline)
		if err != nil {
			return nil, err
		}
		locked, err := r.cfg.Unlocker.Locked(ctx, conn)
		var ready bool
		switch {
		case err == nil && locked && unlocked:
			conn.Close()
			return nil, unavailable(errWrongWorkspaceKey)
		case err == nil && locked:
			err = r.cfg.Unlocker.Unlock(ctx, conn, &keys.Workspace)
			if err == nil {
				conn.Close()
				unlocked = true
				r.pause(ctx, deadline, min(500*time.Millisecond, r.cfg.Poll))
				continue
			}
			if !errors.Is(err, ErrConnectionLost) {
				conn.Close()
				if ctx.Err() != nil {
					return nil, ctx.Err()
				}
				return nil, unavailable(err)
			}
			// A dropped connection may be the unlock switching to the
			// full system or the unlock never having run; the next
			// sign-in finds which, and unlocks again if it did not.
		case err == nil:
			if ready, err = r.cfg.Unlocker.Ready(ctx, conn); err == nil && ready {
				return conn, nil
			}
		}
		conn.Close()
		if ctx.Err() != nil {
			return nil, ctx.Err()
		}
		if err != nil && !errors.Is(err, ErrConnectionLost) || !r.pause(ctx, deadline, time.Second) {
			if err == nil {
				err = errors.New("bunker: the Bunker's workspace did not come up")
			}
			return nil, unavailable(err)
		}
	}
}

// signInRetrying signs in, trying again while the Bunker does not yet
// answer or while systemd boot transiently refuses unprivileged logins
// (e.g. pam_nologin right after workspace unlock), until deadline. A host
// key mismatch ends it at once.
func (r *Remote) signInRetrying(ctx context.Context, addr string, hostKey ssh.PublicKey, owner *[32]byte, deadline time.Time) (*ssh.Client, error) {
	wait := min(500*time.Millisecond, r.cfg.Poll)
	if wait <= 0 {
		wait = 500 * time.Millisecond
	}
	for {
		conn, err := signIn(ctx, r.cfg.Dial, addr, hostKey, owner)
		if err == nil {
			return conn, nil
		}
		if ctx.Err() != nil {
			return nil, ctx.Err()
		}
		if !(errors.Is(err, ErrConnectionLost) || errors.Is(err, errSignIn)) || !r.pause(ctx, deadline, wait) {
			return nil, unavailable(err)
		}
		wait = min(2*wait, 3*time.Second)
	}
}

// pause waits d, unless that passes deadline or ctx ends first.
func (r *Remote) pause(ctx context.Context, deadline time.Time, d time.Duration) bool {
	if !r.now().Add(d).Before(deadline) {
		return false
	}
	select {
	case <-time.After(d):
		return true
	case <-ctx.Done():
		return false
	}
}

// sessionOptions configure dialSession.
type sessionOptions struct {
	// Dial opens the connection SSH runs over; TCP when nil.
	Dial DialFunc
	// Unlocker unlocks the workspace if it is locked; nil skips the check,
	// as for a Bunker image run with entrypoint.sh --local, which has no
	// volume to unlock.
	Unlocker Unlocker
}

// dialSession opens a session on the Bunker at addr, a host and port,
// accepting only hostKey, without the control plane or attestation: the
// caller has pinned the host key some other way. Its connection closes
// with the session. The integration tests reach a Bunker so.
func dialSession(ctx context.Context, addr string, hostKey ssh.PublicKey, keys *Keys, opts sessionOptions) (Session, error) {
	if keys.IsZero() {
		return nil, errNoKeys
	}
	dial := opts.Dial
	if dial == nil {
		dial = defaultDial
	}
	r := &Remote{cfg: Config{Dial: dial, Unlocker: opts.Unlocker, ReconnectWait: defaultReconnectWait}, now: time.Now}
	var conn *ssh.Client
	var err error
	if opts.Unlocker == nil {
		conn, err = signIn(ctx, dial, addr, hostKey, &keys.Owner)
	} else {
		conn, err = r.open(ctx, addr, hostKey, keys)
	}
	if err != nil {
		return nil, err
	}
	return &sshSession{conn: conn}, nil
}
