package engine

import (
	"cmp"
	"context"
	"encoding/json"
	"errors"
	"log/slog"
	"sync"
	"time"

	"github.com/tinfoilsh/confidential-tinfoil-harness/internal/api"
	"github.com/tinfoilsh/confidential-tinfoil-harness/internal/attach"
	"github.com/tinfoilsh/confidential-tinfoil-harness/internal/auth"
	"github.com/tinfoilsh/confidential-tinfoil-harness/internal/bunker"
	"github.com/tinfoilsh/confidential-tinfoil-harness/internal/domain"
	"github.com/tinfoilsh/confidential-tinfoil-harness/internal/store"
)

// runBunker is the caller's Bunker as a run reaches it: the client, who the
// calls act for, the run's own Bunker keys, which the run zeroes as it
// ends, the chat whose directory its commands run in, and how long each
// may take.
//
// A run's Bunker calls share one session, opened by the first and closed as
// the run ends, and go one at a time. Connecting renews the Bunker's lease,
// and so does each later call, and a call still running, once the last
// renewal is as old as renewal, so a run that keeps working keeps its Bunker;
// nothing renews it between calls. A session that turns out to be dead, as
// one whose lease lapsed while the model was thinking, is opened again,
// once per call, unless a command may have started on it.
type runBunker struct {
	client  bunker.Client
	caller  bunker.Caller
	keys    *bunker.Keys
	chatID  string
	timeout time.Duration
	renewal time.Duration

	// The run's own chat, whose files the run copies in and bunker_export
	// adds to, under the run's content key, which the run zeroes as it
	// ends.
	store       *store.Store
	attachments *attach.Service
	principal   *auth.Principal
	key         *auth.ContentKey
	// files are the chat's files, which the run's first call copies in.
	files []bunkerFile

	// mu runs the run's calls one at a time, on session, which verified
	// its Bunker as verified says; chatMade is whether the chat's
	// directory was made on it, and copied whether files were copied in,
	// leaving notCopied for the next remote_bash result to name.
	mu        sync.Mutex
	session   bunker.Session
	verified  bunker.Attestation
	chatMade  bool
	copied    bool
	notCopied []string
	// lease guards renewed, when the lease was last renewed, which a
	// call's renewals set while it runs.
	lease   sync.Mutex
	renewed time.Time
}

const (
	// DefaultBunkerRenewal is how old the lease's last renewal may be
	// before a run's Bunker call renews it again: well inside the control
	// plane's 5-minute lease.
	DefaultBunkerRenewal = time.Minute
	// renewTimeout bounds one renewal.
	renewTimeout = 30 * time.Second
)

// turnBunkerKeys decodes the Bunker keys a turn sent, and clears the turn's
// copy. A harness that offers no Bunker, and a turn of a device chat or a
// signed-out caller, read none. The caller zeroes what it returns.
func (eng *Engine) turnBunkerKeys(p *auth.Principal, in *TurnRequest) (*bunker.Keys, error) {
	defer in.ClearBunkerKeys()
	if eng.Bunker == nil || p.Anonymous || in.Local {
		return nil, nil
	}
	return bunker.FromRequest(&in.BunkerKeysRequest)
}

// bunkerFor is the Bunker a run's tools reach: a signed-in caller's turn of
// a stored chat, t, that sent the Bunker keys, while the harness offers
// Bunkers, and that the agent loop carries out. Nil for any other run,
// which reaches no Bunker: an ask, and a compaction, a widget call's retry
// or a research, which offer no tools of the agent loop and build their
// prompts as without a Bunker. remote_bash and bunker_export are offered
// to, and run through, exactly the runs it is set for.
func (eng *Engine) bunkerFor(r *Run, p *auth.Principal, t *domain.Thread, turn *TurnRequest) *runBunker {
	s := r.Thread
	if eng.Bunker == nil || p.Anonymous || s.local || s.keyless || (!r.input.Bunker && r.bunkerKeys.IsZero()) {
		return nil
	}
	if turn.Kind == "ask" || turn.Kind == "compact" || r.input.Kind == "retryToolCall" || researches(t, turn.Kind) {
		return nil
	}
	return &runBunker{client: eng.Bunker, caller: bunker.Caller{Account: store.CallerOf(p), ChatToken: r.access.Key}, keys: r.bunkerKeys, chatID: s.ID,
		timeout: cmp.Or(eng.RemoteBashTimeout, bunker.CommandTimeout), renewal: cmp.Or(eng.BunkerRenewal, DefaultBunkerRenewal),
		store: eng.Store, attachments: eng.Attachments, principal: p, key: &r.key}
}

// use hands do the run's session, with the chat's directory made, opening
// the session if the run has none, renewing the lease if it is due, and
// renewing it as it falls due while do runs. A call on a session that
// turns out to be dead connects again and goes again, once, unless a
// command may have started on it (bunker.ErrInterrupted), which is not run
// twice. A session that fails is dropped, so the next call opens another;
// a call that timed out, or failed on its own, keeps it.
func (b *runBunker) use(ctx context.Context, do func(bunker.Session) error) error {
	b.mu.Lock()
	defer b.mu.Unlock()
	opened := b.session == nil
	if opened {
		if err := b.connect(ctx); err != nil {
			return err
		}
	} else {
		b.renew(ctx)
	}
	err := b.leased(ctx, do)
	if err != nil && !opened && ctx.Err() == nil && errors.Is(err, bunker.ErrUnavailable) && !errors.Is(err, bunker.ErrInterrupted) {
		b.drop()
		if err = b.connect(ctx); err != nil {
			return err
		}
		err = b.leased(ctx, do)
	}
	if err != nil && ctx.Err() == nil && !errors.Is(err, errCommandTimeout) && !errors.Is(err, errKept) {
		b.drop()
	}
	return err
}

// connect opens the run's session, which renews the lease; b.mu is held.
func (b *runBunker) connect(ctx context.Context) error {
	var session bunker.Session
	var err error
	if b.keys == nil {
		session, err = b.store.ConnectBunker(ctx, b.principal, *b.key, b.client, b.caller, true)
	} else {
		sealed, sealErr := b.store.SealBunkerKeys(b.principal, *b.key, b.keys)
		if sealErr != nil {
			return sealErr
		}
		session, err = b.client.Connect(ctx, b.caller, b.keys, sealed)
	}
	if err != nil {
		return err
	}
	b.session, b.verified, b.chatMade = session, session.Attestation(), false
	b.lease.Lock()
	b.renewed = time.Now()
	b.lease.Unlock()
	return nil
}

// onChat makes the chat's directory on the session, unless it was, copies
// the chat's files in, unless the run did, and runs do; b.mu is held.
func (b *runBunker) onChat(ctx context.Context, do func(bunker.Session) error) error {
	if !b.chatMade {
		if err := b.session.CreateChat(ctx, b.chatID); err != nil {
			return err
		}
		b.chatMade = true
	}
	if !b.copied {
		if err := b.copyFiles(ctx, b.session); err != nil {
			return err
		}
		b.copied = true
	}
	return do(b.session)
}

// takeNotCopied are the files the run could not copy in, which a
// remote_bash result names once.
func (b *runBunker) takeNotCopied() []string {
	b.mu.Lock()
	defer b.mu.Unlock()
	missed := b.notCopied
	b.notCopied = nil
	return missed
}

// metadata is a Bunker call's result metadata, which the model does not
// read: extra, with what the run's connection verified of the Bunker the
// call ran on, once it has one.
func (b *runBunker) metadata(extra api.Object) json.RawMessage {
	b.mu.Lock()
	verified := b.verified
	b.mu.Unlock()
	if verified.ConfigDigest != "" {
		if extra == nil {
			extra = api.Object{}
		}
		extra["bunker"] = api.Object{"configDigest": verified.ConfigDigest, "release": verified.Release, "verifiedAt": verified.VerifiedAt.UTC().Format(time.RFC3339)}
	}
	if extra == nil {
		return nil
	}
	return api.Raw(extra)
}

// leased runs do on the chat, renewing the lease as it falls due until do
// returns, so a long command keeps its Bunker; b.mu is held. Nothing
// renews between calls.
func (b *runBunker) leased(ctx context.Context, do func(bunker.Session) error) error {
	stop, stopped := make(chan struct{}), make(chan struct{})
	go func() {
		defer close(stopped)
		tick := time.NewTicker(b.renewal)
		defer tick.Stop()
		for {
			select {
			case <-stop:
				return
			case <-tick.C:
				b.renew(ctx)
			}
		}
	}()
	defer func() {
		close(stop)
		<-stopped
	}()
	return b.onChat(ctx, do)
}

// renew renews the lease once its last renewal is renewal old. A renewal
// that fails leaves the call to go ahead, and the next renewal to try
// again.
func (b *runBunker) renew(ctx context.Context) {
	b.lease.Lock()
	due := time.Since(b.renewed) >= b.renewal
	b.lease.Unlock()
	if !due || ctx.Err() != nil {
		return
	}
	renewCtx, cancel := context.WithTimeout(ctx, renewTimeout)
	defer cancel()
	if err := b.client.Renew(renewCtx, b.caller); err != nil {
		if ctx.Err() == nil {
			slog.Warn("renew the Bunker's lease", "error", err)
		}
		return
	}
	b.lease.Lock()
	b.renewed = time.Now()
	b.lease.Unlock()
}

// errKept wraps a failure of a call that leaves its session sound, such as
// a file that is not there.
var errKept = errors.New("the session is sound")

// drop closes the run's session and lets it go; b.mu is held.
func (b *runBunker) drop() {
	if b.session != nil {
		b.session.Close()
	}
	b.session, b.verified = nil, bunker.Attestation{}
}

// close closes the run's session, once the run is done with its Bunker.
func (b *runBunker) close() {
	if b == nil {
		return
	}
	b.mu.Lock()
	defer b.mu.Unlock()
	b.drop()
}
