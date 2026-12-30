package engine

import (
	"bytes"
	"cmp"
	"context"
	"encoding/json"
	"errors"
	"log/slog"
	"net/http"
	"sync"
	"time"

	"github.com/tinfoilsh/confidential-tinfoil-harness/internal/api"
	"github.com/tinfoilsh/confidential-tinfoil-harness/internal/attach"
	"github.com/tinfoilsh/confidential-tinfoil-harness/internal/auth"
	"github.com/tinfoilsh/confidential-tinfoil-harness/internal/bunker"
	"github.com/tinfoilsh/confidential-tinfoil-harness/internal/controlplane"
	"github.com/tinfoilsh/confidential-tinfoil-harness/internal/domain"
	"github.com/tinfoilsh/confidential-tinfoil-harness/internal/observability"
	"github.com/tinfoilsh/confidential-tinfoil-harness/internal/store"
)

// runBunker shares the run's content key. The store handles the Bunker
// keys only while opening a connection.
//
// A run's Bunker calls share one session, opened by the first and closed as
// the run ends, and go one at a time. Connecting renews the Bunker's lease,
// and so does each later call, and a call still running, once the last
// renewal is as old as renewal, so a run that keeps working keeps its Bunker;
// nothing renews it between calls. A session that turns out to be dead, as
// one whose lease lapsed while the model was thinking, is opened again,
// once per call, unless a command may have started on it.
type runBunker struct {
	client       bunker.Client
	caller       bunker.Caller
	chatID       string
	timeout      time.Duration
	renewal      time.Duration
	metrics      *observability.Metrics
	admittedAt   time.Time
	firstCommand sync.Once

	// The run's own chat, whose files the run copies in and bunker_export
	// adds to, under the run's content key, which the run zeroes as it
	// ends.
	store       *store.Store
	attachments *attach.Service
	principal   *auth.Principal
	key         *auth.ContentKey
	// files are the chat's files, which the run's first call copies in.
	forkExports []bunkerFile
	// Concurrent research commands share the input cache and transfer budget.
	inputMu        sync.Mutex
	uploadInputs   map[string]bunkerInput
	refreshUploads bool
	// artifacts are the chat's drawn file-backed artifacts staged into the
	// chat's working directory on the first Bunker call.
	artifacts []bunkerArtifactFile
	// pendingMu guards artifactNames and pendingArtifacts queued mid-run by
	// read_artifact without waking a stopped Bunker.
	pendingMu        sync.Mutex
	artifactNames    map[string]string
	pendingArtifacts []bunkerArtifactFile
	// projectKey and projectFiles are the chat's project's documents, staged
	// once per version and mounted read-only under /workspace/project.
	projectKey       string
	pendingProject   *store.ProjectSnapshot
	projectFiles     []bunkerProjectFile
	projectInputs    map[string]bunkerInput
	pinVersions      func([]string) func()
	pinnedVersions   func() map[string]bool
	lockProjectCache func(context.Context) (func(), error)
	releasePins      func()
	vault            *researchVault

	keepAlive     bool
	runCtx        context.Context
	stopBg        context.CancelFunc
	keepaliveOnce sync.Once
	bg            sync.WaitGroup
	subtaskSetup  sync.Mutex

	// mu runs top-level calls one at a time on session and allows isolated
	// subtask commands to share an initialized session concurrently under RLock.
	mu            sync.RWMutex
	session       bunker.Session
	connectFailed bool
	verified      bunker.Attestation
	chatMade      bool
	copied        bool
	copiedBytes   int
	notCopied     []string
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

// Only opted-in stored turns that run the agent loop or deep research get
// Bunker tools.
func (eng *Engine) bunkerFor(r *Run, p *auth.Principal, t *domain.Thread, turn *TurnRequest) *runBunker {
	s := r.Thread
	if eng.Bunker == nil || p.Anonymous || s.local || s.keyless || !r.input.Bunker {
		return nil
	}
	if turn.Kind == "ask" || turn.Kind == "compact" || r.input.Kind == "retryToolCall" {
		return nil
	}
	return &runBunker{client: eng.Bunker, caller: bunker.Caller{Account: store.CallerOf(p), ChatToken: r.access.Key}, chatID: s.ID,
		metrics: eng.Metrics, admittedAt: r.admittedAt,
		timeout: cmp.Or(eng.RemoteBashTimeout, bunker.CommandTimeout), renewal: cmp.Or(eng.BunkerRenewal, DefaultBunkerRenewal),
		store: eng.Store, attachments: eng.Attachments, principal: p, key: &r.key, keepAlive: researches(t, turn.Kind)}
}

func (b *runBunker) bindRunContext(ctx context.Context) {
	if b == nil {
		return
	}
	b.runCtx, b.stopBg = context.WithCancel(ctx)
}

// prewarm creates or starts the account's Bunker asynchronously so cold-start
// latency overlaps with a research run's opening web searches.
func (b *runBunker) prewarm() {
	if b == nil || b.runCtx == nil {
		return
	}
	ctx := b.runCtx
	keyCopy := *b.key
	b.bg.Go(func() {
		defer clear(keyCopy[:])
		defer func() { api.Rescued("Bunker prewarm", recover()) }()
		ensureCtx, cancel := context.WithTimeout(ctx, renewTimeout)
		defer cancel()
		if _, err := b.store.EnsureBunker(ensureCtx, b.principal, keyCopy, b.client, b.caller); err != nil {
			return
		}
		b.lease.Lock()
		b.renewed = time.Now()
		b.lease.Unlock()
		b.ensureKeepalive()
	})
}

func (b *runBunker) ensureKeepalive() {
	if b == nil || !b.keepAlive || b.runCtx == nil {
		return
	}
	ctx := b.runCtx
	b.keepaliveOnce.Do(func() {
		b.bg.Go(func() {
			defer func() { api.Rescued("Bunker keepalive", recover()) }()
			tick := time.NewTicker(b.renewal)
			defer tick.Stop()
			for {
				select {
				case <-ctx.Done():
					return
				case <-tick.C:
					b.renew(ctx)
				}
			}
		})
	})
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
	start := time.Now()
	session, err := b.store.ConnectBunker(ctx, b.principal, *b.key, b.client, b.caller)
	var outcome string
	var refusal *controlplane.Error
	switch {
	case err == nil && b.connectFailed:
		outcome = observability.BunkerRecovered
	case err == nil:
		outcome = observability.BunkerConnected
	case ctx.Err() != nil:
		outcome = observability.BunkerCanceled
	case errors.Is(err, bunker.ErrStarting):
		outcome = observability.BunkerStarting
	case errors.As(err, &refusal) && (refusal.StatusCode == http.StatusUnauthorized || refusal.StatusCode == http.StatusForbidden):
		outcome = observability.BunkerDenied
	default:
		outcome = observability.BunkerFailed
	}
	b.metrics.BunkerConnection(start, outcome)
	b.connectFailed = err != nil
	if err != nil {
		return err
	}
	b.session, b.verified, b.chatMade = session, session.Attestation(), false
	b.lease.Lock()
	b.renewed = time.Now()
	b.lease.Unlock()
	b.ensureKeepalive()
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
	if err := b.copyPendingArtifacts(ctx, b.session); err != nil {
		return err
	}
	if b.vault != nil {
		if err := b.vault.flush(ctx, b.session, b.chatID); err != nil {
			return err
		}
	}
	return do(b.session)
}

// flushVault persists any queued research sources when a Bunker session is
// already open or can be opened cleanly before the run ends.
func (b *runBunker) flushVault(ctx context.Context) {
	if b == nil || b.vault == nil || !b.vault.hasPending() {
		return
	}
	_ = b.use(ctx, func(bunker.Session) error { return nil })
}

func (b *runBunker) readyForSubtaskLocked() bool {
	if b.session == nil || !b.chatMade || !b.copied {
		return false
	}
	b.pendingMu.Lock()
	pendingArts := len(b.pendingArtifacts) > 0
	b.pendingMu.Unlock()
	return !pendingArts
}

// A single writer publishes new sources atomically while other subtasks
// continue reading from the same session.
func (b *runBunker) prepareSubtask(ctx context.Context) error {
	b.subtaskSetup.Lock()
	defer b.subtaskSetup.Unlock()
	b.mu.RLock()
	ready := b.readyForSubtaskLocked()
	var err error
	if ready && b.vault != nil && b.vault.hasPending() {
		err = b.vault.flush(ctx, b.session, b.chatID)
	}
	b.mu.RUnlock()
	if ready && !errors.Is(err, bunker.ErrUnavailable) {
		return err
	}
	return b.use(ctx, func(bunker.Session) error { return nil })
}

// runSubtask prepares the chat's workspace and source vault when needed, then
// executes script inside subtasks/<subtaskID> under RLock so parallel
// sub-researchers run concurrently without blocking one another while b.close
// still waits for all in-flight subtasks.
func (b *runBunker) runSubtask(ctx context.Context, subtaskID string, args bashArguments) (bunker.Result, error) {
	if err := b.prepareSubtask(ctx); err != nil {
		return bunker.Result{}, err
	}
	b.renew(ctx)
	b.mu.RLock()
	session := b.session
	if session == nil {
		b.mu.RUnlock()
		return bunker.Result{}, bunker.ErrUnavailable
	}
	mounts, err := b.inputMounts(ctx, session, args)
	var result bunker.Result
	if err == nil {
		commandCtx, cancel := context.WithTimeoutCause(ctx, b.timeout, errCommandTimeout)
		result, err = session.RunSubtaskCommand(commandCtx, b.chatID, subtaskID, args.Script, mounts...)
		b.observeCommand(result, err)
		cancel()
		if err != nil && ctx.Err() == nil && errors.Is(context.Cause(commandCtx), errCommandTimeout) {
			err = errCommandTimeout
		}
	}
	b.mu.RUnlock()

	if err != nil && ctx.Err() == nil && !errors.Is(err, errKept) && !errors.Is(err, errCommandTimeout) {
		b.mu.Lock()
		if b.session == session {
			b.drop()
		}
		b.mu.Unlock()
	}
	return result, err
}

func (b *runBunker) putSubtaskFile(ctx context.Context, subtaskID, name string, data []byte) error {
	if b == nil {
		return nil
	}
	return b.use(ctx, func(session bunker.Session) error {
		return session.PutSubtaskFile(ctx, b.chatID, subtaskID, name, bytes.NewReader(data))
	})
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
		defer func() { api.Rescued("Bunker lease renewal", recover()) }()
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
	if b.stopBg != nil {
		b.stopBg()
	}
	b.bg.Wait()
	b.mu.Lock()
	release := b.releasePins
	b.releasePins = nil
	b.drop()
	b.mu.Unlock()
	if release != nil {
		release()
	}
}

type projectGate struct {
	ch   chan struct{}
	refs int
}

func projectGateKey(account, projectKey string) string {
	return account + "\x00" + projectKey
}

// lockProjectCache serializes cache scan, staging, and pruning for one
// account's project so a concurrent turn cannot prune a version another turn
// just checked and is about to mount.
func (eng *Engine) lockProjectCache(ctx context.Context, account, projectKey string) (func(), error) {
	key := projectGateKey(account, projectKey)
	eng.Live.mu.Lock()
	if eng.Live.projectGates == nil {
		eng.Live.projectGates = map[string]*projectGate{}
	}
	gate := eng.Live.projectGates[key]
	if gate == nil {
		gate = &projectGate{ch: make(chan struct{}, 1)}
		eng.Live.projectGates[key] = gate
	}
	gate.refs++
	eng.Live.mu.Unlock()

	releaseRef := func() {
		eng.Live.mu.Lock()
		gate.refs--
		if gate.refs == 0 && eng.Live.projectGates[key] == gate {
			delete(eng.Live.projectGates, key)
		}
		eng.Live.mu.Unlock()
	}

	select {
	case gate.ch <- struct{}{}:
		var once sync.Once
		return func() {
			once.Do(func() {
				<-gate.ch
				releaseRef()
			})
		}, nil
	case <-ctx.Done():
		releaseRef()
		return nil, ctx.Err()
	}
}

func projectPinKey(account, projectKey, versionKey string) string {
	return account + "\x00" + projectKey + "\x00" + versionKey
}

// pinProjectVersions holds a reference on each versionKey while a run is live
// so concurrent project turns do not prune another run's mounted files.
func (eng *Engine) pinProjectVersions(account, projectKey string, versions []string) func() {
	if projectKey == "" || len(versions) == 0 {
		return nil
	}
	unique := map[string]bool{}
	keys := make([]string, 0, len(versions))
	for _, v := range versions {
		if v == "" || unique[v] {
			continue
		}
		unique[v] = true
		keys = append(keys, projectPinKey(account, projectKey, v))
	}
	if len(keys) == 0 {
		return nil
	}
	eng.Live.mu.Lock()
	if eng.Live.projectPins == nil {
		eng.Live.projectPins = map[string]int{}
	}
	for _, k := range keys {
		eng.Live.projectPins[k]++
	}
	eng.Live.mu.Unlock()
	var once sync.Once
	return func() {
		once.Do(func() {
			eng.Live.mu.Lock()
			defer eng.Live.mu.Unlock()
			for _, k := range keys {
				if n := eng.Live.projectPins[k]; n <= 1 {
					delete(eng.Live.projectPins, k)
				} else {
					eng.Live.projectPins[k] = n - 1
				}
			}
		})
	}
}

func (eng *Engine) pinnedProjectVersions(account, projectKey string) map[string]bool {
	prefix := account + "\x00" + projectKey + "\x00"
	keep := map[string]bool{}
	eng.Live.mu.Lock()
	defer eng.Live.mu.Unlock()
	for k, n := range eng.Live.projectPins {
		if n > 0 && len(k) > len(prefix) && k[:len(prefix)] == prefix {
			keep[k[len(prefix):]] = true
		}
	}
	return keep
}
