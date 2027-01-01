package server

import (
	"cmp"
	"context"
	"crypto/sha256"
	"encoding/json"
	"errors"
	"fmt"
	"log/slog"
	"net"
	"net/http"
	"net/http/httputil"
	"os"
	"os/exec"
	"os/signal"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"syscall"
	"time"

	"github.com/tinfoilsh/confidential-tinfoil-harness/internal/api"
	"github.com/tinfoilsh/confidential-tinfoil-harness/internal/archives"
	"github.com/tinfoilsh/confidential-tinfoil-harness/internal/attach"
	"github.com/tinfoilsh/confidential-tinfoil-harness/internal/auth"
	"github.com/tinfoilsh/confidential-tinfoil-harness/internal/connectors"
	"github.com/tinfoilsh/confidential-tinfoil-harness/internal/convert"
	"github.com/tinfoilsh/confidential-tinfoil-harness/internal/engine"
	"github.com/tinfoilsh/confidential-tinfoil-harness/internal/inference"
	"github.com/tinfoilsh/confidential-tinfoil-harness/internal/observability"
	"github.com/tinfoilsh/confidential-tinfoil-harness/internal/search"
	"github.com/tinfoilsh/confidential-tinfoil-harness/internal/spawn"
	"github.com/tinfoilsh/confidential-tinfoil-harness/internal/store"
)

const (
	// workerIDsVariable set to uniqueWorkerIDs runs a privilege-separated
	// spawner as root with KILL, SETGID and SETUID, drops the front process to
	// non-root, and gives every worker a unique user and group id.
	workerIDsVariable = "HARNESS_WORKER_IDS"
	uniqueWorkerIDs   = "unique"

	// defaultFrontUID and defaultFrontGID are the distroless nonroot identity
	// the front runs under when started by the spawner.
	defaultFrontUID = 65532
	defaultFrontGID = 65532

	// spawnerDescriptor is inherited by the front process when started by the
	// privilege-separated spawner.
	spawnerDescriptor = 3

	// defaultVoiceInternalAddr is the enclave-internal listener where the
	// voice harness trades session tickets and requests spoken replies without
	// gaining TCP reachability to /metrics or /v1/* on :8081.
	defaultVoiceInternalAddr = ":8082"

	defaultMaxWorkers       = 256
	defaultSpareWorkers     = 2
	defaultWorkerIdle       = 5 * time.Minute
	anonymousWorkerIdle     = 30 * time.Second
	workerReadyTimeout      = 90 * time.Second
	workerWaitTimeout       = 30 * time.Second
	workerRetireTimeout     = 7 * time.Second
	workerRetryDelay        = 2 * time.Second
	idleSweepInterval       = 5 * time.Second
	maxEvictionProbes       = 4
	maxWorkerHelperCalls    = 32
	defaultMaxExports       = 16
	defaultExportsPerCaller = 4
	defaultExportSlotWait   = 2 * time.Second

	maxGlobalVoiceSessions = 1024
	followPath             = "/v1/threads/follow"
	remoteImagePath        = "/v1/metadata/image"
)

var (
	errFrontBusy      = &api.Error{HTTP: 503, Code: "SERVICE_BUSY", Message: "The chat service is busy; retry shortly", Action: api.ActionRetry, RetryAfter: 5}
	errVoiceOffFront  = api.Err(404, "VOICE_UNAVAILABLE", "This harness has no voice harness beside it")
	errVoiceTicketBad = api.Err(401, "UNAUTHENTICATED", "The voice ticket is unknown or its session is over")
	errVoiceNoSession = api.Err(401, "UNAUTHENTICATED", "The connection names no voice session that is open")
	errVoiceBadProto  = api.Err(400, "BAD_REQUEST", "A voice session is a WebSocket that offers "+engine.VoiceProtocol)
)

// workerHandle is one isolated OS process managed by the front: either a
// per-caller tenant worker or a single-use archive worker.
type workerHandle struct {
	scope      string
	account    string
	archive    bool
	proc       *spawn.Process
	link       *spawn.PacketConn
	helper     *spawn.PacketConn
	helperDone chan struct{}
	linkMu     sync.Mutex

	inFlight       int
	lastUsed       time.Time
	dead           bool
	claimedImport  bool
	importRunning  bool
	importEndedAt  time.Time
	active, queued int
	held, voice    int
}

type pendingWorker struct {
	done chan struct{}
}

// Front is the unprivileged multi-tenant coordinator behind the enclave's
// EHBP shim. It authenticates caller headers, streams HTTP requests to each
// caller's dedicated confined worker process without parsing or retaining chat
// payloads, and runs each archive import or export in a single-use confined
// worker process.
type Front struct {
	boot         bootConfig
	starter      spawn.Starter
	auth         *auth.Authenticator
	store        *store.Store
	search       *search.Service
	scratch      *archives.Scratch
	archiveSlots *archives.Service
	exportSlots  api.Slots
	exportWait   time.Duration
	metrics      *observability.Metrics
	bunkerDial   func(context.Context, string) (net.Conn, error)

	voiceEnabled    bool
	maxWorkers      int
	spareWorkers    int
	workerIdle      time.Duration
	anonIdle        time.Duration
	importRetention time.Duration
	readyTimeout    time.Duration
	waitTimeout     time.Duration
	retireTimeout   time.Duration
	maxVoice        int
	scratchSeq      atomic.Uint64

	idle chan *workerHandle

	mu            sync.Mutex
	closing       bool
	tenants       map[string]*workerHandle
	starting      map[string]*pendingWorker
	cloudImports  map[string]*workerHandle
	voiceSessions map[string]*workerHandle
	voiceTickets  map[[sha256.Size]byte]*workerHandle
}

type frontOptions struct {
	boot             bootConfig
	starter          spawn.Starter
	auth             *auth.Authenticator
	store            *store.Store
	search           *search.Service
	scratch          *archives.Scratch
	maxWorkers       int
	spareWorkers     int
	workerIdle       time.Duration
	anonIdle         time.Duration
	importRetention  time.Duration
	retireTimeout    time.Duration
	maxVoice         int
	maxExports       int
	exportsPerCaller int
	exportWait       time.Duration
}

func newFront(opts frontOptions) *Front {
	maxWorkers := cmp.Or(opts.maxWorkers, defaultMaxWorkers)
	f := &Front{
		boot:            opts.boot,
		starter:         opts.starter,
		auth:            opts.auth,
		store:           opts.store,
		search:          opts.search,
		scratch:         opts.scratch,
		archiveSlots:    &archives.Service{},
		exportSlots:     api.Slots{All: cmp.Or(opts.maxExports, defaultMaxExports), PerCaller: cmp.Or(opts.exportsPerCaller, defaultExportsPerCaller)},
		exportWait:      cmp.Or(opts.exportWait, defaultExportSlotWait),
		bunkerDial:      publicBunkerDialer(opts.boot.AllowLocalDial),
		voiceEnabled:    opts.boot.getenv("VOICE_URL") != "",
		maxWorkers:      maxWorkers,
		spareWorkers:    min(max(opts.spareWorkers, 0), maxWorkers),
		workerIdle:      cmp.Or(opts.workerIdle, defaultWorkerIdle),
		anonIdle:        cmp.Or(opts.anonIdle, anonymousWorkerIdle),
		importRetention: cmp.Or(opts.importRetention, archives.ImportRetention),
		readyTimeout:    workerReadyTimeout,
		waitTimeout:     workerWaitTimeout,
		retireTimeout:   cmp.Or(opts.retireTimeout, workerRetireTimeout),
		maxVoice:        cmp.Or(opts.maxVoice, maxGlobalVoiceSessions),
		idle:            make(chan *workerHandle),
		tenants:         map[string]*workerHandle{},
		starting:        map[string]*pendingWorker{},
		cloudImports:    map[string]*workerHandle{},
		voiceSessions:   map[string]*workerHandle{},
		voiceTickets:    map[[sha256.Size]byte]*workerHandle{},
	}
	f.boot.ImportRetention = f.importRetention
	f.metrics = observability.New(f.aggregateRunStats, f.aggregateVoiceSessions)
	return f
}

func (f *Front) aggregateRunStats() (active, queued, held int) {
	f.mu.Lock()
	defer f.mu.Unlock()
	for _, w := range f.tenants {
		if !w.dead {
			active += w.active
			queued += w.queued
			held += w.held
		}
	}
	return active, queued, held
}

func (f *Front) aggregateVoiceSessions() int {
	f.mu.Lock()
	defer f.mu.Unlock()
	return len(f.voiceSessions)
}

// Run maintains spare pre-warmed workers and periodically reaps idle workers
// until ctx ends.
func (f *Front) Run(ctx context.Context) {
	for range f.spareWorkers {
		go f.keepSpare(ctx)
	}
	go f.reapLoop(ctx)
}

func (f *Front) keepSpare(ctx context.Context) {
	for ctx.Err() == nil {
		w, err := f.spawnReadyTenant(ctx, f.readyTimeout)
		if err == nil {
			select {
			case f.idle <- w:
				continue
			case <-w.proc.Gone:
				w.link.Close()
				err = errors.New("spare worker exited before taking a caller")
			case <-ctx.Done():
				f.killWorker(w)
				return
			}
		}
		if ctx.Err() != nil {
			return
		}
		slog.Error("prepare spare worker", "error", err)
		select {
		case <-time.After(workerRetryDelay):
		case <-ctx.Done():
			return
		}
	}
}

func (f *Front) spawnReadyTenant(ctx context.Context, limit time.Duration) (*workerHandle, error) {
	linkNear, linkFar, err := spawn.SocketPair()
	if err != nil {
		return nil, err
	}
	helperNear, helperFar, err := spawn.SocketPair()
	if err != nil {
		linkNear.Close()
		linkFar.Close()
		return nil, err
	}
	proc, err := f.starter.StartWorker(linkFar, helperFar)
	linkFar.Close()
	helperFar.Close()
	if err != nil {
		linkNear.Close()
		helperNear.Close()
		return nil, err
	}
	w := &workerHandle{proc: proc, link: linkNear, helper: helperNear, helperDone: make(chan struct{}), lastUsed: time.Now()}
	go f.serveHelper(w, helperNear)

	bootBytes, err := json.Marshal(f.boot)
	if err != nil {
		f.killWorker(w)
		return nil, err
	}
	err = linkNear.Send(linkBoot, bootBytes)
	clear(bootBytes)
	if err != nil {
		f.killWorker(w)
		return nil, err
	}

	readyCtx, cancel := context.WithTimeout(ctx, limit)
	defer cancel()
	stop := context.AfterFunc(readyCtx, func() { f.killWorker(w) })
	kind, _, files, recvErr := linkNear.Receive()
	for _, file := range files {
		file.Close()
	}
	if !stop() || recvErr != nil || kind != linkReady {
		f.killWorker(w)
		if ctx.Err() != nil {
			return nil, ctx.Err()
		}
		return nil, errors.New("worker did not become ready")
	}
	return w, nil
}

func (f *Front) spawnArchiveWorker(ctx context.Context, scope, account string) (*workerHandle, error) {
	linkNear, linkFar, err := spawn.SocketPair()
	if err != nil {
		return nil, err
	}
	helperNear, helperFar, err := spawn.SocketPair()
	if err != nil {
		linkNear.Close()
		linkFar.Close()
		return nil, err
	}
	seq := f.scratchSeq.Add(1)
	scratchName := fmt.Sprintf("%s%d-%s", spawn.ScratchPrefix, seq, strings.ToLower(api.Token()[:16]))
	proc, err := f.starter.StartArchive(scratchName, linkFar, helperFar)
	linkFar.Close()
	helperFar.Close()
	if err != nil {
		linkNear.Close()
		helperNear.Close()
		return nil, err
	}
	w := &workerHandle{scope: scope, account: account, archive: true, proc: proc, link: linkNear, helper: helperNear, helperDone: make(chan struct{}), lastUsed: time.Now()}
	go f.serveHelper(w, helperNear)

	bootBytes, err := json.Marshal(f.archiveBootConfig())
	if err != nil {
		f.killWorker(w)
		return nil, err
	}
	err = linkNear.Send(linkBoot, bootBytes)
	clear(bootBytes)
	if err != nil {
		f.killWorker(w)
		return nil, err
	}

	readyCtx, cancel := context.WithTimeout(ctx, f.waitTimeout)
	defer cancel()
	stop := context.AfterFunc(readyCtx, func() { f.killWorker(w) })
	kind, _, files, recvErr := linkNear.Receive()
	for _, file := range files {
		file.Close()
	}
	if recvErr != nil || kind != linkReady {
		stop()
		f.killWorker(w)
		if ctx.Err() != nil {
			return nil, ctx.Err()
		}
		return nil, errors.New("archive worker did not become ready")
	}
	if err := linkNear.Send(linkBind, []byte(scope)); err != nil {
		stop()
		f.killWorker(w)
		return nil, err
	}
	kind, _, files, recvErr = linkNear.Receive()
	for _, file := range files {
		file.Close()
	}
	if !stop() || recvErr != nil || kind != linkBound {
		f.killWorker(w)
		if ctx.Err() != nil {
			return nil, ctx.Err()
		}
		return nil, errors.New("archive worker did not bind caller scope")
	}
	return w, nil
}

func (f *Front) archiveBootConfig() bootConfig {
	cfg := f.boot
	env := make(map[string]string, 5)
	for _, k := range []string{
		"TINFOIL_CONTROLPLANE_URL",
		"CLERK_ISSUER",
		"SYNC_ENCLAVE_SECRET",
		"BUCKETS_URL",
		"CHAT_ATTACHMENTS_BUCKET",
	} {
		if v := f.boot.getenv(k); v != "" {
			env[k] = v
		}
	}
	cfg.Env = env
	return cfg
}

func (f *Front) killWorker(w *workerHandle) {
	w.link.Close()
	if w.helper != nil {
		w.helper.Close()
	}
	w.proc.Stop()
}

func (f *Front) takeSpareOrSpawn(ctx context.Context) (*workerHandle, error) {
	select {
	case w := <-f.idle:
		select {
		case <-w.proc.Gone:
			w.link.Close()
			return f.spawnReadyTenant(ctx, f.waitTimeout)
		default:
			return w, nil
		}
	default:
		return f.spawnReadyTenant(ctx, f.waitTimeout)
	}
}

func (f *Front) acquireTenant(ctx context.Context, scope, account string) (*workerHandle, error) {
	var tried map[*workerHandle]bool
	for {
		f.mu.Lock()
		if f.closing {
			f.mu.Unlock()
			return nil, api.Err(503, "UPSTREAM_REFUSED", "The service is shutting down")
		}
		if existing := f.tenants[scope]; existing != nil && !existing.dead {
			existing.inFlight++
			existing.lastUsed = time.Now()
			f.mu.Unlock()
			return existing, nil
		}
		if wait := f.starting[scope]; wait != nil {
			done := wait.done
			f.mu.Unlock()
			select {
			case <-done:
				continue
			case <-ctx.Done():
				return nil, ctx.Err()
			}
		}
		if len(f.tenants)+len(f.starting) >= f.maxWorkers {
			if len(tried) >= maxEvictionProbes {
				f.mu.Unlock()
				return nil, errFrontBusy
			}
			victim := f.pickEvictableLocked(tried)
			if victim == nil {
				f.mu.Unlock()
				return nil, errFrontBusy
			}
			if tried == nil {
				tried = map[*workerHandle]bool{}
			}
			tried[victim] = true
			retiring := &pendingWorker{done: make(chan struct{})}
			delete(f.tenants, victim.scope)
			f.starting[victim.scope] = retiring
			f.mu.Unlock()
			retired := f.tryRetireWorker(victim)
			var mustKill bool
			f.mu.Lock()
			delete(f.starting, victim.scope)
			close(retiring.done)
			if !retired && !victim.dead {
				if !f.closing && f.tenants[victim.scope] == nil {
					f.tenants[victim.scope] = victim
				} else {
					mustKill = true
				}
			}
			f.mu.Unlock()
			if mustKill {
				f.killWorker(victim)
			}
			continue
		}
		pw := &pendingWorker{done: make(chan struct{})}
		f.starting[scope] = pw
		f.mu.Unlock()

		w, err := f.bindNewTenant(ctx, scope, account)

		f.mu.Lock()
		delete(f.starting, scope)
		close(pw.done)
		if err != nil {
			f.mu.Unlock()
			return nil, errFrontBusy
		}
		if f.closing {
			f.mu.Unlock()
			f.killWorker(w)
			return nil, api.Err(503, "UPSTREAM_REFUSED", "The service is shutting down")
		}
		w.inFlight = 1
		w.lastUsed = time.Now()
		f.tenants[scope] = w
		f.mu.Unlock()

		go f.watchTenant(scope, w)
		return w, nil
	}
}

func (f *Front) releaseTenant(w *workerHandle) {
	f.mu.Lock()
	w.inFlight--
	w.lastUsed = time.Now()
	f.mu.Unlock()
}

func (f *Front) existingTenant(scope string) *workerHandle {
	f.mu.Lock()
	defer f.mu.Unlock()
	w := f.tenants[scope]
	if w == nil || w.dead {
		return nil
	}
	w.inFlight++
	w.lastUsed = time.Now()
	return w
}

func (f *Front) bindNewTenant(ctx context.Context, scope, account string) (*workerHandle, error) {
	w, err := f.takeSpareOrSpawn(ctx)
	if err != nil {
		return nil, err
	}
	w.scope = scope
	w.account = account
	if err := w.link.Send(linkBind, []byte(scope)); err != nil {
		f.killWorker(w)
		return nil, err
	}
	_ = w.link.SetReadDeadline(time.Now().Add(f.waitTimeout))
	kind, _, files, err := w.link.Receive()
	_ = w.link.SetReadDeadline(time.Time{})
	for _, file := range files {
		file.Close()
	}
	if err != nil || kind != linkBound {
		f.killWorker(w)
		return nil, errors.New("worker refused scope binding")
	}
	return w, nil
}

func (f *Front) watchTenant(scope string, w *workerHandle) {
	<-w.proc.Gone
	w.link.Close()
	f.mu.Lock()
	w.dead = true
	if f.tenants[scope] == w {
		delete(f.tenants, scope)
	}
	for id, owner := range f.voiceSessions {
		if owner == w {
			delete(f.voiceSessions, id)
		}
	}
	for hash, owner := range f.voiceTickets {
		if owner == w {
			delete(f.voiceTickets, hash)
		}
	}
	f.mu.Unlock()
}

func (f *Front) watchCloudImport(account string, w *workerHandle) {
	<-w.proc.Gone
	w.link.Close()
	f.mu.Lock()
	w.dead = true
	if f.cloudImports[account] == w {
		delete(f.cloudImports, account)
	}
	f.mu.Unlock()
}

func (f *Front) pickEvictableLocked(tried map[*workerHandle]bool) *workerHandle {
	var oldest *workerHandle
	for _, w := range f.tenants {
		if tried[w] || w.dead || w.inFlight > 0 || w.active > 0 || w.queued > 0 || w.held > 0 || w.voice > 0 {
			continue
		}
		if oldest == nil || w.lastUsed.Before(oldest.lastUsed) {
			oldest = w
		}
	}
	if oldest != nil {
		return oldest
	}
	for _, w := range f.tenants {
		if tried[w] || w.dead || w.inFlight > 0 || w.active > 0 || w.queued > 0 {
			continue
		}
		if oldest == nil || w.lastUsed.Before(oldest.lastUsed) {
			oldest = w
		}
	}
	return oldest
}

func (f *Front) tryRetireWorker(w *workerHandle) bool {
	w.linkMu.Lock()
	defer w.linkMu.Unlock()
	if err := w.link.Send(linkIdleCheck, nil); err != nil {
		f.killWorker(w)
		return true
	}
	_ = w.link.SetReadDeadline(time.Now().Add(f.retireTimeout))
	kind, _, files, err := w.link.Receive()
	_ = w.link.SetReadDeadline(time.Time{})
	for _, file := range files {
		file.Close()
	}
	if err != nil || kind == linkExiting {
		f.killWorker(w)
		<-w.proc.Gone
		return true
	}
	return false
}

func (f *Front) reapLoop(ctx context.Context) {
	interval := min(idleSweepInterval, f.workerIdle/2, f.anonIdle/2, f.importRetention/2)
	if interval <= 0 {
		interval = 50 * time.Millisecond
	}
	ticker := time.NewTicker(interval)
	defer ticker.Stop()
	for {
		select {
		case <-ctx.Done():
			return
		case <-ticker.C:
			f.reapIdle()
		}
	}
}

func (f *Front) reapIdle() {
	now := time.Now()
	var tenantScopes []string
	var importCandidates []*workerHandle

	f.mu.Lock()
	for scope, w := range f.tenants {
		ttl := f.workerIdle
		if strings.HasPrefix(scope, "anonymous:") {
			ttl = f.anonIdle
		}
		if !w.dead && w.inFlight == 0 && w.active == 0 && w.queued == 0 && w.held == 0 && w.voice == 0 && f.starting[scope] == nil && now.Sub(w.lastUsed) >= ttl {
			tenantScopes = append(tenantScopes, scope)
		}
	}
	for account, w := range f.cloudImports {
		if !w.dead && w.inFlight == 0 && !w.importRunning && !w.importEndedAt.IsZero() && now.Sub(w.importEndedAt) >= f.importRetention {
			delete(f.cloudImports, account)
			importCandidates = append(importCandidates, w)
		}
	}
	f.mu.Unlock()

	for _, scope := range tenantScopes {
		ttl := f.workerIdle
		if strings.HasPrefix(scope, "anonymous:") {
			ttl = f.anonIdle
		}
		f.mu.Lock()
		w := f.tenants[scope]
		if w == nil || w.dead || w.inFlight != 0 || w.active != 0 || w.queued != 0 || w.held != 0 || w.voice != 0 || f.starting[scope] != nil || time.Since(w.lastUsed) < ttl {
			f.mu.Unlock()
			continue
		}
		pw := &pendingWorker{done: make(chan struct{})}
		delete(f.tenants, scope)
		f.starting[scope] = pw
		f.mu.Unlock()

		retired := f.tryRetireWorker(w)
		var mustKill bool
		f.mu.Lock()
		delete(f.starting, scope)
		close(pw.done)
		if !retired && !w.dead {
			if !f.closing && f.tenants[scope] == nil {
				w.lastUsed = time.Now()
				f.tenants[scope] = w
			} else {
				mustKill = true
			}
		}
		f.mu.Unlock()
		if mustKill {
			f.killWorker(w)
		}
	}
	for _, w := range importCandidates {
		if !f.tryRetireWorker(w) {
			var mustKill bool
			f.mu.Lock()
			if !w.dead {
				if !f.closing && f.cloudImports[w.account] == nil {
					f.cloudImports[w.account] = w
				} else {
					mustKill = true
				}
			}
			f.mu.Unlock()
			if mustKill {
				f.killWorker(w)
			}
		}
	}
}

// Shutdown stops accepting new workers and asks every live tenant and archive
// worker to flush and exit within ctx.
func (f *Front) Shutdown(ctx context.Context) {
	f.mu.Lock()
	f.closing = true
	var workers []*workerHandle
	for _, w := range f.tenants {
		workers = append(workers, w)
	}
	for _, w := range f.cloudImports {
		workers = append(workers, w)
	}
	f.mu.Unlock()

	var wg sync.WaitGroup
	for _, w := range workers {
		wg.Go(func() {
			w.linkMu.Lock()
			_ = w.link.Send(linkShutdown, nil)
			w.linkMu.Unlock()
			select {
			case <-w.proc.Gone:
			case <-ctx.Done():
				f.killWorker(w)
				<-w.proc.Gone
			}
		})
	}
	wg.Wait()
}

func (f *Front) serveHelper(w *workerHandle, conn *spawn.PacketConn) {
	if w.helperDone != nil {
		defer close(w.helperDone)
	}
	defer conn.Close()
	helperCtx, cancelHelper := context.WithCancel(context.Background())
	defer cancelHelper()

	var cancelMu sync.Mutex
	cancels := map[uint64]context.CancelFunc{}
	helperSlots := make(chan struct{}, maxWorkerHelperCalls)
	startCall := func(id uint64) (context.Context, func(), bool) {
		select {
		case helperSlots <- struct{}{}:
		default:
			return nil, nil, false
		}
		callCtx, cancel := context.WithCancel(helperCtx)
		cancelMu.Lock()
		cancels[id] = cancel
		cancelMu.Unlock()
		return callCtx, func() {
			cancelMu.Lock()
			delete(cancels, id)
			cancelMu.Unlock()
			cancel()
			<-helperSlots
		}, true
	}

	var scratchMu sync.Mutex
	var scratchHeld int64
	var scratchClosed bool
	defer func() {
		scratchMu.Lock()
		scratchClosed = true
		leaked := scratchHeld
		scratchHeld = 0
		scratchMu.Unlock()
		if leaked > 0 && f.scratch != nil {
			f.scratch.FreeBytes(leaked)
		}
	}()

	for {
		kind, payload, files, err := conn.Receive()
		if err != nil {
			for _, file := range files {
				file.Close()
			}
			return
		}
		switch kind {
		case helperCancel:
			for _, file := range files {
				file.Close()
			}
			if id, _, ok := unframeHelperPacket(payload); ok {
				cancelMu.Lock()
				cancel := cancels[id]
				delete(cancels, id)
				cancelMu.Unlock()
				if cancel != nil {
					cancel()
				}
			}

		case helperConvert:
			id, body, ok := unframeHelperPacket(payload)
			var req convertReq
			if !ok || json.Unmarshal(body, &req) != nil || len(files) != 2 {
				for _, file := range files {
					file.Close()
				}
				continue
			}
			stdinR, stdoutW := files[0], files[1]
			callCtx, finishCall, ok := startCall(id)
			if !ok {
				stdinR.Close()
				stdoutW.Close()
				raw, _ := json.Marshal(convertResp{Busy: true})
				_ = conn.Send(helperConvert, frameHelperPacket(id, raw))
				continue
			}
			go f.handleHelperConvert(callCtx, finishCall, conn, id, req, stdinR, stdoutW)

		case helperDialBunker:
			id, body, ok := unframeHelperPacket(payload)
			var req dialReq
			if !ok || json.Unmarshal(body, &req) != nil || len(files) != 0 {
				for _, file := range files {
					file.Close()
				}
				continue
			}
			if w.archive {
				raw, _ := json.Marshal(dialResp{Err: "archive worker cannot dial Bunkers"})
				_ = conn.Send(helperDialBunker, frameHelperPacket(id, raw))
				continue
			}
			callCtx, finishCall, ok := startCall(id)
			if !ok {
				raw, _ := json.Marshal(dialResp{Err: "helper is at capacity"})
				_ = conn.Send(helperDialBunker, frameHelperPacket(id, raw))
				continue
			}
			go f.handleHelperDial(callCtx, finishCall, conn, id, req)

		case helperScratchTake:
			id, body, ok := unframeHelperPacket(payload)
			var req scratchReq
			if !ok || json.Unmarshal(body, &req) != nil || len(files) != 0 {
				for _, file := range files {
					file.Close()
				}
				continue
			}
			if !w.archive || req.Bytes <= 0 || req.Held < 0 {
				raw, _ := json.Marshal(scratchResp{Code: "BAD_REQUEST"})
				_ = conn.Send(helperScratchTake, frameHelperPacket(id, raw))
				continue
			}
			callCtx, finishCall, ok := startCall(id)
			if !ok {
				raw, _ := json.Marshal(scratchResp{Code: "TEMP_SPACE_BUSY"})
				_ = conn.Send(helperScratchTake, frameHelperPacket(id, raw))
				continue
			}
			go func() {
				defer finishCall()
				defer func() { api.Rescued("helper scratch reserve", recover()) }()
				code := ""
				if f.scratch != nil {
					if reserveErr := f.scratch.ReserveBytes(callCtx, req.Held, req.Bytes); reserveErr != nil {
						code = api.AsError(reserveErr).Code
					} else {
						scratchMu.Lock()
						if scratchClosed || callCtx.Err() != nil {
							scratchMu.Unlock()
							f.scratch.FreeBytes(req.Bytes)
							code = "TEMP_SPACE_BUSY"
						} else {
							scratchHeld += req.Bytes
							scratchMu.Unlock()
						}
					}
				}
				raw, _ := json.Marshal(scratchResp{Code: code})
				_ = conn.Send(helperScratchTake, frameHelperPacket(id, raw))
			}()

		case helperScratchRelease:
			for _, file := range files {
				file.Close()
			}
			if !w.archive {
				continue
			}
			var req scratchReq
			if json.Unmarshal(payload, &req) == nil && req.Bytes > 0 && f.scratch != nil {
				scratchMu.Lock()
				released := min(req.Bytes, scratchHeld)
				scratchHeld -= released
				scratchMu.Unlock()
				if released > 0 {
					f.scratch.FreeBytes(released)
				}
			}

		case helperClaimImport:
			for _, file := range files {
				file.Close()
			}
			id, _, ok := unframeHelperPacket(payload)
			if !ok {
				continue
			}
			claimed := w.archive && f.claimCloudImport(w)
			raw, _ := json.Marshal(boolResp{OK: claimed})
			_ = conn.Send(helperClaimImport, frameHelperPacket(id, raw))

		case helperImportEnded:
			for _, file := range files {
				file.Close()
			}
			if !w.archive {
				continue
			}
			f.mu.Lock()
			now := time.Now()
			w.importRunning = false
			w.importEndedAt = now
			w.lastUsed = now
			f.mu.Unlock()

		case helperVoiceAdmit:
			for _, file := range files {
				file.Close()
			}
			id, body, ok := unframeHelperPacket(payload)
			var req voiceAdmitReq
			if !ok || json.Unmarshal(body, &req) != nil {
				continue
			}
			admitted := !w.archive && req.SessionID != "" && f.admitVoice(w, req)
			raw, _ := json.Marshal(boolResp{OK: admitted})
			_ = conn.Send(helperVoiceAdmit, frameHelperPacket(id, raw))

		case helperVoiceRelease:
			for _, file := range files {
				file.Close()
			}
			if w.archive {
				continue
			}
			var req voiceReleaseReq
			if json.Unmarshal(payload, &req) == nil {
				f.releaseVoice(w, req)
			}

		case helperMetrics:
			for _, file := range files {
				file.Close()
			}
			if w.archive {
				continue
			}
			var report metricsReport
			if json.Unmarshal(payload, &report) == nil {
				if report.Gauges {
					f.mu.Lock()
					w.active = max(0, report.Active)
					w.queued = max(0, report.Queued)
					w.held = max(0, report.Held)
					w.voice = max(0, report.Voice)
					f.mu.Unlock()
				}
				if report.Event != nil {
					f.metrics.Apply(*report.Event)
				}
			}

		default:
			for _, file := range files {
				file.Close()
			}
		}
	}
}

func (f *Front) handleHelperConvert(callCtx context.Context, finishCall func(), conn *spawn.PacketConn, id uint64, req convertReq, stdinR, stdoutW *os.File) {
	defer finishCall()
	defer func() { api.Rescued("helper convert", recover()) }()
	defer stdinR.Close()
	defer stdoutW.Close()

	runErr := convert.ServePipes(callCtx, req.Remote, func() (func(), func() error, error) {
		proc, err := f.starter.StartConverter(req.Mode, stdinR, stdoutW)
		stdinR.Close()
		stdoutW.Close()
		if err != nil {
			return nil, nil, err
		}
		return proc.Stop, proc.Wait, nil
	})
	var resp convertResp
	if errors.Is(runErr, convert.ErrBusy) {
		resp.Busy = true
	} else if runErr != nil {
		resp.Err = runErr.Error()
	}
	raw, _ := json.Marshal(resp)
	_ = conn.Send(helperConvert, frameHelperPacket(id, raw))
}

func (f *Front) handleHelperDial(callCtx context.Context, finishCall func(), conn *spawn.PacketConn, id uint64, req dialReq) {
	defer finishCall()
	defer func() { api.Rescued("helper dial", recover()) }()
	ctx, cancel := context.WithTimeout(callCtx, bunkerDialTimeout)
	defer cancel()
	dialed, err := f.bunkerDial(ctx, req.Addr)
	if err != nil {
		raw, _ := json.Marshal(dialResp{Err: err.Error()})
		_ = conn.Send(helperDialBunker, frameHelperPacket(id, raw))
		return
	}
	defer dialed.Close()
	tcp, ok := dialed.(*net.TCPConn)
	if !ok {
		raw, _ := json.Marshal(dialResp{Err: "bunker dial did not return a TCP socket"})
		_ = conn.Send(helperDialBunker, frameHelperPacket(id, raw))
		return
	}
	file, err := tcp.File()
	if err != nil {
		raw, _ := json.Marshal(dialResp{Err: err.Error()})
		_ = conn.Send(helperDialBunker, frameHelperPacket(id, raw))
		return
	}
	defer file.Close()
	_ = conn.Send(helperDialBunker, frameHelperPacket(id, nil), file)
}

func (f *Front) claimCloudImport(w *workerHandle) bool {
	if w.account == "" {
		return false
	}
	var retired *workerHandle
	f.mu.Lock()
	existing := f.cloudImports[w.account]
	if existing != nil && !existing.dead && existing.importRunning {
		f.mu.Unlock()
		return false
	}
	if existing != nil && existing != w {
		retired = existing
	}
	w.claimedImport = true
	w.importRunning = true
	f.cloudImports[w.account] = w
	f.mu.Unlock()

	if retired != nil {
		f.killWorker(retired)
	}
	go f.watchCloudImport(w.account, w)
	return true
}

func (f *Front) admitVoice(w *workerHandle, req voiceAdmitReq) bool {
	f.mu.Lock()
	defer f.mu.Unlock()
	if w.dead {
		return false
	}
	replacing := req.ReplacedID != "" && f.voiceSessions[req.ReplacedID] == w
	effective := len(f.voiceSessions)
	if replacing {
		effective--
	}
	if effective >= f.maxVoice {
		return false
	}
	if replacing {
		delete(f.voiceSessions, req.ReplacedID)
	}
	if req.ReplacedID != "" && f.voiceTickets[req.ReplacedHash] == w {
		delete(f.voiceTickets, req.ReplacedHash)
	}
	f.voiceSessions[req.SessionID] = w
	f.voiceTickets[req.TicketHash] = w
	return true
}

func (f *Front) releaseVoice(w *workerHandle, req voiceReleaseReq) {
	f.mu.Lock()
	defer f.mu.Unlock()
	if f.voiceSessions[req.SessionID] == w {
		delete(f.voiceSessions, req.SessionID)
	}
	if f.voiceTickets[req.TicketHash] == w {
		delete(f.voiceTickets, req.TicketHash)
	}
}

func refuseUnread(w http.ResponseWriter, err error) {
	w.Header().Set("Connection", "close")
	_ = http.NewResponseController(w).SetReadDeadline(time.Now())
	api.Respond(w, nil, err)
}

func (f *Front) proxyTo(w http.ResponseWriter, r *http.Request, target *workerHandle) {
	frontFile, workerFile, err := spawn.RawPair()
	if err != nil {
		api.Respond(w, nil, api.Err(502, "UPSTREAM_REFUSED", "A downstream request failed"))
		return
	}
	frontConn, err := net.FileConn(frontFile)
	frontFile.Close()
	if err != nil {
		workerFile.Close()
		api.Respond(w, nil, api.Err(502, "UPSTREAM_REFUSED", "A downstream request failed"))
		return
	}

	var ackFront net.Conn
	sendFiles := []*os.File{workerFile}
	if r.URL.Path == followPath {
		ackFrontFile, ackWorkerFile, ackErr := spawn.RawPair()
		if ackErr != nil {
			workerFile.Close()
			frontConn.Close()
			api.Respond(w, nil, api.Err(502, "UPSTREAM_REFUSED", "A downstream request failed"))
			return
		}
		ackFront, ackErr = net.FileConn(ackFrontFile)
		ackFrontFile.Close()
		if ackErr != nil {
			ackWorkerFile.Close()
			workerFile.Close()
			frontConn.Close()
			api.Respond(w, nil, api.Err(502, "UPSTREAM_REFUSED", "A downstream request failed"))
			return
		}
		defer ackFront.Close()
		sendFiles = append(sendFiles, ackWorkerFile)
	}

	target.linkMu.Lock()
	sendErr := target.link.Send(linkRequest, nil, sendFiles...)
	if sendErr == nil {
		_ = target.link.SetReadDeadline(time.Now().Add(f.retireTimeout))
		kind, _, recvFiles, recvErr := target.link.Receive()
		_ = target.link.SetReadDeadline(time.Time{})
		for _, rf := range recvFiles {
			rf.Close()
		}
		if recvErr != nil || kind != linkAccepted {
			sendErr = errors.New("worker refused request connection")
		}
	}
	target.linkMu.Unlock()
	for _, f := range sendFiles {
		f.Close()
	}
	if sendErr != nil {
		frontConn.Close()
		api.Respond(w, nil, api.Err(502, "UPSTREAM_REFUSED", "A downstream request failed"))
		return
	}

	var dialed atomic.Bool
	defer func() {
		if !dialed.Load() {
			frontConn.Close()
		}
	}()

	var trackedBody *trackedRequestBody
	if r.Body != nil && r.Body != http.NoBody && r.ContentLength != 0 {
		r = r.Clone(r.Context())
		trackedBody = &trackedRequestBody{ReadCloser: r.Body, contentLength: r.ContentLength}
		r.Body = trackedBody
	}

	transport := &http.Transport{
		DisableKeepAlives: true,
		DialContext: func(context.Context, string, string) (net.Conn, error) {
			if dialed.CompareAndSwap(false, true) {
				return frontConn, nil
			}
			return nil, errors.New("worker connection already consumed")
		},
	}
	defer transport.CloseIdleConnections()

	var proxyFailed atomic.Bool
	pw := &proxyResponseWriter{ResponseWriter: w, writeFailed: &proxyFailed}
	isRemoteImage := r.URL.Path == remoteImagePath
	proxy := &httputil.ReverseProxy{
		FlushInterval: -1,
		Transport:     transport,
		Director: func(out *http.Request) {
			out.URL.Scheme = "http"
			out.URL.Host = "worker"
		},
		ModifyResponse: func(resp *http.Response) error {
			if resp.StatusCode >= http.StatusBadRequest && !trackedBody.consumed() {
				resp.Header.Set("Connection", "close")
				_ = http.NewResponseController(w).SetReadDeadline(time.Now())
			}
			if isRemoteImage {
				_ = http.NewResponseController(w).SetWriteDeadline(time.Now().Add(attach.ImageResponseWrite))
			}
			return nil
		},
		ErrorHandler: func(w http.ResponseWriter, _ *http.Request, err error) {
			proxyFailed.Store(true)
			if !trackedBody.consumed() {
				w.Header().Set("Connection", "close")
				_ = http.NewResponseController(w).SetReadDeadline(time.Now())
			}
			// A caller can abandon a reply before the worker sends headers.
			// Abort so promhttp counts neither a 502 nor an implicit 200.
			if r.Context().Err() == context.Canceled && errors.Is(err, context.Canceled) {
				panic(http.ErrAbortHandler)
			}
			api.Respond(w, nil, api.Err(502, "UPSTREAM_REFUSED", "A downstream request failed"))
		},
	}
	proxy.ServeHTTP(pw, r)

	if ackFront != nil && !proxyFailed.Load() {
		if flushErr := http.NewResponseController(w).Flush(); flushErr != nil && !errors.Is(flushErr, http.ErrNotSupported) {
			return
		}
		_ = ackFront.SetDeadline(time.Now().Add(deliveryAckTimeout))
		if _, writeErr := ackFront.Write([]byte{deliveryConfirmedByte}); writeErr == nil {
			var wait [1]byte
			_, _ = ackFront.Read(wait[:])
		}
	}
}

// ExternalHandler serves all external routes on :8081 without internal voice paths.
func (f *Front) ExternalHandler() http.Handler {
	return f.buildHandler(false)
}

// InternalVoiceHandler serves only the voice harness's internal ticket and
// reply routes on :8082, keeping /metrics and /v1/* unreachable from voice workers.
func (f *Front) InternalVoiceHandler() http.Handler {
	mux := http.NewServeMux()
	for pattern, handler := range map[string]http.HandlerFunc{
		"POST " + voiceCredentialPath: f.handleVoiceInternal,
		"POST " + voiceReplyPath:      f.handleVoiceInternal,
	} {
		h := rescuedHandler(pattern, handler)
		if f.metrics != nil {
			h = f.metrics.Instrument(pattern, h)
		}
		mux.HandleFunc(pattern, h)
	}
	return checkServedRoutes(mux)
}

func (f *Front) buildHandler(includeInternalVoice bool) http.Handler {
	mux := http.NewServeMux()
	for pattern, handler := range f.routesMap(includeInternalVoice) {
		h := rescuedHandler(pattern, handler)
		if f.metrics != nil && pattern != metricsPattern {
			h = f.metrics.Instrument(pattern, h)
		}
		mux.HandleFunc(pattern, h)
	}
	return checkServedRoutes(mux)
}

func checkServedRoutes(mux *http.ServeMux) http.Handler {
	if contractCheck == nil {
		return mux
	}
	checked := contractCheck(mux)
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if _, pattern := mux.Handler(r); pattern == "" {
			mux.ServeHTTP(w, r)
			return
		}
		checked.ServeHTTP(w, r)
	})
}

func (f *Front) routesMap(includeInternalVoice bool) map[string]http.HandlerFunc {
	handlers := map[string]http.HandlerFunc{}
	register := func(pattern string, handler http.HandlerFunc) {
		if handlers[pattern] != nil {
			panic("two front handlers serve " + pattern)
		}
		handlers[pattern] = handler
	}

	register("GET /healthz", func(w http.ResponseWriter, _ *http.Request) { api.Respond(w, api.Object{"ok": true}, nil) })
	if f.metrics != nil {
		register(metricsPattern, f.metrics.ServeHTTP)
	}

	// Archive routes run in single-use confined archive workers.
	register("POST /v1/import", f.handleImport)
	register("POST /v1/export", f.handleExport)
	register("POST /v1/import/status", f.handleImportStatus)

	// Upload routes authenticate and acquire an enclave-wide upload slot first.
	register("POST /v1/attachments/upload", f.frontUpload(true))
	register("POST /v1/transcriptions", f.frontUpload(true))
	register("POST /v1/projects/documents/upload", f.frontUpload(false))
	register("POST /v1/projects/documents/promote", f.frontUpload(false))

	// Voice routes.
	register("POST /v1/voice/session", f.tenantRoute(true, false))
	register("POST /v1/voice/runs", f.tenantRoute(true, true))
	register("GET "+engine.VoiceRealtimePath, f.handleVoiceRealtime)
	if includeInternalVoice {
		register("POST "+voiceCredentialPath, f.handleVoiceInternal)
		register("POST "+voiceReplyPath, f.handleVoiceInternal)
	}

	// Live run operations.
	for _, path := range []string{
		"/v1/threads/follow",
		"/v1/threads/cancel",
		"/v1/threads/notify",
		"/v1/threads/browser/result",
		"/v1/threads/approve",
		"/v1/threads/steer",
		"/v1/threads/queue/send",
		"/v1/threads/queue/remove",
	} {
		register("POST "+path, f.tenantRoute(true, true))
	}

	// Public / device-capable routes.
	for _, path := range []string{
		sessionPath,
		"/v1/threads/turn",
		"/v1/threads/upgrade",
		"/v1/speech",
		"/v1/metadata/image",
		"/v1/metadata/favicon",
		"/v1/metadata/link",
		"/v1/profile/upgrade",
		"/v1/shares/open",
		"/v1/attachments/get",
		"/v1/attachments/get-public",
		"/v1/threads/update",
		"/v1/threads/fork",
		"/v1/threads/messages/delete",
		"/v1/threads/messages/update",
		"/v1/threads/messages/answer",
		"/v1/threads/delete",
		"/v1/threads/delete-all",
	} {
		handler := f.tenantRoute(true, false)
		if path == sessionPath && f.metrics != nil {
			next := handler
			handler = func(w http.ResponseWriter, r *http.Request) {
				ans := &answered{ResponseWriter: w, status: http.StatusOK}
				next(ans, r)
				if ans.status == http.StatusOK {
					f.metrics.OpenSession(r.Header.Get(appHeader))
				}
			}
		}
		register("POST "+path, handler)
	}

	// Signed-in account routes.
	for _, path := range []string{
		"/v1/changes",
		"/v1/threads/import",
		"/v1/threads/list",
		"/v1/threads/recent",
		"/v1/threads/get",
		"/v1/threads/search",
		"/v1/threads/share",
		"/v1/threads/share/revoke",
		"/v1/threads/share/status",
		"/v1/threads/transcript",
		"/v1/profile/get",
		"/v1/profile/update",
		"/v1/profile/merge",
		"/v1/projects/list",
		"/v1/projects/get",
		"/v1/projects/create",
		"/v1/projects/update",
		"/v1/projects/delete",
		"/v1/projects/delete-all",
		"/v1/projects/documents/delete",
		"/v1/projects/documents/get",
		"/v1/projects/documents/download",
		"/v1/artifacts/list",
		"/v1/artifacts/get",
		"/v1/artifacts/thread",
		"/v1/connectors/catalog",
		"/v1/connectors/list",
		"/v1/connectors/add",
		"/v1/connectors/authorize",
		"/v1/connectors/complete",
		"/v1/connectors/update",
		"/v1/connectors/refresh",
		"/v1/connectors/delete",
		"/v1/keys/current",
		"/v1/keys/register",
		"/v1/keys/add-bundle",
		"/v1/keys/remove-bundle",
		"/v1/keys/migrate-all",
	} {
		register("POST "+path, f.tenantRoute(false, false))
	}

	return handlers
}

func (f *Front) tenantRoute(anonymous, runLookup bool) http.HandlerFunc {
	return func(w http.ResponseWriter, r *http.Request) {
		var (
			p   *auth.Principal
			err error
		)
		if runLookup {
			p, err = f.auth.RunCaller(r)
		} else {
			p, err = f.auth.Caller(r, anonymous)
		}
		if err != nil {
			refuseUnread(w, err)
			return
		}
		var target *workerHandle
		if runLookup && p.Anonymous {
			target = f.existingTenant(p.Scope())
			if target == nil {
				if recErr := f.auth.Recognize(r.Context(), p); recErr != nil {
					refuseUnread(w, recErr)
					return
				}
			}
		}
		if target == nil {
			account := ""
			if !p.Anonymous {
				account = p.Account()
			}
			target, err = f.acquireTenant(r.Context(), p.Scope(), account)
			if err != nil {
				refuseUnread(w, err)
				return
			}
		}
		defer f.releaseTenant(target)
		f.proxyTo(w, r, target)
	}
}

func (f *Front) frontUpload(anonymous bool) http.HandlerFunc {
	acquireSlot := takeSlot(uploadSlots, uploadSlotWait)
	return func(w http.ResponseWriter, r *http.Request) {
		p, err := f.auth.Authenticate(r, anonymous)
		if err != nil {
			refuseUnread(w, err)
			return
		}
		cred, err := f.auth.Inference(r.Context(), p)
		if err != nil {
			refuseUnread(w, auth.WithQuota(p, cred.Limit, err))
			return
		}
		if cred.Limit.Exhausted() {
			refuseUnread(w, api.QuotaExhausted(cred.Limit))
			return
		}
		releaseSlot, ok := acquireSlot(w, r)
		if !ok {
			w.Header().Set("Connection", "close")
			_ = http.NewResponseController(w).SetReadDeadline(time.Now())
			return
		}
		defer releaseSlot()

		account := ""
		if !p.Anonymous {
			account = p.Account()
		}
		target, err := f.acquireTenant(r.Context(), p.Scope(), account)
		if err != nil {
			refuseUnread(w, err)
			return
		}
		defer f.releaseTenant(target)
		f.proxyTo(w, r, target)
	}
}

func (f *Front) handleExport(w http.ResponseWriter, r *http.Request) {
	p, err := f.auth.Caller(r, true)
	if err != nil {
		refuseUnread(w, err)
		return
	}
	if p.Anonymous {
		release, err := f.archiveSlots.TakeAnonymousExportSlot(p)
		if err != nil {
			refuseUnread(w, err)
			return
		}
		defer release()
	} else {
		release, err := f.exportSlots.Take(r.Context(), p.Scope(), f.exportWait)
		if err != nil {
			if r.Context().Err() != nil {
				refuseUnread(w, err)
			} else {
				refuseUnread(w, errFrontBusy)
			}
			return
		}
		defer release()
	}
	account := ""
	if !p.Anonymous {
		account = p.Account()
	}
	aw, err := f.spawnArchiveWorker(r.Context(), p.Scope(), account)
	if err != nil {
		refuseUnread(w, errFrontBusy)
		return
	}
	defer func() {
		f.killWorker(aw)
		<-aw.proc.Gone
		if aw.helperDone != nil {
			<-aw.helperDone
		}
	}()
	f.proxyTo(w, r, aw)
}

func (f *Front) handleImport(w http.ResponseWriter, r *http.Request) {
	p, err := f.auth.Caller(r, false)
	if err != nil {
		refuseUnread(w, err)
		return
	}
	if err := f.store.RequireSubscription(r.Context(), f.auth, p); err != nil {
		refuseUnread(w, err)
		return
	}
	release, err := f.archiveSlots.TakeImportSlot(p)
	if err != nil {
		refuseUnread(w, err)
		return
	}
	defer release()

	aw, err := f.spawnArchiveWorker(r.Context(), p.Scope(), p.Account())
	if err != nil {
		refuseUnread(w, errFrontBusy)
		return
	}
	defer func() {
		f.mu.Lock()
		claimed := aw.claimedImport
		aw.lastUsed = time.Now()
		f.mu.Unlock()
		if !claimed {
			f.killWorker(aw)
			<-aw.proc.Gone
			if aw.helperDone != nil {
				<-aw.helperDone
			}
		}
	}()
	f.proxyTo(w, r, aw)
}

func (f *Front) handleImportStatus(w http.ResponseWriter, r *http.Request) {
	p, err := f.auth.Caller(r, false)
	if err != nil {
		api.Respond(w, nil, err)
		return
	}
	f.mu.Lock()
	aw := f.cloudImports[p.Account()]
	if aw != nil && !aw.dead {
		aw.inFlight++
		aw.lastUsed = time.Now()
	} else {
		aw = nil
	}
	f.mu.Unlock()

	if aw != nil {
		defer func() {
			f.mu.Lock()
			aw.inFlight--
			aw.lastUsed = time.Now()
			f.mu.Unlock()
		}()
		f.proxyTo(w, r, aw)
		return
	}

	body, err := api.ReadBody(w, r, api.MaxRequestBody)
	defer clear(body)
	if err != nil {
		api.Respond(w, nil, err)
		return
	}
	var in struct {
		JobID string `json:"jobId"`
	}
	if err := api.DecodeBody(body, &in); err != nil {
		api.Respond(w, nil, err)
		return
	}
	if err := api.RequireID("jobId", in.JobID); err != nil {
		api.Respond(w, nil, err)
		return
	}
	api.Respond(w, nil, api.Err(404, "THREAD_NOT_FOUND", "The import job was not found"))
}

func (f *Front) handleVoiceInternal(w http.ResponseWriter, r *http.Request) {
	if !f.voiceEnabled {
		refuseUnread(w, errVoiceOffFront)
		return
	}
	ticket, _ := strings.CutPrefix(r.Header.Get("Authorization"), "Bearer ")
	hash := sha256.Sum256([]byte(ticket))
	f.mu.Lock()
	target := f.voiceTickets[hash]
	if target != nil && !target.dead {
		target.inFlight++
		target.lastUsed = time.Now()
	} else {
		target = nil
	}
	f.mu.Unlock()
	if target == nil {
		refuseUnread(w, errVoiceTicketBad)
		return
	}
	defer f.releaseTenant(target)
	f.proxyTo(w, r, target)
}

func (f *Front) handleVoiceRealtime(w http.ResponseWriter, r *http.Request) {
	if !f.voiceEnabled {
		api.Respond(w, nil, errVoiceOffFront)
		return
	}
	offered := false
	for _, list := range r.Header.Values("Sec-WebSocket-Protocol") {
		for name := range strings.SplitSeq(list, ",") {
			offered = offered || strings.TrimSpace(name) == engine.VoiceProtocol
		}
	}
	if !strings.EqualFold(r.Header.Get("Upgrade"), "websocket") || !offered {
		api.Respond(w, nil, errVoiceBadProto)
		return
	}
	sessionID := r.URL.Query().Get(engine.VoiceSessionParameter)
	f.mu.Lock()
	target := f.voiceSessions[sessionID]
	if target != nil && !target.dead {
		target.inFlight++
		target.lastUsed = time.Now()
	} else {
		target = nil
	}
	f.mu.Unlock()
	if target == nil {
		api.Respond(w, nil, errVoiceNoSession)
		return
	}
	defer f.releaseTenant(target)
	f.proxyTo(w, r, target)
}

func collectEnv() map[string]string {
	keys := []string{
		"USAGE_CONTEXT_SECRET",
		"TINFOIL_CONTROLPLANE_URL",
		"CLERK_ISSUER",
		"TINFOIL_TOOLS_ENCLAVE",
		"TINFOIL_ROUTER_ENCLAVE",
		"SYNC_ENCLAVE_SECRET",
		"BUCKETS_URL",
		"CHAT_ATTACHMENTS_BUCKET",
		"SEARCH_BUCKETS_URL",
		"SEARCH_INDEXES_BUCKET",
		"TINFOIL_API_KEY",
		"EMBEDDING_MODEL",
		"SUMMARY_MODEL",
		"LONG_SUMMARY_MODEL",
		"CONTEXT_DEV_API_KEY",
		"CONNECTOR_CLIENT_ID",
		"CONNECTOR_REDIRECT_URL",
		"CONNECTOR_PROXY_URL",
		"GITHUB_CONNECTOR_CLIENT_ID",
		"GITHUB_CONNECTOR_CLIENT_SECRET",
		"BUNKER_ENABLED",
		"SAFEGUARDS_URL",
		"VOICE_URL",
	}
	env := make(map[string]string, len(keys))
	for _, k := range keys {
		if v := os.Getenv(k); v != "" {
			env[k] = v
		}
	}
	return env
}

// superviseFront runs as root with KILL, SETGID and SETUID only, drops the
// front coordinator to non-root, and starts every tenant, archive and converter
// process under a unique user and group id.
func superviseFront(self string) int {
	if err := spawn.Check(defaultFrontUID, defaultFrontGID); err != nil {
		slog.Error("start privilege-separated spawner", "error", err)
		return 1
	}
	spawnerEnd, frontEnd, err := spawn.RawPair()
	if err != nil {
		slog.Error("open spawner socket", "error", err)
		return 1
	}
	frontCmd := exec.Command(self, frontSubcommand)
	frontCmd.Stdout, frontCmd.Stderr = os.Stdout, os.Stderr
	frontCmd.ExtraFiles = []*os.File{frontEnd}
	frontCmd.SysProcAttr = spawn.FrontProcAttr(defaultFrontUID, defaultFrontGID)
	if err := frontCmd.Start(); err != nil {
		spawnerEnd.Close()
		frontEnd.Close()
		slog.Error("start front process", "error", err)
		return 1
	}
	frontEnd.Close()

	signals := make(chan os.Signal, 1)
	signal.Notify(signals, os.Interrupt, syscall.SIGTERM)
	go func() {
		for sig := range signals {
			_ = frontCmd.Process.Signal(sig)
		}
	}()

	slog.Info("workers run under unique user ids", "first_uid", spawn.FirstID, "front_uid", defaultFrontUID)
	err = spawn.Serve(spawnerEnd, spawn.Commands{
		Self:        self,
		WorkerArg:   workerSubcommand,
		ArchiveArg:  archiveSubcommand,
		CleanupArg:  cleanupSubcommand,
		Converter:   convert.Path,
		ScratchRoot: os.TempDir(),
	}, true)
	if err != nil {
		slog.Error("spawner failed", "error", err)
		_ = frontCmd.Process.Kill()
	}
	if waitErr := frontCmd.Wait(); waitErr != nil {
		slog.Error("front process ended", "error", waitErr)
	}
	if code := frontCmd.ProcessState.ExitCode(); code >= 0 {
		return code
	}
	return 1
}

// DispatchSubcommand handles internal worker, archive, cleanup and front child
// invocations, returning (true, exitCode) when os.Args names one.
func DispatchSubcommand(args []string) (bool, int) {
	if len(args) < 2 {
		return false, 0
	}
	switch args[1] {
	case workerSubcommand:
		if len(args) == 2 {
			return true, runTenantWorker()
		}
	case archiveSubcommand:
		if len(args) == 3 {
			return true, runArchiveWorker(args[2])
		}
	case cleanupSubcommand:
		if len(args) == 3 {
			if err := spawn.CleanScratch(args[2]); err != nil {
				slog.Error("clean archive scratch", "error", err)
				return true, 1
			}
			return true, 0
		}
	}
	return false, 0
}

func bootFrontCoordinator(ctx context.Context, asksSpawner bool) (*Front, *harness, error) {
	usageSecret := os.Getenv("USAGE_CONTEXT_SECRET")
	if usageSecret == "" {
		return nil, nil, errors.New("USAGE_CONTEXT_SECRET is required: without it every turn of a run bills as its own request")
	}
	controlplaneURL := strings.TrimRight(os.Getenv("TINFOIL_CONTROLPLANE_URL"), "/")
	if controlplaneURL == "" {
		return nil, nil, errors.New("TINFOIL_CONTROLPLANE_URL is required")
	}

	engine.AttestWebSearch(ctx, usageSecret)
	scratch, err := archives.MeasuredScratch()
	if err != nil {
		return nil, nil, fmt.Errorf("prepare the temporary directory: %w", err)
	}

	h := &harness{
		models:       &inference.Models{Controlplane: controlplaneURL},
		controlplane: controlplaneURL,
		store:        &store.Store{},
	}
	if err := h.bootChat(ctx, usageSecret); err != nil {
		return nil, nil, fmt.Errorf("initialize chat service: %w", err)
	}
	// Validate optional connector and Bunker settings at boot so a bad
	// deployment fails fast before taking traffic.
	if clientID, redirect := os.Getenv("CONNECTOR_CLIENT_ID"), os.Getenv("CONNECTOR_REDIRECT_URL"); clientID != "" && redirect != "" {
		if _, err := parseProxyCheck(clientID, redirect, os.Getenv("CONNECTOR_PROXY_URL")); err != nil {
			return nil, nil, fmt.Errorf("reach connectors through their proxy: %w", err)
		}
	} else {
		slog.Warn("connectors are off: CONNECTOR_CLIENT_ID and CONNECTOR_REDIRECT_URL are not both set")
	}
	if err := h.bootBunker(os.Getenv); err != nil {
		return nil, nil, fmt.Errorf("initialize Bunkers: %w", err)
	}
	if _, err := engine.NewVoice(os.Getenv("VOICE_URL"), usageSecret); err != nil {
		return nil, nil, fmt.Errorf("reach the voice harness: %w", err)
	}

	if available, total, memErr := engine.SystemMemory(); memErr != nil {
		slog.Error("read the enclave's memory; turns are admitted without a memory reserve", "error", memErr)
	} else {
		slog.Info("enclave memory", "available", available, "total", total)
	}
	if _, statErr := os.Stat(convert.Path); statErr != nil {
		slog.Error("the image converter is missing; every image will be refused", "path", convert.Path, "error", statErr)
	}

	self, err := os.Executable()
	if err != nil {
		return nil, nil, fmt.Errorf("find executable: %w", err)
	}
	var starter spawn.Starter = spawn.Direct{
		Commands: spawn.Commands{
			Self:        self,
			WorkerArg:   workerSubcommand,
			ArchiveArg:  archiveSubcommand,
			CleanupArg:  cleanupSubcommand,
			Converter:   convert.Path,
			ScratchRoot: scratch.Dir,
		},
	}
	if asksSpawner {
		client, err := spawn.NewClient(os.NewFile(spawnerDescriptor, "spawner"))
		if err != nil {
			return nil, nil, fmt.Errorf("reach the spawner: %w", err)
		}
		starter = client
	}

	maxWorkers, _ := strconv.Atoi(os.Getenv("HARNESS_MAX_WORKERS"))
	spareWorkers := defaultSpareWorkers
	if raw := os.Getenv("HARNESS_SPARE_WORKERS"); raw != "" {
		if parsed, parseErr := strconv.Atoi(raw); parseErr == nil && parsed >= 0 {
			spareWorkers = parsed
		}
	}

	front := newFront(frontOptions{
		boot: bootConfig{
			InstanceID:  engine.InstanceID(),
			ScratchSize: scratch.Size(),
			Env:         collectEnv(),
		},
		starter:      starter,
		auth:         h.auth,
		store:        h.store,
		search:       h.search,
		scratch:      scratch,
		maxWorkers:   maxWorkers,
		spareWorkers: spareWorkers,
	})
	return front, h, nil
}

func parseProxyCheck(clientID, redirect, proxyURL string) (any, error) {
	return connectors.NewThroughProxy(clientID, redirect, proxyURL)
}
