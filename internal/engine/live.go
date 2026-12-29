package engine

import (
	"cmp"
	"container/list"
	"context"
	"sync"
	"sync/atomic"
	"time"

	"github.com/tinfoilsh/confidential-tinfoil-harness/internal/api"
	"github.com/tinfoilsh/confidential-tinfoil-harness/internal/attach"
	"github.com/tinfoilsh/confidential-tinfoil-harness/internal/auth"
	"github.com/tinfoilsh/confidential-tinfoil-harness/internal/bunker"
	"github.com/tinfoilsh/confidential-tinfoil-harness/internal/connectors"
	"github.com/tinfoilsh/confidential-tinfoil-harness/internal/domain"
	"github.com/tinfoilsh/confidential-tinfoil-harness/internal/inference"
	"github.com/tinfoilsh/confidential-tinfoil-harness/internal/observability"
	"github.com/tinfoilsh/confidential-tinfoil-harness/internal/store"
	"github.com/tinfoilsh/confidential-tinfoil-harness/internal/summarize"
)

type Engine struct {
	Live        liveRuns
	Safeguards  *Submitter
	Attachments *attach.Service
	Auth        *auth.Authenticator
	Models      *inference.Models
	Store       *store.Store
	Metrics     *observability.Metrics
	// Summaries title chats, label reasoning and compact chats; nil when
	// the harness has none.
	Summaries *summarize.Service
	// Memory reads the enclave's memory, which new turns leave a reserve
	// of; nil admits every turn.
	Memory Memory
	// Connectors reaches the servers users connect; nil offers none of
	// their tools.
	Connectors *connectors.Client
	// Bunker reaches the chat accounts' Bunkers; nil when the harness
	// offers none, so no run reaches one.
	Bunker bunker.Client
	// RemoteBashTimeout bounds each command a reply runs in a Bunker; zero
	// is bunker.CommandTimeout. BunkerRenewal is how old a Bunker's lease's
	// last renewal may be before a run's Bunker call renews it; zero is
	// DefaultBunkerRenewal.
	RemoteBashTimeout time.Duration
	BunkerRenewal     time.Duration
	RunTimeout        time.Duration
	// Now returns the current UTC time; nil uses api.Now.
	Now func() time.Time
	// ResearchTime overrides the fallback exploration duration when the
	// control plane omits duration_seconds; ResearchTurns overrides the
	// plan-derived model turn cap when positive; ResearchMinExploration
	// overrides the minimum exploration floor before an unreviewed idle exit.
	ResearchTime           time.Duration
	ResearchTurns          int
	ResearchMinExploration time.Duration
	SubtopicMaxTurns       int
	// Voice is the voice harness beside this one, which carries spoken
	// conversations; nil when the enclave has none.
	Voice *Voice
}

func (eng *Engine) now() time.Time {
	if eng != nil && eng.Now != nil {
		return eng.Now().UTC()
	}
	return api.Now()
}

// liveRuns holds what this instance is executing: each chat's running reply
// and the turns queued behind it, and nothing once they end. A run is found
// by its chat, by its own id, and by the client request that started it. mu
// guards these maps and every field of the sessions and runs they hold that
// changes after the run is published, and is never held across I/O.
type liveRuns struct {
	mu              sync.Mutex
	closing         bool
	threads         map[string]*threadSession
	runs            map[string]*Run
	requests        map[string]*Run
	decommissioning map[string]bool
	projectPins     map[string]int
	projectGates    map[string]*projectGate
	// held is the logs of device chats' runs that ended, by run, kept for
	// clients that lost their stream; heldOrder is them oldest first, and
	// heldBytes and heldBy their size in all and by caller, once weighed.
	held      map[string]*heldRun
	heldOrder list.List
	heldBytes int
	heldBy    map[string]int
	maxCaller int
	maxAll    int
	heldTTL   time.Duration
	OnChange  func()
	// working counts the runs that have started until their last write, and
	// the notices of runs' ends until each is sent.
	working    sync.WaitGroup
	activeWork atomic.Int32
}

// SetHeldTTL overrides how long retained device-chat logs stay held before
// expiring.
func (l *liveRuns) SetHeldTTL(ttl time.Duration) {
	l.mu.Lock()
	l.heldTTL = ttl
	l.mu.Unlock()
}

// SetHeldLimits overrides the per-caller and total byte budgets for retained
// device-chat logs held in this process.
func (l *liveRuns) SetHeldLimits(perCaller, inAll int) {
	l.mu.Lock()
	l.maxCaller, l.maxAll = perCaller, inAll
	l.mu.Unlock()
}

func (l *liveRuns) heldLimits() (int, int) {
	return cmp.Or(l.maxCaller, heldPerCaller), cmp.Or(l.maxAll, heldInAll)
}

// heldRunTTL is how long the log of a device chat's ended run is kept. Its
// client stores the chat the run returns, so one that lost its stream, as
// an app sent to the background does, or a page too slow to keep up with
// the reply, collects it when it follows the run again. Every device chat's
// run is held until a client following it again reads it to its end: the
// stream that started it tells the harness only that the run's end was
// written, not that its client kept it. Held logs are bounded by size: per
// caller, and in all.
const heldRunTTL = 30 * time.Minute

// Held logs are let go, the oldest first, past heldPerCaller of one
// caller's, room for several of the largest device chats, or past
// heldInAll, a sixteenth of the enclave's 64 GiB, so held logs alone never
// bring free memory to the eighth new turns leave. Tests lower them.
var (
	heldPerCaller = 1 << 30
	heldInAll     = 4 << 30
)

type heldRun struct {
	key             string
	log             *Log
	owner, threadID string
	size            int
	place           *list.Element
	expiry          *time.Timer
}

// hold keeps the log of a device chat's run that is ending; live.mu is held.
func (l *liveRuns) hold(r *Run) {
	if l.held == nil {
		l.held, l.heldBy = map[string]*heldRun{}, map[string]int{}
	}
	key, log := r.Thread.owner+"/"+r.Log.ID, r.Log
	log.Frames.hold()
	ttl := cmp.Or(l.heldTTL, heldRunTTL)
	h := &heldRun{key: key, log: log, owner: r.Thread.owner, threadID: r.Thread.ID, expiry: time.AfterFunc(ttl, func() { l.release(key, log) })}
	h.place = l.heldOrder.PushBack(h)
	l.held[key] = h
}

// weigh counts the size of a run's held log once the run has framed its
// end, and lets go of the oldest held logs past their bounds.
func (l *liveRuns) weigh(r *Run) {
	l.mu.Lock()
	defer l.mu.Unlock()
	h := l.held[r.Thread.owner+"/"+r.Log.ID]
	if h == nil || h.log != r.Log {
		return
	}
	h.size = h.log.Frames.size()
	l.heldBytes += h.size
	l.heldBy[h.owner] += h.size
	maxCaller, maxAll := l.heldLimits()
	for e := l.heldOrder.Front(); e != nil && (l.heldBy[h.owner] > maxCaller || l.heldBytes > maxAll); {
		old := e.Value.(*heldRun)
		e = e.Next()
		if old.owner == h.owner || l.heldBytes > maxAll {
			l.drop(old)
		}
	}
}

// release stops keeping a held log, which is wiped once nothing drains it.
func (l *liveRuns) release(key string, log *Log) {
	var notify func()
	l.mu.Lock()
	if h := l.held[key]; h != nil && h.log == log {
		l.drop(h)
		notify = l.OnChange
	}
	l.mu.Unlock()
	if notify != nil {
		notify()
	}
}

// dropHeld stops keeping the held logs that match; live.mu is held.
func (l *liveRuns) dropHeld(match func(*heldRun) bool) {
	for _, h := range l.held {
		if match(h) {
			l.drop(h)
		}
	}
}

// drop stops keeping one held log; live.mu is held.
func (l *liveRuns) drop(h *heldRun) {
	delete(l.held, h.key)
	l.heldOrder.Remove(h.place)
	l.heldBytes -= h.size
	if l.heldBy[h.owner] -= h.size; l.heldBy[h.owner] == 0 {
		delete(l.heldBy, h.owner)
	}
	h.expiry.Stop()
	h.log.Frames.release()
}

// Counts is how many chats, runs and client requests the registry holds.
func (l *liveRuns) Counts() (threads, runs, requests int) {
	l.mu.Lock()
	defer l.mu.Unlock()
	return len(l.threads), len(l.runs), len(l.requests)
}

// Stats reads workload counts without exposing a caller or run identifier.
func (l *liveRuns) Stats() (active, queued, held int) {
	l.mu.Lock()
	defer l.mu.Unlock()
	for _, thread := range l.threads {
		if thread.Active != nil {
			active++
		}
		queued += len(thread.Queue)
	}
	return active, queued, len(l.held)
}

// Locked runs f under the registry's lock.
func (l *liveRuns) Locked(f func()) {
	l.mu.Lock()
	defer l.mu.Unlock()
	f()
}

func liveKey(p *auth.Principal, id string) string { return p.Scope() + "/" + id }

var errRunNotFound = api.Err(404, "RUN_NOT_FOUND", "The run is not live on this instance")

// forget unregisters a run that is ending.
func (l *liveRuns) forget(r *Run) {
	if key := r.Thread.owner + "/" + r.Log.ID; l.runs[key] == r {
		delete(l.runs, key)
	}
	if key := r.Thread.owner + "/" + r.nonce; l.requests[key] == r {
		delete(l.requests, key)
	}
}

type threadSession struct {
	ID, owner, keyHash string
	deleted            bool
	// A local thread is stored by its client, which sends its transcript
	// with each turn; an ask is stored by nobody. The run holds either's
	// row. A keyless thread, local or anonymous, never uses the content key.
	local, keyless bool
	// row is a local thread's transcript, which a queued turn continues from.
	row    *domain.ThreadRow
	Active *Run
	Queue  []*Run
}

type Run struct {
	Thread                   *threadSession
	Log                      *Log
	out                      *Stream
	input                    *TurnRequest
	turn                     *TurnRequest // the turn as carried out, once started
	received                 string       // when the turn's request arrived
	admittedAt               time.Time
	Principal                *auth.Principal
	key                      auth.ContentKey
	credential               auth.Credential
	access                   *auth.Access // the key the run's calls carry, kept current
	nonce, digest, messageID string
	Queued, cancelled        bool
	running                  bool            // its RUN_STARTED is framed
	ending                   bool            // finishing what it produced; too late to cancel
	stopped                  context.Context // done once the run is cancelled
	accepted                 chan struct{}   // closed once the turn is queued, started, or refused
	refused                  error
	Finished                 chan struct{}
	titleDone                chan struct{}
	row                      *domain.ThreadRow // the thread as the run started and committed it
	left                     *domain.Thread    // a spoken turn's device chat as the run returned it, which its voice session's next reply goes on from
	written                  string            // the text a spoken turn's run wrote for its reply, which its voice session holds against what was heard
	firstShown               string            // the first message of the run's MESSAGES_SNAPSHOT
	assembler                *domain.MessageAssembler
	retryTarget              *retryTarget
	replacement              domain.ReplacedWidget
	profile                  *domain.Profile // a local thread's settings, sent by its client
	screening                *screening
	compacted                *compaction // what the run's compaction left, once it compacted
	researchRun              bool        // the run is a deep research turn
	researched               bool        // the run started a research, which its reply records
	reportDrawn              bool        // a published report stands on its own if the closing text fails
	steerer                  *researchSteerer
	browser                  *browserSession
	approvals                *approvalGate // the calls waiting for the user's approval, once the run offers connectors

	// yielded marks an active run stopped so a queued turn starts now.
	yielded bool

	// usageID names the run in the usage reports its calls carry in
	// headers, which leave the enclave. The run's own id never does: for a
	// keyless run it is the only secret that admits a follower.
	usageID string

	// notifyTag is the tag its caller asked to be notified of the run's end
	// under, and empty when nobody asked. Only a signed-in caller's run has
	// one.
	notifyTag string
	// notifyDevice is the device that asked, which alone is notified, and
	// empty when the request named none, which notifies every device the
	// caller registered.
	notifyDevice string
}

// HoldsKey reports whether the run still holds its caller's content key.
func (r *Run) HoldsKey() bool { return r.key != (auth.ContentKey{}) }

// release drops what a run holds of its caller once nothing reads it.
func (r *Run) release() {
	clear(r.key[:])
	r.steerer.scrub()
	r.input, r.turn, r.retryTarget, r.assembler, r.screening, r.profile = nil, nil, nil, nil, nil, nil
	r.replacement = domain.ReplacedWidget{}
	r.Principal = &auth.Principal{ID: r.Principal.ID, Org: r.Principal.Org, AnonymousID: r.Principal.AnonymousID, Anonymous: r.Principal.Anonymous}
	r.credential.Key, r.credential.FreeKey, r.access = "", "", nil
}

func (eng *Engine) authorizedRun(p *auth.Principal, key auth.ContentKey, id, runID string) (*Run, error) {
	if err := api.RequireID("threadId", id); err != nil {
		return nil, err
	}
	if err := api.RequireID("runId", runID); err != nil {
		return nil, err
	}
	eng.Live.mu.Lock()
	defer eng.Live.mu.Unlock()
	r := eng.Live.runs[liveKey(p, runID)]
	if r == nil || r.Thread.ID != id {
		return nil, errRunNotFound
	}
	if !r.Thread.keyless && r.Thread.keyHash != key.Fingerprint() {
		return nil, api.Err(409, "KEY_MISMATCH", "The run uses another key")
	}
	return r, nil
}

// makeActive gives a chat's running slot to a turn about to start; live.mu is held.
func (eng *Engine) makeActive(s *threadSession, r *Run) {
	s.Active = r
}

// queueChanged tells a chat's running reply how its queue changed; live.mu
// is held. A reply that has not started is told by its first state
// snapshot.
func queueChanged(s *threadSession, change domain.StatePatch) {
	if s.Active != nil && s.Active.running {
		s.Active.out.emit(domain.StateDelta{Delta: []domain.StatePatch{change}})
	}
}

func (r *Run) queueItem() domain.QueueItem {
	attachments := []domain.QueuedAttachment{}
	for _, a := range r.input.Attachments {
		attachments = append(attachments, domain.QueuedAttachment{ID: a.ID, Kind: a.Kind, FileName: a.FileName, MimeType: a.MimeType, Size: a.Size, Thumbnail: a.Thumbnail})
	}
	return domain.QueueItem{QueueID: r.Log.ID, Kind: r.input.Kind, Content: r.input.Content, Quote: r.input.Quote, Attachments: attachments, CreatedAt: r.received}
}

func queueItems(s *threadSession) []domain.QueueItem {
	out := []domain.QueueItem{}
	for _, r := range s.Queue {
		out = append(out, r.queueItem())
	}
	return out
}

// advance retires a run from its chat and returns the queued turn to start
// next, if the chat goes on; live.mu is held. A chat whose reply was stopped
// ends the turns queued behind it, so the harness keeps nothing of a chat
// once its reply stops. A chat with nothing running or queued leaves the
// registry.
func (eng *Engine) advance(r *Run, goOn bool) *Run {
	s := r.Thread
	eng.Live.forget(r)
	if s.Active == r {
		s.Active = nil
	}
	var next *Run
	if goOn && !s.deleted && !eng.Live.closing && len(s.Queue) > 0 {
		next, s.Queue = s.Queue[0], s.Queue[1:]
		eng.makeActive(s, next)
	} else {
		for _, queued := range s.Queue {
			eng.endQueued(queued, nil)
		}
		s.Queue = nil
	}
	eng.dropIdle(s)
	return next
}

// dropIdle removes a chat with nothing running or queued from the registry;
// live.mu is held.
func (eng *Engine) dropIdle(s *threadSession) {
	if s.Active != nil || len(s.Queue) > 0 {
		return
	}
	if eng.Live.threads[s.owner+"/"+s.ID] == s {
		delete(eng.Live.threads, s.owner+"/"+s.ID)
	}
}

// endQueued ends a turn that never started: removed when why is nil, and
// failed with why otherwise. live.mu is held.
func (eng *Engine) endQueued(r *Run, why error) {
	eng.Live.forget(r)
	eng.Metrics.FinishRun(r.admittedAt, why == nil, why != nil, 0, false)
	if why == nil {
		r.out.emit(domain.RunFinished{ThreadID: r.Thread.ID, RunID: r.Log.ID, Metadata: domain.RunMetadata{Cancelled: new(true)}})
	} else {
		r.out.emit(domain.FailedRun(r.Thread.ID, r.Log.ID, api.AsError(why), nil))
	}
	r.Log.Frames.close(ErrDone)
	r.release()
	close(r.Finished)
}

// instanceID names this process, which alone holds its live runs. Clients
// send it back with requests about a run, so that a deployment of several
// can route them here.
var instanceID = api.Token()

// InstanceID is the id of this process.
func InstanceID() string { return instanceID }

// SetInstanceID sets the instance identifier reported by this worker process so
// every worker of one enclave replica names the same instance.
func SetInstanceID(id string) {
	if id != "" {
		instanceID = id
	}
}

// Busy reports whether the engine holds any live, queued or retained runs,
// post-run notifications or open voice sessions.
func (eng *Engine) Busy() bool {
	if eng == nil {
		return false
	}
	if eng.Live.activeWork.Load() > 0 || eng.VoiceSessions() > 0 {
		return true
	}
	eng.Live.mu.Lock()
	defer eng.Live.mu.Unlock()
	return len(eng.Live.threads) > 0 || len(eng.Live.runs) > 0 || len(eng.Live.requests) > 0 || len(eng.Live.held) > 0
}
