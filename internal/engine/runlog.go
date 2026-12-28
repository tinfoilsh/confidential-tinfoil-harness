package engine

import (
	"cmp"
	"context"
	"errors"
	"fmt"
	"net/http"
	"sync"
	"time"

	"github.com/tinfoilsh/confidential-tinfoil-harness/internal/api"
	"github.com/tinfoilsh/confidential-tinfoil-harness/internal/bunker"
)

const (
	// A run holds its recent frames in memory for clients that follow it
	// again. Past this budget they are folded into a checkpoint, so a run's
	// share of the enclave is the chat it showed, the reply it is writing
	// and this budget.
	runLogBudget = 32 << 20
	// mergedFrameBytes bounds a frame a checkpoint merges deltas into.
	mergedFrameBytes = 1 << 20
	// RunTimeout bounds a reply, and researchRunBudget one that researches.
	// What a run holds for as long as it lasts is sized from them: its
	// deadline and the marker that tells other clients a reply is
	// streaming from its own, and its storage grant from the longest plan.
	RunTimeout          = 30 * time.Minute
	DefaultResearchTime = 15 * time.Minute
	ProResearchTime     = 30 * time.Minute
	MaxResearchTime     = time.Hour
	researchReportTime  = 15 * time.Minute
	researchTimeout     = DefaultResearchTime + researchReportTime
	maxResearchTimeout  = MaxResearchTime + researchReportTime
	longestRun          = max(RunTimeout, maxResearchTimeout)
	// runNeeds is how long the grant of a turn about to start must last:
	// through its start, the longest run, and its last writes.
	runNeeds = CommitTimeout + longestRun + CommitTimeout
	// runGrant is how long a run may use its chat's rows: twice what it
	// needs, so a turn that waited a while in its chat's queue starts
	// without asking again.
	runGrant = 2 * runNeeds
)

// researchRunBudget is how long a research run with exploration budget d may
// last, including its report phase.
func researchRunBudget(d time.Duration) time.Duration {
	if d <= 0 {
		d = DefaultResearchTime
	}
	if d > MaxResearchTime {
		d = MaxResearchTime
	}
	return d + researchReportTime
}

// RunTimeoutDuration is the configured non-research run time limit.
func (eng *Engine) RunTimeoutDuration() time.Duration {
	return cmp.Or(eng.RunTimeout, RunTimeout)
}

// CommandTimeoutDuration is the configured per-command Bunker time limit.
func (eng *Engine) CommandTimeoutDuration() time.Duration {
	return cmp.Or(eng.RemoteBashTimeout, bunker.CommandTimeout)
}

// runBudget is how long a run may last.
func runBudget(research bool) time.Duration {
	if research {
		return researchTimeout
	}
	return RunTimeout
}

func (eng *Engine) runBudget(research bool) time.Duration {
	if research {
		return researchTimeout
	}
	return eng.RunTimeoutDuration()
}

func (eng *Engine) runNeeds() time.Duration {
	return CommitTimeout + max(eng.RunTimeoutDuration(), maxResearchTimeout) + CommitTimeout
}

func (eng *Engine) runGrant() time.Duration {
	return 2 * eng.runNeeds()
}

// errRunTimeout ends a run whose time ran out before its turn was done. Its
// client carries a longer task on with a new turn.
var errRunTimeout = api.Err(http.StatusRequestTimeout, "RUN_TIMEOUT", "The reply ran out of time")

func durationLimitLabel(d time.Duration) string {
	switch {
	case d >= time.Hour && d%time.Hour == 0:
		return fmt.Sprintf("%d-hour", d/time.Hour)
	case d >= time.Minute && d%time.Minute == 0:
		return fmt.Sprintf("%d-minute", d/time.Minute)
	case d >= time.Second && d%time.Second == 0:
		return fmt.Sprintf("%d-second", d/time.Second)
	default:
		return d.String()
	}
}

func bunkerTimeoutError(d time.Duration) *api.Error {
	title := fmt.Sprintf("This job reached the %s limit", durationLimitLabel(d))
	e := api.Err(http.StatusRequestTimeout, "RUN_TIMEOUT", title).WithAction(api.ActionStop)
	e.Kind = api.BunkerTimeoutKind
	e.Display = &api.ErrorDisplay{
		Title:      title,
		Suggestion: "Files made so far are still in this chat, so you can ask Chat to continue.",
	}
	return e
}

func bunkerStepLimitError() *api.Error {
	title := "This job reached the step limit"
	e := api.Err(http.StatusBadGateway, "MAX_TURNS", title).WithAction(api.ActionStop)
	e.Kind = api.BunkerTimeoutKind
	e.Display = &api.ErrorDisplay{
		Title:      title,
		Suggestion: "Files made so far are still in this chat, so you can ask Chat to continue.",
	}
	return e
}

// runContext is what a run carries out its turn under: done once the run is
// stopped, or once its time runs out.
func runContext(stopped context.Context, research bool) (context.Context, context.CancelFunc) {
	return runContextFor(stopped, research, 0)
}

func runContextFor(stopped context.Context, research bool, exploration time.Duration) (context.Context, context.CancelFunc) {
	budget := RunTimeout
	if research {
		budget = researchRunBudget(exploration)
	}
	return context.WithTimeoutCause(stopped, budget, errRunTimeout)
}

func (eng *Engine) runContextFor(stopped context.Context, research bool, exploration time.Duration) (context.Context, context.CancelFunc) {
	budget := eng.RunTimeoutDuration()
	if research {
		budget = researchRunBudget(exploration)
	}
	return context.WithTimeoutCause(stopped, budget, errRunTimeout)
}

// endedWith is what a run ends with: errRunTimeout for one its time ran out
// on, whatever its turn was cut short with.
func endedWith(ctx context.Context, err error) error {
	if err != nil && errors.Is(context.Cause(ctx), errRunTimeout) {
		return errRunTimeout
	}
	return err
}

var ErrDone = errors.New("run finished")

// frameKind is what a checkpoint does with a frame.
type frameKind uint8

const (
	// frameKept is sent again as it was to a follower behind a checkpoint.
	frameKept frameKind = iota
	// frameDelta extends a message, its reasoning or a call's arguments. A
	// checkpoint merges each run of deltas to the same one into one frame.
	frameDelta
	// frameActivity reports a tool's activity, which a checkpoint sends as
	// it stands in the place of the activity's first frame.
	frameActivity
	// Voice controls are ordered with speech but have no chat cursor.
	frameVoice
)

type entry struct {
	data []byte
	kind frameKind
	key  string // what a delta extends, or whose activity a frame reports
}

type FrameLog struct {
	mu sync.Mutex
	// base is the cursor of frames[0]. The frames before it are folded into
	// checkpoint: the same events, with deltas merged and each tool's
	// activity as it stood.
	base       int
	checkpoint []entry
	frames     []entry
	bytes      int // the size of frames
	budget     int // the size of frames past which they are folded
	closed     error
	wake       chan struct{}
	// Absolute positions of voice controls, including those in a checkpoint.
	voiceFrames []int
	// ended marks the run as ended and no longer registered, so nothing
	// more attaches; a log that is ended and that its last reader has left
	// is wiped.
	ended    bool
	draining int
	// held keeps an ended log from being wiped while the client of its
	// device chat may still collect it.
	held bool
	// A stream sends the frames it read after the lock is released, so the
	// frames a fold drops are kept in retired until every stream that read
	// before the fold has sent them. folds counts the folds, and lent the
	// streams holding frames by the folds made before they read them.
	folds   int
	lent    map[int]int
	retired []retiredFrames
}

// retiredFrames are the frames a fold dropped, and the folds made with it.
type retiredFrames struct {
	folds  int
	frames [][]byte
}

// Readers is how many streams are draining the log.
func (l *FrameLog) Readers() int {
	l.mu.Lock()
	defer l.mu.Unlock()
	return l.draining
}

func newRunlog() *FrameLog {
	return &FrameLog{wake: make(chan struct{}), budget: runLogBudget, lent: map[int]int{}}
}

// grow appends one frame and reports whether the frames since the last
// checkpoint outgrew the budget.
func (l *FrameLog) grow(frame []byte, kind frameKind, key string) bool {
	l.mu.Lock()
	defer l.mu.Unlock()
	if l.closed == nil {
		if kind == frameVoice {
			l.voiceFrames = append(l.voiceFrames, l.base+len(l.frames))
		}
		l.frames, l.bytes = append(l.frames, entry{frame, kind, key}), l.bytes+len(frame)
		l.signal()
	}
	return l.bytes > l.budget
}

// fold replaces every frame the log holds with a checkpoint of the same
// events: kept frames as they were, each run of deltas to the same target
// merged by merge into a frame of at most mergedFrameBytes followed by the
// run's last delta, and each tool's activity as activity reports it, in the
// place of its first frame. It wipes the frames it drops once no stream
// holds them.
func (l *FrameLog) fold(merge func(deltas [][]byte) []byte, activity func(key string) []byte) {
	l.mu.Lock()
	defer l.mu.Unlock()
	if l.closed != nil {
		return
	}
	var checkpoint, run []entry
	var dropped [][]byte
	size := 0
	// flush puts the run of deltas so far in the checkpoint: every one but
	// the last merged at the time of the first, then the last as it was, so
	// a client still sees when the run began and when it last grew, as it
	// times reasoning by them.
	flush := func() {
		if len(run) > 2 {
			merged := run[:len(run)-1]
			deltas := make([][]byte, len(merged))
			for i, e := range merged {
				deltas[i] = e.data
			}
			checkpoint = append(checkpoint, entry{merge(deltas), frameDelta, run[0].key})
			dropped = append(dropped, deltas...)
			run = run[len(run)-1:]
		}
		checkpoint = append(checkpoint, run...)
		run, size = nil, 0
	}
	placed := map[string]bool{}
	for _, e := range append(l.checkpoint, l.frames...) {
		if e.kind == frameDelta && len(run) > 0 && run[0].key == e.key && size+len(e.data) <= mergedFrameBytes {
			run, size = append(run, e), size+len(e.data)
			continue
		}
		flush()
		switch e.kind {
		case frameDelta:
			run, size = []entry{e}, len(e.data)
			continue
		case frameKept, frameVoice:
			checkpoint = append(checkpoint, e)
			continue
		case frameActivity:
			if !placed[e.key] {
				placed[e.key] = true
				if now := activity(e.key); now != nil {
					checkpoint = append(checkpoint, entry{now, frameActivity, e.key})
				}
			}
		}
		dropped = append(dropped, e.data)
	}
	flush()
	l.checkpoint, l.base, l.frames, l.bytes = checkpoint, l.base+len(l.frames), nil, 0
	l.folds++
	l.retired = append(l.retired, retiredFrames{l.folds, dropped})
	l.reclaim()
}

// reclaim wipes the retired frames no stream holds, those every stream
// holding frames read after their fold. l.mu is held.
func (l *FrameLog) reclaim() {
	oldest := l.folds
	for folds := range l.lent {
		oldest = min(oldest, folds)
	}
	kept := l.retired[:0]
	for _, r := range l.retired {
		if r.folds > oldest {
			kept = append(kept, r)
			continue
		}
		for _, frame := range r.frames {
			clear(frame)
		}
	}
	clear(l.retired[len(kept):])
	l.retired = kept
}

// Attach counts a stream about to drain the log. It is called while the run
// is registered, which a run is until just before its log is ended, so the
// log still holds every frame or their checkpoint.
func (l *FrameLog) Attach() {
	l.mu.Lock()
	defer l.mu.Unlock()
	l.draining++
}

// Detach ends a stream's draining of the log.
func (l *FrameLog) Detach() {
	l.mu.Lock()
	defer l.mu.Unlock()
	l.draining--
	l.wipe()
}

// wipe zeroes and drops the frames of an ended log that nothing drains, so
// the run's plaintext leaves memory as its last stream ends rather than when
// the collector reuses it. l.mu is held.
func (l *FrameLog) wipe() {
	if !l.ended || l.draining > 0 || l.held {
		return
	}
	for _, e := range append(l.checkpoint, l.frames...) {
		clear(e.data)
	}
	for _, r := range l.retired {
		for _, frame := range r.frames {
			clear(frame)
		}
	}
	l.checkpoint, l.frames, l.retired = nil, nil, nil
	l.voiceFrames = nil
}

// size is how many bytes the log's frames and their checkpoint hold.
func (l *FrameLog) size() int {
	l.mu.Lock()
	defer l.mu.Unlock()
	size := l.bytes
	for _, e := range l.checkpoint {
		size += len(e.data)
	}
	return size
}

func (l *FrameLog) hold() {
	l.mu.Lock()
	defer l.mu.Unlock()
	l.held = true
}

// release ends a hold, wiping the log if its run ended and nothing drains it.
func (l *FrameLog) release() {
	l.mu.Lock()
	defer l.mu.Unlock()
	l.held = false
	l.wipe()
}

func (l *FrameLog) signal() {
	close(l.wake)
	l.wake = make(chan struct{})
}

// close ends the log with err, once its run has left the registry.
func (l *FrameLog) close(err error) {
	l.mu.Lock()
	defer l.mu.Unlock()
	if l.closed == nil {
		l.closed = err
		l.signal()
	}
	l.ended = true
	l.wipe()
}

// Read is what a follower at cursor from is sent next: the frames from it,
// and the cursor of the first of them. A follower behind the frames the log
// holds is sent their checkpoint first. The frames stay intact until the
// follower calls done, as it does once it has sent them.
func (l *FrameLog) Read(from int) (checkpoint, frames [][]byte, first int, wake <-chan struct{}, closed error, done func()) {
	return l.read(from, false)
}

func (l *FrameLog) read(from int, voice bool) (checkpoint, frames [][]byte, first int, wake <-chan struct{}, closed error, done func()) {
	l.mu.Lock()
	defer l.mu.Unlock()
	// A chat client counts only visible frames. Translate its cursor back
	// to a log position, even when it resumes in the middle of a tool call.
	base, position := l.base, from
	if !voice {
		for _, hidden := range l.voiceFrames {
			if hidden < l.base {
				base--
			}
			if hidden <= position {
				position++
			}
		}
	}
	if from < base {
		for _, e := range l.checkpoint {
			if voice || e.kind != frameVoice {
				checkpoint = append(checkpoint, e.data)
			}
		}
		from, position = base, l.base
	}
	for _, e := range l.frames[min(position-l.base, len(l.frames)):] {
		if voice || e.kind != frameVoice {
			frames = append(frames, e.data)
		}
	}
	folds := l.folds
	l.lent[folds]++
	done = func() {
		l.mu.Lock()
		defer l.mu.Unlock()
		if l.lent[folds]--; l.lent[folds] == 0 {
			delete(l.lent, folds)
		}
		l.reclaim()
	}
	return checkpoint, frames, from, l.wake, l.closed, done
}

// sent is the cursor after the last frame the log appended.
func (l *FrameLog) sent() int {
	l.mu.Lock()
	defer l.mu.Unlock()
	return l.base + len(l.frames) - len(l.voiceFrames)
}

type Log struct {
	ID     string
	Frames *FrameLog
	stop   func() // cancels the run itself
}

func NewLog(id string) *Log {
	return &Log{ID: id, Frames: newRunlog(), stop: func() {}}
}
