package engine

import (
	"cmp"
	"context"
	"net/http"
	"slices"
	"time"

	"github.com/tinfoilsh/confidential-tinfoil-harness/internal/api"
	"github.com/tinfoilsh/confidential-tinfoil-harness/internal/attach"
	"github.com/tinfoilsh/confidential-tinfoil-harness/internal/auth"
	"github.com/tinfoilsh/confidential-tinfoil-harness/internal/domain"
	"github.com/tinfoilsh/confidential-tinfoil-harness/internal/inference"
	"github.com/tinfoilsh/confidential-tinfoil-harness/internal/store"
	usagereporting "github.com/tinfoilsh/usage-reporting-go"
)

// CommitTimeout bounds a finished run's writes and a queued turn's start.
const CommitTimeout = time.Minute

// turnPlan is what a turn starts from: its thread with the turn applied, in
// the form it is stored, and the request its run makes.
type turnPlan struct {
	row         *domain.ThreadRow
	turn        *TurnRequest // the turn carried out: a retry is the turn it repeats
	request     *Request
	model       *inference.Model
	titleText   string
	retryTarget *retryTarget
}

// retryTarget is the widget call a retry regenerates, and the reply it is in.
type retryTarget struct {
	block    domain.Block
	parentID string
}

// errThreadDeleted refuses a turn on a chat deleted while the turn started.
var errThreadDeleted = api.Err(404, "THREAD_NOT_FOUND", "The thread was deleted")

// prepareTurn applies a turn to its chat as read now. A stored chat's
// attachments are placed under it; the prompt reads their content. With
// create, a new chat's missing row is made.
func (eng *Engine) prepareTurn(ctx context.Context, r *Run, p *auth.Principal, create bool) (*turnPlan, error) {
	s := r.Thread
	var row *domain.ThreadRow
	var profile domain.Profile
	var project *domain.Project
	var docs []domain.ProjectDocument
	// The run holds a device chat's row and an ask's. A device chat's
	// settings are the ones its client sends; an ask about a stored chat
	// reads the user's and the chat's project, as the chat does.
	if s.local {
		eng.Live.mu.Lock()
		row = &domain.ThreadRow{Thread: s.row.Clone()}
		eng.Live.mu.Unlock()
	}
	if r.input.Local {
		if r.profile != nil {
			profile = *r.profile
		}
	} else {
		var err error
		profile, err = eng.Store.Profile(ctx, p, r.key)
		if err != nil {
			return nil, err
		}
		if !s.local {
			// A new chat's first turn creates its row under the client's id.
			row, err = eng.Store.LoadThread(ctx, p, r.key, s.ID)
			if err != nil && (api.AsError(err).HTTP != 404 || !domain.RowIDPattern.MatchString(s.ID) || !create) {
				return nil, err
			}
			if err != nil {
				row = &domain.ThreadRow{Thread: newThread(s.ID, r.input.ProjectID, r.input.PresetID.Value)}
			}
			if row.LastRequestID == r.nonce {
				return nil, errAlreadyApplied
			}
		}
		if id := domain.ValueOr(row.ProjectID, ""); id != "" {
			stored, err := eng.Store.LoadProject(ctx, p, r.key, id)
			if err != nil {
				return nil, err
			}
			project = &stored
		}
	}
	t := &row.Thread
	turn := r.input
	if turn.Kind == "retry" {
		var err error
		if turn, err = retried(t, r.input); err != nil {
			return nil, err
		}
	}
	// A new chat starts on the user's model, web search setting and default
	// prompt preset, whose settings it takes. A first turn naming a preset,
	// or null, overrides the default, and the turn's own settings override
	// the preset's.
	if row.ETag == "" && len(t.Messages) == 0 {
		preset := r.input.PresetID.Value
		if id := domain.ValueOr(profile.DefaultPromptPresetID, ""); !r.input.PresetID.Set && id != "" {
			preset = &id
		}
		c := eng.Models.Catalog.Get()
		t.Model = c.SelectedModel(&profile)
		t.WebSearchEnabled = domain.ValueOr(profile.WebSearchEnabled, t.WebSearchEnabled)
		c.ApplyPreset(t, &profile, preset)
	}
	attachments, err := attach.OfTurn(ctx, turn.Attachments, t)
	if err != nil {
		return nil, err
	}
	// A device chat keeps no server keys, so no upload's file kept in the
	// cloud.
	if s.local {
		for i := range attachments {
			attachments[i].Original = nil
		}
	}
	if err := applyTurn(t, turn, r.messageID, attachments); err != nil {
		return nil, err
	}
	if turn.reportOnly {
		// Keep the evidence, but don't prefix the new report with a failed draft.
		domain.ReplaceReplyText(&t.Messages[len(t.Messages)-1], "")
	}
	markResearch(t, turn)
	options := r.input.Options
	t.Model = domain.ChatModelName(cmp.Or(options.Model, t.Model, domain.AutoModelName))
	t.WebSearchEnabled = domain.ValueOr(options.WebSearch, t.WebSearchEnabled)
	if t.ReasoningEffort != nil && options.ReasoningEffort != "" {
		if !slices.Contains(domain.ReasoningEfforts, options.ReasoningEffort) {
			return nil, api.Err(400, "BAD_REQUEST", "Unknown reasoning effort")
		}
		t.ReasoningEffort = new(options.ReasoningEffort)
	}
	if t.ThinkingEnabled != nil && options.Thinking != nil {
		t.ThinkingEnabled = new(*options.Thinking)
	}
	freeChat := r.credential.FreeKey != ""
	if freeChat && !eng.Models.Catalog.Get().OffersFreeChat(t.Model) {
		return nil, api.FreeChatError(403, "MODEL_UNAVAILABLE", "This model needs Premium. Choose another model to keep going for free.")
	}
	if freeChat && turn.Kind == "compact" {
		return nil, api.FreeChatError(403, "SUBSCRIPTION_REQUIRED", "Compacting chats needs Premium. Start a new chat to keep going for free.").WithAction(api.ActionRevise)
	}
	// A chat is stored only if every attachment it names is stored under the
	// chat. An ask's stored source has attachments in buckets; a keyless thread
	// carries its own. Image descriptions are stored, image bytes are not.
	if !s.local {
		if err := eng.Attachments.PlaceAttachments(ctx, p, r.key, s.ID, t); err != nil {
			return nil, err
		}
	}
	var reached *runBunker
	if !turn.reportOnly {
		reached = eng.bunkerFor(r, p, t, turn)
	}
	images := t
	if latest := lastQuestion(t.Messages); reached != nil && latest >= 0 {
		images = &domain.Thread{Model: t.Model, Messages: t.Messages[latest:]}
	}
	if err := eng.Attachments.HydrateContext(ctx, p, images, s.keyless, freeChat); err != nil {
		return nil, err
	}
	// Offloaded documents are read back for the prompt alone.
	working := t.Clone()
	if turn.reportOnly {
		// The report writer budgets the saved results as its research exchange.
		working.Messages = working.Messages[:len(working.Messages)-1]
	}
	if !s.keyless {
		if err := eng.Attachments.HydrateDocuments(ctx, p, &working, reached != nil); err != nil {
			return nil, err
		}
	}
	// A run that reaches the caller's Bunker copies the chat's files into
	// it, lists them in notes under the names they are copied in by, and
	// shows only small documents' text, which the model reads from the
	// files otherwise.
	if reached != nil {
		reached.refreshUploads = row.ETag != ""
		files := bunkerFiles(t)
		if err := reached.indexUploads(files); err != nil {
			return nil, err
		}
		noteBunkerFiles(&working, files)
	}
	if project != nil {
		if reached != nil {
			docs, err = reached.prepareProject(ctx, project.ID)
		} else {
			docs, err = eng.Store.ProjectDocuments(ctx, p, r.key, project.ID, store.RefuseUnreadable)
		}
		if err != nil {
			return nil, err
		}
	}
	request, model, err := eng.BuildRequest(&working, &profile, project, docs, turn, r.usageID, freeChat)
	if err != nil {
		return nil, err
	}
	request.bunker = reached
	// The artifacts a stored chat draws live apart from it, under its
	// caller's key.
	if !s.keyless && !s.local && turn.Kind != "ask" {
		request.artifacts = eng.Store.RunArtifacts(p, r.key, s.ID)
		request.noteArtifacts(ctx, &working)
	}
	if reached != nil {
		if len(reached.uploadInputs) != 0 {
			request.System += "\n\n" + uploadCatalogNote
		}
		if reached.pendingProject != nil {
			request.System += "\n\n" + projectCatalogNote
		}
		if request.research {
			request.System += "\n\n" + researchBunkerInstructions
		} else {
			request.System += "\n\n" + bunkerInstructions
		}
		if request.vision {
			request.System += " " + bunkerVisionInstructions
		}
		if !request.research && slices.ContainsFunc(request.widgets, func(w domain.Widget) bool { return w.Name == domain.ArtifactWidget }) {
			request.System += "\n\n" + bunkerArtifactInstruction
			if request.artifacts != nil {
				request.System += " " + bunkerArtifactInstructions
			}
		}
		if t.ForkExports != nil {
			request.instruction += "\n\n" + forkFileNote(reached.forkExports)
		}
		request.remind()
	}
	if turn.Kind == "compact" {
		if !compactable(request.messages, turn.CompactLatest) {
			return nil, errNothingToCompactNow()
		}
	} else if err := preflightBudget(request); err != nil {
		return nil, err
	}
	plan := &turnPlan{row: row, turn: turn, request: request, model: model, titleText: titleSource(&working)}
	if r.input.Kind == "retryToolCall" {
		for _, message := range t.Messages {
			for _, block := range message.Timeline {
				if block.CallID() == r.input.ToolCallID {
					plan.retryTarget = &retryTarget{block: block, parentID: message.ID}
				}
			}
		}
		if plan.retryTarget == nil {
			return nil, api.Err(404, "THREAD_NOT_FOUND", "The widget call was not found")
		}
		if !slices.ContainsFunc(eng.Models.Catalog.Get().SelectedWidgets(r.input.Widgets, true), func(w domain.Widget) bool { return w.Name == plan.retryTarget.block.Name }) {
			return nil, api.Err(503, "TOOL_UNAVAILABLE", "This widget is not enabled for the client").WithAction(api.ActionStop)
		}
	}
	if !turn.reportOnly && eng.offersApps(r, request, turn.Kind) {
		request.apps = eng.apps(ctx, r, p)
	}
	// Keep the last prompt's count until the run knows which app tools fit.
	artifactTools := request.artifacts != nil && slices.ContainsFunc(request.widgets, func(w domain.Widget) bool { return w.Name == domain.ArtifactWidget })
	request.toolsPending = turn.Kind != "compact" && plan.retryTarget == nil && (request.apps != nil || request.webSearch || request.bunker != nil || artifactTools)
	if !request.toolsPending {
		t.ContextUsage = request.usage
	}
	t.ActiveRun, t.LastRequestID = activeRun(r.Log.ID, eng.runBudget(request.research)), r.nonce
	// A compaction is what a retry repeats only once it fails.
	if turn.Kind != "compact" {
		t.LastRequestKind = turn.Kind
	}
	if !s.local {
		attach.StripInlineAttachments(t)
	}
	return plan, nil
}

// start launches the chat's active turn. A chat that makes the launch panic
// fails the turn, which ends as one that could not start, so the chat goes
// on.
func (eng *Engine) start(ctx context.Context, r *Run) error {
	return api.Recovered("turn start", func() error { return eng.launch(ctx, r) })
}

// launch starts the chat's active turn. It commits the turn and the active
// run's marker before any model I/O, and holds no lock while it reads or
// writes; a chat being deleted or the service stopping refuses it at the end.
func (eng *Engine) launch(ctx context.Context, r *Run) error {
	s := r.Thread
	eng.Live.mu.Lock()
	p := r.Principal
	eng.Live.mu.Unlock()
	if !s.keyless && (p.Grant == nil || !p.Grant.ExpiresAt.After(api.Now().Add(eng.runNeeds()))) {
		fresh := *p
		fresh.Grant = nil
		grant, err := eng.Store.Rows.AuthorizeRun(ctx, &fresh, r.key, r.input.ThreadID, r.input.ProjectID, eng.runGrant())
		if err != nil {
			return err
		}
		fresh.Grant = grant
		p = &fresh
		eng.Live.mu.Lock()
		r.Principal = p
		eng.Live.mu.Unlock()
	}
	ctx = auth.WithCaller(ctx, r.access)
	ctx = auth.WithUsage(ctx, usageForRun(r))
	ctx = inference.WithUsageSink(ctx, r.out)
	if err := eng.refuseFlagged(ctx, r, p); err != nil {
		return err
	}
	handedOff := false
	stopped := r.stopped
	var lease *replyLease
	if r.credential.FirstParty {
		var err error
		lease, err = eng.reserveReply(ctx, r, p)
		if err != nil {
			return err
		}
		defer func() {
			if !handedOff {
				lease.release()
			}
		}()
		stopped = lease.keep(stopped)
	}
	if r.credential.FreeKey != "" {
		if err := eng.reserveFreeTurn(ctx, r, p); err != nil {
			return err
		}
		// A failure while preparing or saving the chat never reaches
		// finishRun, which owns the reservation after launch.
		defer func() {
			if !handedOff {
				eng.releaseFreeTurn(r, p.ID)
			}
		}()
	}
	var plan *turnPlan
	var researchDuration time.Duration
	// A chat another writer changed since it was read takes the turn again.
	// One that writer removed was deleted, so only a first attempt creates it.
	for attempt := 1; ; attempt++ {
		var err error
		if plan, err = eng.prepareTurn(ctx, r, p, attempt == 1); err != nil {
			return err
		}
		// Refused once the turn is known not to be applied already, and
		// before it is, so a research the caller may not start leaves their
		// chat as it was.
		if attempt == 1 {
			researchDuration, err = eng.allowResearch(ctx, r, p, plan.request.research)
			if err != nil {
				return err
			}
		}
		if plan.request.research {
			plan.request.researchDuration = researchDuration
			plan.row.ActiveRun = activeRun(r.Log.ID, researchRunBudget(researchDuration))
		}
		if s.local {
			break
		}
		eng.Live.mu.Lock()
		deleted := s.deleted
		eng.Live.mu.Unlock()
		if deleted {
			return errThreadDeleted
		}
		err = eng.Store.SaveThread(ctx, p, r.key, plan.row)
		if err == nil {
			break
		}
		if api.AsError(err).Code != "REVISION_CONFLICT" || attempt == store.MaxCommitAttempts {
			return err
		}
	}
	row, request, model, titleText := plan.row, plan.request, plan.model, plan.titleText
	r.screening, r.retryTarget, r.turn, r.researchRun = eng.screening(request), plan.retryTarget, plan.turn, request.research || plan.turn.reportOnly
	request.cacheScope = cacheScope(p, s.ID, r.input.Options.CacheSecret)
	request.browser = r.browser
	request.searchBilled = r.credential.APIKey || r.credential.Credits
	if !request.freeChat {
		request.compact = func(ctx context.Context, reserved int) error { return eng.compact(ctx, r, request, reserved) }
	}
	// A continuation streams into the reply it extends, which RUN_STARTED names.
	if r.turn.Kind == "continue" {
		reply := row.Messages[len(row.Messages)-1]
		r.assembler.Seed(reply)
		r.out.replyID = reply.ID
	}
	shown := domain.Window(row, "", domain.MessageWindow)
	eng.Live.mu.Lock()
	if s.deleted {
		eng.Live.mu.Unlock()
		return errThreadDeleted
	}
	if eng.Live.closing {
		eng.Live.mu.Unlock()
		return errShutdown
	}
	snapshot := fittedSnapshot(shown.Messages, shown.HasOlder)
	r.row, r.running = row, true
	if request.research || (request.bunker != nil && request.browser == nil) {
		r.steerer = newRunSteerer(request.research)
	}
	if request.apps != nil {
		r.approvals = request.apps.approvals
	}
	if len(snapshot.Messages) > 0 {
		r.firstShown = snapshot.Messages[0].ID
	}
	// Framed under the lock, so no queue change reaches the run before them.
	r.out.emit(domain.RunStarted{ThreadID: s.ID, RunID: r.Log.ID, Instance: InstanceID(), MessageID: r.out.replyID})
	r.out.emit(snapshot)
	r.out.emit(domain.StateSnapshotEvent{Snapshot: domain.StateSnapshot{Thread: shown.ThreadSummary, Queue: queueItems(s), RateLimit: r.credential.Limit}})
	r.out.mu.Lock()
	r.out.Observe, r.out.folding = r.assembler.Apply, true
	r.out.mu.Unlock()
	titlePrincipal := *r.Principal
	eng.Live.working.Add(1)
	eng.Live.activeWork.Add(1)
	eng.Live.mu.Unlock()
	runCtx, cancel := eng.runContextFor(stopped, request.research, request.researchDuration)
	request.startedAt = eng.now()
	runCtx = auth.WithCaller(runCtx, r.access)
	runCtx = auth.WithUsage(runCtx, usageForRun(r))
	runCtx = inference.WithUsageSink(runCtx, r.out)
	r.out.mu.Lock()
	r.out.thoughts = eng.thoughtSummaries(runCtx, r.out, r.assembler)
	r.out.mu.Unlock()
	r.titleDone = make(chan struct{})
	titleState := row.TitleState
	go func() {
		defer close(r.titleDone)
		defer func() { api.Rescued("title", recover()) }()
		// An ask's thread is discarded with its run.
		if r.input.Kind != "ask" {
			titleCtx, stop := context.WithTimeout(runCtx, 30*time.Second)
			defer stop()
			eng.generateTitle(titleCtx, r, &titlePrincipal, titleState, titleText)
		}
	}()
	if request.bunker != nil && request.bunker.projectKey != "" {
		account, projectKey := request.bunker.caller.AccountID(), request.bunker.projectKey
		request.bunker.pinVersions = func(versions []string) func() {
			return eng.pinProjectVersions(account, projectKey, versions)
		}
		if request.bunker.pendingProject == nil {
			request.bunker.releasePins = request.bunker.pinVersions(request.bunker.projectVersions())
		}
		request.bunker.pinnedVersions = func() map[string]bool {
			return eng.pinnedProjectVersions(account, projectKey)
		}
		request.bunker.lockProjectCache = func(ctx context.Context) (func(), error) {
			return eng.lockProjectCache(ctx, account, projectKey)
		}
	}
	go func() {
		defer cancel()
		defer request.bunker.close()
		var runErr error
		defer func() {
			if err := api.Rescued("chat run", recover()); err != nil {
				runErr = err
			}
			eng.finishRun(r, runErr, lease)
		}()
		if r.retryTarget != nil {
			runErr = eng.retryWidget(runCtx, r, request, model)
		} else if r.turn.Kind == "compact" {
			runErr = eng.compactChat(runCtx, r, request)
		} else if r.researchRun {
			runErr = eng.research(runCtx, r, request, model)
		} else {
			runErr = eng.loop(runCtx, r, request, model)
		}
		runErr = endedWith(runCtx, runErr)
		if cause, ok := context.Cause(stopped).(*api.Error); ok {
			runErr = cause
		}
	}()
	handedOff = true
	return nil
}

// refuseFlagged refuses a turn on a chat the safeguards flagged, which a
// stored chat then records. An ask is a turn on the chat it asks about.
func (eng *Engine) refuseFlagged(ctx context.Context, r *Run, p *auth.Principal) error {
	chat := r.Thread.ID
	if r.input.Kind == "ask" {
		chat = r.input.ThreadID
	}
	if !eng.Auth.FlaggedChats(ctx, p)[chat] {
		return nil
	}
	if !r.Thread.local && r.input.Kind != "ask" {
		_, err := eng.Store.MutateThread(ctx, p, r.key, chat, func(t *domain.Thread) error {
			t.Flagged = true
			return nil
		})
		if err != nil && api.AsError(err).HTTP != http.StatusNotFound {
			return err
		}
	}
	return auth.ErrChatFlagged
}

// activeRun marks a chat's reply as streaming until the run's deadline.
func activeRun(runID string, budget time.Duration) *domain.ActiveRun {
	return &domain.ActiveRun{RunID: runID, ExpiresAt: api.Now().Add(budget).Format(time.RFC3339Nano), Instance: InstanceID()}
}

func usageForRun(r *Run) usagereporting.Context {
	return usagereporting.Context{ContextID: r.usageID, RootRequestID: r.usageID, ParentService: "harness", Depth: 1}
}

// runQueue starts queued turns until one runs or the chat's queue empties.
// A turn that cannot start ends with its own RUN_ERROR.
func (eng *Engine) runQueue(next *Run) {
	for next != nil {
		ctx, cancel := context.WithTimeout(context.Background(), CommitTimeout)
		err := eng.start(ctx, next)
		cancel()
		if err == nil {
			return
		}
		next = eng.endUnstarted(next, err)
	}
}

// endUnstarted ends a turn that failed to start and returns the queued turn
// to start after it.
func (eng *Engine) endUnstarted(r *Run, err error) *Run {
	next := eng.fail(r, err)
	close(r.Finished)
	return next
}

// fail ends a run with err, and returns the queued turn to start after it.
func (eng *Engine) fail(r *Run, err error) *Run {
	eng.Metrics.FinishRun(r.admittedAt, false, true, 0, false)
	eng.Live.mu.Lock()
	next := eng.advance(r, true)
	told := eng.takeNotice(r)
	eng.Live.mu.Unlock()
	e := api.AsError(auth.WithQuota(r.Principal, r.credential.Limit, err))
	limit := domain.ValueOr(e.RateLimit, r.credential.Limit)
	r.out.emit(domain.FailedRun(r.Thread.ID, r.Log.ID, e, &domain.RunMetadata{RateLimit: &limit}))
	r.Log.Frames.close(ErrDone)
	eng.sendNotice(told, true)
	r.release()
	return next
}
