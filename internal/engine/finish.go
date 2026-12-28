package engine

import (
	"cmp"
	"context"
	"errors"
	"slices"

	"github.com/tinfoilsh/confidential-tinfoil-harness/internal/api"
	"github.com/tinfoilsh/confidential-tinfoil-harness/internal/auth"
	"github.com/tinfoilsh/confidential-tinfoil-harness/internal/domain"
	"github.com/tinfoilsh/confidential-tinfoil-harness/internal/inference"
)

func usedBunker(messages []domain.Message) bool {
	for i := range messages {
		for _, block := range messages[i].Timeline {
			if block.Type != "tool_call" {
				continue
			}
			switch block.Name {
			case domain.RemoteBashTool, domain.BunkerExportTool, domain.BunkerViewImageTool, domain.BunkerPublishArtifactTool:
				return true
			}
		}
	}
	return false
}

// finishRun commits what the run produced and frames its end, then hands the
// chat to the next queued turn. Its slower work, the notification its caller
// asked for and the safeguards submission, follows the terminal frame and
// holds no lock.
func (eng *Engine) finishRun(r *Run, runErr error, lease *replyLease) {
	defer eng.Live.activeWork.Add(-1)
	defer eng.Live.working.Done()
	defer close(r.Finished)
	if r.titleDone != nil {
		<-r.titleDone
	}
	s := r.Thread
	eng.Live.mu.Lock()
	r.ending = true
	p, cancelled, deleted, held := r.Principal, r.cancelled, s.deleted, r.credential.Limit
	eng.Live.mu.Unlock()
	lease.release()
	ctx, cancel := context.WithTimeout(context.Background(), CommitTimeout)
	defer cancel()
	ctx = auth.WithCaller(ctx, r.access)
	ctx = auth.WithUsage(ctx, usageForRun(r))
	ctx = inference.WithUsageSink(ctx, r.out)
	r.out.mu.Lock()
	r.out.framePending()
	messages := r.assembler.Messages()
	attachExports(messages, r.out.exports)
	spend, sources, reply, truncated := r.out.spend, r.out.sources, r.out.replyID, r.out.truncated
	appUsage := r.out.appUsage
	bunkerSteps := r.out.bunkerSteps
	r.out.Observe, r.out.folding, r.out.activities, r.out.sources = nil, false, nil, nil
	if r.out.thoughts != nil {
		r.out.thoughts.close()
		r.out.thoughts = nil
	}
	r.out.mu.Unlock()
	if r.credential.FreeKey != "" && !r.out.modelAccepted {
		eng.releaseFreeTurn(r, p.ID)
	}
	// A chat that makes committing the run panic fails the run, which ends
	// as one that could not start, so the chat goes on.
	committing := true
	defer func() {
		if !committing {
			return
		}
		if err := api.Rescued("run commit", recover()); err != nil {
			if next := eng.fail(r, err); next != nil {
				go eng.runQueue(next)
			}
		}
	}()
	continued := r.turn.Kind == "continue"
	reportMissing := !cancelled && (r.researched && errors.Is(runErr, errEmptyReply) ||
		r.turn.reportOnly && runErr != nil && !r.out.hasReply.Load())
	bunkerTimedOut := !cancelled && errors.Is(runErr, errRunTimeout) && !r.researchRun && usedBunker(messages)
	bunkerStepLimit := !cancelled && !r.researchRun && usedBunker(messages) && runErr != nil && api.AsError(runErr).Code == "MAX_TURNS"
	switch {
	case bunkerTimedOut:
		runErr = bunkerTimeoutError(eng.RunTimeoutDuration())
	case bunkerStepLimit:
		runErr = bunkerStepLimitError()
	}
	sources = append(sources, threadSources(r.row.Messages)...)
	committed := []domain.CommittedReply{}
	for i := range messages {
		m := &messages[i]
		// A reply cut off at the end of the window is stopped where it ended,
		// for a continue turn to go on from.
		m.IsInterrupted, m.IsError = new(cancelled || truncated || bunkerTimedOut || bunkerStepLimit), new(runErr != nil && !cancelled)
		m.Model = cmp.Or(r.out.concreteModel, r.row.Model)
		m.ModelDisplayName = eng.Models.Catalog.Get().DisplayName(m.Model)
		m.Usage = api.Raw(domain.MessageUsage{PromptTokens: spend.Prompt, CompletionTokens: spend.Completion})
		// A research that ended before its report is read back with its
		// steps, which hold what it found.
		if r.researched && m.ID == reply && !reportMissing && (m.Content != "" || runErr == nil && !cancelled) {
			m.Research = &domain.Research{Version: researchVersion}
		}
		// A continued reply keeps the citations it already had.
		for _, annotation := range citationAnnotations(m.Content, sources) {
			if !slices.ContainsFunc(m.Annotations, func(kept domain.Annotation) bool { return citedFrom(kept) == citedFrom(annotation) }) {
				m.Annotations = append(m.Annotations, annotation)
			}
		}
		// What the run commits to each reply beyond its streamed content, so a
		// client that stores the thread itself stores the same messages. A
		// widget retry commits only its call, so its reply keeps its own.
		if r.retryTarget == nil {
			reply := domain.CommittedReply{ID: m.ID, Model: m.Model, ModelDisplayName: m.ModelDisplayName, Usage: m.Usage, IsError: m.IsError, IsInterrupted: m.IsInterrupted, Annotations: m.Annotations, Research: m.Research}
			for j := range m.Attachments {
				reply.Attachments = append(reply.Attachments, domain.ViewAttachment(&m.Attachments[j]))
			}
			committed = append(committed, reply)
		}
	}
	if r.input.spoken {
		for i := range messages {
			if messages[i].Role == "assistant" {
				r.written += messages[i].Content
			}
			// A call that changed the voice was for the voice harness, and
			// is nothing the chat keeps: no client has a view for it.
			messages[i].Timeline = slices.DeleteFunc(messages[i].Timeline, func(b domain.Block) bool {
				return b.Type == "tool_call" && b.Name == domain.VoiceTool
			})
		}
	}
	compacted := r.compacted
	// unreplaced is why a widget retry's call could not be replaced, which
	// fails the run without undoing the rest of what it commits.
	var unreplaced error
	commit := func(t *domain.Thread) error {
		unreplaced = nil
		// The chat's usage was counted before the run knew its apps' tools.
		if appUsage != nil {
			t.ContextUsage = appUsage
		}
		// The run's compaction is kept before the first question it kept, or
		// after the reply it summarized last, even when the reply then
		// failed, unless that message is gone.
		if compacted != nil && t.MessageIndex(compacted.marker.ID) < 0 {
			if at := compacted.at(t); at >= 0 {
				t.Messages = slices.Insert(t.Messages, at, compacted.marker)
				t.ContextUsage = compacted.usage
			}
		}
		if r.retryTarget != nil && r.replacement.Arguments != "" {
			unreplaced = domain.ReplaceWidget(t, r.retryTarget.parentID, r.input.ToolCallID, r.retryTarget.block.Arguments, r.replacement)
		} else {
			for _, m := range messages {
				index := t.MessageIndex(m.ID)
				if index < 0 {
					t.Messages = append(t.Messages, m)
				} else if continued && m.ID == reply {
					// Answers given while the reply was continued are kept.
					m.KeepAnswers(&t.Messages[index])
					t.Messages[index] = m
				}
			}
		}
		if t.ActiveRun != nil && t.ActiveRun.RunID == r.Log.ID {
			t.ActiveRun = nil
			if reportMissing {
				t.LastRequestKind = missingReport
			}
		}
		// A retry compacts again only after a compaction failed.
		if r.turn.Kind == "compact" {
			if runErr != nil && !cancelled {
				t.LastRequestKind = "compact"
			} else if t.LastRequestKind == "compact" {
				t.LastRequestKind = ""
			}
		}
		return nil
	}
	if !deleted {
		var err error
		if s.local {
			err = commit(&r.row.Thread)
		} else {
			var row *domain.ThreadRow
			if row, err = eng.Store.MutateThread(ctx, p, r.key, s.ID, commit); err == nil {
				r.row = row
			}
		}
		if err != nil {
			runErr = err
		} else if unreplaced != nil {
			runErr = unreplaced
		}
	}
	clear(r.key[:])
	limit := held
	if r.out.modelAccepted {
		limit = held.Debited(spend)
	}
	if runErr != nil && api.AsError(runErr).Code == "QUOTA_EXHAUSTED" {
		limit = auth.Exhausted(p, held)
		// A free reply cut off by its key's daily spend ends as a new turn
		// would be refused, with the quota's reset.
		if r.credential.FreeKey != "" {
			runErr = api.QuotaExhausted(limit)
		}
	}
	summary := domain.Summarize(&r.row.Thread)
	metadata := domain.RunMetadata{Messages: committed}
	// A device chat's client stores the thread the run leaves as it is.
	if s.local && r.input.Kind != "ask" {
		metadata.Thread = new(domain.DeviceThread(&r.row.Thread))
		// A voice session's next reply goes on from it.
		if r.input.spoken {
			r.left = metadata.Thread
		}
	}
	committing = false
	eng.Live.mu.Lock()
	if s.local {
		s.row = r.row
	}
	next := eng.advance(r, !cancelled || r.yielded)
	// A chat deleted as its reply ran is not kept for its client.
	if metadata.Thread != nil && !s.deleted {
		eng.Live.hold(r)
	}
	queue := queueItems(s)
	// The turn starting next is listed until its run starts, which first
	// reads and saves its chat, so its client does not lose sight of it.
	if next != nil {
		queue = append([]domain.QueueItem{next.queueItem()}, queue...)
	}
	deleted = s.deleted
	told := eng.takeNotice(r)
	eng.Live.mu.Unlock()
	r.out.emit(domain.StateSnapshotEvent{Snapshot: domain.StateSnapshot{Thread: summary, Queue: queue, RateLimit: limit}})
	metadata.RateLimit = &limit
	eng.Metrics.FinishRun(r.admittedAt, cancelled, runErr != nil, bunkerSteps, r.researchRun)
	if runErr != nil && !cancelled {
		r.out.emit(domain.FailedRun(s.ID, r.Log.ID, api.AsError(runErr), &metadata))
	} else {
		metadata.Usage, metadata.Cancelled, metadata.Truncated = &spend, &cancelled, truncated && !cancelled
		r.out.emit(domain.RunFinished{ThreadID: s.ID, RunID: r.Log.ID, Metadata: metadata})
	}
	r.Log.Frames.close(ErrDone)
	eng.Live.weigh(r)
	if next != nil {
		go eng.runQueue(next)
	}
	eng.sendNotice(told, runErr != nil)
	eng.screen(r, messages, runErr)
	r.release()
}

// citedFrom is where in its reply an annotation's link starts.
func citedFrom(a domain.Annotation) int {
	if a.URLCitation == nil {
		return 0
	}
	return a.URLCitation.StartIndex
}
