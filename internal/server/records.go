package server

import (
	"cmp"
	"context"
	"encoding/json"
	"log/slog"
	"slices"
	"strings"
	"sync"
	"time"

	"github.com/tinfoilsh/confidential-tinfoil-harness/internal/api"
	"github.com/tinfoilsh/confidential-tinfoil-harness/internal/attach"
	"github.com/tinfoilsh/confidential-tinfoil-harness/internal/auth"
	"github.com/tinfoilsh/confidential-tinfoil-harness/internal/domain"
	"github.com/tinfoilsh/confidential-tinfoil-harness/internal/engine"
	"github.com/tinfoilsh/confidential-tinfoil-harness/internal/store"
	"github.com/tinfoilsh/confidential-tinfoil-harness/internal/summarize"
)

const dedicatedBunkerURL = "https://tinfoil.sh/bunkers"

func (h *harness) apiRoutes() []routeSpec {
	routes := []routeSpec{
		{sessionPath, true, false, h.session},
		{"/v1/changes", false, false, h.changes},
		{"/v1/threads/list", false, true, decoded(h.listThreads)}, {"/v1/threads/get", false, true, decoded(h.getThread)},
		{"/v1/threads/recent", false, true, h.recentThreads},
		{"/v1/threads/search", false, true, decoded(h.searchThreads)}, {"/v1/threads/share", false, false, decoded(h.archives.ShareThread)},
		{"/v1/threads/share/revoke", false, false, decoded(h.archives.RevokeShare)}, {"/v1/threads/share/status", false, false, decoded(h.archives.ShareStatus)},
		{"/v1/threads/transcript", false, true, decoded(h.engine.ThreadTranscript)},
		{"/v1/profile/get", false, true, h.getProfile}, {"/v1/profile/update", false, true, decoded(h.updateProfile)}, {"/v1/profile/upgrade", true, false, decoded(h.upgradeDeviceProfile)},
		{"/v1/profile/merge", false, true, decoded(h.mergeDeviceProfile)},
		{"/v1/projects/list", false, true, decoded(h.listProjects)}, {"/v1/projects/get", false, true, decoded(h.getProject)},
		{"/v1/projects/create", false, true, decoded(h.createProject)}, {"/v1/projects/update", false, true, decoded(h.updateProject)},
		{"/v1/projects/delete", false, true, decoded(h.deleteProject)}, {"/v1/projects/documents/delete", false, true, decoded(h.deleteDocument)},
		{"/v1/projects/documents/get", false, true, decoded(h.getDocument)},
		{"/v1/artifacts/list", false, true, decoded(h.listArtifacts)}, {"/v1/artifacts/get", false, true, decoded(h.getArtifact)},
		{"/v1/artifacts/thread", false, true, decoded(h.chatArtifacts)},
		{"/v1/shares/open", true, false, decoded(h.archives.OpenShare)},
		{"/v1/import/status", false, false, decoded(h.archives.ImportStatus)},
		{"/v1/projects/delete-all", false, true, h.deleteAllProjects},
		{"/v1/metadata/favicon", true, false, decoded(h.attachments.Favicon)}, {"/v1/metadata/link", true, false, decoded(h.attachments.LinkPreview)},
	}
	routes = append(routes, h.connectorRoutes()...)
	return append(routes, h.keyRoutes()...)
}

func (h *harness) changes(ctx context.Context, p *auth.Principal, _ auth.ContentKey, _ json.RawMessage) (any, error) {
	return h.store.StorageChanges(ctx, p, h.connectors != nil)
}

// threadOperations change a stored chat or a device chat in one way each.
func (h *harness) threadOperations() map[string]jsonEndpoint {
	return map[string]jsonEndpoint{"/v1/threads/update": decoded(h.updateThread), "/v1/threads/fork": decoded(h.forkThread),
		"/v1/threads/messages/delete": decoded(h.deleteMessage), "/v1/threads/messages/update": decoded(h.updateMessage),
		"/v1/threads/messages/answer": decoded(h.answerQuestions),
		"/v1/threads/delete":          decoded(h.deleteThread), "/v1/threads/delete-all": decoded(h.deleteAllThreads)}
}

// runOperations act on a live run or a turn queued behind one.
func (h *harness) runOperations() map[string]jsonEndpoint {
	return map[string]jsonEndpoint{"/v1/threads/cancel": decoded(h.engine.CancelThread),
		"/v1/threads/notify":         decoded(h.engine.NotifyThread),
		"/v1/threads/browser/result": decoded(h.engine.SubmitBrowserResult),
		"/v1/threads/approve":        decoded(h.engine.SubmitApproval),
		"/v1/threads/steer":          decoded(h.engine.SteerResearch),
		"/v1/threads/queue/send":     decoded(h.engine.SendQueued), "/v1/threads/queue/remove": decoded(h.engine.RemoveQueued)}
}

func (h *harness) session(ctx context.Context, p *auth.Principal, _ auth.ContentKey, _ json.RawMessage) (any, error) {
	c := h.models.Catalog.Get()
	credential, err := h.auth.Inference(ctx, p)
	// A signed-in client opens the app before or without chat access, as at
	// its hourly cap, which it learned of when it asked for that access.
	if err != nil && p.Anonymous {
		return nil, err
	}
	presets := c.Presets
	if presets == nil {
		presets = []domain.Preset{}
	}
	freeChat := credential.FreeKey != ""
	widgets := c.EnabledWidgets
	if widgets == nil || freeChat {
		widgets = []string{}
	}
	models := c.DisplayModels(freeChat)
	defaultModel := domain.DefaultModel(models)
	profileDefaults := domain.DefaultProfile()
	// A free session offers no Auto, so a client that starts new chats on
	// the profile's pick starts them on the model the session offers first.
	if freeChat {
		profileDefaults.SelectedModel = new(defaultModel)
	}
	bunkerOffered := h.bunker != nil && !p.Anonymous
	session := sessionView{
		Protocol:        protocolView{Version: protocolVersion, Minimum: minimumProtocolVersion},
		User:            sessionUser{ID: p.ID, Anonymous: p.Anonymous, Org: p.Org},
		RateLimit:       credential.Limit,
		Models:          models,
		Auto:            autoView{Default: domain.DefaultIntelligence, Levels: domain.AutoLevels()},
		DefaultModel:    defaultModel,
		Widgets:         widgets,
		ProfileDefaults: profileDefaults,
		Composer:        attach.Composer(freeChat, bunkerOffered),
		Presets:         presets,
		Features:        map[string]bool{"browserTools": true, "timers": !freeChat, "webSearch": engine.WebSearchReady(), "promptInjectionCheck": true, "webFetchMaxChars": true, "transcription": h.models.ServiceReady("router"), "speech": h.models.ServiceReady("router"), "promptPresetEdits": true, "promptPresetUpdates": true, "promptPresetReasoning": true, "projectExport": !p.Anonymous, "partialThread": true, "imageOriginals": !p.Anonymous, "documentVersions": true, "artifacts": true, "artifactVersions": true, "threadSort": true, "keepPinned": true, "alwaysNotify": !p.Anonymous, "promptCacheSecret": !p.Anonymous, "writtenAnswers": true, "compaction": h.engine.Summaries.Ready(summarize.Compaction), "manualCompaction": h.engine.Summaries.Ready(summarize.Compaction), "compactLatest": h.engine.Summaries.Ready(summarize.Compaction), "research": engine.WebSearchReady() && h.engine.Summaries.Ready(summarize.ResearchNotes) && !p.Anonymous && credential.FirstParty, "connectors": h.connectors != nil && !p.Anonymous && credential.FirstParty, "bunker": bunkerOffered, "voice": h.engine.Voice != nil, "voiceStored": h.engine.Voice != nil && !p.Anonymous},
	}
	session.Features["voiceSpeakers"] = session.Features["voice"]
	session.Features["bunkerManagedKeys"] = session.Features["bunker"]
	session.Features["bunkerSteer"] = session.Features["bunker"]
	session.Features["projectDocumentMetadata"] = !p.Anonymous
	session.Features["projectDocumentPromote"] = !p.Anonymous
	session.Features["recentThreads"] = !p.Anonymous
	session.Features["connectorCatalog"] = session.Features["connectors"]
	session.Features["researchSteer"] = session.Features["research"]
	session.Features["githubConnector"] = session.Features["connectors"] && h.connectors.GitHubReady()
	if freeChat {
		session.Features["compaction"], session.Features["manualCompaction"], session.Features["compactLatest"] = false, false, false
	}
	if session.Features["voice"] {
		session.VoiceCatalog = domain.BuiltInVoices()
	}
	if session.Features["bunker"] {
		session.Bunker = &bunkerSessionView{
			RunTimeoutSeconds:     int(h.engine.RunTimeoutDuration() / time.Second),
			CommandTimeoutSeconds: int(h.engine.CommandTimeoutDuration() / time.Second),
			MaxFileBytes:          engine.MaxCopiedFile,
			MaxExportBytes:        engine.MaxBunkerExport,
			DedicatedURL:          dedicatedBunkerURL,
		}
	}
	return session, nil
}

// load runs one of a request's reads beside the others. A row that makes
// the read panic fails the request, not the process.
func load(loads *sync.WaitGroup, err *error, read func() error) {
	loads.Go(func() { *err = api.Recovered("chat read", read) })
}

func (h *harness) threadSummaries(ctx context.Context, p *auth.Principal, key auth.ContentKey, read func() ([]domain.ThreadSummary, error)) ([]domain.ThreadSummary, []string, auth.ChatFlags, error) {
	var (
		list             []domain.ThreadSummary
		pins             []string
		flags            auth.ChatFlags
		listErr, pinsErr error
		loads            sync.WaitGroup
	)
	load(&loads, &listErr, func() (err error) {
		list, err = read()
		return err
	})
	load(&loads, &pinsErr, func() (err error) {
		pins, err = h.store.PinnedIDs(ctx, p, key)
		return err
	})
	loads.Go(func() { flags = h.auth.FlaggedChats(ctx, p) })
	loads.Wait()
	if listErr != nil {
		return nil, nil, nil, listErr
	}
	if pinsErr != nil {
		return nil, nil, nil, pinsErr
	}
	for i := range list {
		list[i].Pinned = list[i].Pinned || slices.Contains(pins, list[i].ID)
		list[i].Flagged = list[i].Flagged || flags[list[i].ID]
	}
	return list, pins, flags, nil
}

func (h *harness) recentThreads(ctx context.Context, p *auth.Principal, key auth.ContentKey, _ json.RawMessage) (any, error) {
	list, _, _, err := h.threadSummaries(ctx, p, key, func() ([]domain.ThreadSummary, error) {
		return h.store.RecentThreads(ctx, p, key)
	})
	if err != nil {
		return nil, err
	}
	return api.Object{"threads": list}, nil
}

func (h *harness) listThreads(ctx context.Context, p *auth.Principal, key auth.ContentKey, in *threadListRequest) (any, error) {
	var next string
	list, pins, flags, err := h.threadSummaries(ctx, p, key, func() ([]domain.ThreadSummary, error) {
		threads, cursor, err := h.store.ThreadSummaries(ctx, p, key, in.Cursor, in.ProjectID, in.Sort, in.Limit)
		next = cursor
		return threads, err
	})
	if err != nil {
		return nil, err
	}
	var pinned []domain.ThreadSummary
	if in.Cursor == "" {
		var err error
		if pinned, err = h.pinnedThreads(ctx, p, key, pins, list, flags); err != nil {
			return nil, err
		}
	}
	return struct {
		Threads    []domain.ThreadSummary `json:"threads"`
		NextCursor string                 `json:"nextCursor"`
		Pinned     []domain.ThreadSummary `json:"pinned"`
	}{list, next, pinned}, nil
}
func (h *harness) getThread(ctx context.Context, p *auth.Principal, key auth.ContentKey, in *windowRequest) (any, error) {
	var (
		row             *domain.ThreadRow
		pins            []string
		flags           auth.ChatFlags
		rowErr, pinsErr error
		loads           sync.WaitGroup
	)
	load(&loads, &rowErr, func() (err error) {
		row, err = h.store.LoadThread(ctx, p, key, in.ID)
		return err
	})
	load(&loads, &pinsErr, func() (err error) {
		pins, err = h.store.PinnedIDs(ctx, p, key)
		return err
	})
	loads.Go(func() { flags = h.auth.FlaggedChats(ctx, p) })
	loads.Wait()
	if rowErr != nil {
		return nil, rowErr
	}
	if pinsErr != nil {
		return nil, pinsErr
	}
	row.Pinned = row.Pinned || slices.Contains(pins, row.ID)
	markFlagged(flags, &row.Thread)
	return domain.Window(row, in.Before, in.Limit), nil
}
func (h *harness) updateThread(ctx context.Context, p *auth.Principal, key auth.ContentKey, in *updateThreadRequest) (any, error) {
	if !in.Local {
		var cancel context.CancelFunc
		ctx, cancel = committing(ctx)
		defer cancel()
	}
	if in.Model != nil {
		model := domain.ChatModelName(*in.Model)
		if !h.models.Catalog.Get().Offers(model) {
			return nil, api.Err(404, "MODEL_UNAVAILABLE", "Unknown model")
		}
		in.Model = &model
	}
	if project := domain.ValueOr(in.ProjectID.Value, ""); project != "" {
		if _, err := h.store.LoadProject(ctx, p, key, project); err != nil {
			return nil, err
		}
	}
	var profile domain.Profile
	if in.PresetID.Value != nil {
		var err error
		if profile, err = h.sourceProfile(ctx, p, key, in.ThreadSource); err != nil {
			return nil, err
		}
	}
	row, err := h.changeThread(ctx, p, key, in.ThreadSource, in.ID, func(t *domain.Thread) error {
		in.apply(t, h.models.Catalog.Get(), &profile)
		t.Pinned = domain.ValueOr(in.Pinned, t.Pinned)
		if in.ProjectID.Set {
			t.ProjectID = in.ProjectID.Value
		}
		return nil
	})
	if err != nil {
		return nil, err
	}
	markFlagged(h.auth.FlaggedChats(ctx, p), &row.Thread)
	if in.Local {
		return deviceReply(row), nil
	}
	if in.Pinned != nil {
		if err := h.store.SetPin(ctx, p, key, in.ID, *in.Pinned); err != nil {
			return nil, err
		}
	}
	return domain.Summarize(&row.Thread), nil
}

// pinnedThreads are the favorites pins names, in its order. One the listed
// page holds is not opened again.
func (h *harness) pinnedThreads(ctx context.Context, p *auth.Principal, key auth.ContentKey, pins []string, listed []domain.ThreadSummary, flags auth.ChatFlags) ([]domain.ThreadSummary, error) {
	byID := make(map[string]domain.ThreadSummary, len(pins))
	for _, summary := range listed {
		byID[summary.ID] = summary
	}
	unlisted := []string{}
	for _, id := range pins {
		if _, ok := byID[id]; !ok {
			unlisted = append(unlisted, id)
		}
	}
	opened, err := h.store.ThreadSummaryBatch(ctx, p, key, unlisted)
	if err != nil {
		return nil, err
	}
	for _, summary := range opened {
		byID[summary.ID] = summary
	}
	threads := []domain.ThreadSummary{}
	for _, id := range pins {
		summary, ok := byID[id]
		if !ok {
			continue
		}
		summary.Pinned = true
		summary.Flagged = summary.Flagged || flags[id]
		threads = append(threads, summary)
	}
	return threads, nil
}

// committing is the context a change to a stored chat is saved under. Its
// client leaving before the answer, as a page reloaded right after a rename
// does, does not end it; the commit timeout a turn's start has does.
func committing(ctx context.Context) (context.Context, context.CancelFunc) {
	return context.WithTimeout(context.WithoutCancel(ctx), engine.CommitTimeout)
}

// changeThread applies change to a chat: a stored one as read now, saved
// once changed, or the device chat its client sent.
func (h *harness) changeThread(ctx context.Context, p *auth.Principal, key auth.ContentKey, source domain.ThreadSource, id string, change func(*domain.Thread) error) (*domain.ThreadRow, error) {
	if !source.Local {
		return h.store.MutateThread(ctx, p, key, id, change)
	}
	t, err := domain.ReadDeviceThread(id, source.Thread)
	if err != nil {
		return nil, err
	}
	row := &domain.ThreadRow{Thread: t}
	if err := change(&row.Thread); err != nil {
		return nil, err
	}
	row.UpdatedAt = api.Timestamp()
	return row, nil
}

// sourceProfile is the settings a chat's prompt reads: the stored profile,
// or the one a device chat's client sends.
func (h *harness) sourceProfile(ctx context.Context, p *auth.Principal, key auth.ContentKey, source domain.ThreadSource) (domain.Profile, error) {
	if !source.Local {
		return h.store.Profile(ctx, p, key)
	}
	return *domain.LocalProfile(source.Profile), nil
}

// deviceReply answers an operation on a device chat with the chat its client
// stores, which leaves out the images the client holds.
func deviceReply(row *domain.ThreadRow) any {
	return struct {
		Thread domain.Thread `json:"thread"`
	}{domain.DeviceThread(&row.Thread)}
}

func (h *harness) deleteThread(ctx context.Context, p *auth.Principal, key auth.ContentKey, in *threadDeleteRequest) (any, error) {
	// A device chat is deleted by its client; the harness drops what it
	// runs and keeps of it.
	if in.Local {
		h.engine.StopDeviceThread(p, in.ID)
		return struct{}{}, nil
	}
	if h.bunkerCleanup != nil || in.Revision != "" {
		// A move refuses a chat whose reply is running before its files
		// go, so the reply keeps them.
		release, err := h.engine.ReserveIdleThreads(p, []string{in.ID})
		if err != nil {
			return nil, err
		}
		defer release()
	}
	session, deferred, err := h.bunkerToDelete(ctx, p, key, nil)
	if err != nil {
		return nil, err
	}
	if deferred {
		ctx = store.WithDeferredBunkerCleanup(ctx)
	}
	if session != nil {
		// The chat's directory goes first, so no chat is gone while its files
		// stay; a refusal leaves the chat as it was.
		defer session.Close()
		cleanupCtx := ctx
		if in.Revision != "" {
			// Bound cleanup from before the reservation request, inside
			// the control plane's two-minute write exclusion window.
			var cancel context.CancelFunc
			cleanupCtx, cancel = context.WithTimeout(ctx, engine.CommitTimeout)
			defer cancel()
			if err := h.store.Rows.ReserveTransfer(cleanupCtx, p, in.ID, in.Revision); err != nil {
				return nil, err
			}
		}
		if err := deleteChatDirectories(cleanupCtx, session, in.ID); err != nil {
			return nil, err
		}
	}
	if in.Revision == "" {
		return struct{}{}, h.removeStoredThread(ctx, p, key, in.ID)
	}
	if err := h.store.RemoveThreadRevision(ctx, p, key, in.ID, in.Revision); err != nil {
		return nil, err
	}
	h.unpinDeleted(ctx, p, key, in.ID)
	return struct{}{}, nil
}

func (h *harness) removeStoredThread(ctx context.Context, p *auth.Principal, key auth.ContentKey, id string) error {
	h.engine.StopThread(p, id)
	if err := h.store.RemoveRow(ctx, p, key, "chat", id); err != nil {
		return err
	}
	h.unpinDeleted(ctx, p, key, id)
	return nil
}

func (h *harness) unpinDeleted(ctx context.Context, p *auth.Principal, key auth.ContentKey, id string) {
	if err := h.store.SetPin(ctx, p, key, id, false); err != nil {
		slog.Warn("could not remove a deleted chat from favorites", "error", err)
	}
}

func forkTitle(title string) string {
	title = cmp.Or(title, "Untitled")
	if strings.HasSuffix(title, " (fork)") {
		return title
	}
	return title + " (fork)"
}

// forkedCount is how many leading messages of a chat a fork through the
// given one copies.
func forkedCount(t *domain.Thread, messageID string) (int, error) {
	count := 1 + t.MessageIndex(messageID)
	if count == 0 {
		return 0, api.Err(404, "THREAD_NOT_FOUND", "The message was not found")
	}
	return count, nil
}

// startFork leaves out of a fork what belongs to the chat it was copied
// from. Its title is the one it was given.
func startFork(t *domain.Thread) {
	t.ActiveRun, t.ContextUsage, t.Pinned, t.Flagged, t.TitleState = nil, nil, false, false, "manual"
	t.LastRequestID, t.LastRequestKind, t.ImportedFrom = "", "", nil
}

// forkThread starts a new chat from a chat's messages through the given one,
// under an id the harness makes. A stored chat's fork is stored with its
// own copies of the attachments; a device chat's fork keeps their ids.
func (h *harness) forkThread(ctx context.Context, p *auth.Principal, key auth.ContentKey, in *messageRequest) (any, error) {
	var source domain.Thread
	if in.Local {
		var err error
		if source, err = domain.ReadDeviceThread(in.ThreadID, in.Thread); err != nil {
			return nil, err
		}
	} else {
		row, err := h.store.LoadThread(ctx, p, key, in.ThreadID)
		if err != nil {
			return nil, err
		}
		source = row.Thread
	}
	count, err := forkedCount(&source, in.MessageID)
	if err != nil {
		return nil, err
	}
	fork := source.Clone()
	fork.ID, fork.Title, fork.Messages, fork.CreatedAt, fork.UpdatedAt = domain.RowID(), forkTitle(source.Title), fork.Messages[:count], api.Timestamp(), api.Timestamp()
	startFork(&fork)
	if in.Local {
		return deviceReply(&domain.ThreadRow{Thread: fork}), nil
	}
	// The fork's attachments are copied under it, so deleting either chat
	// takes only its own. Older rows did not record where their blobs
	// live, which is under the chat itself.
	fork.EachAttachment(func(a *domain.Attachment) error {
		if a.StorageKey() != "" && a.StorageThreadID == "" {
			a.StorageThreadID = source.ID
		}
		return nil
	})
	if err := h.attachments.PlaceAttachments(ctx, p, key, fork.ID, &fork); err != nil {
		return nil, err
	}
	engine.BindForkExports(&fork, &source)
	attach.StripInlineAttachments(&fork)
	row := &domain.ThreadRow{Thread: fork}
	if err := h.store.SaveThread(ctx, p, key, row); err != nil {
		return nil, err
	}
	return domain.Summarize(&row.Thread), nil
}

// Message actions change a chat's transcript.
func (h *harness) deleteMessage(ctx context.Context, p *auth.Principal, key auth.ContentKey, in *messageRequest) (any, error) {
	return h.changeMessages(ctx, p, key, in, func(t *domain.Thread, index int) error {
		if t.Messages[index].Role == domain.CompactionRole {
			return api.Err(400, "BAD_REQUEST", "A compaction marker is not deleted")
		}
		// As on the web client, a chat keeps its last message.
		if t.MessageCount() == 1 {
			return api.Err(400, "BAD_REQUEST", "A chat keeps its last message")
		}
		t.Messages = slices.Delete(t.Messages, index, index+1)
		// A summary of the deleted message must not keep what it said.
		t.DropCompactionsAfter(index - 1)
		return nil
	})
}
func (h *harness) updateMessage(ctx context.Context, p *auth.Principal, key auth.ContentKey, in *messageRequest) (any, error) {
	if in.Content == nil {
		return nil, api.Err(400, "BAD_REQUEST", "content must be a string")
	}
	return h.changeMessages(ctx, p, key, in, func(t *domain.Thread, index int) error {
		if t.Messages[index].Role != "assistant" {
			return api.Err(400, "BAD_REQUEST", "Only a reply is edited in place")
		}
		domain.ReplaceReplyText(&t.Messages[index], *in.Content)
		t.DropCompactionsAfter(index)
		return nil
	})
}
func (h *harness) answerQuestions(ctx context.Context, p *auth.Principal, key auth.ContentKey, in *answerRequest) (any, error) {
	return h.changeMessages(ctx, p, key, &in.messageRequest, func(t *domain.Thread, index int) error {
		return domain.AnswerQuestions(&t.Messages[index], in.ToolCallID, in.Answers, in.Written)
	})
}
func (h *harness) changeMessages(ctx context.Context, p *auth.Principal, key auth.ContentKey, in *messageRequest, change func(*domain.Thread, int) error) (any, error) {
	if !in.Local {
		var cancel context.CancelFunc
		ctx, cancel = committing(ctx)
		defer cancel()
	}
	row, err := h.changeThread(ctx, p, key, in.ThreadSource, in.ThreadID, func(t *domain.Thread) error {
		index := t.MessageIndex(in.MessageID)
		if index < 0 {
			return api.Err(404, "THREAD_NOT_FOUND", "The message was not found")
		}
		return change(t, index)
	})
	if err != nil {
		return nil, err
	}
	markFlagged(h.auth.FlaggedChats(ctx, p), &row.Thread)
	if in.Local {
		return deviceReply(row), nil
	}
	return domain.Window(row, "", domain.MessageWindow), nil
}
func (h *harness) deleteAllThreads(ctx context.Context, p *auth.Principal, key auth.ContentKey, in *deleteAllRequest) (any, error) {
	if in.Local {
		// Device chats are in no project.
		if in.ProjectID != nil {
			return nil, api.Err(400, "BAD_REQUEST", "Device chats are in no project")
		}
		// A device keeps which of its own chats are favorites.
		if in.KeepPinned {
			return nil, api.Err(400, "BAD_REQUEST", "Device chats name the favorites they keep")
		}
		return deletedCount{h.engine.StopDeviceThreads(p, in.Keep)}, nil
	}
	if len(in.Keep) > 0 {
		return nil, api.Err(400, "BAD_REQUEST", "keep names device chats")
	}
	// The favorites are read before any chat is deleted, so favorites that
	// cannot be read stop the deletion rather than go with it.
	var pins []string
	if in.KeepPinned {
		var err error
		if pins, err = h.store.PinnedIDs(ctx, p, key); err != nil {
			return nil, err
		}
	}
	// Every id is listed before any is deleted, so a shrinking list cannot
	// skip a page, and rows this key cannot open are deleted too.
	project := domain.ValueOr(in.ProjectID, "")
	ids, err := h.store.ChatIDs(ctx, p, project)
	if err != nil {
		return nil, err
	}
	ids = slices.DeleteFunc(ids, func(id string) bool { return slices.Contains(pins, id) })
	if len(ids) == 0 {
		return deletedCount{}, nil
	}
	if h.bunkerCleanup != nil {
		release, err := h.engine.ReserveIdleThreads(p, ids)
		if err != nil {
			return nil, err
		}
		defer release()
	}
	var decommissionIDs []string
	if project == "" && len(pins) == 0 {
		decommissionIDs = ids
	}
	// The chats' directories go first, on one connection: every chat's
	// when every chat goes, or else those of the chats that go.
	session, deferred, err := h.bunkerToDelete(ctx, p, key, decommissionIDs)
	if err != nil {
		return nil, err
	}
	if deferred {
		ctx = store.WithDeferredBunkerCleanup(ctx)
	}
	if session != nil {
		// A chat created after the snapshot owns a different directory.
		err = deleteChatDirectories(ctx, session, ids...)
		session.Close()
		if err != nil {
			return nil, err
		}
	}
	deleted := 0
	for _, id := range ids {
		if err := h.removeStoredThread(ctx, p, key, id); err != nil {
			return nil, err
		}
		deleted++
	}
	return deletedCount{deleted}, nil
}

// deletedCount answers a bulk deletion.
type deletedCount struct {
	Deleted int `json:"deleted"`
}

// viewProfile is a stored profile as its client reads it.
func (h *harness) viewProfile(stored domain.StoredProfile) domain.ProfileView {
	return domain.ProfileView{Profile: h.models.Catalog.Get().EffectiveProfile(stored.Profile), UpdatedAt: stored.UpdatedAt}
}
func (h *harness) getProfile(ctx context.Context, p *auth.Principal, key auth.ContentKey, _ json.RawMessage) (any, error) {
	stored, err := h.store.LoadProfile(ctx, p, key)
	if err != nil {
		return nil, err
	}
	if stored == nil {
		// Clients read the profile to learn their key opens the account.
		// With none stored the read opened nothing, so a key replaced on
		// another device would pass and fail every write after.
		if err := h.store.CheckKeyNotReplaced(ctx, p, key); err != nil {
			return nil, err
		}
		stored = &domain.StoredProfile{}
	}
	return h.viewProfile(*stored), nil
}

// upgradeDeviceProfile reads the settings a client keeps on its device as
// the profile a stored one reads as. It stores nothing.
func (h *harness) upgradeDeviceProfile(_ context.Context, _ *auth.Principal, _ auth.ContentKey, in *profileUpgradeRequest) (any, error) {
	return struct {
		Profile domain.Profile `json:"profile"`
	}{h.models.Catalog.Get().EffectiveProfile(*domain.LocalProfile(in.Profile))}, nil
}
func (h *harness) updateProfile(ctx context.Context, p *auth.Principal, key auth.ContentKey, in *profileUpdateRequest) (any, error) {
	patch, clearsDefault, err := in.patch()
	if err != nil {
		return nil, err
	}
	stored, err := h.store.MutateProfile(ctx, p, key, func(profile *domain.StoredProfile) error {
		profile.Apply(patch)
		if clearsDefault {
			profile.DefaultPromptPresetID = nil
		}
		return profile.ApplyPromptEdits(in.PromptEdits)
	})
	if err != nil {
		return nil, err
	}
	return h.viewProfile(stored), nil
}

func (h *harness) mergeDeviceProfile(ctx context.Context, p *auth.Principal, key auth.ContentKey, in *profileMergeRequest) (any, error) {
	local := domain.LocalProfile(in.Profile)
	merged, err := h.store.MutateProfile(ctx, p, key, func(stored *domain.StoredProfile) error {
		stored.Profile = domain.MergeDeviceProfile(stored.Profile, *local, in.ChangedFields)
		return stored.Profile.Validate()
	})
	if err != nil {
		return nil, err
	}
	return h.viewProfile(merged), nil
}
func (h *harness) listProjects(ctx context.Context, p *auth.Principal, key auth.ContentKey, in *listRequest) (any, error) {
	projects, next, err := h.store.ProjectPage(ctx, p, key, in.Cursor, 50)
	if err != nil {
		return nil, err
	}
	return struct {
		Projects   []domain.ListedProject `json:"projects"`
		NextCursor string                 `json:"nextCursor"`
	}{projects, next}, nil
}
func (h *harness) getProject(ctx context.Context, p *auth.Principal, key auth.ContentKey, in *getProjectRequest) (any, error) {
	project, err := h.store.LoadProject(ctx, p, key, in.ID)
	if err != nil {
		return nil, err
	}
	var views []domain.DocumentView
	if in.MetadataOnly {
		snapshot, err := h.store.ProjectSnapshot(ctx, p, in.ID)
		if err != nil {
			return nil, err
		}
		entries, err := h.store.ProjectDocumentSummaries(ctx, p, key, snapshot)
		if err != nil {
			return nil, err
		}
		views = make([]domain.DocumentView, len(entries))
		for i, d := range entries {
			views[i] = domain.DocumentView{
				ProjectDocument: domain.ProjectDocument{
					ID: d.ID, ProjectID: d.ProjectID, Filename: d.Filename, ContentType: d.ContentType,
					SizeBytes: d.SizeBytes, CreatedAt: d.CreatedAt, UpdatedAt: d.UpdatedAt,
					PromotedFrom: d.PromotedFrom,
				},
				HasFile: d.HasFile, HasText: d.TextBytes > 0,
			}
		}
	} else {
		docs, err := h.store.ProjectDocuments(ctx, p, key, in.ID, store.RefuseUnreadable)
		if err != nil {
			return nil, err
		}
		views = make([]domain.DocumentView, len(docs))
		for i, doc := range docs {
			views[i] = doc.View()
		}
	}
	return struct {
		domain.Project
		Documents []domain.DocumentView `json:"documents"`
	}{project, views}, nil
}
func (h *harness) createProject(ctx context.Context, p *auth.Principal, key auth.ContentKey, in *projectRequest) (any, error) {
	if strings.TrimSpace(domain.ValueOr(in.Name, "")) == "" {
		return nil, api.Err(400, "BAD_REQUEST", "A project name is required")
	}
	return h.store.MutateProject(ctx, p, key, domain.RowID(), true, func(project *domain.Project) {
		project.Name, project.Description, project.SystemInstructions, project.Color = *in.Name, domain.ValueOr(in.Description, ""), domain.ValueOr(in.SystemInstructions, ""), in.Color.Value
	})
}
func (h *harness) updateProject(ctx context.Context, p *auth.Principal, key auth.ContentKey, in *projectRequest) (any, error) {
	if err := api.RequireID("id", in.ID); err != nil {
		return nil, err
	}
	return h.store.MutateProject(ctx, p, key, in.ID, false, func(project *domain.Project) {
		project.Name = domain.ValueOr(in.Name, project.Name)
		project.Description = domain.ValueOr(in.Description, project.Description)
		project.SystemInstructions = domain.ValueOr(in.SystemInstructions, project.SystemInstructions)
		if in.Color.Set {
			project.Color = in.Color.Value
		}
	})
}
func (h *harness) deleteProject(ctx context.Context, p *auth.Principal, key auth.ContentKey, in *api.IDRequest) (any, error) {
	return struct{}{}, h.store.RemoveRow(ctx, p, key, "project", in.ID)
}

func (h *harness) deleteAllProjects(ctx context.Context, p *auth.Principal, key auth.ContentKey, _ json.RawMessage) (any, error) {
	deleted, err := h.store.RemoveAllProjects(ctx, p, key)
	if err != nil {
		return nil, err
	}
	return deletedCount{deleted}, nil
}

func (h *harness) getDocument(ctx context.Context, p *auth.Principal, key auth.ContentKey, in *projectDocumentRequest) (any, error) {
	doc, err := h.store.ProjectDocument(ctx, p, key, in.ProjectID, in.DocumentID)
	if err != nil {
		return nil, err
	}
	return doc.View(), nil
}

func (h *harness) deleteDocument(ctx context.Context, p *auth.Principal, key auth.ContentKey, in *projectDocumentRequest) (any, error) {
	return struct{}{}, h.store.RemoveRow(ctx, p, key, "project_document", in.ProjectID+"/"+in.DocumentID)
}

// listArtifacts lists a page of the artifacts the replies in the user's
// stored chats drew, or in a project's.
func (h *harness) listArtifacts(ctx context.Context, p *auth.Principal, key auth.ContentKey, in *listRequest) (any, error) {
	if in.ProjectID != "" {
		if _, err := h.store.LoadProject(ctx, p, key, in.ProjectID); err != nil {
			return nil, err
		}
	}
	page, err := h.store.Artifacts(ctx, p, key, in.ProjectID, in.Cursor)
	if err != nil {
		return nil, err
	}
	return struct {
		Artifacts  []domain.Artifact `json:"artifacts"`
		NextCursor string            `json:"nextCursor"`
		Indexing   bool              `json:"indexing"`
	}{page.Artifacts, page.NextCursor, page.Indexing}, nil
}

// getArtifact is an artifact's latest version, or a version a reply of a
// stored chat drew, with the arguments it was drawn with.
func (h *harness) getArtifact(ctx context.Context, p *auth.Principal, key auth.ContentKey, in *artifactRequest) (any, error) {
	open := h.store.Artifact
	if in.ArtifactID == "" {
		open = func(ctx context.Context, p *auth.Principal, key auth.ContentKey, _ string) (domain.Artifact, string, error) {
			return h.store.DrawnArtifact(ctx, p, key, in.ThreadID, in.MessageID, in.ToolCallID)
		}
	}
	artifact, arguments, err := open(ctx, p, key, in.ArtifactID)
	if err != nil {
		return nil, err
	}
	return struct {
		Artifact  domain.Artifact `json:"artifact"`
		Arguments string          `json:"arguments"`
	}{artifact, arguments}, nil
}

// chatArtifacts are the versions a stored chat's replies drew, each with its
// artifact's latest version when another version is.
func (h *harness) chatArtifacts(ctx context.Context, p *auth.Principal, key auth.ContentKey, in *chatArtifactsRequest) (any, error) {
	drawn, err := h.store.ChatArtifacts(ctx, p, key, in.ThreadID)
	if err != nil {
		return nil, err
	}
	return struct {
		Artifacts []store.ChatArtifact `json:"artifacts"`
	}{drawn}, nil
}

func (h *harness) searchThreads(ctx context.Context, p *auth.Principal, key auth.ContentKey, in *searchRequest) (any, error) {
	ids, indexing, err := h.search.Query(ctx, p, key, in.Query, in.Limit)
	if err != nil {
		return nil, err
	}
	if indexing {
		if indexing, err = h.search.Rebuild(ctx, p, key); err != nil {
			return nil, err
		}
		if !indexing {
			if ids, indexing, err = h.search.Query(ctx, p, key, in.Query, in.Limit); err != nil {
				return nil, err
			}
		}
	}
	found, unreadable, err := h.store.SearchResults(ctx, p, key, ids)
	if err != nil {
		return nil, err
	}
	flags := h.auth.FlaggedChats(ctx, p)
	results := []domain.ThreadSummary{}
	for _, row := range found {
		markFlagged(flags, &row.Thread)
		results = append(results, domain.Summarize(&row.Thread))
	}
	return struct {
		Results    []domain.ThreadSummary `json:"results"`
		Unreadable int                    `json:"unreadable"`
		Indexing   bool                   `json:"indexing"`
	}{results, unreadable, indexing}, nil
}

// markFlagged marks the chats among threads that the safeguards flagged.
func markFlagged(flags auth.ChatFlags, threads ...*domain.Thread) {
	for _, t := range threads {
		t.Flagged = t.Flagged || flags[t.ID]
	}
}
