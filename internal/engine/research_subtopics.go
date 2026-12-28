package engine

import (
	"bufio"
	"bytes"
	"cmp"
	"context"
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"regexp"
	"slices"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"github.com/google/uuid"
	"github.com/tinfoilsh/confidential-tinfoil-harness/internal/api"
	"github.com/tinfoilsh/confidential-tinfoil-harness/internal/auth"
	"github.com/tinfoilsh/confidential-tinfoil-harness/internal/bunker"
	"github.com/tinfoilsh/confidential-tinfoil-harness/internal/domain"
	"github.com/tinfoilsh/confidential-tinfoil-harness/internal/inference"
)

const (
	maxParallelSubtopics    = 6
	defaultSubtopicMaxTurns = 12
	defaultSubtopicTimeout  = 10 * time.Minute
	maxSubtopicFindings     = 12_000
	maxSteeringNotes        = 16
	MaxSteerText            = 16 << 10
)

var researchSubtopicsDeclaration = api.Raw(api.Object{"type": "function", "function": api.Object{
	"name":        domain.ResearchSubtopicsTool,
	"description": "Delegate 1 to 6 independent research sub-questions to parallel sub-researchers. Each sub-researcher runs in its own isolated context window with web_search and web_fetch (plus web_download and an isolated writable subtasks/<id>/ directory in the Tinfoil Bunker when available, sharing read-only access to " + bunker.SandboxSourcesDir + " and " + bunker.SandboxProjectDir + "). Use this to investigate multiple entities, time periods, primary filings, or technical angles concurrently.",
	"parameters": api.Object{
		"type": "object",
		"properties": api.Object{
			"tasks": api.Object{
				"type":        "array",
				"minItems":    1,
				"maxItems":    maxParallelSubtopics,
				"description": "Independent sub-questions to investigate concurrently (1 to 6 tasks).",
				"items": api.Object{
					"type": "object",
					"properties": api.Object{
						"id":       api.Object{"type": "string", "description": "Short lowercase identifier for this subtask (for example \"eu-filings\")."},
						"title":    api.Object{"type": "string", "description": "Plain-language label shown while the sub-researcher works."},
						"question": api.Object{"type": "string", "description": "Self-contained research brief, required primary evidence, and expected findings."},
					},
					"required": []string{"title", "question"},
				},
			},
		},
		"required": []string{"tasks"},
	},
}})

var subtopicRemoteBashDeclaration = api.Raw(api.Object{"type": "function", "function": api.Object{
	"name":        remoteBashTool,
	"description": "Run a bash script in this sub-researcher's isolated writable directory (subtasks/<id>/) in the Tinfoil Bunker. The parent chat directory, archived sources in " + bunker.SandboxSourcesDir + ", and requested projectFiles in " + bunker.SandboxProjectDir + " are mounted read-only. There is no network access and no sudo.",
	"parameters": api.Object{"type": "object", "properties": api.Object{
		"script":       api.Object{"type": "string", "description": "The bash script to execute in subtasks/<id>/."},
		"projectFiles": projectFilesArgument,
		"chatFiles":    chatFilesArgument,
		"summary":      api.Object{"type": "string", "description": "Short plain-language description of what the script checks or computes."},
	}, "required": []string{"script", "summary"}},
}})

const (
	subtopicSystemInstructions = "You are a focused sub-researcher investigating one specific sub-question for a lead researcher. Search with multiple targeted queries, read authoritative primary sources in full with web_fetch, and cite exact URLs as markdown links [Source title](https://...) directly after every claim. Keep intermediate notes concise. Once your sub-question is thoroughly answered from primary evidence, write a structured Markdown report of your findings, exact figures, disagreements, and open caveats without calling tools. " + ToolOutputWarning
	subtopicBunkerInstructions = "You also have an isolated writable Tinfoil Bunker directory (.) mapped to subtasks/%s/, with read-only access to archived sources in " + bunker.SandboxSourcesDir + " (and " + bunker.SandboxProjectDir + " when present). Use web_download for primary PDFs or datasets and remote_bash for exact parsing, filtering, or calculations."
	subtopicWrapUp             = "You have reached your sub-researcher turn limit. Write your structured Markdown findings now without calling any tools, citing exact retrieved URLs."
)

type subtopicTaskInput struct {
	ID       string `json:"id"`
	Title    string `json:"title"`
	Question string `json:"question"`
}

type subtopicShownTask struct {
	ID          string `json:"id"`
	Title       string `json:"title"`
	Status      string `json:"status"`
	Searches    int    `json:"searches"`
	PagesRead   int    `json:"pagesRead"`
	CommandsRun int    `json:"commandsRun,omitempty"`
	Error       string `json:"error,omitempty"`
}

type subtopicModelTask struct {
	subtopicShownTask
	FindingsPath string `json:"findingsPath,omitempty"`
	Findings     string `json:"findings,omitempty"`
}

func normalizeSubtaskID(rawID, title string, index int, taken map[string]bool) string {
	slug := artifactSlug(cmp.Or(strings.TrimSpace(rawID), strings.TrimSpace(title)))
	if slug == "" || slug == "artifact" {
		slug = fmt.Sprintf("subtask-%d", index+1)
	}
	if len(slug) > 40 {
		slug = strings.Trim(slug[:40], "-")
	}
	if bunker.CheckSubtaskID(slug) != nil {
		slug = fmt.Sprintf("subtask-%d", index+1)
	}
	candidate := slug
	for n := 2; taken[candidate]; n++ {
		candidate = fmt.Sprintf("%s-%d", slug, n)
	}
	taken[candidate] = true
	return candidate
}

func callResearchSubtopics(ctx context.Context, eng *Engine, out *Stream, req *Request, m *inference.Model, vault *researchVault, call ToolCall, remaining time.Duration) (json.RawMessage, int, int) {
	var parsed struct {
		Tasks []subtopicTaskInput `json:"tasks"`
	}
	_ = json.Unmarshal([]byte(domain.HistoryArgs(call.Args)), &parsed)
	fail := func(msg string) (json.RawMessage, int, int) {
		payload := api.Raw(api.Object{"error": msg})
		out.emit(domain.ToolCallResult{MessageID: "msg_" + api.Token(), ToolCallID: call.ID, Role: "tool", Content: payload})
		return answered(call.ID, string(payload)), 0, 0
	}
	if len(parsed.Tasks) == 0 {
		return fail("research_subtopics requires at least one task in tasks.")
	}
	if len(parsed.Tasks) > maxParallelSubtopics {
		parsed.Tasks = parsed.Tasks[:maxParallelSubtopics]
	}
	taken := map[string]bool{}
	tasks := make([]subtopicTaskInput, 0, len(parsed.Tasks))
	for i, t := range parsed.Tasks {
		q := strings.TrimSpace(t.Question)
		title := cmp.Or(strings.TrimSpace(t.Title), q)
		if q == "" {
			continue
		}
		if len(title) > 120 {
			title = title[:120]
		}
		t.ID = normalizeSubtaskID(t.ID, title, i, taken)
		t.Title = title
		t.Question = q
		tasks = append(tasks, t)
	}
	if len(tasks) == 0 {
		return fail("research_subtopics requires non-empty question fields.")
	}

	out.activity(call)
	timeout := min(defaultSubtopicTimeout, max(2*time.Minute, remaining+2*time.Minute))
	maxTurns := cmp.Or(eng.SubtopicMaxTurns, defaultSubtopicMaxTurns)

	outcomes := make([]subtopicModelTask, len(tasks))
	var completedCount atomic.Int32
	totalTasks := float64(len(tasks))

	var wg sync.WaitGroup
	for i, task := range tasks {
		wg.Go(func() {
			subCtx, cancel := context.WithTimeout(ctx, timeout)
			defer cancel()
			out.progress(call.ID, fmt.Sprintf("[%s] Starting investigation", task.Title), float64(completedCount.Load())/totalTasks)
			outcome := eng.runOneSubtopic(subCtx, out, req, m, vault, call.ID, task, maxTurns, func(step string) {
				out.progress(call.ID, fmt.Sprintf("[%s] %s", task.Title, step), float64(completedCount.Load())/totalTasks)
			})
			done := completedCount.Add(1)
			out.progress(call.ID, fmt.Sprintf("[%s] %s (%d searches, %d pages)", task.Title, outcome.Status, outcome.Searches, outcome.PagesRead), float64(done)/totalTasks)
			outcomes[i] = outcome
		})
	}
	wg.Wait()

	shown := make([]subtopicShownTask, len(outcomes))
	totalSearches, totalPages := 0, 0
	for i, o := range outcomes {
		shown[i] = o.subtopicShownTask
		totalSearches += o.Searches
		totalPages += o.PagesRead
	}
	out.emit(domain.ToolCallResult{
		MessageID:  "msg_" + api.Token(),
		ToolCallID: call.ID,
		Role:       "tool",
		Content:    api.Raw(api.Object{"tasks": shown}),
	})
	modelPayload := encodeCompact(api.Object{"tasks": outcomes})
	return answered(call.ID, clip(string(modelPayload), MaxToolOutput)), totalSearches, totalPages
}

func (eng *Engine) runOneSubtopic(ctx context.Context, out *Stream, req *Request, m *inference.Model, vault *researchVault, parentCallID string, task subtopicTaskInput, maxTurns int, reportStep func(string)) subtopicModelTask {
	res := subtopicModelTask{
		subtopicShownTask: subtopicShownTask{
			ID:     task.ID,
			Title:  task.Title,
			Status: "completed",
		},
	}
	subSet, err := openTools(ctx, req, m.Name, func(_, msg string, _ float64) {
		if strings.TrimSpace(msg) != "" {
			reportStep(msg)
		}
	})
	if err != nil {
		res.Status = "failed"
		res.Error = "tools unavailable"
		return res
	}
	defer subSet.close()
	subSet.vault = vault

	var defs []json.RawMessage
	if subSet.search != nil {
		defs = append(defs, subSet.search.defs...)
		if req.bunker != nil {
			if dl := subSet.search.defsByName[domain.WebDownloadTool]; len(dl) > 0 {
				defs = append(defs, dl)
			}
		}
	}
	if req.bunker != nil {
		defs = append(defs, subtopicRemoteBashDeclaration)
	}
	toolJSON, _ := json.Marshal(defs)

	sys := subtopicSystemInstructions
	if req.bunker != nil {
		sys += "\n\n" + fmt.Sprintf(subtopicBunkerInstructions, task.ID)
	}
	messages := []json.RawMessage{
		api.Raw(api.Object{"role": "system", "content": sys}),
		api.Raw(api.Object{"role": "user", "content": task.Question}),
	}

	urged := false
	var finalFindings string
	for turn := 1; turn <= maxTurns+1; turn++ {
		tools := toolJSON
		if turn > maxTurns {
			tools = nil
			messages = append(messages, instructed(subtopicWrapUp))
		}
		if !fits(req, messages, tools) {
			clearAnswered(messages[2:])
		}
		payload, err := body(req, messages, tools)
		if err != nil {
			res.Status = "failed"
			res.Error = "request encoding failed"
			return res
		}
		calls, answer, cutOff, err := eng.subtopicTurn(ctx, out, m, payload)
		if err != nil {
			if finalFindings != "" {
				break
			}
			res.Status = "failed"
			res.Error = api.AsError(err).Message
			return res
		}
		if len(calls) == 0 {
			if cutOff && turn <= maxTurns {
				messages = append(messages, api.Raw(api.Object{"role": "assistant", "content": answer}), instructed(researchTruncatedContinue))
				continue
			}
			if res.Searches == 0 && res.PagesRead == 0 && !urged && turn <= maxTurns {
				urged = true
				messages = append(messages, api.Raw(api.Object{"role": "assistant", "content": answer}), instructed(researchBegin))
				continue
			}
			finalFindings = strings.TrimSpace(answer)
			break
		}
		if tools == nil {
			finalFindings = strings.TrimSpace(answer)
			break
		}

		toolReplies := make([]json.RawMessage, len(calls))
		var callWG sync.WaitGroup
		var bashIndices []int
		for idx, call := range calls {
			switch call.Name {
			case "web_search":
				res.Searches++
			case "web_fetch", domain.WebDownloadTool:
				res.PagesRead++
			case remoteBashTool:
				res.CommandsRun++
			}
			if call.Name == remoteBashTool && req.bunker != nil {
				bashIndices = append(bashIndices, idx)
				continue
			}
			callWG.Go(func() {
				toolReplies[idx] = execSubtopicWebCall(ctx, out, subSet, call, reportStep)
			})
		}
		if len(bashIndices) > 0 {
			callWG.Go(func() {
				for _, idx := range bashIndices {
					toolReplies[idx] = execSubtopicBashCall(ctx, req.bunker, task.ID, calls[idx], reportStep)
				}
			})
		}
		callWG.Wait()
		if trimmed := strings.TrimSpace(answer); trimmed != "" {
			finalFindings = trimmed
		}
		messages = append(messages, requested(answer, calls))
		messages = append(messages, toolReplies...)
	}

	res.Findings = clip(finalFindings, maxSubtopicFindings)
	if req.bunker != nil && finalFindings != "" {
		doc := fmt.Sprintf("# %s\n\n%s\n", task.Title, finalFindings)
		if err := req.bunker.putSubtaskFile(ctx, task.ID, "findings.md", []byte(doc)); err == nil {
			res.FindingsPath = "subtasks/" + task.ID + "/findings.md"
		}
	}
	_ = parentCallID
	return res
}

func execSubtopicWebCall(ctx context.Context, out *Stream, set *Toolset, call ToolCall, reportStep func(string)) json.RawMessage {
	if !set.searches(call.Name) {
		return answered(call.ID, `{"error":"unknown tool"}`)
	}
	var argPreview struct {
		Query string   `json:"query"`
		URL   string   `json:"url"`
		URLs  []string `json:"urls"`
	}
	_ = json.Unmarshal([]byte(domain.HistoryArgs(call.Args)), &argPreview)
	switch {
	case argPreview.Query != "":
		reportStep("Searching: " + argPreview.Query)
	case argPreview.URL != "":
		reportStep("Downloading: " + argPreview.URL)
	case len(argPreview.URLs) > 0:
		reportStep("Reading: " + argPreview.URLs[0])
	}
	content, _, err := set.call(ctx, call.Name, call.ID, json.RawMessage(call.Args))
	if err != nil {
		failure, _ := json.Marshal(map[string]string{"error": err.Error()})
		return answered(call.ID, string(failure))
	}
	read, sources := modelCopy(call.Name, content)
	out.cite(sources)
	var archiveNote string
	if set.vault != nil {
		archiveNote = set.vault.recordToolOutput(call.Name, call.Args, content)
	}
	limit := MaxToolOutput
	if call.Name == "web_fetch" && set.fetchReadTokens > 0 && len(read) > limit {
		limit = max(limit, len(inference.Prefix(read, set.fetchReadTokens)))
	}
	clipped := clip(read, limit)
	if archiveNote != "" {
		clipped += "\n\n" + archiveNote
	}
	return answered(call.ID, clipped)
}

func execSubtopicBashCall(ctx context.Context, b *runBunker, subtaskID string, call ToolCall, reportStep func(string)) json.RawMessage {
	var args bashArguments
	if err := json.Unmarshal([]byte(domain.HistoryArgs(call.Args)), &args); err != nil {
		return answered(call.ID, string(encodeCompact(bunkerToolFailure{Error: errInputArguments.Error()})))
	}
	if strings.TrimSpace(args.Script) == "" {
		return answered(call.ID, string(encodeCompact(bunkerToolFailure{Error: missingScript})))
	}
	if s := strings.TrimSpace(args.Summary); s != "" {
		reportStep(s)
	}
	ran, err := b.runSubtask(ctx, subtaskID, args)
	if err != nil {
		return answered(call.ID, string(encodeCompact(b.failure(ctx, err, remoteBashTool))))
	}
	return answered(call.ID, clip(string(remoteBashResult(ran, nil)), MaxToolOutput))
}

func (eng *Engine) subtopicTurn(ctx context.Context, out *Stream, m *inference.Model, payload []byte) ([]ToolCall, string, bool, error) {
	req, err := http.NewRequestWithContext(ctx, http.MethodPost, m.Endpoint, bytes.NewReader(payload))
	if err != nil {
		return nil, "", false, err
	}
	req.Header.Set("Content-Type", "application/json")
	req.Header.Set("Accept", "text/event-stream")

	resp, err := m.Client.Do(req)
	if err != nil {
		return nil, "", false, fmt.Errorf("model request: %w", err)
	}
	defer resp.Body.Close()
	if resp.StatusCode != http.StatusOK {
		detail, _ := io.ReadAll(io.LimitReader(resp.Body, 4<<10))
		return nil, "", false, &api.Refusal{Status: resp.StatusCode, Detail: string(bytes.TrimSpace(detail)), RetryAfter: api.RetryAfter(resp.Header)}
	}
	out.Accepted()
	var usage json.RawMessage
	defer func() {
		if len(usage) > 0 {
			out.Meter(usage)
		}
	}()

	var calls []ToolCall
	var answer strings.Builder
	ended, cutOff := false, false
	events := bufio.NewScanner(resp.Body)
	events.Buffer(nil, maxSSEEvent)
	for events.Scan() {
		data, ok := strings.CutPrefix(events.Text(), "data:")
		if !ok {
			continue
		}
		data = strings.TrimSpace(data)
		if data == "[DONE]" {
			ended = true
			break
		}
		if data == "" {
			continue
		}
		var chunk struct {
			Model   string          `json:"model"`
			Object  string          `json:"object"`
			Error   json.RawMessage `json:"error"`
			Choices []struct {
				FinishReason string `json:"finish_reason"`
				Delta        struct {
					Content   string          `json:"content"`
					ToolCalls []toolCallDelta `json:"tool_calls"`
				} `json:"delta"`
			} `json:"choices"`
			Usage json.RawMessage `json:"usage"`
		}
		if json.Unmarshal([]byte(data), &chunk) != nil {
			return nil, answer.String(), false, api.Err(502, "UPSTREAM_REFUSED", "The model stream contains invalid JSON")
		}
		if len(chunk.Error) > 0 && string(chunk.Error) != "null" || chunk.Object == "error" {
			return nil, answer.String(), false, api.StreamError([]byte(data))
		}
		if len(chunk.Usage) > 0 && string(chunk.Usage) != "null" {
			usage = chunk.Usage
		}
		if len(chunk.Choices) == 0 {
			continue
		}
		if reason := chunk.Choices[0].FinishReason; reason != "" {
			ended, cutOff = true, reason == lengthFinish
		}
		delta := chunk.Choices[0].Delta
		if delta.Content != "" {
			answer.WriteString(delta.Content)
		}
		for _, called := range delta.ToolCalls {
			if called.Index < 0 {
				return nil, answer.String(), false, api.Err(502, "UPSTREAM_REFUSED", "The model stream contains an invalid tool call")
			}
			if called.Index >= MaxToolCalls {
				continue
			}
			for len(calls) <= called.Index {
				calls = append(calls, ToolCall{ID: "call_" + api.Token()})
			}
			c := &calls[called.Index]
			if called.ID != "" {
				c.ID = called.ID
			}
			c.Name += called.Function.Name
			c.Args += called.Function.Arguments
		}
	}
	if err := events.Err(); err != nil {
		return nil, answer.String(), false, err
	}
	if !ended {
		return nil, answer.String(), false, api.Err(502, "UPSTREAM_REFUSED", "The model stream ended before completion")
	}
	if cutOff {
		return nil, answer.String(), true, nil
	}
	calls = slices.DeleteFunc(calls, func(c ToolCall) bool { return strings.TrimSpace(c.Name) == "" })
	return calls, answer.String(), false, nil
}

// Live mid-run user steering for active research sessions.

type steeredNote struct {
	callID  string
	content string
}

const steeringCallPrefix = "steer_"

type researchSteerer struct {
	mu         sync.Mutex
	isResearch bool
	closed     bool
	seen       map[string]steeredNote
	pending    []steeredNote
	notes      []string
}

func newRunSteerer(isResearch bool) *researchSteerer {
	return &researchSteerer{isResearch: isResearch, seen: map[string]steeredNote{}}
}

func (g *researchSteerer) submit(requestID, content string, active bool) (string, error) {
	g.mu.Lock()
	defer g.mu.Unlock()
	if prev, ok := g.seen[requestID]; ok {
		if prev.content != content {
			return "", api.Err(409, "REVISION_CONFLICT", "The request nonce was already used")
		}
		return prev.callID, nil
	}
	if !active || g.closed {
		if g.isResearch {
			return "", api.Err(409, "RUN_IN_FLIGHT", "This research is already finishing its report")
		}
		return "", api.Err(409, "RUN_IN_FLIGHT", "This reply is already finishing")
	}
	if len(g.notes) >= maxSteeringNotes {
		if g.isResearch {
			return "", api.Err(429, "QUEUE_FULL", "Too many steering updates for one research session")
		}
		return "", api.Err(429, "QUEUE_FULL", "Too many steering updates for one reply")
	}
	note := steeredNote{callID: steeringCallPrefix + api.Token(), content: content}
	g.seen[requestID] = note
	g.pending = append(g.pending, note)
	g.notes = append(g.notes, content)
	return note.callID, nil
}

func (g *researchSteerer) drain() []steeredNote {
	if g == nil {
		return nil
	}
	g.mu.Lock()
	defer g.mu.Unlock()
	if len(g.pending) == 0 {
		return nil
	}
	out := slices.Clone(g.pending)
	g.pending = nil
	return out
}

func (g *researchSteerer) all() []string {
	if g == nil {
		return nil
	}
	g.mu.Lock()
	defer g.mu.Unlock()
	return slices.Clone(g.notes)
}

// closeIfEmpty atomically closes the steerer when no pending steering notes
// remain; if notes arrived before the lock was acquired, it drains and returns
// them while keeping the steerer open for further exploration.
func (g *researchSteerer) closeIfEmpty() ([]steeredNote, bool) {
	if g == nil {
		return nil, true
	}
	g.mu.Lock()
	defer g.mu.Unlock()
	if len(g.pending) > 0 {
		out := slices.Clone(g.pending)
		g.pending = nil
		return out, false
	}
	g.closed = true
	return nil, true
}

// closeAndDrain atomically closes the steerer and returns any remaining notes
// accepted before closure so they are included in the report phase.
func (g *researchSteerer) closeAndDrain() []steeredNote {
	if g == nil {
		return nil
	}
	g.mu.Lock()
	defer g.mu.Unlock()
	g.closed = true
	if len(g.pending) == 0 {
		return nil
	}
	out := slices.Clone(g.pending)
	g.pending = nil
	return out
}

func (g *researchSteerer) close() {
	if g == nil {
		return
	}
	g.mu.Lock()
	g.closed = true
	g.mu.Unlock()
}

func (g *researchSteerer) scrub() {
	if g == nil {
		return
	}
	g.mu.Lock()
	g.closed = true
	clear(g.seen)
	g.pending = nil
	g.notes = nil
	g.mu.Unlock()
}

var steeringTags = regexp.MustCompile(`(?i)<(/?user_steering)`)

func applySteeringNotes(out *Stream, notes []steeredNote, isResearch bool) string {
	if len(notes) == 0 {
		return ""
	}
	var lines []string
	for _, n := range notes {
		callID := n.callID
		args := string(api.Raw(api.Object{"content": n.content}))
		out.callStart(callID, domain.ResearchSteerTool, out.replyID)
		out.callArgs(callID, args)
		out.callEnd(callID)
		out.emit(domain.ToolCallResult{
			MessageID:  "msg_" + api.Token(),
			ToolCallID: callID,
			Role:       "tool",
			Content:    api.Raw(api.Object{"status": "applied"}),
		})
		lines = append(lines, "- "+steeringTags.ReplaceAllString(n.content, "&lt;$1"))
	}
	intro := "The user sent live steering instructions while you were working. Incorporate them in your next steps before concluding:"
	if isResearch {
		intro = "The user sent live steering instructions while this research was running. Incorporate them before concluding:"
	}
	return intro + "\n\n<user_steering>\n" + strings.Join(lines, "\n") + "\n</user_steering>"
}

// SteerRequest delivers a live user steering note to an active research run.
type SteerRequest struct {
	RunRequest
	ClientRequestID string `json:"clientRequestId"`
	Content         string `json:"content"`
}

func (in *SteerRequest) Validate() error {
	if _, err := uuid.Parse(in.ClientRequestID); err != nil {
		return api.Err(400, "BAD_REQUEST", "clientRequestId must be a UUID")
	}
	trimmed := strings.TrimSpace(in.Content)
	if trimmed == "" {
		return api.Err(400, "BAD_REQUEST", "content is required")
	}
	if len(trimmed) > MaxSteerText {
		return api.Err(413, "PAYLOAD_TOO_LARGE", "The steering instruction is too long")
	}
	in.Content = trimmed
	return nil
}

// SteerResearch delivers a live user steering update to an active research run
// without restarting it or consuming another hourly research slot.
func (eng *Engine) SteerResearch(ctx context.Context, p *auth.Principal, _ auth.ContentKey, in *SteerRequest) (any, error) {
	key, err := auth.RequestKey(in.Key)
	if err != nil {
		return nil, err
	}
	defer clear(key[:])
	r, err := eng.authorizedRun(p, key, in.ThreadID, in.RunID)
	if err != nil {
		return nil, err
	}
	eng.Live.mu.Lock()
	active := r.Thread.Active == r && !r.ending
	steerer := r.steerer
	eng.Live.mu.Unlock()
	if steerer == nil {
		return nil, api.Err(409, "RUN_IN_FLIGHT", "This run is not accepting live steering")
	}
	callID, err := steerer.submit(in.ClientRequestID, in.Content, active)
	if err != nil {
		return nil, err
	}
	return api.Object{"accepted": true, "toolCallId": callID}, nil
}
