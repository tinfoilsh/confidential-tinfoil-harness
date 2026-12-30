package engine

import (
	"bufio"
	"bytes"
	"cmp"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"slices"
	"strings"
	"sync"
	"time"
	"unicode/utf8"

	"github.com/tinfoilsh/confidential-tinfoil-harness/internal/api"
	"github.com/tinfoilsh/confidential-tinfoil-harness/internal/auth"
	"github.com/tinfoilsh/confidential-tinfoil-harness/internal/domain"
	"github.com/tinfoilsh/confidential-tinfoil-harness/internal/inference"
	usagereporting "github.com/tinfoilsh/usage-reporting-go"
)

const (
	MaxTurns = 16
	// MaxBunkerTurns gives Bunker runs headroom for multi-file builds, visual
	// inspection, and exports while still bounding runaway loops; a soft
	// wrap-up reminder fires BunkerWrapUpTurns before the limit so deliverables
	// can still be exported.
	MaxBunkerTurns    = 100
	BunkerWrapUpTurns = 4

	// Reassess effort between tool rounds without reducing the remaining budget.
	bunkerCheckSteps       = 5
	bunkerCheckTime        = 2 * time.Minute
	bunkerCheckInstruction = "Reassess the remaining work against the user's request and any steering. If the result is ready, deliver it now. Otherwise focus on the requirements or checks still outstanding."

	// bunkerTimeWrapPercent triggers a one-time wrap-up reminder once a Bunker
	// run has spent this share of its wall-clock budget, leaving headroom to
	// export deliverables and answer before RUN_TIMEOUT.
	bunkerTimeWrapPercent = 80
	// bunkerTimeExportOnlyPercent switches a Bunker run to export-only tools
	// before RUN_TIMEOUT cuts it off, so finished files can still be delivered.
	bunkerTimeExportOnlyPercent = 90
	// A tool result is bounded twice: what the model reads back, what the caller sees.
	MaxToolOutput = 30000
	maxSSEEvent   = 1 << 22
	// MaxToolCalls bounds the calls one model turn may open.
	MaxToolCalls = 128

	BunkerWrapUpInstruction     = "You have only a few tool iterations remaining in this reply. Finish up now and export or publish any requested deliverables before your final answer."
	BunkerTimeWrapUpInstruction = "You are approaching the time limit for this reply. Finish up now and export or publish any requested deliverables before your final answer."
	BunkerExportOnlyInstruction = "You have reached the tool limit for commands. Do not run more commands. Call bunker_export or bunker_publish_artifact now for any deliverables ready in the workspace, or provide your final answer."
	bunkerExportOnlyRefusal     = "The step limit for commands has been reached. Only bunker_export and bunker_publish_artifact are available to deliver finished files before your final answer."
	FinalAnswerInstruction      = "You have reached the maximum number of tool iterations. Do not call any more tools. Provide the best answer you can."
	ContinueInstruction         = "Continue your previous response exactly where it left off. Do not repeat, summarize, or restate anything you already wrote, and do not add any preamble."
	// SpokenInstruction closes the prompt of a voice session's turn, and
	// SpokenSourcesInstruction follows it when the turn may search the web,
	// whose instructions ask for a link to each source.
	SpokenInstruction        = "The user is talking with you by voice, and your reply is read aloud to them. Answer in plain spoken sentences, briefly unless they ask for more, without Markdown, lists, tables, code blocks, links or emoji, and write numbers, dates and symbols as they are said. Their words reach you through speech recognition: a word can be wrong and a name misspelled, and where they speak of this product its name, Tinfoil, often comes out as ThinFile or Tin Foil. Read the words for what was most likely meant in the conversation, and neither repeat nor point out such a mistake. Words that have nothing to do with the conversation, in another language for instance, are likely one too: ask what was said rather than answer them."
	SpokenSourcesInstruction = "Write none of the link citations asked for above: where a fact comes from a source, say the source's name in words."
	// SpokenVoiceInstruction follows them when the voice harness told what
	// voice the reply is read with: it says how that voice sounds.
	SpokenVoiceInstruction = "You speak %s."
	// SpeakersInstruction closes the prompt of a chat that a voice session
	// heard several people in, whose spoken questions name who said what.
	SpeakersInstruction = "Several people spoke in this conversation and are told apart by their voices. A line of a spoken user message starts with who said it, such as \"Speaker 1:\": people whose names are not known are numbered in the order they first spoke. A label can be wrong, and a line without one could not be attributed. Never say or write these labels in a reply."
	// ClearedResult is what the model reads in place of a tool result it
	// already answered, once the run's exchange outgrows the window, and in
	// place of a page an earlier reply observed.
	ClearedResult = "[This result was cleared to make room in the context window. Call the tool again if you need it.]"

	// lengthFinish is the finish reason of a model turn that filled the room
	// its window left it.
	lengthFinish = "length"
)

var errEmptyReply = api.Err(http.StatusBadGateway, "EMPTY_REPLY", "The model returned no answer")

func (eng *Engine) loop(ctx context.Context, r *Run, req *Request, m *inference.Model) error {
	out, steerer := r.out, r.steerer
	defer steerer.close()
	runBudget := eng.RunTimeoutDuration()
	deadline := req.startedAt.Add(runBudget)
	if req.startedAt.IsZero() {
		if ctxDeadline, ok := ctx.Deadline(); ok && eng.Now == nil {
			deadline = ctxDeadline
		} else {
			deadline = eng.now().Add(runBudget)
		}
	}
	softWrapAt := deadline.Add(-runBudget * (100 - bunkerTimeWrapPercent) / 100)
	hardWrapAt := deadline.Add(-runBudget * (100 - bunkerTimeExportOnlyPercent) / 100)
	c := newRunCaller(ctx, req)
	ctx = c.ctx

	set, err := openTools(ctx, req, m.Name, out.progress)
	if err != nil {
		return fmt.Errorf("tools: %w", err)
	}
	defer set.close()
	set.Widgets = map[string]domain.Widget{}
	for _, w := range req.widgets {
		set.Widgets[w.Name] = w
	}
	set.Local = eng.widgetResult
	if req.voice != nil {
		set.voice = new(*req.voice)
	}
	set.browser, set.vision = req.browser, req.vision
	_, drawsArtifacts := set.Widgets[domain.ArtifactWidget]
	set.artifacts, set.artifactTools = req.artifacts, req.artifacts != nil && drawsArtifacts
	set.bunker = req.bunker
	set.loc = req.loc

	defs, err := offer(set, req.rendered)
	if err != nil {
		return fmt.Errorf("tools: %w", err)
	}
	searching := set.search != nil
	conversation, err := eng.openingPrompt(ctx, r, req, defs)
	// A conversation that leaves the apps' tools no room, even once it is
	// compacted, is answered without them: the turn was admitted before the
	// run knew what its apps offer.
	if err != nil && len(set.appDefs) > 0 && api.AsError(err).Code == "CONTEXT_TOO_LARGE" {
		withoutApps(set, req)
		if defs, err = offer(set, req.rendered); err != nil {
			return fmt.Errorf("tools: %w", err)
		}
		conversation, err = eng.openingPrompt(ctx, r, req, defs)
	}
	if err != nil {
		return err
	}
	// The run's own exchange follows the history it starts from.
	history := len(conversation)
	turnLimit := MaxTurns
	if req.bunker != nil {
		turnLimit = MaxBunkerTurns
	}
	turnWrapReminded := false
	timeWrapReminded := false
	bunkerSteps := 0
	startedAt := deadline.Add(-runBudget)
	nextCheckStep := bunkerCheckSteps
	nextCheckAt := startedAt.Add(bunkerCheckTime)
	timeHardWrapped := false
	exportOnlyTurn := 0
	exportDefs, err := offerBunkerExports(set)
	if err != nil {
		return fmt.Errorf("tools: %w", err)
	}
	for turn := 1; ; turn++ {
		now := eng.now()
		// Past the cap (or near the wall-clock deadline) a Bunker run gets one
		// export-only turn so ready files can still be delivered, then the
		// model answers from what it has, with no tools to call. A browser
		// turn has no cap: it works until its task is done, the user stops it,
		// or the run's time runs out.
		timeHardWrap := runBudget > 0 && !now.Before(hardWrapAt)
		bunkerUsed := bunkerSteps > 0
		exportOnly := req.browser == nil && req.bunker != nil && bunkerUsed && exportOnlyTurn == 0 && len(exportDefs) > 0 && (turn == turnLimit+1 || timeHardWrap)
		capped := req.browser == nil && !exportOnly && (turn > turnLimit || (exportOnlyTurn > 0 && turn > exportOnlyTurn))
		set.exportOnly = exportOnly
		tools := defs
		if !capped && !exportOnly {
			if notes := steerer.drain(); len(notes) > 0 {
				conversation = append(conversation, instructed(applySteeringNotes(out, notes, false)))
			}
		}
		if req.browser == nil && bunkerUsed && !exportOnly && !capped {
			var wrapNotes []string
			if !turnWrapReminded && turn >= turnLimit-BunkerWrapUpTurns+1 {
				turnWrapReminded = true
				wrapNotes = append(wrapNotes, fmt.Sprintf("%s (%d tool turns remaining.)", BunkerWrapUpInstruction, turnLimit-turn+1))
			}
			if !timeWrapReminded && runBudget > 0 && !now.Before(softWrapAt) {
				timeWrapReminded = true
				remaining := max(time.Duration(0), deadline.Sub(now))
				wrapNotes = append(wrapNotes, fmt.Sprintf("%s About %s remaining.", BunkerTimeWrapUpInstruction, formatResearchMinutes(remaining)))
			}
			if len(wrapNotes) > 0 {
				conversation = append(conversation, api.Raw(api.Object{"role": "system", "content": strings.Join(wrapNotes, "\n")}))
			}
		}
		if exportOnly {
			exportOnlyTurn = turn
			if timeHardWrap && turn <= turnLimit {
				timeHardWrapped = true
			}
			tools = exportDefs
			if late := steerer.closeAndDrain(); len(late) > 0 {
				conversation = append(conversation, instructed(applySteeringNotes(out, late, false)))
			}
			conversation = append(conversation, api.Raw(api.Object{"role": "system", "content": BunkerExportOnlyInstruction}))
		}
		if capped {
			tools = nil
			if late := steerer.closeAndDrain(); len(late) > 0 {
				conversation = append(conversation, instructed(applySteeringNotes(out, late, false)))
			}
			conversation = append(conversation, api.Raw(api.Object{"role": "system", "content": FinalAnswerInstruction}))
		}
		conversation = enforceMediaCap(conversation, history, MaxRequestMediaItems)
		// A free reply reads less of what its tools returned rather than
		// ending, since its turn and searches are already spent.
		if req.freeChat && !fits(req, conversation, tools) {
			clearAnswered(conversation[history:])
			if !shortenResults(req, conversation, history, tools) {
				return freeChatTooLong()
			}
		}
		// An exchange that outgrows the window first drops the results the
		// model already answered, then compacts the history before it, if the
		// run has not yet.
		if !fits(req, conversation, tools) && (!clearAnswered(conversation[history:]) || !fits(req, conversation, tools)) {
			exchange := slices.Clone(conversation[history:])
			if err := compactHistory(ctx, req, fixedCost(req, searching, tools)+req.tokensOf(exchange)); err != nil {
				return err
			}
			conversation = append(promptOf(req, searching), exchange...)
			history = len(conversation) - len(exchange)
			conversation = enforceMediaCap(conversation, history, MaxRequestMediaItems)
			if !fits(req, conversation, tools) {
				return errExchangeTooLarge()
			}
		}
		// A progress check describes this round only. Keep it out of the
		// saved exchange and never evict a tool result to make room for it.
		prompt := conversation
		if req.browser == nil && bunkerUsed && !exportOnly && !capped && !turnWrapReminded && !timeWrapReminded &&
			(bunkerSteps >= nextCheckStep || !now.Before(nextCheckAt)) {
			elapsed := now.Sub(startedAt).Round(time.Second)
			note := fmt.Sprintf("Bunker steps: %d. Time in this reply: %s. %s", bunkerSteps, elapsed, bunkerCheckInstruction)
			withCheck := append(conversation, api.Raw(api.Object{"role": "system", "content": note}))
			if fits(req, withCheck, tools) {
				prompt = withCheck
			}
			nextCheckStep = bunkerSteps + bunkerCheckSteps
			nextCheckAt = now.Add(bunkerCheckTime)
		}
		payload, err := body(req, prompt, tools)
		if err != nil {
			return err
		}
		calls, answer, err := eng.ask(c, out, m, payload, set)
		if err != nil {
			return err
		}
		if len(calls) == 0 {
			if !capped && !exportOnly {
				if notes, closed := steerer.closeIfEmpty(); !closed {
					if answer != "" {
						conversation = append(conversation, requested(answer, nil))
					}
					conversation = append(conversation, instructed(applySteeringNotes(out, notes, false)))
					continue
				}
			}
			if !out.hasReply.Load() {
				return errEmptyReply
			}
			return nil
		}
		if capped {
			if timeHardWrapped {
				return errRunTimeout
			}
			return api.Err(502, "MAX_TURNS", fmt.Sprintf("The model called tools for %d turns without answering", turnLimit))
		}
		for _, call := range calls {
			if set.usesBunker(call) {
				bunkerSteps++
			}
		}
		if req.browser != nil || req.bunker != nil {
			conversation = append(conversation[:history], clearEphemeralImages(conversation[history:])...)
		}
		conversation = append(conversation, replied(out, req, answer, calls))
		conversation = append(conversation, execute(ctx, out, set, calls)...)
		if set.failure != nil {
			return set.failure
		}
		if err := ctx.Err(); err != nil {
			return err
		}
		// A browser task that asks the user its questions ends its reply
		// there: their answers reach the model with their next message, so
		// whatever it went on to do in their browser would be done without
		// them.
		if req.browser != nil && slices.ContainsFunc(calls, set.asks) {
			return nil
		}
	}
}

// runCaller is who a run's model turns are asked for: the caller whose key
// they carry, under the run's usage, and whose request the first turn is.
type runCaller struct {
	ctx   context.Context
	usage usagereporting.Context
	turns int
}

func newRunCaller(ctx context.Context, req *Request) *runCaller {
	usage := usagereporting.Context{
		ContextID:     req.usageID,
		RootRequestID: req.usageID,
		ParentService: "harness",
		Depth:         1,
	}
	return &runCaller{ctx: auth.WithUsage(ctx, usage), usage: usage}
}

// turnCtx is what the caller's next model turn is asked under: the first
// bills the caller's request.
func (c *runCaller) turnCtx() context.Context {
	if c.turns > 1 {
		return c.ctx
	}
	billing := c.usage
	billing.BillCustomerRequest = true
	return auth.WithUsage(c.ctx, billing)
}

// replied is the message a model turn that called tools adds to its run's
// exchange: its text and calls, and its reasoning when the model's history
// policy replays it.
func replied(out *Stream, req *Request, answer string, calls []ToolCall) json.RawMessage {
	reply := requested(answer, calls)
	if req.policy == "all" || req.policy == "tool-call-only" {
		out.mu.Lock()
		reasoning, field := out.turnReasoning, out.reasoningField
		out.mu.Unlock()
		if reasoning != "" {
			// Echoed in the field the enclave streamed it in, since vLLM versions disagree on it.
			value := api.Obj(api.Parsed(reply))
			value[field] = reasoning
			reply = api.Raw(value)
		}
	}
	return reply
}

// compactHistory compacts the chat before a run's exchange to make room for
// it, once a run. reserved is what the turn's prompt fills besides the chat.
func compactHistory(ctx context.Context, req *Request, reserved int) error {
	compact := req.compact
	req.compact = nil
	if compact == nil {
		return errExchangeTooLarge()
	}
	if err := compact(ctx, reserved); errors.Is(err, errNothingToCompact) {
		return errExchangeTooLarge()
	} else if err != nil {
		return err
	}
	return nil
}

// tokensOf is what messages fill of a prompt.
func (req *Request) tokensOf(messages []json.RawMessage) int {
	tokens := 0
	for _, message := range messages {
		tokens += req.messageTokens(message)
	}
	return tokens
}

func errExchangeTooLarge() error {
	return api.Err(413, "CONTEXT_TOO_LARGE", "The current tool exchange exceeds the context window")
}

// clearAnswered replaces each tool result in a run's exchange that the model
// already answered, those before its latest turn, with ClearedResult, and
// reports whether it cleared any. A result no longer than ClearedResult, such
// as a widget's or one already cleared, is kept. The reply keeps every result
// it showed.
func clearAnswered(exchange []json.RawMessage) bool {
	latest := len(exchange) - 1
	for latest >= 0 && role(exchange[latest]) != "assistant" {
		latest--
	}
	cleared := false
	for i := range exchange[:max(0, latest)] {
		var m outMessage
		if json.Unmarshal(exchange[i], &m) != nil || m.Role != "tool" || len(m.Content) <= len(quote(ClearedResult)) {
			continue
		}
		exchange[i], cleared = answered(m.ToolCallID, ClearedResult), true
	}
	return cleared
}

func body(req *Request, conversation []json.RawMessage, defs json.RawMessage) ([]byte, error) {
	payload := map[string]any{
		"model":  req.model,
		"stream": true,
		// Without this the stream carries no usage chunk and nothing is metered.
		"stream_options":    map[string]any{"include_usage": true},
		"messages":          conversation,
		"user_cache_secret": req.cacheScope,
	}
	for key, value := range req.params {
		payload[key] = value
	}
	if len(defs) > 0 {
		payload["tools"] = defs
	}
	return json.Marshal(payload)
}

// Search tools come first, then the connectors', so a caller's turns keep
// hitting the prompt cache.
func offer(set *Toolset, rendered []json.RawMessage) (json.RawMessage, error) {
	var defs []json.RawMessage
	if set.search != nil {
		defs = append(defs, set.search.defs...)
	}
	defs = append(defs, set.appDefs...)
	defs = append(defs, rendered...)
	if set.artifactTools {
		defs = append(defs, findArtifactsDeclaration, readArtifactDeclaration)
	}
	if set.bunker != nil {
		defs = append(defs, remoteBashDeclaration, bunkerExportDeclaration)
		if set.vision {
			defs = append(defs, bunkerViewImageDeclaration)
		}
		if set.artifactTools {
			defs = append(defs, bunkerPublishArtifactDeclaration)
		}
	}
	if len(defs) == 0 {
		return nil, nil
	}
	return json.Marshal(defs)
}

func offerBunkerExports(set *Toolset) (json.RawMessage, error) {
	if set.bunker == nil {
		return nil, nil
	}
	defs := []json.RawMessage{bunkerExportDeclaration}
	if set.artifactTools {
		defs = append(defs, bunkerPublishArtifactDeclaration)
	}
	return json.Marshal(defs)
}

func isBunkerDeliverableTool(name string) bool {
	return name == bunkerExportTool || name == bunkerPublishArtifactTool
}

func execute(ctx context.Context, out *Stream, set *Toolset, calls []ToolCall) []json.RawMessage {
	messages := make([]json.RawMessage, len(calls))
	set.mu.Lock()
	set.images = nil
	set.viewedImages = 0
	set.mu.Unlock()
	if set.browser != nil {
		for i, call := range calls {
			if set.failure != nil || ctx.Err() != nil {
				messages[i] = answered(call.ID, `{"error":"not executed"}`)
				continue
			}
			messages[i] = Invoke(ctx, out, set, call)
		}
		return append(messages, set.images...)
	}
	// A turn's Bunker calls run one after another, in the order the model
	// made them, since each may read what the one before wrote in the
	// chat's directory. So do its calls of the voice tool, each of which
	// starts from the voice the one before left. Its other calls run beside
	// them.
	var wg sync.WaitGroup
	var commands, revoices, timers []int
	for i, call := range calls {
		switch {
		case set.usesBunker(call), set.bunker != nil && set.artifactTools && call.Name == readArtifactTool:
			commands = append(commands, i)
		case call.Name == domain.VoiceTool:
			revoices = append(revoices, i)
		case call.Name == domain.SetTimerTool, call.Name == domain.CancelTimerTool:
			timers = append(timers, i)
		default:
			wg.Go(func() { messages[i] = Invoke(ctx, out, set, call) })
		}
	}
	for _, ordered := range [][]int{commands, revoices, timers} {
		if len(ordered) > 0 {
			wg.Go(func() {
				for _, i := range ordered {
					messages[i] = Invoke(ctx, out, set, calls[i])
				}
			})
		}
	}
	wg.Wait()
	return append(messages, set.images...)
}

func Invoke(ctx context.Context, out *Stream, set *Toolset, call ToolCall) (message json.RawMessage) {
	// One tool goroutine's panic is that call's failure, read by the model like
	// any other. Nothing is emitted from here: a frame is what may have panicked.
	defer func() {
		if err := api.Rescued("tool "+call.Name, recover()); err != nil {
			failure, _ := json.Marshal(map[string]string{"error": err.Error()})
			message = answered(call.ID, string(failure))
		}
	}()
	if set.exportOnly && !isBunkerDeliverableTool(call.Name) {
		result := api.Raw(api.Object{"error": bunkerExportOnlyRefusal})
		out.emit(domain.ToolCallResult{MessageID: "msg_" + api.Token(), ToolCallID: call.ID, Role: "tool", Content: result})
		return answered(call.ID, string(result))
	}
	if call.Name == domain.BrowserTool && set.browser != nil {
		result, err := set.browser.call(ctx, out, call)
		if err != nil && api.AsError(err).Code == browserTimeoutCode {
			set.failure = err
		}
		if err != nil {
			failure := api.AsError(err).Message
			if ctx.Err() != nil {
				failure = browserRunEnded
			}
			result = BrowserResult{Text: string(api.Raw(api.Object{"error": failure}))}
		}
		out.emit(domain.ToolCallResult{MessageID: "msg_" + api.Token(), ToolCallID: call.ID, Role: "tool", Content: api.Raw(api.Object{"text": result.Text})})
		if result.Image != "" && set.vision {
			set.images = append(set.images, browserImage(result.Image))
		}
		return answered(call.ID, clip(result.Text, MaxToolOutput))
	}
	if tool := set.apps[call.Name]; tool != nil {
		return callApp(ctx, out, set, tool, call)
	}
	if set.artifactTools && (call.Name == findArtifactsTool || call.Name == readArtifactTool) {
		return callArtifactTool(ctx, out, set.artifacts, set.bunker, call)
	}
	if call.Name == domain.ResearchSubtopicsTool && set.researchSubtopics != nil {
		return set.researchSubtopics(ctx, out, call)
	}
	if set.usesBunker(call) {
		// Count dispatches, not replayed frames or the steps of a continued reply.
		out.mu.Lock()
		out.bunkerSteps++
		out.mu.Unlock()
		switch call.Name {
		case remoteBashTool:
			return callRemoteBash(ctx, out, set.bunker, call)
		case bunkerViewImageTool:
			return callBunkerViewImage(ctx, out, set, call)
		case bunkerPublishArtifactTool:
			return callBunkerPublishArtifact(ctx, out, set, call)
		default:
			return callBunkerExport(ctx, out, set.bunker, call)
		}
	}
	// A widget is drawn by the caller from TOOL_CALL_ARGS; the model just needs a result.
	if !set.searches(call.Name) {
		w, ok := set.Widgets[call.Name]
		if !ok {
			return answered(call.ID, `{"error":"unknown tool"}`)
		}
		// The caller never reports back, so only the model can be told the widget was not drawn.
		if failure := domain.WidgetFailure(w, call.Args); failure != nil {
			out.emit(domain.ToolCallResult{MessageID: "msg_" + api.Token(), ToolCallID: call.ID, Role: "tool", Content: failure})
			if !set.retry(call.Name) {
				return answered(call.ID, `{"status":"executed"}`)
			}
			return answered(call.ID, string(failure))
		}
		if call.Name == domain.ArtifactWidget {
			if set.verifyCitations != nil {
				if kind, _, _, _, content, ok := extractArtifactSource(call.Args); ok {
					if err := set.verifyCitations(kind, content); err != nil {
						refused := artifactRefusal(err.Error())
						set.refuse(call.ID)
						out.emit(domain.ToolCallResult{MessageID: "msg_" + api.Token(), ToolCallID: call.ID, Role: "tool", Content: refused})
						return answered(call.ID, string(refused))
					}
				}
			}
			shown, read, refused := drawArtifact(ctx, set.artifacts, out.replyID, call)
			if refused != nil {
				set.refuse(call.ID)
				out.emit(domain.ToolCallResult{MessageID: "msg_" + api.Token(), ToolCallID: call.ID, Role: "tool", Content: refused})
				if !set.retry(call.Name) {
					return answered(call.ID, `{"status":"executed"}`)
				}
				return answered(call.ID, string(refused))
			}
			out.hasReply.Store(true)
			out.emit(domain.ToolCallResult{MessageID: "msg_" + api.Token(), ToolCallID: call.ID, Role: "tool", Content: api.Raw(shown)})
			return answered(call.ID, read)
		}
		if call.Name == domain.VoiceTool {
			result, read := set.revoice(call.Args)
			if _, changed := result.(domain.Voice); changed {
				out.hasReply.Store(true)
			}
			out.emit(domain.ToolCallResult{MessageID: "msg_" + api.Token(), ToolCallID: call.ID, Role: "tool", Content: api.Raw(result)})
			return answered(call.ID, read)
		}
		if call.Name == domain.SetTimerTool {
			result, read := domain.ScheduleTimer(api.Now(), set.loc, call.Args)
			out.hasReply.Store(true)
			out.emit(domain.ToolCallResult{MessageID: "msg_" + api.Token(), ToolCallID: call.ID, Role: "tool", Content: api.Raw(result)})
			return answered(call.ID, read)
		}
		if call.Name == domain.CancelTimerTool {
			result, read := domain.CancelTimer()
			out.hasReply.Store(true)
			out.emit(domain.ToolCallResult{MessageID: "msg_" + api.Token(), ToolCallID: call.ID, Role: "tool", Content: api.Raw(result)})
			return answered(call.ID, read)
		}
		content, err := set.Local(ctx, call)
		if err != nil {
			content = api.Object{"error": api.AsError(err).Message}
		} else {
			out.hasReply.Store(true)
		}
		out.emit(domain.ToolCallResult{MessageID: "msg_" + api.Token(), ToolCallID: call.ID, Role: "tool", Content: api.Raw(content)})
		if call.Name == domain.QuestionsWidget {
			return answered(call.ID, domain.QuestionsShown)
		}
		return answered(call.ID, "[rendered for the user]")
	}
	out.activity(call)
	content, meta, err := set.call(ctx, call.Name, call.ID, json.RawMessage(call.Args))
	// The model reads search results as cited text, the caller as data.
	read, sources := modelCopy(call.Name, content)
	out.cite(sources)
	var archiveNote string
	if err == nil && set.vault != nil {
		archiveNote = set.vault.recordToolOutput(call.Name, call.Args, content)
	}
	var shown any
	if err != nil {
		// The model reads the failure and can retry rather than the turn dying;
		// the caller learns only that the call failed, never the tool's own text.
		failure, _ := json.Marshal(map[string]string{"error": err.Error()})
		read, meta, shown = string(failure), nil, json.RawMessage(domain.ToolError)
		var structuredErr *toolCallFailure
		if errors.As(err, &structuredErr) && structuredErr.code == domain.InjectionCheckUnavailableCode {
			shown = json.RawMessage(domain.InjectionUnavailableToolError)
		}
	} else {
		shown = domain.NormalizeToolResult(call.Name, call.Args, content)
	}
	out.emit(domain.ToolCallResult{MessageID: "msg_" + api.Token(), ToolCallID: call.ID, Role: "tool", Content: api.Raw(shown), Metadata: meta, Display: domain.SearchDisplay(call.Name, call.Args, api.Raw(shown))})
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

// shortenResults halves the longest tool result of the exchange from
// history on until the prompt fits, and reports whether it does. A result
// too short to shorten further leaves only the model's own messages, which
// it cannot shorten.
func shortenResults(req *Request, conversation []json.RawMessage, history int, tools json.RawMessage) bool {
	for !fits(req, conversation, tools) {
		longest, id, kept := -1, "", ""
		for i := history; i < len(conversation); i++ {
			var m outMessage
			var content string
			if json.Unmarshal(conversation[i], &m) != nil || m.Role != "tool" || json.Unmarshal(m.Content, &content) != nil {
				continue
			}
			if content = strings.TrimSuffix(content, truncatedMarker); len(content) > len(kept) {
				longest, id, kept = i, m.ToolCallID, content
			}
		}
		if longest < 0 || len(kept) < minShortenedResult {
			return false
		}
		cut := len(kept) / 2
		for cut > 0 && !utf8.RuneStart(kept[cut]) {
			cut--
		}
		conversation[longest] = answered(id, clip(kept, cut))
	}
	return true
}

// minShortenedResult is the length below which a tool result is not cut
// further: halving it would leave the model nothing to read.
const minShortenedResult = 256

// truncatedMarker ends a tool result clip cut short.
const truncatedMarker = "\n[truncated]"

func clip(out string, limit int) string {
	if len(out) > limit {
		return out[:limit] + truncatedMarker
	}
	if out == "" {
		return "[no output]"
	}
	return out
}

// ask streams one model turn for the caller.
func (eng *Engine) ask(c *runCaller, out *Stream, m *inference.Model, payload []byte, set *Toolset) ([]ToolCall, string, error) {
	c.turns++
	req, err := http.NewRequestWithContext(c.turnCtx(), http.MethodPost, m.Endpoint, bytes.NewReader(payload))
	if err != nil {
		return nil, "", err
	}
	req.Header.Set("Content-Type", "application/json")
	req.Header.Set("Accept", "text/event-stream")

	resp, err := m.Client.Do(req)
	if err != nil {
		return nil, "", fmt.Errorf("model request: %w", err)
	}
	defer resp.Body.Close()
	if resp.StatusCode != http.StatusOK {
		detail, _ := io.ReadAll(io.LimitReader(resp.Body, 4<<10))
		return nil, "", &api.Refusal{Status: resp.StatusCode, Detail: string(bytes.TrimSpace(detail)), RetryAfter: api.RetryAfter(resp.Header)}
	}

	out.mu.Lock()
	out.modelAccepted = true
	out.mu.Unlock()
	// The router has vLLM attach the usage so far to every chunk, so only
	// the last one a turn streams counts, once the turn ends.
	var usage json.RawMessage
	defer func() {
		if len(usage) > 0 {
			out.Meter(usage)
		}
	}()
	var calls []ToolCall
	ended, cutOff := false, false
	var answer, reasoningText strings.Builder
	reasoningField := "reasoning_content"
	message := "msg_" + api.Token()
	out.mu.Lock()
	if out.replyID == "" {
		out.replyID = message
	}
	message = out.replyID
	out.mu.Unlock()
	defer func() {
		out.mu.Lock()
		out.turnReasoning, out.reasoningField = reasoningText.String(), reasoningField
		out.mu.Unlock()
	}()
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
					Content string `json:"content"`
					// Enclaves disagree on the field because of diverging vLLM versions
					Reasoning    string          `json:"reasoning_content"`
					ReasoningAlt string          `json:"reasoning"`
					ToolCalls    []toolCallDelta `json:"tool_calls"`
				} `json:"delta"`
			} `json:"choices"`
			Usage json.RawMessage `json:"usage"`
		}
		if json.Unmarshal([]byte(data), &chunk) != nil {
			return nil, answer.String(), api.Err(502, "UPSTREAM_REFUSED", "The model stream contains invalid JSON")
		}
		if len(chunk.Error) > 0 && string(chunk.Error) != "null" || chunk.Object == "error" {
			return nil, answer.String(), api.StreamError([]byte(data))
		}
		if chunk.Model != "" && chunk.Model != "auto" {
			out.mu.Lock()
			out.concreteModel = chunk.Model
			out.mu.Unlock()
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
		// Reasoning first: at the think-close boundary one delta carries the last
		// of the reasoning and the first of the answer.
		if reasoning := cmp.Or(delta.Reasoning, delta.ReasoningAlt); reasoning != "" {
			if delta.Reasoning == "" {
				reasoningField = "reasoning"
			}
			reasoningText.WriteString(reasoning)
			out.reasoning(message, reasoning)
		}
		if delta.Content != "" {
			answer.WriteString(delta.Content)
			out.text(message, delta.Content)
		}
		for _, called := range delta.ToolCalls {
			if called.Index < 0 {
				return nil, answer.String(), api.Err(502, "UPSTREAM_REFUSED", "The model stream contains an invalid tool call")
			}
			// Calls past the cap are dropped, as if the model never made them.
			if called.Index >= MaxToolCalls {
				continue
			}
			calls = announce(out, message, calls, called, set.Widgets)
		}
	}
	// A cut stream leaves its calls open: TOOL_CALL_END would mark truncated arguments complete.
	if err := events.Err(); err != nil {
		return calls, answer.String(), err
	}
	if !ended {
		return calls, answer.String(), api.Err(502, "UPSTREAM_REFUSED", "The model stream ended before completion")
	}
	// Text accompanying a search comes before its results and can be just a progress note.
	if (len(calls) == 0 || cutOff) && strings.TrimSpace(answer.String()) != "" {
		out.hasReply.Store(true)
	}
	// A turn cut off at the end of the window ends the reply there. Its calls
	// stay open, as a cut stream's do, and none of them runs.
	if cutOff {
		// An open call counts as output even when the model ran out of room to finish it.
		if slices.ContainsFunc(calls, func(call ToolCall) bool { return call.open && !call.skipped }) {
			out.hasReply.Store(true)
		}
		out.mu.Lock()
		out.truncated = true
		out.mu.Unlock()
		return nil, answer.String(), nil
	}
	for i := range calls {
		c := &calls[i]
		if c.skipped {
			continue
		}
		shown := c.open && !c.held
		if !c.open {
			out.callStart(c.ID, c.Name, parent(message, &answer))
		}
		if c.held {
			c.Args = domain.WidgetArguments(c.Args)
		}
		// The enclave reads absent arguments as none; the caller should too.
		if c.Args == "" {
			out.callArgs(c.ID, "{}")
		} else if !shown {
			out.callArgs(c.ID, c.Args)
		}
		out.callEnd(c.ID)
	}
	return slices.DeleteFunc(calls, func(c ToolCall) bool { return c.skipped }), answer.String(), nil
}

type ToolCall struct {
	ID, Name, Args string
	open           bool
	held           bool // a widget: its arguments reach the caller whole, once repaired
	skipped        bool // a browser action after its response's first, or after its questions: it never runs, and neither the caller nor the model's next turn sees it
}

type toolCallDelta struct {
	Index    int    `json:"index"`
	ID       string `json:"id"`
	Function struct {
		Name      string `json:"name"`
		Arguments string `json:"arguments"`
	} `json:"function"`
}

// A turn that opens with a tool call has no message to hang it on.
func parent(message string, answer *strings.Builder) string {
	if answer.Len() == 0 {
		return ""
	}
	return message
}

// Arguments that arrive before the name are sent once the call opens.
func announce(out *Stream, message string, calls []ToolCall, delta toolCallDelta, widgets map[string]domain.Widget) []ToolCall {
	for len(calls) <= delta.Index {
		calls = append(calls, ToolCall{ID: "call_" + api.Token()})
	}
	call := &calls[delta.Index]
	if delta.ID != "" {
		call.ID = delta.ID
	}
	call.Name += delta.Function.Name
	call.Args += delta.Function.Arguments
	// Wait for the complete name and ID before routing a voice control.
	if !call.open && call.Name != "" && strings.HasPrefix(domain.VoiceTool, call.Name) {
		_, call.held = widgets[call.Name]
		return calls
	}
	if !call.open && call.Name != "" {
		_, call.held = widgets[call.Name]
		call.open = true
		// A response runs only its first browser action, and none after the
		// questions it asks the user, and the caller sees only what runs. An
		// action called after questions their widget refuses is dropped too:
		// it was to follow the user's answers, and the user was not asked.
		call.skipped = call.Name == domain.BrowserTool && (browsing(calls, delta.Index) || asking(calls[:delta.Index]))
		if !call.skipped {
			out.callStart(call.ID, call.Name, message)
			if !call.held && call.Args != "" {
				out.callArgs(call.ID, call.Args)
			}
		}
	} else if call.open && !call.held && !call.skipped && delta.Function.Arguments != "" {
		out.callArgs(call.ID, delta.Function.Arguments)
	}
	return calls
}

// browsing reports whether a response opened a browser action that runs,
// other than its call at index.
func browsing(calls []ToolCall, index int) bool {
	for i, call := range calls {
		if i != index && call.open && !call.skipped && call.Name == domain.BrowserTool {
			return true
		}
	}
	return false
}

// asking reports whether calls open the questions widget.
func asking(calls []ToolCall) bool {
	return slices.ContainsFunc(calls, func(call ToolCall) bool {
		return call.open && call.held && call.Name == domain.QuestionsWidget
	})
}

func requested(answer string, calls []ToolCall) json.RawMessage {
	made := make([]toolCallJSON, len(calls))
	for i, call := range calls {
		made[i].ID, made[i].Type = call.ID, "function"
		made[i].Function.Name, made[i].Function.Arguments = call.Name, domain.HistoryArgs(call.Args)
	}
	message, _ := json.Marshal(outMessage{Role: "assistant", Content: quote(answer), ToolCalls: made})
	return message
}

func answered(id, content string) json.RawMessage {
	message, _ := json.Marshal(outMessage{Role: "tool", ToolCallID: id, Content: quote(content)})
	return message
}

type toolCallJSON struct {
	ID       string `json:"id"`
	Type     string `json:"type"`
	Function struct {
		Name      string `json:"name"`
		Arguments string `json:"arguments"`
	} `json:"function"`
}

type outMessage struct {
	Role       string          `json:"role"`
	Content    json.RawMessage `json:"content,omitempty"`
	Name       string          `json:"name,omitempty"`
	ToolCalls  []toolCallJSON  `json:"tool_calls,omitempty"`
	ToolCallID string          `json:"tool_call_id,omitempty"`
}

func quote(s string) json.RawMessage {
	if s == "" {
		return nil
	}
	encoded, _ := json.Marshal(s)
	return encoded
}
