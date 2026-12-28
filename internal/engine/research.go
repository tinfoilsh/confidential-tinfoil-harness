package engine

import (
	"cmp"
	"context"
	"encoding/json"
	"fmt"
	"regexp"
	"slices"
	"strings"
	"sync/atomic"
	"time"

	"github.com/tinfoilsh/confidential-tinfoil-harness/internal/api"
	"github.com/tinfoilsh/confidential-tinfoil-harness/internal/auth"
	"github.com/tinfoilsh/confidential-tinfoil-harness/internal/bunker"
	"github.com/tinfoilsh/confidential-tinfoil-harness/internal/domain"
	"github.com/tinfoilsh/confidential-tinfoil-harness/internal/inference"
	"github.com/tinfoilsh/confidential-tinfoil-harness/internal/store"
	"github.com/tinfoilsh/confidential-tinfoil-harness/internal/summarize"
)

// A research turn studies its question on the web at length before it
// answers. Its first model turn may instead ask the user what it needs to
// know with the questions widget, which ends the run, and the research starts
// once they answer. Otherwise the model plans, then searches, reads, and—on
// stored chats with a Tinfoil Bunker—analyzes archived primary sources and
// project files for as many waves as the research takes within the account's
// plan duration and turn budget. What it writes between its calls is shown as
// its thinking. When what it read outgrows the window, the harness folds it
// into notes alongside the Bunker source manifest, and the model goes on from
// them. Each completed wave of tool calls is reviewed before the model may
// conclude, and longer plan tiers enforce minimum exploration depth so the
// run does not stop prematurely. Finally, the model assembles and publishes
// its cited report (via bunker_publish_artifact or the artifact widget when
// drawn, checked against retrieved URLs, or as the reply's text). A caller
// may start one research an hour, counted from when it first searches, so a
// run that only asks questions does not count.

const (
	// researchVersion is the version of the instructions a research runs
	// under, which its reply records.
	researchVersion = 3
	// A retry of this turn writes from saved results without starting another investigation.
	missingReport = "missingReport"
	// Plan-scaled turn caps for 15m (Chat), 30m (Pro), and 60m (Ultra)
	// research sessions.
	chatResearchTurns  = 60
	proResearchTurns   = 120
	ultraResearchTurns = 240
	// reportTurns bounds the turns a non-Bunker research is offered the
	// artifact widget to write its report in; bunkerReportTurns gives a
	// Bunker-backed research room to assemble report.md on disk, repair any
	// unverified citations, export deliverables, and publish the artifact.
	reportTurns       = 2
	bunkerReportTurns = 8
	// maxReviewWaves caps how many completed tool waves trigger a review or
	// deepening prompt before moving to the report.
	chatMaxReviewWaves  = 4
	proMaxReviewWaves   = 8
	ultraMaxReviewWaves = 12
	// softWrapUpPercent triggers a one-time wrap-up reminder near the end of
	// the exploration budget so the model verifies open claims before writing.
	softWrapUpPercent = 85
)

const (
	// researchInstructions close a research's system prompt in place of
	// the web search instructions.
	researchInstructions = "You are carrying out a deep research for the user with the web_search, web_fetch, and research_subtopics tools, and will write a comprehensive cited report once the investigation is complete. Research thoroughly and never stop at a shallow first pass: decompose the request into all sub-questions that need answering, delegate independent angles or entities in parallel with research_subtopics when covering multiple sub-questions, search each angle with multiple differently worded queries, and read authoritative pages in full with web_fetch rather than relying on short search snippets—preferring primary sources such as official documents, filings, papers, specifications, datasets, and first-hand reporting over secondary summaries. Call several tools in parallel when their queries do not depend on each other. Follow promising leads across multiple waves, verify key factual and quantitative claims against at least two independent primary sources, actively search for disconfirming evidence and edge cases, and note where sources disagree or are out of date. What you write between your tool calls is shown to the user as your thinking, not as your answer: keep it to concise notes on what you established and what you will investigate next. Do not stop calling tools until every part of the question is deeply verified against primary sources or further searching cannot improve the answer; you will then be asked to write the report. " + ToolOutputWarning
	// researchOpening starts a research that may not ask the user anything.
	researchOpening = "Start by writing a short plan of what to find out, stating any assumption you make about what the user wants, then begin searching."
	// researchOpeningAsks starts a research that may first ask the user
	// what it needs to know.
	researchOpeningAsks = "First decide whether the request says enough to research it well. If its scope, purpose or constraints are unclear in a way that would change what you research, call " + domain.QuestionsWidget + " with at most three short questions and call nothing else: the research starts once the user answers them. Otherwise, start by writing a short plan of what to find out, then begin searching."
	// researchBegin follows a first turn that searched nothing.
	researchBegin = "Begin the research now with the web_search and web_fetch tools."
	// researchTruncatedContinue recovers when a turn hit max_tokens before
	// finishing its reasoning or tool calls, so the run does not treat the
	// cutoff as voluntary completion.
	researchTruncatedContinue = "Your previous turn reached the output token limit before completing its tool calls. Keep intermediate notes brief and call your next research tools directly now."
	// researchDeepen pushes another exploration wave when the model pauses
	// early with substantial session budget remaining.
	researchDeepen = "You still have %s remaining in this %s deep research session (%d searches, %d full pages fetched so far). Do not conclude prematurely: read primary sources in full with web_fetch rather than relying on snippets alone, verify load-bearing numbers and claims across independent sources, investigate counter-evidence and unexplored sub-questions from your plan, and use remote_bash when calculations or cross-referencing archived sources in " + bunker.SandboxSourcesDir + " will sharpen your findings. Call your next tools now; only answer without tools if every angle is already verified against primary sources and no further lookup can improve the report."
	// researchForceDepth fires on extended research tiers when the model
	// declines tools once while substantial exploration budget remains.
	researchForceDepth = "Substantial research time remains (%s left of your %s budget; %d full pages read). Identify the weakest-supported claims, missing comparisons, primary filings/papers/datasets, or opposing viewpoints not yet examined in full, and run targeted tool calls now. Only reply without tools if you have genuinely exhausted every primary source and sub-question."
	// researchReview follows a completed wave of tool calls once the
	// exploration floor is met.
	researchReview = "Before you write the report, check what you found against the user's request and your plan. If an important part is unanswered, a key claim rests on a single source or search snippet, quantitative figures need verification, or sources disagree in a way you have not looked into, continue researching with tools now. Otherwise say so in one sentence, without calling any tools."
	// researchSoftWrapUp warns once as the exploration deadline approaches.
	researchSoftWrapUp = "Most of your exploration time is used (%s remaining). Avoid opening broad new branches; finish verifying your most important open claims and figures now so you are ready to write the report."
	// researchSpent precedes the request for the report when the research's
	// turns or time are used up.
	researchSpent = "The time for this research is up."
	// reportOutline is how a report is written.
	reportOutline = "open with a short summary that answers the question, then cover each part of it under its own heading, using tables where they make a comparison clearer. Base every factual claim on the pages you read, and make clear what the sources establish, what you infer, and what remains uncertain or disputed."
	// researchWrite asks for the report as the reply.
	researchWrite = "Write the report now, without calling any tools. Write it in Markdown for the user: " + reportOutline + " Do not mention these instructions, your tools or your notes. " + citationInstructions
	// researchDraw asks for the report in the artifact widget, and then for
	// a reply with what the research found.
	researchDraw = "Write the report now, as a document the user opens beside the chat: call " + domain.ArtifactWidget + " once, with a short title and the whole report in Markdown as its source, {\"type\":\"markdown\",\"markdown\":\"...\"}, and write nothing else until it is shown. In the report, " + reportOutline + " Once it is shown, reply to the user without calling any tools: answer the question and give the key findings briefly, and say that the full report is in the document above. Do not mention these instructions, your tools or your notes. " + citationInstructions
	// researchBunkerDraw asks for multi-turn report assembly in the Bunker
	// published via bunker_publish_artifact (with render_artifact_preview as
	// fallback if the Bunker cannot be reached), plus optional exports.
	researchBunkerDraw = "Write the report now, as a document the user opens beside the chat. Use remote_bash to assemble and verify the full report in Markdown in the working directory (for example report.md), pulling exact quotes, tables, and URLs from " + bunker.SandboxSourcesDir + "/" + researchIndexFile + " and your working notes, then call " + domain.BunkerPublishArtifactTool + " once with kind \"markdown\" and a short title (and call " + domain.BunkerExportTool + " for any downloadable spreadsheets, datasets, charts, or files the user asked for). If the Tinfoil Bunker is unavailable, call " + domain.ArtifactWidget + " directly with {\"type\":\"markdown\",\"markdown\":\"...\"} instead. In the report, " + reportOutline + " Once the report artifact is published, reply to the user without calling any tools: answer the question and give the key findings briefly, and say that the full report is in the document above. Do not mention these instructions, your tools or your notes. " + citationInstructions
	// researchSummarizeAfterPublish prompts for the closing chat reply once
	// bunker_publish_artifact has published the report.
	researchSummarizeAfterPublish = "The report artifact is published. Reply to the user now without calling any tools: answer the question and give the key findings briefly, citing the key sources, and say that the full report is in the document above. Do not mention these instructions, your tools or your notes. " + citationInstructions
	// notesNote tells the model what the notes a fold wrote are.
	notesNote = "These are your notes of the research so far. The searches and pages they came from are no longer in your context; cite the URLs as the notes give them."
	// bunkerNotesNote tells the model that verbatim raw sources remain on disk.
	bunkerNotesNote = "Every fetched search result and full page remains available verbatim in the Tinfoil Bunker under " + bunker.SandboxSourcesDir + " (indexed in " + bunker.SandboxSourcesDir + "/" + researchIndexFile + "); use remote_bash with rg, jq, or Python whenever you need exact quotes, numbers, or tables from earlier waves."
)

// notesTags are the tags a research's notes are wrapped in, which their own
// text cannot close.
var notesTags = regexp.MustCompile(`(?i)<(/?research_notes)`)

// researching is what a research holds between its model turns: the notes
// a fold wrote of what it read, the Bunker source vault when present, the
// model's turns and what its calls returned since, and what the harness tells
// the model before its next turn.
type researching struct {
	req       *Request
	vault     *researchVault
	notes     string
	exchange  []json.RawMessage
	pending   string
	telemetry string
}

// conversation is the next turn's prompt: the system prompt and the chat,
// the notes with the reminder that closes the chat, and the exchange since
// them. The harness's instruction follows the exchange, or shares the
// reminder's turn while the exchange is empty, so no two of its messages
// follow each other.
func (s *researching) conversation() []json.RawMessage {
	prompt := promptOf(s.req, s.req.webSearch)
	added := ""
	if s.notes != "" {
		noteHeader := notesNote
		if manifest := s.vault.manifest(); manifest != "" {
			noteHeader += " " + bunkerNotesNote + "\n\n" + notesTags.ReplaceAllString(manifest, "&lt;$1")
		}
		added += "\n\n<research_notes>\n" + noteHeader + "\n\n" + notesTags.ReplaceAllString(s.notes, "&lt;$1") + "\n</research_notes>"
	}
	switch {
	case s.telemetry != "" && s.pending != "" && len(s.exchange) == 0:
		added += "\n\n" + reminded(joinReminders(s.telemetry, s.pending))
	case s.telemetry != "":
		added += "\n\n" + reminded(s.telemetry)
	case s.pending != "" && len(s.exchange) == 0:
		added += "\n\n" + reminded(s.pending)
	}
	if added != "" {
		last := len(prompt) - 1
		reminder := api.Obj(api.Parsed(prompt[last]))
		reminder["content"] = api.Str(reminder["content"]) + added
		prompt[last] = api.Raw(reminder)
	}
	conversation := append(prompt, s.exchange...)
	if s.pending != "" && len(s.exchange) > 0 {
		conversation = append(conversation, instructed(s.pending))
	}
	return conversation
}

func joinReminders(parts ...string) string {
	var nonEmpty []string
	for _, p := range parts {
		if p = strings.TrimSpace(p); p != "" {
			nonEmpty = append(nonEmpty, p)
		}
	}
	return strings.Join(nonEmpty, "\n")
}

// answered adds a model turn to the exchange, after the instruction it
// answered. Ephemeral telemetry stays out of the stored exchange so long
// multi-wave runs fit within the window without breaking prompt caching.
func (s *researching) answered(messages ...json.RawMessage) {
	if s.pending != "" && len(s.exchange) > 0 {
		s.exchange = append(s.exchange, instructed(s.pending))
	}
	s.pending = ""
	s.telemetry = ""
	s.exchange = append(s.exchange, messages...)
}

func reminded(text string) string { return "<system-reminder>" + text + "</system-reminder>" }

// instructed is the harness's instruction as a message of its own.
func instructed(text string) json.RawMessage {
	return api.Raw(api.Object{"role": "user", "content": reminded(text)})
}

func (eng *Engine) maxResearchTurns(exploration time.Duration) int {
	if eng != nil && eng.ResearchTurns > 0 {
		return eng.ResearchTurns
	}
	switch {
	case exploration > ProResearchTime:
		return ultraResearchTurns
	case exploration > DefaultResearchTime:
		return proResearchTurns
	default:
		return chatResearchTurns
	}
}

func maxReviewWavesFor(exploration time.Duration) int {
	switch {
	case exploration > ProResearchTime:
		return ultraMaxReviewWaves
	case exploration > DefaultResearchTime:
		return proMaxReviewWaves
	default:
		return chatMaxReviewWaves
	}
}

func (eng *Engine) minExplorationDuration(exploration time.Duration) time.Duration {
	if eng != nil && eng.ResearchMinExploration > 0 {
		return eng.ResearchMinExploration
	}
	if exploration >= ProResearchTime {
		return exploration / 2
	}
	return 0
}

func formatResearchMinutes(d time.Duration) string {
	if d <= 0 {
		return "under 1 minute"
	}
	if d < time.Minute {
		secs := max(1, int(d.Round(time.Second)/time.Second))
		return inWords(time.Duration(secs) * time.Second)
	}
	mins := max(1, int((d+30*time.Second)/time.Minute))
	return inWords(time.Duration(mins) * time.Minute)
}

func explorationToolDefs(set *Toolset, extra []json.RawMessage) (json.RawMessage, error) {
	var defs []json.RawMessage
	if set.search != nil {
		defs = append(defs, set.search.defs...)
		if set.bunker != nil {
			if dl := set.search.defsByName[domain.WebDownloadTool]; len(dl) > 0 {
				defs = append(defs, dl)
			}
		}
		defs = append(defs, researchSubtopicsDeclaration)
	}
	defs = append(defs, extra...)
	if set.bunker != nil {
		defs = append(defs, remoteBashDeclaration, bunkerExportDeclaration)
		if set.vision {
			defs = append(defs, bunkerViewImageDeclaration)
		}
	}
	if len(defs) == 0 {
		return nil, nil
	}
	return json.Marshal(defs)
}

func reportToolDefs(set *Toolset, artifact *domain.Widget) (json.RawMessage, error) {
	if artifact == nil {
		return nil, nil
	}
	if set.bunker == nil {
		return api.Raw([]json.RawMessage{artifact.Declaration()}), nil
	}
	defs := []json.RawMessage{remoteBashDeclaration, bunkerExportDeclaration}
	if set.vision {
		defs = append(defs, bunkerViewImageDeclaration)
	}
	if set.artifacts != nil {
		defs = append(defs, bunkerPublishArtifactDeclaration)
	}
	defs = append(defs, artifact.Declaration())
	return json.Marshal(defs)
}

func (eng *Engine) verifiedResearchURLs(out *Stream, req *Request) map[string]bool {
	out.mu.Lock()
	liveSources := slices.Clone(out.sources)
	out.mu.Unlock()
	all := append(liveSources, threadSources(req.messages)...)
	verified := make(map[string]bool, len(all))
	for _, src := range all {
		if key := normalizeURL(src.url); key != "" {
			verified[key] = true
		}
	}
	return verified
}

func (eng *Engine) research(ctx context.Context, r *Run, req *Request, m *inference.Model) error {
	defer r.steerer.close()
	out := r.out
	c := newRunCaller(ctx, req)
	set, err := openTools(c.ctx, req, m.Name, out.progress)
	if err != nil {
		return fmt.Errorf("tools: %w", err)
	}
	defer set.close()

	set.Widgets, set.Local, set.artifacts = map[string]domain.Widget{}, eng.widgetResult, req.artifacts
	set.vision = req.vision
	set.bunker = req.bunker
	var vault *researchVault
	if req.bunker != nil {
		vault = newResearchVault(eng.now)
		req.bunker.vault = vault
		req.bunker.bindRunContext(c.ctx)
		set.vault = vault
	}
	set.verifyCitations = func(kind, content string) error {
		if kind != "markdown" {
			return nil
		}
		bad := unverifiedMarkdownURLs(content, eng.verifiedResearchURLs(out, req))
		if len(bad) == 0 {
			return nil
		}
		shown := bad[:min(len(bad), maxUnverifiedURLsShown)]
		return fmt.Errorf("the report cites URLs that were not retrieved during this research: %s. Replace them with exact URLs from your retrieved sources or remove the unverified links, then publish again", strings.Join(shown, ", "))
	}

	// The artifact is drawn only once the report is asked for.
	var asking []json.RawMessage
	var artifact *domain.Widget
	for _, w := range req.widgets {
		if w.Name == domain.ArtifactWidget {
			artifact = &w
			continue
		}
		set.Widgets[w.Name] = w
		asking = append(asking, w.Declaration())
	}
	opening, err := explorationToolDefs(set, asking)
	if err != nil {
		return fmt.Errorf("tools: %w", err)
	}
	search, err := explorationToolDefs(set, nil)
	if err != nil {
		return fmt.Errorf("tools: %w", err)
	}
	report := researchWrite
	maxReportDrafts := reportTurns
	if artifact != nil {
		if req.bunker != nil && req.artifacts != nil {
			report = researchBunkerDraw
			maxReportDrafts = bunkerReportTurns
		} else {
			report = researchDraw
		}
	}
	drawing, err := reportToolDefs(set, artifact)
	if err != nil {
		return fmt.Errorf("tools: %w", err)
	}
	if _, err := eng.openingPrompt(c.ctx, r, req, opening); err != nil {
		return err
	}

	exploration := cmp.Or(req.researchDuration, eng.ResearchTime, DefaultResearchTime)
	maxTurns := eng.maxResearchTurns(exploration)
	maxReviews := maxReviewWavesFor(exploration)
	minExploration := eng.minExplorationDuration(exploration)

	s := &researching{req: req, vault: vault, pending: researchOpening}
	if _, asks := set.Widgets[domain.QuestionsWidget]; asks {
		s.pending = researchOpeningAsks
	}

	startedAt := eng.now()
	deadline := startedAt.Add(exploration)
	softWrapAt := startedAt.Add(exploration * softWrapUpPercent / 100)

	urged, wrapReminded, writing := false, false, false
	if r.turn.reportOnly {
		reply := r.row.Messages[len(r.row.Messages)-1]
		// A rejected draft or an unexecuted call must not read back as "executed".
		reply.Timeline = slices.DeleteFunc(slices.Clone(reply.Timeline), func(b domain.Block) bool {
			return b.Type == "tool_call" && (b.Name == domain.ArtifactWidget || len(b.Result) == 0 || string(b.Result) == "null")
		})
		s.exchange = RenderMessage(&reply, false, req.policy, req.loc, nil)
		s.pending = researchWrite
		writing, r.researched = true, true
	}
	drafts, reviewWaves, idleSinceTools, forcedDeepenings := 0, 0, 0, 0
	toolWaves, criticRounds, lastCritiquedWave := 0, 0, -1
	var searchesRun, fetchesRun atomic.Int64
	set.researchSubtopics = func(callCtx context.Context, stream *Stream, call ToolCall) json.RawMessage {
		rem := max(time.Duration(0), deadline.Sub(eng.now()))
		msg, subSearches, subPages := callResearchSubtopics(callCtx, eng, stream, req, m, vault, call, rem)
		searchesRun.Add(int64(subSearches))
		fetchesRun.Add(int64(subPages))
		return msg
	}

	defer out.muse(false)
	for turn := 1; ; turn++ {
		if !writing {
			if notes := r.steerer.drain(); len(notes) > 0 {
				s.pending = joinReminders(s.pending, applySteeringNotes(out, notes, true))
				idleSinceTools = 0
				lastCritiquedWave = -1
			}
		}
		tools := search
		switch {
		case writing && artifact != nil && !r.reportDrawn && drafts < maxReportDrafts:
			set.Widgets[artifact.Name] = *artifact
			set.artifactTools = req.bunker != nil && req.artifacts != nil
			tools = drawing
			drafts++
		case writing:
			set.artifactTools = false
			tools = nil
		case turn == 1:
			tools = opening
		}

		now := eng.now()
		if !writing && r.researched {
			remaining := max(time.Duration(0), deadline.Sub(now))
			elapsed := max(time.Duration(0), now.Sub(startedAt))
			telemetry := fmt.Sprintf("Research session budget: %s | Elapsed: %s (%s remaining) | Turn %d of %d | Searches: %d, full pages fetched: %d.",
				formatResearchMinutes(exploration), formatResearchMinutes(elapsed), formatResearchMinutes(remaining), turn, maxTurns, searchesRun.Load(), fetchesRun.Load())
			if !wrapReminded && (!now.Before(softWrapAt) || (maxTurns >= 12 && turn >= maxTurns-4)) && now.Before(deadline) {
				wrapReminded = true
				telemetry += "\n" + fmt.Sprintf(researchSoftWrapUp, formatResearchMinutes(remaining))
			}
			s.telemetry = telemetry
		}

		if err := eng.makeRoom(c, s, tools); err != nil {
			return err
		}
		payload, err := body(req, s.conversation(), tools)
		if err != nil {
			return err
		}
		out.muse(!writing)
		calls, answer, err := eng.ask(c, out, m, payload, set)
		if err != nil {
			return err
		}
		if writing {
			switch {
			case len(calls) == 0:
				req.bunker.flushVault(c.ctx)
				if !r.reportDrawn && strings.TrimSpace(answer) == "" {
					return errEmptyReply
				}
				return nil
			case tools == nil:
				return api.Err(502, "MAX_TURNS", "The model called tools instead of writing its report")
			}
			if req.bunker != nil {
				s.exchange = clearEphemeralImages(s.exchange)
			}
			s.answered(append([]json.RawMessage{replied(out, req, answer, calls)}, execute(c.ctx, out, set, calls)...)...)
			r.reportDrawn = r.reportDrawn || slices.ContainsFunc(calls, func(call ToolCall) bool {
				if call.Name == bunkerPublishArtifactTool {
					return set.wasPublished(call.ID)
				}
				return artifact != nil && call.Name == artifact.Name && domain.WidgetFailure(*artifact, call.Args) == nil && !set.wasRefused(call.ID)
			})
			if r.reportDrawn && req.bunker != nil {
				s.pending = researchSummarizeAfterPublish
			} else if !r.reportDrawn && drafts == maxReportDrafts {
				// A report the artifact never showed is written as the reply.
				s.pending = researchWrite
			}
			continue
		}

		// Only the report ends the reply: a research turn cut off at the end
		// of the output window continues researching rather than stopping early.
		out.mu.Lock()
		wasTruncated := out.truncated
		out.truncated = false
		out.mu.Unlock()

		if _, asks := set.Widgets[domain.QuestionsWidget]; asks && slices.ContainsFunc(calls, func(call ToolCall) bool { return call.Name == domain.QuestionsWidget }) {
			execute(c.ctx, out, set, calls)
			return nil
		}
		delete(set.Widgets, domain.QuestionsWidget)

		if len(calls) == 0 {
			s.answered(api.Raw(api.Object{"role": "assistant", "content": answer}))
			now = eng.now()
			elapsed := max(time.Duration(0), now.Sub(startedAt))
			remaining := max(time.Duration(0), deadline.Sub(now))
			budgetRemains := turn < maxTurns && now.Before(deadline)
			if budgetRemains {
				if notes := r.steerer.drain(); len(notes) > 0 {
					s.pending = applySteeringNotes(out, notes, true)
					idleSinceTools = 0
					lastCritiquedWave = -1
					continue
				}
			}
			switch {
			case wasTruncated && budgetRemains:
				s.pending = researchTruncatedContinue
			case !r.researched && !urged:
				urged, s.pending = true, researchBegin
			case r.researched && budgetRemains && idleSinceTools == 0 && reviewWaves < maxReviews:
				idleSinceTools++
				reviewWaves++
				if elapsed < exploration/2 {
					s.pending = fmt.Sprintf(researchDeepen, formatResearchMinutes(remaining), formatResearchMinutes(exploration), searchesRun.Load(), fetchesRun.Load())
				} else {
					s.pending = researchReview
				}
			case r.researched && budgetRemains && minExploration > 0 && elapsed < minExploration && idleSinceTools == 1 && forcedDeepenings < maxReviews:
				idleSinceTools++
				forcedDeepenings++
				s.pending = fmt.Sprintf(researchForceDepth, formatResearchMinutes(remaining), formatResearchMinutes(exploration), fetchesRun.Load())
			case r.researched && budgetRemains && criticRounds < maxReviews && lastCritiquedWave != toolWaves && eng.Summaries.Ready(summarize.ResearchCritic):
				lastCritiquedWave = toolWaves
				approved, critique, ok := eng.critiqueResearch(c.ctx, req, s, r.steerer)
				if ok && !approved {
					criticRounds++
					idleSinceTools++
					s.pending = formatCritiqueInstruction(critique)
					continue
				}
				if notes, closed := r.steerer.closeIfEmpty(); !closed {
					s.pending = applySteeringNotes(out, notes, true)
					idleSinceTools = 0
					lastCritiquedWave = -1
					continue
				}
				req.bunker.flushVault(c.ctx)
				writing, s.pending = true, report
			default:
				if budgetRemains {
					if notes, closed := r.steerer.closeIfEmpty(); !closed {
						s.pending = applySteeringNotes(out, notes, true)
						idleSinceTools = 0
						lastCritiquedWave = -1
						continue
					}
				} else if late := r.steerer.closeAndDrain(); len(late) > 0 {
					report = applySteeringNotes(out, late, true) + "\n\n" + report
				} else {
					r.steerer.close()
				}
				req.bunker.flushVault(c.ctx)
				writing, s.pending = true, report
			}
			continue
		}

		if !r.researched {
			if err := eng.startResearch(c.ctx, r); err != nil {
				return err
			}
			r.researched = true
			startedAt = eng.now()
			deadline = startedAt.Add(exploration)
			softWrapAt = startedAt.Add(exploration * softWrapUpPercent / 100)
			req.bunker.prewarm()
		}
		idleSinceTools = 0
		toolWaves++
		for _, call := range calls {
			switch call.Name {
			case "web_search":
				searchesRun.Add(1)
			case "web_fetch", domain.WebDownloadTool:
				fetchesRun.Add(1)
			}
		}
		if req.bunker != nil {
			s.exchange = clearEphemeralImages(s.exchange)
		}
		s.answered(append([]json.RawMessage{replied(out, req, answer, calls)}, execute(c.ctx, out, set, calls)...)...)
		if turn >= maxTurns || !eng.now().Before(deadline) {
			nextReport := researchSpent + " " + report
			if late := r.steerer.closeAndDrain(); len(late) > 0 {
				nextReport = applySteeringNotes(out, late, true) + "\n\n" + nextReport
			}
			req.bunker.flushVault(c.ctx)
			writing, s.pending = true, nextReport
		}
	}
}

// makeRoom makes the next turn of a research fit the window: it folds what
// the research read into its notes, or clears the results the model already
// answered when no notes can be written, and then compacts the chat before
// the research, once a run, when that is not enough.
func (eng *Engine) makeRoom(c *runCaller, s *researching, tools json.RawMessage) error {
	if fits(s.req, s.conversation(), tools) {
		return nil
	}
	if len(s.exchange) > 0 {
		notes, err := eng.fold(c.ctx, s.notes, s.exchange)
		switch {
		case err == nil:
			s.notes, s.exchange = notes, nil
		case c.ctx.Err() != nil:
			return c.ctx.Err()
		default:
			clearAnswered(s.exchange)
		}
		if fits(s.req, s.conversation(), tools) {
			return nil
		}
	}
	prompt := promptOf(s.req, s.req.webSearch)
	conversation := s.conversation()
	reserved := fixedCost(s.req, s.req.webSearch, tools) + s.req.tokensOf(conversation[len(prompt):]) + s.req.messageTokens(conversation[len(prompt)-1]) - s.req.messageTokens(prompt[len(prompt)-1])
	if err := compactHistory(c.ctx, s.req, reserved); err != nil {
		return err
	}
	if !fits(s.req, s.conversation(), tools) {
		return errExchangeTooLarge()
	}
	return nil
}

// fold writes what a research read since its notes into them.
func (eng *Engine) fold(ctx context.Context, notes string, exchange []json.RawMessage) (string, error) {
	if !eng.Summaries.Ready(summarize.ResearchNotes) {
		return "", summarize.ErrUnavailable
	}
	result, err := eng.Summaries.Summarize(ctx, summarize.ResearchNotes, summarize.Input{Earlier: notes, Documents: readings(exchange)})
	return result.Text, err
}

var critiqueTags = regexp.MustCompile(`(?i)<(/?research_critique)`)

func formatCritiqueInstruction(critique string) string {
	safe := critiqueTags.ReplaceAllString(strings.TrimSpace(critique), "&lt;$1")
	return "An independent review of your research found gaps that must be addressed before writing the report:\n\n<research_critique>\n" + safe + "\n</research_critique>\n\nCarry out the required next steps with your research tools now. Only reply without tools if none of those checks can yield new evidence."
}

func researchQuestionPrompt(req *Request, steerer *researchSteerer) string {
	messages := req.messages
	q := lastQuestion(messages)
	if q < 0 {
		return ""
	}
	var parts []string
	for i := q; i >= 0; i-- {
		if messages[i].Role == "user" {
			rendered := strings.TrimSpace(flattenContent(userContent(&messages[i], i, false, req.loc, nil)))
			if rendered != "" {
				parts = append([]string{rendered}, parts...)
			}
			if messages[i].Research != nil && i < q {
				break
			}
			if len(messages[i].Answers) == 0 {
				break
			}
		}
	}
	if notes := steerer.all(); len(notes) > 0 {
		parts = append(parts, "Live steering instructions from the user:\n- "+strings.Join(notes, "\n- "))
	}
	return strings.Join(parts, "\n\n")
}

func criticVerdict(text string) (approved bool, ok bool) {
	_, after, found := strings.Cut(text, "## Verdict")
	if !found {
		return false, false
	}
	if next := strings.Index(after, "\n## "); next >= 0 {
		after = after[:next]
	}
	trimmed := strings.TrimLeft(strings.TrimSpace(after), "*_`- \t>")
	upper := strings.ToUpper(trimmed)
	switch {
	case strings.HasPrefix(upper, "PASS"):
		return true, true
	case strings.HasPrefix(upper, "CONTINUE"):
		return false, true
	default:
		return false, false
	}
}

func (eng *Engine) critiqueResearch(ctx context.Context, req *Request, s *researching, steerer *researchSteerer) (approved bool, critique string, ok bool) {
	if !eng.Summaries.Ready(summarize.ResearchCritic) {
		return false, "", false
	}
	var docs []summarize.Document
	if q := researchQuestionPrompt(req, steerer); q != "" {
		docs = append(docs, summarize.Document{Kind: "request", Text: q})
	}
	if manifest := s.vault.manifest(); manifest != "" {
		docs = append(docs, summarize.Document{Kind: "sources", Text: manifest})
	}
	docs = append(docs, readings(s.exchange)...)
	if len(docs) == 0 && strings.TrimSpace(s.notes) == "" {
		return false, "", false
	}
	res, err := eng.Summaries.Summarize(ctx, summarize.ResearchCritic, summarize.Input{Earlier: s.notes, Documents: docs})
	if err != nil {
		return false, "", false
	}
	approved, valid := criticVerdict(res.Text)
	if !valid {
		return false, "", false
	}
	return approved, res.Text, true
}

// readings are what a fold reads of a research's exchange: what the model
// wrote between its calls, and what each of its searches, page reads and
// Bunker commands returned, as the model read it. The harness's instructions
// are left out, and so is a result already cleared.
func readings(exchange []json.RawMessage) []summarize.Document {
	called := map[string]toolCallJSON{}
	var docs []summarize.Document
	for _, raw := range exchange {
		var m struct {
			Role       string         `json:"role"`
			Content    string         `json:"content"`
			ToolCalls  []toolCallJSON `json:"tool_calls"`
			ToolCallID string         `json:"tool_call_id"`
		}
		if json.Unmarshal(raw, &m) != nil {
			continue
		}
		switch m.Role {
		case "assistant":
			if text := strings.TrimSpace(m.Content); text != "" {
				docs = append(docs, summarize.Document{Kind: "note", Text: text})
			}
			for _, call := range m.ToolCalls {
				called[call.ID] = call
			}
		case "tool":
			if m.Content == ClearedResult {
				continue
			}
			call := called[m.ToolCallID]
			attrs := []summarize.Attr{{Name: "tool", Value: call.Function.Name}}
			if display := domain.SearchDisplay(call.Function.Name, call.Function.Arguments, nil); display != nil {
				if display.Query != "" {
					attrs = append(attrs, summarize.Attr{Name: "query", Value: display.Query})
				}
				if display.URL != "" {
					attrs = append(attrs, summarize.Attr{Name: "url", Value: display.URL})
				}
			} else if domain.IsBunkerTool(call.Function.Name) {
				var args struct {
					Summary string `json:"summary"`
				}
				if json.Unmarshal([]byte(call.Function.Arguments), &args) == nil && strings.TrimSpace(args.Summary) != "" {
					attrs = append(attrs, summarize.Attr{Name: "summary", Value: strings.TrimSpace(args.Summary)})
				}
			}
			docs = append(docs, summarize.Document{Kind: "result", Attrs: attrs, Text: m.Content})
		}
	}
	return docs
}

// asksFirst reports whether a research of a chat's last question may first
// ask the user what it needs to know: not when the question answers
// questions, nor when the reply before it asked some.
func asksFirst(messages []domain.Message) bool {
	question := lastQuestion(messages)
	if question < 0 || len(messages[question].Answers) > 0 {
		return false
	}
	for i := question - 1; i >= 0 && messages[i].Role != "user"; i-- {
		if slices.ContainsFunc(messages[i].Timeline, isQuestions) {
			return false
		}
	}
	return true
}

func isQuestions(b domain.Block) bool {
	return b.Type == "tool_call" && b.Name == domain.QuestionsWidget
}

// reportBlock reports whether a block of a research's reply is part of its
// report, which the model reads back: its text, and the artifact it may have
// written the report in.
func reportBlock(b domain.Block) bool {
	return b.Type == "content" || b.Type == "tool_call" && b.Name == domain.ArtifactWidget
}

// answersAnew are the turns, as carried out, that answer a question anew,
// which a research may answer. A continuation goes on with the reply it
// extends.
var answersAnew = []string{"send", "edit", "regenerate", "answer"}

// markResearch marks the question a turn answers as one that asks for deep
// research: when the turn asks for it, and when the question follows the
// questions a research asked first, which answering them continues. An edit,
// regeneration or retry of a marked question researches it again.
func markResearch(t *domain.Thread, turn *TurnRequest) {
	question := lastQuestion(t.Messages)
	if !slices.Contains(answersAnew, turn.Kind) || question < 0 {
		return
	}
	if turn.Options.Research || turn.Kind == "send" && askedFirst(t.Messages[:question]) {
		t.Messages[question].Research = &domain.Research{Version: researchVersion}
	}
}

// researches reports whether a turn of a chat researches: whether it answers
// anew a question that asks for deep research.
func researches(t *domain.Thread, kind string) bool {
	question := lastQuestion(t.Messages)
	return slices.Contains(answersAnew, kind) && question >= 0 && t.Messages[question].Research != nil
}

// askedFirst reports whether messages end with the questions a research
// asked first: a reply to a question that asks for deep research, which
// called the questions widget and wrote no report.
func askedFirst(messages []domain.Message) bool {
	question := lastQuestion(messages)
	if question < 0 || messages[question].Research == nil {
		return false
	}
	return slices.ContainsFunc(messages[question+1:], func(m domain.Message) bool {
		return m.Role == "assistant" && m.Research == nil && slices.ContainsFunc(m.Timeline, isQuestions)
	})
}

// errResearchUnavailable refuses a research to a caller without a
// subscription.
func errResearchUnavailable() error {
	return api.Err(403, "TOOL_UNAVAILABLE", "Deep research is offered with a subscription").WithAction(api.ActionStop)
}

// allowResearch refuses a research turn its caller may not start now: one
// from a caller without a subscription, or within an hour of when their last
// research started. It returns the plan's exploration duration and counts
// nothing; startResearch does.
func (eng *Engine) allowResearch(ctx context.Context, r *Run, p *auth.Principal, research bool) (time.Duration, error) {
	if !research {
		return 0, nil
	}
	if p.Anonymous || !r.credential.FirstParty {
		return 0, errResearchUnavailable()
	}
	if r.Thread.local || r.Thread.keyless {
		return 0, api.Err(403, "TOOL_UNAVAILABLE", "Deep research requires cloud sync").WithAction(api.ActionStop)
	}
	allowance, err := eng.Store.Controlplane.ResearchAllowance(ctx, store.CallerOf(p))
	if err != nil {
		return 0, store.FromControlplane(err)
	}
	if !allowance.Available {
		return 0, store.ResearchLimit(allowance.ResetsAt, allowance.RetryAfterSeconds)
	}
	if allowance.DurationSeconds > 0 {
		maxSeconds := int(MaxResearchTime / time.Second)
		return time.Duration(min(allowance.DurationSeconds, maxSeconds)) * time.Second, nil
	}
	if eng.ResearchTime > 0 {
		return min(eng.ResearchTime, MaxResearchTime), nil
	}
	return DefaultResearchTime, nil
}

// startResearch counts a run's research as its caller's for the hour.
func (eng *Engine) startResearch(ctx context.Context, r *Run) error {
	eng.Live.mu.Lock()
	caller := store.CallerOf(r.Principal)
	eng.Live.mu.Unlock()
	if err := eng.Store.Controlplane.StartResearch(ctx, caller); err != nil {
		return store.FromControlplane(err)
	}
	return nil
}
