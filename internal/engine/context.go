package engine

import (
	"cmp"
	"context"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"math"
	"regexp"
	"slices"
	"strconv"
	"strings"
	"sync"
	"time"

	"github.com/tinfoilsh/confidential-tinfoil-harness/internal/api"
	"github.com/tinfoilsh/confidential-tinfoil-harness/internal/auth"
	"github.com/tinfoilsh/confidential-tinfoil-harness/internal/domain"
	"github.com/tinfoilsh/confidential-tinfoil-harness/internal/inference"
	"github.com/tinfoilsh/confidential-tinfoil-harness/internal/store"
	"github.com/tinfoilsh/confidential-tinfoil-harness/internal/summarize"
	"golang.org/x/text/language"
	"golang.org/x/text/language/display"
)

type Request struct {
	browser                    *browserSession
	compact                    func(context.Context, int) error // compacts the chat, once, when its prompt would not fit
	params                     api.Object
	System, widgetHint, policy string
	window                     int
	freeChat                   bool
	Groups                     [][]json.RawMessage
	costs                      []int // each group's tokens, counted once a turn
	// The tokens of each text and model message the turn has counted, by its
	// exact bytes, so that budgeting the same history again counts nothing
	// twice. They are kept only as long as the turn's request.
	countMu                     sync.Mutex
	countedText, countedMessage map[string]int
	reminder                    json.RawMessage
	threadID                    string
	conversation                string // the chat the run is classified under: an ask's source thread
	usageID                     string // the run's id in usage reports
	model                       string
	cacheScope                  string            // partitions the enclave's prompt cache per caller; a namespace, not a credential
	widgets                     []domain.Widget   // what the caller draws: advertised, never dialled
	rendered                    []json.RawMessage // their declarations
	definitions                 json.RawMessage   // tools offered in the opening prompt
	toolsPending                bool              // the opening prompt still needs its run's tool declarations
	voice                       *domain.Voice     // the voice a spoken reply is read with, which its model may change
	webSearch, piiCheck         bool
	injectionCheck              bool
	webFetchMaxChars            int
	searchBilled                bool // the caller pays for the run's web search, as an API request's caller does
	research                    bool // the turn researches its question on the web before it answers
	researchDuration            time.Duration
	startedAt                   time.Time // when the run's timeout budget began
	// apps are the user's connectors the run offers the tools of, and
	// appsHint what the system prompt says of those it opened.
	apps     *runApps
	appsHint string
	// Groups are the history the model reads: each message after the chat's
	// latest compaction marker, the first carrying the marker's summary.
	// history is every message but the markers, as the safeguards classify
	// the chat. Both are read from messages, the chat as the prompt reads it.
	history  [][]json.RawMessage
	messages []domain.Message
	vision   bool
	loc      *time.Location
	// speakers has each spoken question name who said its parts: the chat
	// holds the words of several people a voice session told apart.
	speakers bool
	// The reminder closing the prompt gives the clock, then how much of the
	// budget the prompt fills, and whether a full chat is compacted, then
	// the turn's instruction.
	clock, instruction string
	compacts           bool
	usage              *domain.ContextUsage // what the prompt fills, as the reminder and the chat state it

	// artifacts are the caller's artifacts, which a run of a stored chat
	// draws, finds and reads; nil for any other run. drawn is what the model
	// reads as the result of each artifact the chat's replies drew, and
	// drawnArgs compacts superseded or Bunker-staged artifact source on replay.
	artifacts *store.RunArtifacts
	drawn     map[drawing]string
	drawnArgs map[drawing]string

	// bunker is the caller's Bunker, which the run's tools reach
	// (Engine.bunkerFor); nil for a run that reaches none.
	bunker *runBunker
	// media is the image/page selection capping multimodal items for this
	// prompt, reused by compaction cost calculations; nil when all media fits.
	media *mediaSelection
	// mediaExceeded is true when explicit image uploads in the latest user
	// message alone exceed MaxRequestMediaItems.
	mediaExceeded bool
}

// cacheScope is the prompt cache a chat's turns share: the chats of one
// client, told apart by the secret it sends, or one chat alone when it sends
// none. The router salts the engine's prompt cache with this scope, so it
// must hold something besides the credential: the client's secret, or the
// chat id. Signed-out callers behind one address hold the same free key, so
// neither is the key alone.
func cacheScope(p *auth.Principal, threadID, clientSecret string) string {
	scope := p.Scope() + "\x00client:" + clientSecret
	if clientSecret == "" {
		scope = p.Scope() + "\x00thread:" + threadID
	}
	sum := sha256.Sum256([]byte("confidential-tinfoil-harness cache scope\x00" + scope))
	return hex.EncodeToString(sum[:])
}

// imageTokens is what one image costs; sizing its base64 as text fits nothing.
const imageTokens = inference.ImageTokens

// imagePartsNote introduces the parts a long image is read in, which follow it.
const imagePartsNote = "[%s: one image in %d parts, in order, each overlapping the next]"

// promptLanguage is the language a prompt names for a user who chose none.
const promptLanguage = "English"

const askInstruction = "The user highlighted a snippet from the prior conversation and wants you to elaborate on, clarify, or expand on that specific snippet. Use the prior conversation only as background context and focus your answer on the selected snippet."

func responseLanguage(profile *domain.Profile, locale string) string {
	if selected := domain.ValueOr(profile.Language, ""); selected != "" && selected != domain.DefaultLanguage {
		return selected
	}
	tags, _, err := language.ParseAcceptLanguage(locale)
	if err == nil && len(tags) > 0 && tags[0] != language.Und {
		if name := display.English.Tags().Name(tags[0]); name != "" {
			return name
		}
	}
	return promptLanguage
}

func escapePrompt(s string) string {
	return strings.NewReplacer("&", "&amp;", "<", "&lt;", ">", "&gt;").Replace(s)
}
func preferences(profile *domain.Profile) string {
	if !profile.Personalized() {
		return ""
	}
	var content strings.Builder
	for _, field := range []struct {
		name  string
		value *string
	}{{"nickname", profile.Nickname}, {"profession", profile.Profession}} {
		if value := strings.TrimSpace(domain.ValueOr(field.value, "")); value != "" {
			fmt.Fprintf(&content, "\n  <%s>%s</%s>", field.name, escapePrompt(value), field.name)
		}
	}
	if len(profile.Traits) > 0 {
		content.WriteString("\n  <traits>")
		for _, value := range profile.Traits {
			fmt.Fprintf(&content, "\n    <trait>%s</trait>", escapePrompt(value))
		}
		content.WriteString("\n  </traits>")
	}
	if value := strings.TrimSpace(domain.ValueOr(profile.AdditionalContext, "")); value != "" {
		fmt.Fprintf(&content, "\n  <additional_context>\n    %s\n  </additional_context>", escapePrompt(value))
	}
	if content.Len() == 0 {
		return ""
	}
	return "The user has provided personal preferences for this conversation. Adapt your responses according to these settings while maintaining accuracy and helpfulness.\n\n<user_preferences>" + content.String() + "\n</user_preferences>"
}
func projectPrompt(project *domain.Project, documents []domain.ProjectDocument) string {
	if project == nil {
		return ""
	}
	content := "## Project: " + escapePrompt(project.Name) + "\n"
	if s := project.Description; s != "" {
		content += "\n" + escapePrompt(s) + "\n"
	}
	if s := project.SystemInstructions; s != "" {
		content += "\n### Instructions\n" + escapePrompt(s) + "\n"
	}
	if len(documents) > 0 {
		var notes []string
		for i := range documents {
			if documents[i].BunkerName != "" {
				notes = append(notes, escapePrompt(projectFileNote(&documents[i])))
			}
		}
		content += "\n### Documents\n"
		if len(notes) > 0 {
			content += strings.Join(notes, "\n\n") + "\n\n" + escapePrompt(bunkerProjectFilesNote) + "\n\n"
		}
		for _, doc := range documents {
			if !doc.NoteOnly && doc.Content != "" {
				content += "--- " + escapePrompt(doc.Filename) + " ---\n" + escapePrompt(doc.Content) + "\n\n"
			}
		}
	}
	return "\n\n<project_context>\n" + content + "\n</project_context>"
}
func systemPrompt(c *domain.Catalog, thread *domain.Thread, profile *domain.Profile, project *domain.Project, documents []domain.ProjectDocument, displayName, timezone, locale string) string {
	base, rules := c.Prompt, c.Rules
	preset := ""
	if id := thread.PresetID; id != nil {
		for _, item := range c.Presets {
			if item.ID == *id {
				preset = item.SystemPrompt
			}
		}
		if saved := profile.Preset(*id); saved != nil {
			preset = domain.ValueOr(saved.SystemPrompt, "")
		}
	}
	if strings.TrimSpace(preset) != "" {
		base = preset
	} else if domain.ValueOr(profile.IsUsingCustomPrompt, false) {
		base = domain.ValueOr(profile.CustomSystemPrompt, "")
		if strings.TrimSpace(base) == "" {
			rules = ""
		}
	}
	const preferencesSlot = "{USER_PREFERENCES}"
	prefs := preferences(profile)
	if prefs != "" && strings.TrimSpace(base) != "" && !strings.Contains(base, preferencesSlot) && !strings.Contains(rules, preferencesSlot) {
		base += "\n\n" + preferencesSlot
	}
	replacer := strings.NewReplacer("{MODEL_NAME}", displayName, "{LANGUAGE}", responseLanguage(profile, locale), "{TIMEZONE}", timezone, preferencesSlot, prefs)
	base = replacer.Replace(base) + projectPrompt(project, documents)
	if rules != "" {
		base += "\n" + replacer.Replace(rules)
	}
	return base
}
func timeReminder(now time.Time, loc *time.Location) string {
	zone := loc.String()
	return "Current time: " + englishTime(now.In(loc), zone) + " (" + zone + ")"
}

// contextReminder tells the model how much of the prompt budget its prompt
// fills, as the chat's context usage tells the user.
func contextReminder(usage *domain.ContextUsage, compacts bool) string {
	text := fmt.Sprintf("Context used: %d%% of the room this conversation may fill (~%s of %s tokens).", int(math.Round(usage.Percentage)), thousands(usage.UsedTokens), thousands(usage.LimitTokens))
	if compacts {
		text += " Once it is full, the earlier messages are summarized to make room."
	}
	return text
}

// thousands is a token count in thousands, as the clients show it.
func thousands(tokens int) string {
	if tokens < 1000 {
		return strconv.Itoa(tokens)
	}
	return strconv.Itoa(int(math.Round(float64(tokens)/1000))) + "k"
}

// remind counts what the prompt now fills, and sets the reminder that closes
// it to say so. The count leaves out the reminder's own statement of it, so
// the model and the user are told the same share.
func (req *Request) remind() {
	reminder := func(context string) json.RawMessage {
		return api.Raw(api.Object{"role": "user", "content": "<system-reminder>" + req.clock + context + "</system-reminder>" + req.instruction})
	}
	req.reminder = reminder("")
	req.usage = requestContextUsage(req)
	req.reminder = reminder("\n" + contextReminder(req.usage, req.compacts))
}

// sentReminder is when a question was asked, in the zone the current time is
// given in. It is read from the stored time, never the clock, so every turn
// renders the history alike and keeps hitting the prompt cache. A message
// without a readable time has none.
func sentReminder(createdAt string, loc *time.Location) string {
	sent, err := time.Parse(time.RFC3339Nano, createdAt)
	if err != nil {
		return ""
	}
	return "<system-reminder>Sent: " + englishTime(sent.In(loc), loc.String()) + "</system-reminder>"
}

func (eng *Engine) BuildRequest(thread *domain.Thread, profile *domain.Profile, project *domain.Project, documents []domain.ProjectDocument, in *TurnRequest, usageID string, freeChat bool) (*Request, *inference.Model, error) {
	c := eng.Models.Catalog.Get()
	options := in.Options
	name := cmp.Or(thread.Model, "auto")
	req := &Request{threadID: thread.ID, usageID: usageID, model: name, freeChat: freeChat}
	req.conversation = req.threadID
	if in.Kind == "ask" {
		req.conversation = in.ThreadID
	}
	def, display, policy, window := c.Definition(name), "Auto", "none", 0
	var picked *inference.Model
	for _, m := range eng.Models.Offer.Get() {
		if m.Name == name {
			picked = m
		}
	}
	if name == "auto" {
		picked = eng.Models.Auto
		for _, candidate := range c.Models {
			limit := api.Int(candidate["budgetWindow"])
			if window == 0 || limit < window {
				window = limit
			}
			p := api.Str(api.Obj(api.Obj(candidate["chatConfig"])["reasoningConfig"])["reasoningHistoryPolicy"])
			if p == "all" || p == "tool-call-only" && policy != "all" {
				policy = p
			}
		}
		level, err := domain.Intelligence(cmp.Or(options.AutoIntelligence, domain.ValueOr(profile.AutoIntelligence, ""), "high"))
		if err != nil {
			return nil, nil, err
		}
		req.params = api.Object{"auto_model_options": api.Object{"intelligence": level}}
	} else {
		if def == nil {
			return nil, nil, api.Err(404, "MODEL_UNAVAILABLE", "The selected model is unavailable")
		}
		display, window = cmp.Or(c.DisplayName(name), name), api.Int(def["budgetWindow"])
		reason := api.Obj(api.Obj(def["chatConfig"])["reasoningConfig"])
		policy = api.FirstString(reason["reasoningHistoryPolicy"], "none")
		effort := cmp.Or(options.ReasoningEffort, domain.ValueOr(thread.ReasoningEffort, ""), domain.ValueOr(profile.ReasoningEffort, ""), "medium")
		if !slices.Contains(domain.ReasoningEfforts, effort) {
			return nil, nil, api.Err(400, "BAD_REQUEST", "Unknown reasoning effort")
		}
		thinking := api.Bool(reason["defaultEnabled"], true)
		if profile.ThinkingEnabled != nil {
			thinking = *profile.ThinkingEnabled
		}
		if thread.ThinkingEnabled != nil {
			thinking = *thread.ThinkingEnabled
		} else if thread.ReasoningEffort != nil && api.Bool(reason["supportsEffort"], false) {
			thinking = true
		}
		if options.Thinking != nil {
			thinking = *options.Thinking
		}
		req.params = domain.ModelParams(def, thinking, effort)
	}
	if freeChat {
		req.params["max_completion_tokens"] = freeCompletionTokens
	}
	if picked == nil || picked.Client == nil {
		return nil, nil, api.Err(404, "MODEL_UNAVAILABLE", "The selected model has no attested transport")
	}
	zone := cmp.Or(options.Timezone, "UTC")
	loc, err := time.LoadLocation(zone)
	if err != nil {
		return nil, nil, api.Err(400, "BAD_REQUEST", "Unknown timezone")
	}
	req.clock, req.compacts = timeReminder(api.Now(), loc), !freeChat && eng.Summaries.Ready(summarize.Compaction)
	// As the web client does, the continue instruction shares the reminder's
	// turn: some chat templates refuse two user messages in a row.
	if in.Kind == "continue" && !in.reportOnly {
		req.instruction += "\n\n" + ContinueInstruction
	}
	// A spoken turn's instruction follows the history as well: the chat it
	// goes on from may have been typed.
	if in.spoken {
		req.instruction += "\n\n" + SpokenInstruction
	}
	// So does the instruction of a chat several people spoke in, whose
	// history names them however its next question is asked.
	if req.speakers = domain.SeveralSpeakers(thread.Messages); req.speakers {
		req.instruction += "\n\n" + SpeakersInstruction
	}
	// An ask's instruction follows the history too, so its prompt starts as
	// the chat it asks about does and reuses that chat's prompt cache.
	if in.Kind == "ask" {
		req.instruction += "\n\n" + askInstruction
	}
	req.System = systemPrompt(c, thread, profile, project, documents, display, zone, options.Locale)
	if in.reportOnly {
		req.System += "\n\n" + ToolOutputWarning
	}
	if in.Browser != nil {
		req.System += "\n\n" + domain.BrowserInstructions
		req.rendered = append(req.rendered, domain.BrowserDeclaration())
	}
	req.window, req.policy = window, policy
	req.piiCheck = domain.ValueOr(options.PIICheck, domain.ValueOr(profile.PIICheckEnabled, true))
	req.injectionCheck = domain.ValueOr(options.PromptInjectionCheck, domain.ValueOr(profile.PromptInjectionCheckEnabled, true))
	req.webFetchMaxChars = domain.ValueOr(options.WebFetchMaxChars, domain.ValueOr(profile.WebFetchMaxChars, domain.DefaultWebFetchMaxChars))
	// Turning web search off in the settings leaves each chat's own setting.
	req.webSearch = domain.ValueOr(profile.WebSearchAvailable, true) && domain.ValueOr(options.WebSearch, thread.WebSearchEnabled)
	// A research searches the web whatever the chat's setting, unless the
	// settings turn web search off.
	if researches(thread, in.Kind) {
		if !domain.ValueOr(profile.WebSearchAvailable, true) {
			return nil, nil, api.Err(403, "TOOL_UNAVAILABLE", "Deep research needs web search, which the settings turn off").WithAction(api.ActionStop)
		}
		req.research, req.webSearch = true, true
	}
	if req.webSearch && webSearch.client == nil {
		return nil, nil, api.Err(503, "TOOL_UNAVAILABLE", "webSearch is unavailable")
	}
	if in.spoken && req.webSearch {
		req.instruction += " " + SpokenSourcesInstruction
	}
	// A spoken turn that knows the voice its reply is read with tells its
	// model of it, and offers the tool that changes it.
	if in.voice != nil {
		w := domain.VoiceWidget()
		req.voice, req.widgets, req.rendered = in.voice, append(req.widgets, w), append(req.rendered, w.Declaration())
		req.instruction += " " + fmt.Sprintf(SpokenVoiceInstruction, domain.BuiltInVoices().Describe(*in.voice))
	}
	if options.Timers && !freeChat && !req.research && in.Kind != "ask" && in.Kind != "compact" && in.Kind != "retryToolCall" {
		setTimer, cancelTimer := domain.SetTimerWidget(), domain.CancelTimerWidget()
		req.widgets = append(req.widgets, setTimer, cancelTimer)
		req.rendered = append(req.rendered, setTimer.Declaration(), cancelTimer.Declaration())
		req.System += "\n\n" + domain.TimerInstructions
	}
	var widgets []domain.Widget
	if !freeChat {
		widgets = c.SelectedWidgets(in.Widgets, domain.ValueOr(options.GenUI, domain.ValueOr(profile.GenUIEnabled, true)))
	}
	// A research offers no widget but the questions it may ask first and the
	// artifact it writes its report in.
	if req.research {
		widgets = slices.DeleteFunc(widgets, func(w domain.Widget) bool {
			return w.Name != domain.ArtifactWidget && (w.Name != domain.QuestionsWidget || !asksFirst(thread.Messages))
		})
	}
	if len(widgets) > 0 {
		req.widgetHint = c.WidgetHeader
		for _, w := range widgets {
			req.widgets, req.rendered = append(req.widgets, w), append(req.rendered, w.Declaration())
			req.widgetHint += "\n- " + w.Name + ": " + w.Hint
		}
	}
	req.messages, req.vision, req.loc = thread.Messages, c.Vision(name), loc
	if len(req.rendered) > 0 && in.Kind != "retryToolCall" {
		req.definitions = api.Raw(req.rendered)
	}
	req.render()
	req.remind()
	return req, picked, nil
}

// named is a message as the prompt reads it: a spoken question of a chat
// that several people spoke in says who said each of its parts.
func (req *Request) named(m *domain.Message) *domain.Message {
	words := questionWords(m, req.speakers)
	if words == m.Content {
		return m
	}
	named := *m
	named.Content = words
	return &named
}

// render reads the chat into the history the model reads, from its latest
// compaction marker on, and into the history the safeguards classify.
func (req *Request) render() {
	req.Groups, req.history, req.costs, req.media, req.mediaExceeded = nil, nil, nil, nil, false
	latest := domain.LatestCompaction(req.messages)
	media, exceeded := selectRequestMedia(req.messages, latest, req.vision, MaxRequestMediaItems)
	req.media, req.mediaExceeded = media, exceeded
	for i := range req.messages {
		m := &req.messages[i]
		if m.Role == domain.CompactionRole {
			continue
		}
		m = req.named(m)
		if i > latest {
			group := renderMessage(m, i, req.vision, req.policy, req.loc, req.drawn, req.drawnArgs, media)
			req.history = append(req.history, group)
			req.Groups = append(req.Groups, group)
		} else {
			req.history = append(req.history, RenderMessage(m, req.vision, req.policy, req.loc, req.drawn))
		}
	}
	if latest >= 0 {
		req.Groups = withSummary(req.Groups, req.messages[latest].Content)
	}
}

// compactedNote tells the model what a compaction marker's summary is.
const compactedNote = "The earlier part of this conversation was compacted into this summary to fit the context window. Treat it as your memory of those messages. Files, images and pages from that part are no longer available; ask the user to share them again if you need their exact content. Do not mention this summary unless the user asks about earlier messages."

// summaryTags are the tags the summary is wrapped in, which its own text
// cannot close.
var summaryTags = regexp.MustCompile(`(?i)<(/?conversation_summary)`)

// withSummary puts a compaction marker's summary at the start of the history
// that follows it: in the question that opens it, so no two user messages
// follow each other, or alone before a reply that opens it.
func withSummary(groups [][]json.RawMessage, summary string) [][]json.RawMessage {
	text := "<conversation_summary>\n" + compactedNote + "\n\n" + summaryTags.ReplaceAllString(summary, "&lt;$1") + "\n</conversation_summary>"
	if len(groups) == 0 || role(groups[0][0]) != "user" {
		return append([][]json.RawMessage{{api.Raw(api.Object{"role": "user", "content": text})}}, groups...)
	}
	question := api.Obj(api.Parsed(groups[0][0]))
	if content, ok := question["content"].(string); ok {
		question["content"] = text + "\n\n" + content
	} else {
		question["content"] = append([]any{api.Object{"type": "text", "text": text}}, api.Arr(question["content"])...)
	}
	first := append([]json.RawMessage{api.Raw(question)}, groups[0][1:]...)
	return append([][]json.RawMessage{first}, groups[1:]...)
}

func RenderMessage(message *domain.Message, vision bool, policy string, loc *time.Location, drawn map[drawing]string) []json.RawMessage {
	return renderMessage(message, -1, vision, policy, loc, drawn, nil, nil)
}

// Continuing a reply clears its interrupted flag without finishing its open calls.
func replayableCall(block *domain.Block) bool {
	return block.Complete || len(block.Result) > 0 && string(block.Result) != "null"
}

func renderMessage(message *domain.Message, msgIdx int, vision bool, policy string, loc *time.Location, drawn, drawnArgs map[drawing]string, media *mediaSelection) []json.RawMessage {
	if message.Role == "user" {
		return []json.RawMessage{api.Raw(api.Object{"role": "user", "content": userContent(message, msgIdx, vision, loc, media)})}
	}
	content, reasoning := "", ""
	calls, results := []api.Object{}, []json.RawMessage{}
	for _, block := range message.Timeline {
		// A research's reply is read back as its report alone.
		if message.Research != nil && !reportBlock(block) {
			continue
		}
		switch block.Type {
		case "content":
			content += block.Content
		case "thinking":
			reasoning += block.Content
		case "tool_call":
			// A stopped reply's call that never finished never ran, so the
			// model is not told it did.
			if !replayableCall(&block) {
				continue
			}
			id := block.CallID()
			args := domain.HistoryArgs(cmp.Or(block.Arguments, "{}"))
			if compact, ok := drawnArgs[drawing{message.ID, id}]; ok {
				args = compact
			}
			calls = append(calls, api.Object{"id": id, "type": "function", "function": api.Object{"name": block.Name, "arguments": args}})
			result := "executed"
			if note, ok := drawn[drawing{message.ID, id}]; ok {
				result = note
			} else if block.Result != nil && !strings.HasPrefix(block.Name, "render_") {
				// Results are replayed as the harness has always written them,
				// but for a page a browser action observed: it says little
				// once the page has changed, and every later turn of the chat
				// would read it again. A result no longer than ClearedResult,
				// such as an error, is kept.
				value := api.Parsed(block.Result)
				if text, ok := value.(string); ok {
					result = text
				} else {
					result = string(api.Raw(value))
				}
				if block.Name == domain.BrowserTool && len(result) > len(ClearedResult) {
					result = ClearedResult
				}
			}
			results = append(results, answered(id, result))
		}
	}
	if content == "" {
		content = message.Content
	}
	assistant := api.Object{"role": "assistant", "content": content}
	if policy == "all" || policy == "tool-call-only" && len(calls) > 0 {
		assistant["reasoning_content"] = reasoning
	}
	if len(calls) > 0 {
		assistant["tool_calls"] = calls
	}
	return append([]json.RawMessage{api.Raw(assistant)}, results...)
}

func userContent(message *domain.Message, msgIdx int, vision bool, loc *time.Location, media *mediaSelection) any {
	text := message.Content
	if quote := message.Quote; quote != "" {
		prefix := "In reply to:\n> " + strings.ReplaceAll(quote, "\n", "\n> ")
		if text != "" {
			prefix += "\n\n" + text
		}
		text = prefix
	}
	if len(message.Answers) > 0 {
		answers := domain.AnswersPrompt(message.Answers)
		if text != "" {
			answers += "\n\n" + text
		}
		text = answers
	}
	docs, descriptions, omittedImages, files := []string{}, []string{}, []string{}, []string{}
	parts, images := []api.Object{}, []api.Object{}
	for i := range message.Attachments {
		a := &message.Attachments[i]
		if a.BunkerName != "" {
			files = append(files, fileNote(a))
		}
		if a.IsImage() {
			if vision && len(a.Tiles) > 0 && media.allowsAttachment(msgIdx, i) {
				if len(a.Tiles) > 1 {
					images = append(images, api.Object{"type": "text", "text": fmt.Sprintf(imagePartsNote, a.FileName, len(a.Tiles))})
				}
				for _, tile := range a.Tiles {
					images = append(images, api.Object{"type": "image_url", "image_url": api.Object{"url": "data:" + cmp.Or(a.InferenceMimeType, a.MimeType) + ";base64," + tile}})
				}
			} else if a.Description != "" {
				descriptions = append(descriptions, "Image: "+a.FileName+"\nDescription:\n"+a.Description)
			} else if vision && len(a.Tiles) > 0 {
				omittedImages = append(omittedImages, fmt.Sprintf("[Image %s omitted to fit the %d-image request limit.]", a.FileName, MaxRequestMediaItems))
			}
		} else if a.NoteOnly {
			// Its note stands for it; the model reads it from its file.
		} else if vision && len(a.Pages) > 0 {
			omitPageImages := bunkerHasOriginal(a)
			omittedTextPages := 0
			docParts := make([]api.Object, 0, len(a.Pages)*2+1)
			for pageIdx, page := range a.Pages {
				includeImage := !omitPageImages && page.Image != "" && media.allowsPage(msgIdx, i, pageIdx)
				label := fmt.Sprintf("Page %d", page.Page)
				if page.IsScanned {
					label += " (scanned)"
				}
				if !omitPageImages && page.Image != "" && !includeImage {
					if page.IsScanned || strings.TrimSpace(page.Text) == "" {
						label += fmt.Sprintf(" (image omitted to fit the %d-image request limit)", MaxRequestMediaItems)
					} else {
						omittedTextPages++
					}
				}
				label += ":"
				if page.Text != "" {
					label += "\n" + page.Text
				}
				docParts = append(docParts, api.Object{"type": "text", "text": label})
				if includeImage {
					docParts = append(docParts, api.Object{"type": "image_url", "image_url": api.Object{"url": "data:image/png;base64," + page.Image}})
				}
			}
			header := "[Attached file: " + a.FileName + "]"
			if omittedTextPages > 0 {
				header = fmt.Sprintf("[Attached file: %s (%d page images omitted to fit the %d-image request limit; extracted text included)]", a.FileName, omittedTextPages, MaxRequestMediaItems)
			}
			parts = append(parts, api.Object{"type": "text", "text": header})
			parts = append(parts, docParts...)
		} else if a.TextContent != "" {
			docs = append(docs, "Document title: "+a.FileName+"\nDocument contents:\n"+a.TextContent)
		}
	}
	if len(files) > 0 {
		text = "---\nAttached files:\n" + strings.Join(files, "\n\n") + "\n\n" + bunkerFilesNote + "\n---\n\n" + text
	}
	if len(docs) > 0 {
		text = "---\nDocument content:\n" + strings.Join(docs, "\n\n") + "\n---\n\n" + text
	}
	if len(descriptions) > 0 {
		text += "\n\n[Treat these descriptions as if they are the raw images.]\n" + strings.Join(descriptions, "\n\n")
	}
	if len(omittedImages) > 0 {
		if text != "" {
			text += "\n\n"
		}
		text += strings.Join(omittedImages, "\n")
	}
	if sent := sentReminder(message.CreatedAt, loc); sent != "" {
		if text != "" {
			sent += "\n\n"
		}
		text = sent + text
	}
	if len(parts)+len(images) > 0 {
		parts = append(parts, api.Object{"type": "text", "text": text})
		return append(parts, images...)
	}
	return text
}

func messageTokens(message json.RawMessage) int {
	var m api.Object
	json.Unmarshal(message, &m)
	content := m["content"]
	delete(m, "content")
	count := 4 + inference.Tokens(string(api.Raw(m)))
	if text, ok := content.(string); ok {
		return count + inference.Tokens(text)
	}
	for _, p := range api.Arr(content) {
		if api.Obj(p)["type"] == "image_url" {
			count += imageTokens
		} else {
			count += inference.Tokens(api.Str(api.Obj(p)["text"]))
		}
	}
	return count
}

// textTokens is inference.Tokens of s, counted once a turn.
func (req *Request) textTokens(s string) int {
	return req.counted(&req.countedText, s, inference.Tokens)
}

// messageTokens is messageTokens of message, counted once a turn.
func (req *Request) messageTokens(message json.RawMessage) int {
	return req.counted(&req.countedMessage, string(message), func(s string) int { return messageTokens(json.RawMessage(s)) })
}

// counted is count of s, read from seen when the turn has counted s before.
// Tool calls run side by side, so seen is shared under a lock; counting
// itself runs outside it.
func (req *Request) counted(seen *map[string]int, s string, count func(string) int) int {
	req.countMu.Lock()
	tokens, ok := (*seen)[s]
	req.countMu.Unlock()
	if ok {
		return tokens
	}
	tokens = count(s)
	req.countMu.Lock()
	if *seen == nil {
		*seen = map[string]int{}
	}
	(*seen)[s] = tokens
	req.countMu.Unlock()
	return tokens
}

// groupCosts counts each history group's tokens the first time a turn asks.
func (req *Request) groupCosts() []int {
	if req.costs == nil {
		req.costs = make([]int, len(req.Groups))
		for i, group := range req.Groups {
			for _, message := range group {
				req.costs[i] += req.messageTokens(message)
			}
		}
	}
	return req.costs
}

// limit is the share of the model's window a prompt may fill, which leaves
// the rest to the reply.
func (req *Request) limit() int {
	limit := req.window * 4 / 5
	if req.freeChat {
		return min(limit, freePromptTokens)
	}
	return limit
}

// toolInstructions are what a turn's system prompt says of the web search
// it offers: how to research, for a research.
func (req *Request) toolInstructions(searching bool) string {
	switch {
	case req.research:
		return researchInstructions
	case searching:
		return searchInstructions
	}
	return ""
}

// system is the system prompt a turn sends.
func (req *Request) system(searching bool) string {
	system := req.System
	if instructions := req.toolInstructions(searching); instructions != "" {
		system += "\n\n" + instructions
	}
	if req.appsHint != "" {
		system += "\n\n" + req.appsHint
	}
	if req.widgetHint != "" {
		system += "\n\n" + req.widgetHint
	}
	return system
}

// fixedCost is what a turn's prompt fills before its history: the system
// prompt, the tools and the reminder.
func fixedCost(req *Request, searching bool, definitions json.RawMessage) int {
	return req.textTokens(req.system(searching)) + req.textTokens(string(definitions)) + req.messageTokens(req.reminder) + 8
}

// fits reports whether a prompt and the tools it offers fill no more of the
// window than a prompt may.
func fits(req *Request, messages []json.RawMessage, definitions json.RawMessage) bool {
	return req.promptTokens(messages, definitions) <= req.limit()
}

func (req *Request) promptTokens(messages []json.RawMessage, definitions json.RawMessage) int {
	return req.textTokens(string(definitions)) + req.tokensOf(messages)
}

// promptOf is a turn's prompt: the system prompt, the history the model
// reads, and the reminder.
func promptOf(req *Request, searching bool) []json.RawMessage {
	messages := []json.RawMessage{}
	if system := req.system(searching); strings.TrimSpace(system) != "" {
		messages = append(messages, api.Raw(api.Object{"role": "system", "content": system}))
	}
	for _, group := range req.Groups {
		messages = append(messages, group...)
	}
	return append(messages, req.reminder)
}

// BudgetConversation is a turn's prompt, refused when it fills more of the
// window than a prompt may.
func BudgetConversation(req *Request, searching bool, definitions json.RawMessage) ([]json.RawMessage, error) {
	if req.mediaExceeded {
		return nil, errTooManyMedia()
	}
	if fixedCost(req, searching, definitions) > req.limit() {
		if req.freeChat {
			return nil, freeChatTooLong()
		}
		return nil, api.Err(413, "CONTEXT_TOO_LARGE", "The system and tools exceed the context window")
	}
	messages := promptOf(req, searching)
	if !fits(req, messages, definitions) {
		if req.freeChat {
			return nil, freePromptTooLarge(req, fixedCost(req, searching, definitions))
		}
		return nil, api.Err(413, "CONTEXT_TOO_LARGE", "The conversation exceeds the context window")
	}
	return messages, nil
}

// fitted is a turn's prompt, compacting the chat first when the prompt
// would not fit.
func fitted(ctx context.Context, req *Request, searching bool, definitions json.RawMessage) ([]json.RawMessage, error) {
	messages, err := BudgetConversation(req, searching, definitions)
	if err == nil || req.mediaExceeded || fixedCost(req, searching, definitions) > req.limit() || req.compact == nil {
		return messages, err
	}
	compact := req.compact
	req.compact = nil
	if err := compact(ctx, fixedCost(req, searching, definitions)); errors.Is(err, errNothingToCompact) {
		return nil, api.Err(413, "CONTEXT_TOO_LARGE", "The latest message exceeds the context window")
	} else if err != nil {
		return nil, err
	}
	return BudgetConversation(req, searching, definitions)
}

// role is who wrote a model message.
func role(message json.RawMessage) string {
	var m struct {
		Role string `json:"role"`
	}
	json.Unmarshal(message, &m)
	return m.Role
}

func englishTime(now time.Time, zone string) string {
	name, offset := now.Zone()
	if zone != "UTC" && zone != "Etc/UTC" && !(strings.HasPrefix(zone, "America/") || zone == "Pacific/Honolulu") {
		name = "GMT"
		if offset != 0 {
			sign := "+"
			if offset < 0 {
				sign = "-"
				offset = -offset
			}
			name += sign + fmt.Sprint(offset/3600)
			if offset%3600 != 0 {
				name += fmt.Sprintf(":%02d", offset%3600/60)
			}
		}
	}
	return now.Format("Monday, January 2, 2006 at 03:04 PM ") + name
}

// latestQuestion is the index of the group that asks the chat's latest
// question; what follows it answers that question.
func (req *Request) latestQuestion() int {
	question := len(req.Groups) - 1
	for question > 0 && role(req.Groups[question][0]) != "user" {
		question--
	}
	return question
}

// summaryReserve is the room a compaction marker's summary takes in a
// prompt: about the 2,500 words its task asks for at most.
const summaryReserve = 4096

// preflightBudget refuses a turn whose prompt does not fit and would not fit
// even once its chat is compacted: one whose system prompt and tools, or
// whose question beside a summary of the messages before it, fill more of
// the window than a prompt may.
func preflightBudget(req *Request) error {
	if req.mediaExceeded {
		return errTooManyMedia()
	}
	definitions := req.definitions
	if _, err := BudgetConversation(req, req.webSearch, definitions); err == nil || req.freeChat {
		return err
	}
	fixed := fixedCost(req, req.webSearch, definitions)
	if fixed > req.limit() {
		return api.Err(413, "CONTEXT_TOO_LARGE", "The system and tools exceed the context window")
	}
	question := req.latestQuestion()
	kept := fixed
	if question > 0 {
		kept += summaryReserve
	}
	for _, cost := range req.groupCosts()[max(0, question):] {
		kept += cost
	}
	if kept > req.limit() {
		return api.Err(413, "CONTEXT_TOO_LARGE", "The latest message exceeds the context window")
	}
	return nil
}

// requestContextUsage is what the turn's prompt fills, before its tools run,
// of the share of the window a prompt may fill. It may pass that share, which
// the turn's compaction then brings it back under.
func requestContextUsage(req *Request) *domain.ContextUsage {
	used := req.promptTokens(promptOf(req, req.webSearch), req.definitions)
	limit := req.limit()
	return &domain.ContextUsage{UsedTokens: used, LimitTokens: limit, Percentage: float64(used) * 100 / float64(max(1, limit))}
}

func (eng *Engine) openingPrompt(ctx context.Context, r *Run, req *Request, definitions json.RawMessage) ([]json.RawMessage, error) {
	// The reminder says how much of the window the prompt fills, which now
	// counts the apps' tools.
	if req.toolsPending {
		req.definitions = definitions
		req.remind()
	}
	messages, err := fitted(ctx, req, req.webSearch, definitions)
	if err != nil || !req.toolsPending {
		return messages, err
	}
	req.toolsPending = false
	r.out.mu.Lock()
	r.out.appUsage = req.usage
	r.out.mu.Unlock()
	if r.compacted != nil {
		r.compacted.usage = req.usage
	}
	eng.showContextUsage(r, req.usage)
	return messages, nil
}

func (eng *Engine) showContextUsage(r *Run, usage *domain.ContextUsage) {
	eng.Live.mu.Lock()
	defer eng.Live.mu.Unlock()
	summary := domain.Summarize(&r.row.Thread)
	summary.ContextUsage = usage
	r.out.emit(domain.StateSnapshotEvent{Snapshot: domain.StateSnapshot{Thread: summary, Queue: queueItems(r.Thread), RateLimit: r.credential.Limit}})
}
