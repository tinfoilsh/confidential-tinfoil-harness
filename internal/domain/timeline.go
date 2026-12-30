package domain

import (
	"encoding/json"
	"fmt"
	"slices"
	"strings"
	"time"

	"github.com/tinfoilsh/confidential-tinfoil-harness/internal/api"
)

// MessageAssembler builds a reply's messages from the events of its run.
// Apply runs under stream.mu, so tool goroutines and model deltas use one order.
type MessageAssembler struct {
	ordered []*Message
	byID    map[string]*Message
	calls   map[string]blockRef
	sealed  map[string]int // leading blocks of a continued reply that new text starts after
}

// blockRef is a tool call's block, which stays at its index as a reply grows.
type blockRef struct {
	message *Message
	index   int
}

func (r blockRef) block() *Block { return &r.message.Timeline[r.index] }

func NewMessageAssembler() *MessageAssembler {
	return &MessageAssembler{byID: map[string]*Message{}, calls: map[string]blockRef{}, sealed: map[string]int{}}
}

// Seed starts from a reply that a continuation extends. As on the web
// client, only a trailing content block takes the new text.
func (a *MessageAssembler) Seed(reply Message) {
	m := reply.clone()
	if m.Timeline == nil {
		m.Timeline = []Block{}
	}
	sealed := len(m.Timeline)
	if sealed > 0 && m.Timeline[sealed-1].Type == "content" {
		sealed--
	}
	a.byID[m.ID], a.sealed[m.ID] = &m, sealed
	a.ordered = append(a.ordered, &m)
}
func (a *MessageAssembler) message(id string) *Message {
	if id == "" {
		id = "msg_orphan"
	}
	if m := a.byID[id]; m != nil {
		return m
	}
	m := &Message{ID: id, Role: "assistant", CreatedAt: api.Timestamp(), Timeline: []Block{}}
	a.byID[id] = m
	a.ordered = append(a.ordered, m)
	return m
}

// stamp dates a reply by its first event; a continued reply keeps its date.
func (a *MessageAssembler) stamp(id string, m *Message, at string) {
	if _, seeded := a.sealed[id]; at != "" && !seeded && len(m.Timeline) == 0 {
		m.CreatedAt = at
	}
}

// streamed adds text or reasoning a reply streamed to its timeline.
func (a *MessageAssembler) streamed(id, kind, delta, emitted string) {
	m := a.message(id)
	a.stamp(id, m, emitted)
	at := float64(Millis(emitted))
	blocks := m.Timeline
	if kind == "thinking" {
		// Reasoning that arrives after the reply's text began is the tail
		// of the reasoning before that text, as on the web client.
		if n := len(blocks); n-2 >= a.sealed[id] && blocks[n-1].Type == "content" && blocks[n-2].Type == "thinking" {
			blocks[n-2].Content += delta
			return
		}
	}
	if len(blocks) <= a.sealed[id] || blocks[len(blocks)-1].Type != kind {
		block := Block{ID: fmt.Sprintf("%s_%s_%d", id, kind, len(blocks)), Type: kind}
		if kind == "thinking" {
			block.StartedAt = at
		}
		m.Timeline = append(blocks, block)
	}
	last := &m.Timeline[len(m.Timeline)-1]
	last.Content += delta
	if kind == "content" {
		m.Content += delta
	} else if last.StartedAt > 0 && at >= last.StartedAt {
		last.EndedAt, last.Duration = at, (at-last.StartedAt)/1000
	}
}
func (a *MessageAssembler) Apply(e Event, at string) {
	switch e := e.(type) {
	case TextChunk:
		a.streamed(e.MessageID, "content", e.Delta, at)
	case ReasoningChunk:
		a.streamed(strings.TrimSuffix(e.MessageID, ReasoningSuffix), "thinking", e.Delta, at)
	case ToolCallStart:
		parent := e.ParentMessageID
		if parent == "" && len(a.ordered) > 0 {
			parent = a.ordered[len(a.ordered)-1].ID
		}
		if parent == "" {
			parent = "msg_" + e.ToolCallID
		}
		m := a.message(parent)
		a.stamp(parent, m, at)
		a.calls[e.ToolCallID] = blockRef{m, len(m.Timeline)}
		m.Timeline = append(m.Timeline, Block{ID: e.ToolCallID, Type: "tool_call", ToolCallID: e.ToolCallID, Name: e.ToolCallName, Progress: []json.RawMessage{}, StartedAt: float64(Millis(at))})
	case ToolCallArgs:
		if call, ok := a.calls[e.ToolCallID]; ok {
			call.block().Arguments += e.Delta
		}
	case ToolCallEnd:
		if call, ok := a.calls[e.ToolCallID]; ok {
			call.block().Complete = true
		}
	case ToolCallResult:
		if call, ok := a.calls[e.ToolCallID]; ok {
			b := call.block()
			b.Result = e.Content
			if at := float64(Millis(at)); at >= b.StartedAt {
				b.EndedAt = at
			}
			if len(e.Metadata) > 0 {
				b.Metadata = e.Metadata
			}
			if e.Display != nil {
				b.Display = e.Display
			}
		}
	case ActivitySnapshot:
		if call, ok := a.calls[strings.TrimPrefix(e.MessageID, ActivityPrefix)]; ok && e.Display != nil {
			call.block().Display = e.Display
		}
	case ActivityDelta:
		if call, ok := a.calls[strings.TrimPrefix(e.MessageID, ActivityPrefix)]; ok {
			if e.Display != nil {
				call.block().Display = e.Display
			}
			for _, op := range e.Patch {
				if op.Path == "/output/-" {
					b := call.block()
					b.Progress = append(b.Progress, api.Raw(op.Value))
				}
			}
		}
	}
}

// ReplaceReplyText rewrites a reply's text as the web client does: its
// content blocks collapse into one holding the text, where the first was.
func ReplaceReplyText(message *Message, text string) {
	timeline := message.Timeline
	first := slices.IndexFunc(timeline, func(block Block) bool { return block.Type == "content" })
	edited := Block{Type: "content", ID: "edited-content", Content: text}
	if first < 0 {
		first = len(timeline)
	} else {
		edited.ID = timeline[first].ID
	}
	blocks := []Block{}
	for i := range len(timeline) + 1 {
		if i == first && text != "" {
			blocks = append(blocks, edited)
		}
		if i < len(timeline) && timeline[i].Type != "content" {
			blocks = append(blocks, timeline[i])
		}
	}
	message.Content = text
	message.Timeline = nil
	if len(blocks) > 0 {
		message.Timeline = blocks
	}
}

// isTraceBlock reports whether block is an internal reasoning or work step
// that clients fold into a collapsible work group rather than rendering as
// final output.
func isTraceBlock(block Block) bool {
	if block.Type == "thinking" {
		return strings.TrimSpace(block.Content) != ""
	}
	if block.Type != "tool_call" {
		return false
	}
	return block.Name == "web_search" ||
		block.Name == "web_fetch" ||
		block.Name == WebDownloadTool ||
		block.Name == ResearchSubtopicsTool ||
		block.Name == ResearchSteerTool ||
		block.Name == BrowserTool ||
		IsBunkerTool(block.Name) ||
		(block.Display != nil && block.Display.Connector != nil)
}

// VisibleReplyText returns the message text shown outside collapsible work
// groups. Content blocks between trace steps (with no widget in between) are
// excluded as intermediate narration; messages without folded narration keep
// their stored Content verbatim.
func VisibleReplyText(message Message) string {
	if len(message.Timeline) == 0 {
		return message.Content
	}
	var parts []string
	var pending []string
	inWork := false
	lastWasText := false
	folded := false

	flushPending := func() {
		for _, text := range pending {
			if lastWasText && len(parts) > 0 {
				parts[len(parts)-1] += text
			} else {
				parts = append(parts, text)
			}
			lastWasText = true
		}
		pending = nil
	}

	for _, block := range message.Timeline {
		switch block.Type {
		case "content":
			if strings.TrimSpace(block.Content) == "" {
				continue
			}
			if inWork {
				pending = append(pending, block.Content)
			} else {
				if lastWasText && len(parts) > 0 {
					parts[len(parts)-1] += block.Content
				} else {
					parts = append(parts, block.Content)
				}
				lastWasText = true
			}
		default:
			if isTraceBlock(block) {
				if len(pending) > 0 {
					folded = true
					pending = nil
				}
				inWork = true
				lastWasText = false
				continue
			}
			if block.Type == "tool_call" && strings.HasPrefix(block.Name, WidgetPrefix) {
				flushPending()
				inWork = false
				lastWasText = false
			}
		}
	}
	flushPending()
	if !folded {
		return message.Content
	}
	return strings.Join(parts, "\n\n")
}

// LastBlock is the block a reply streams into now, if any.
func (a *MessageAssembler) LastBlock(id string) *Block {
	m := a.byID[id]
	if m == nil || len(m.Timeline) == 0 {
		return nil
	}
	return &m.Timeline[len(m.Timeline)-1]
}

func (a *MessageAssembler) Messages() []Message {
	out := []Message{}
	for _, m := range a.ordered {
		out = append(out, m.clone())
	}
	return out
}

func Millis(value string) int64 {
	if t, err := time.Parse(time.RFC3339Nano, value); err == nil {
		return t.UnixMilli()
	}
	return 0
}

// ChatURL is where a share link opens.
const ChatURL = "https://chat.tinfoil.sh"

// A signed-in client can also share a chat it keeps itself by sending the
// transcript, with no content key. As from the web client, that share holds
// image thumbnails and document text, so the transcript may omit image bytes.
// No attachment is uploaded for it: the cloud holds no chat to keep one under.
