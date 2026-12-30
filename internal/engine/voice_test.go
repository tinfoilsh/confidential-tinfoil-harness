package engine

import (
	"crypto/sha256"
	"net/http/httptest"
	"strings"
	"testing"
	"testing/synctest"
	"time"

	"github.com/tinfoilsh/confidential-tinfoil-harness/internal/api"
	"github.com/tinfoilsh/confidential-tinfoil-harness/internal/domain"
)

func TestVoiceRetryCanEndWhileWaitingForItsChat(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		v, err := NewVoice("http://voice", "")
		if err != nil {
			t.Fatal(err)
		}
		eng := &Engine{Voice: v}
		released := make(chan struct{})
		retry := &voiceSession{started: make(chan struct{}), released: released, timer: time.NewTimer(v.Lease)}
		key := sha256.Sum256([]byte("retry"))
		v.sessions[key] = retry
		result := make(chan error, 1)
		go func() {
			_, err := eng.spokenReply(httptest.NewRequest("POST", "/", nil), retry, &voiceReplyRequest{})
			result <- err
		}()
		synctest.Wait()
		v.mu.Lock()
		eng.endVoice(v, key, retry)
		v.mu.Unlock()
		close(released)
		if err := <-result; err != errVoiceSession {
			t.Fatalf("a retry processed input after its session ended: %v", err)
		}
	})
}

func TestVoiceRetryWaitsForTheReplacedReplyToReleaseItsChat(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		v, err := NewVoice("http://voice", "")
		if err != nil {
			t.Fatal(err)
		}
		eng := &Engine{Voice: v}
		v.Sessions = 1
		reply := &Run{Thread: &threadSession{}, Log: NewLog("reply"), Finished: make(chan struct{})}
		reply.Thread.Active = reply
		turn := TurnRequest{ThreadID: "chat"}
		old := &voiceSession{owner: "alice", turn: turn, reply: reply, started: make(chan struct{}),
			gone: time.Now().Add(v.Leave), timer: time.AfterFunc(v.Leave, func() { t.Error("replaced session expired twice") })}
		v.sessions[sha256.Sum256([]byte("ticket"))] = old
		next := &voiceSession{owner: old.owner, turn: turn}
		v.mu.Lock()
		room := eng.makeRoomForVoice(v, next)
		v.mu.Unlock()
		synctest.Wait()
		if !room || !reply.cancelled {
			t.Fatal("the retry did not cancel the disconnected call's reply")
		}

		// The old run is canceled but its final write still holds the chat.
		// The retry can process its own input only once that write finishes.
		result := make(chan error, 1)
		go func() {
			_, err := eng.spokenReply(httptest.NewRequest("POST", "/", nil), next, &voiceReplyRequest{})
			result <- err
		}()
		synctest.Wait()
		select {
		case err := <-result:
			t.Fatalf("the retry reached its turn before the old run finished: %v", err)
		default:
		}
		close(reply.Finished)
		if err := <-result; err != errVoiceNoWords {
			t.Fatalf("the retry did not resume with its own input: %v", err)
		}
	})
}

// conversation is what the voice harness sends of a conversation: lines of
// the caller ("caller: ...") and of the assistant ("assistant: ...").
func conversation(lines ...string) []spokenMessage {
	said := []spokenMessage{}
	for _, line := range lines {
		who, words, _ := strings.Cut(line, ": ")
		role := "assistant"
		if who == "caller" {
			role = "user"
		}
		said = append(said, spokenMessage{Role: role, Content: &words})
	}
	return said
}

// spokenChat is a chat a spoken turn left: a question the turn named "turn"
// asked, and a reply that searched before it wrote "The capital is Canberra."
// with a citation.
func spokenChat() domain.Thread {
	return domain.Thread{Messages: []domain.Message{
		{ID: "kept", Role: "user", Content: "Kept question"},
		{ID: "turn", Role: "user", Content: "And the capital?"},
		{ID: "reply", Role: "assistant", Content: "The capital is Canberra.", Model: "kimi-k3",
			Timeline: []domain.Block{
				{ID: "search", Type: "tool_call", Name: "web_search", Complete: true},
				{ID: "words", Type: "content", Content: "The capital is Canberra."},
			},
			Annotations: []domain.Annotation{{Type: "url_citation", URLCitation: &domain.URLCitation{URL: "https://example.org", StartIndex: 15, EndIndex: 23}}}},
	}}
}

// said is a chat's messages as "role id: content", with a "*" for an id the
// harness made, and the kinds of a reply's blocks.
func said(t domain.Thread) []string {
	out := []string{}
	for _, m := range t.Messages {
		id := m.ID
		if !strings.Contains("kept turn reply", id) {
			id = "*"
		}
		line := m.Role + " " + id + ": " + m.Content
		for _, block := range m.Timeline {
			line += " [" + block.Type + " " + block.Content + "]"
		}
		if len(m.Annotations) > 0 {
			line += " cited"
		}
		out = append(out, line)
	}
	return out
}

func TestChatIsBroughtUpToWhatWasHeardBeforeASpokenTurn(t *testing.T) {
	const written = "The capital is Canberra."
	whole := []string{
		"user kept: Kept question",
		"user turn: And the capital?",
		"assistant reply: The capital is Canberra. [tool_call ] [content The capital is Canberra.] cited",
	}
	for _, tc := range []struct {
		name  string
		heard []spokenMessage
		asked int
		turn  string
		want  []string
	}{
		{"before any reply, all that was said is added as it was heard",
			conversation("caller: Earlier words", "assistant: Earlier reply"), -1, "",
			append(copied(whole), "user *: Earlier words", "assistant *: Earlier reply [content Earlier reply]")},
		{"a reply heard whole stays as its run wrote it",
			conversation("caller: And the capital?", "assistant: The capital is Canberra. "), 0, "turn", whole},
		{"a reply cut short keeps its id and what it did, and says what was heard",
			conversation("caller: And the capital?", "assistant: The capital..."), 0, "turn",
			[]string{whole[0], whole[1], "assistant reply: The capital... [tool_call ] [content The capital...]"}},
		{"a reply nobody heard is gone, and what the caller said next is kept",
			conversation("caller: And the capital?", "caller: Wait"), 0, "turn",
			[]string{whole[0], whole[1], "user *: Wait"}},
		{"the same words asked again take the place of their turn",
			conversation(), 0, "turn", []string{whole[0]}},
		{"a turn that left nothing in the chat had its words heard like the rest",
			conversation("caller: Lost words", "caller: More"), 0, "missing",
			append(copied(whole), "user *: Lost words", "user *: More")},
		{"a conversation the voice harness holds less of adds nothing",
			conversation("caller: And the capital?"), 4, "turn", whole},
	} {
		chat := spokenChat()
		asHeard(&chat, tc.heard, tc.asked, tc.turn, written)
		if got := said(chat); strings.Join(got, "\n") != strings.Join(tc.want, "\n") {
			t.Errorf("%s:\n got %q\nwant %q", tc.name, got, tc.want)
		}
		// A stored chat is saved again only when what was heard changes it.
		if unchanged := strings.Join(tc.want, "\n") == strings.Join(whole, "\n"); heardAsWritten(tc.heard, tc.asked, written) != unchanged {
			t.Errorf("%s: the chat is taken to be as written: %v", tc.name, !unchanged)
		}
	}
	// What was heard takes the place of the reply's first words in what its
	// client shows.
	chat := spokenChat()
	asHeard(&chat, conversation("caller: And the capital?", "assistant: The capital..."), 0, "turn", written)
	if block := chat.Messages[2].Timeline[1]; block.ID != "words" || chat.Messages[2].Model != "kimi-k3" {
		t.Fatalf("the reply as heard is %+v", chat.Messages[2])
	}
}

// copied is a copy of lines that a case may append to.
func copied(lines []string) []string { return append([]string{}, lines...) }

func TestACompactionReadsWhoSaidWhatInAChatOfSeveralPeople(t *testing.T) {
	said := []domain.Message{
		{Role: "user", Content: "Is it late?", Spoken: []domain.SpokenPart{{Speaker: 1, Text: "Is it late?"}}},
		{Role: "user", Content: "Not yet.\n\nGood.", Spoken: []domain.SpokenPart{{Speaker: 2, Text: "Not yet."}, {Speaker: 1, Text: "Good."}}},
	}
	if docs := transcript(said[:1], time.UTC, false); docs[0].Text != "Is it late?" {
		t.Fatalf("one speaker alone read as %q", docs[0].Text)
	}
	// The part a compaction covers may hold one speaker's words alone: it
	// names them as the rest of the chat's prompt does.
	if docs := transcript(said[:1], time.UTC, true); docs[0].Text != "Speaker 1: Is it late?" {
		t.Fatalf("the first speaker of several read as %q", docs[0].Text)
	}
	if docs := transcript(said, time.UTC, true); docs[1].Text != "Speaker 2: Not yet.\nSpeaker 1: Good." {
		t.Fatalf("two speakers read as %q", docs[1].Text)
	}
}

// asSent is a reply's parts as its stream sends them, in order: the text as
// it is, and each voice the reply changed its own to in brackets.
func asSent(parts []spokenPart) string {
	var sent strings.Builder
	for _, part := range parts {
		sent.WriteString(part.text)
		if part.voice != nil {
			sent.WriteString("[" + part.voice.Voice + "]")
		}
	}
	return sent.String()
}

func TestSpokenReplyGoesOnAcrossAFoldOfItsLog(t *testing.T) {
	log := NewLog("run")
	s := &Stream{Run: log}
	put := func(event domain.Event) {
		kind, key := kindOf(event)
		s.mu.Lock()
		s.write(event, kind, key, api.Timestamp())
		s.mu.Unlock()
	}
	say := func(text string) { put(domain.TextChunk{MessageID: "reply", Role: "assistant", Delta: text}) }
	// The model changes its voice with a call, whose result tells the voice.
	revoice := func(call, voice string) {
		put(domain.ToolCallStart{ToolCallID: call, ToolCallName: domain.VoiceTool})
		put(domain.ToolCallResult{MessageID: "result-" + call, ToolCallID: call, Role: "tool", Content: api.Raw(domain.Voice{Model: "voxtral-tts", Voice: voice, Speed: 1})})
	}
	calls := map[string]bool{}
	say("One ")
	revoice("first", "iris")
	checkpoint, frames, first, _, _, done := log.Frames.read(0, true)
	parts, _, whole := unsent(checkpoint, frames, calls, 0, 0)
	done()
	if asSent(parts) != "One [iris]" || !whole {
		t.Fatalf("the reply's first words were read as %q", asSent(parts))
	}
	written, revoiced, from := len("One "), 1, first+len(frames)

	// The reader is behind when the log folds what came after those words:
	// it goes on after what it sent, and sends each change where it was made.
	say("two ")
	_, visible, cursor, _, _, release := log.Frames.Read(1)
	if cursor != 1 || len(visible) != 1 || !strings.Contains(string(visible[0]), "two ") {
		t.Fatalf("chat resumed at %d with %s", cursor, visible)
	}
	release()
	say("three ")
	revoice("second", "reed")
	say("four")
	log.Frames.fold(merged, s.activityFrame)
	say(" five")
	snapshot, visible, cursor, _, _, release := log.Frames.Read(1)
	if cursor != 4 || len(visible) != 1 || !strings.Contains(string(visible[0]), " five") || len(snapshot) == 0 {
		t.Fatalf("chat resumed after fold at %d with %s and %s", cursor, snapshot, visible)
	}
	for _, frame := range snapshot {
		if strings.Contains(string(frame), "TOOL_CALL") {
			t.Fatalf("voice control reached the chat checkpoint: %s", frame)
		}
	}
	release()
	checkpoint, frames, _, _, _, done = log.Frames.read(from, true)
	parts, _, whole = unsent(checkpoint, frames, calls, written, revoiced)
	done()
	if len(checkpoint) == 0 {
		t.Fatal("the log did not fold under the reader")
	}
	if !whole || asSent(parts) != "two three [reed]four five" {
		t.Fatalf("after the fold the reader had %q left to send", asSent(parts))
	}
}
