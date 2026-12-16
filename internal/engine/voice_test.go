package engine

import (
	"testing"

	"github.com/tinfoilsh/confidential-tinfoil-harness/internal/api"
	"github.com/tinfoilsh/confidential-tinfoil-harness/internal/domain"
)

func TestSpokenReplyGoesOnAcrossAFoldOfItsLog(t *testing.T) {
	log := NewLog("run")
	s := &Stream{Run: log}
	say := func(text string) {
		event := domain.TextChunk{MessageID: "reply", Role: "assistant", Delta: text}
		kind, key := kindOf(event)
		s.mu.Lock()
		s.write(event, kind, key, api.Timestamp())
		s.mu.Unlock()
	}
	say("One ")
	checkpoint, frames, first, _, _, done := log.Frames.Read(0)
	text, _, whole := unsent(checkpoint, frames, 0)
	done()
	if text != "One " || !whole {
		t.Fatalf("the reply's first words were read as %q", text)
	}
	written, from := len(text), first+len(frames)

	// The reader is behind when the log folds what came after those words.
	say("two ")
	say("three")
	log.Frames.fold(merged, s.activityFrame)
	say(" four")
	checkpoint, frames, _, _, _, done = log.Frames.Read(from)
	text, _, whole = unsent(checkpoint, frames, written)
	done()
	if len(checkpoint) == 0 {
		t.Fatal("the log did not fold under the reader")
	}
	if !whole || text != "two three four" {
		t.Fatalf("after the fold the reader had %q left to send", text)
	}
}
