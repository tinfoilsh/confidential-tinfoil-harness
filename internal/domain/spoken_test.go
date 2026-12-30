package domain

import (
	"slices"
	"testing"
)

func TestSpokenPartsAreKeptByWhoSaidThemInARow(t *testing.T) {
	heard := HeardParts([]SpokenPart{
		{Speaker: 1, Text: " Hello. "}, {Speaker: 1, Text: "Are you there?"}, {Speaker: 1, Text: "  "},
		{Text: "Yes."}, {Text: "Here."}, {Speaker: -3, Text: "Still."},
		{Name: "Ada", Text: "Good."}, {Name: " Ada ", Text: "Fine."}, {Speaker: 2, Text: "Fine."},
	})
	if !slices.Equal(heard, []SpokenPart{
		{Speaker: 1, Text: "Hello. Are you there?"}, {Text: "Yes. Here. Still."}, {Name: "Ada", Text: "Good. Fine."}, {Speaker: 2, Text: "Fine."},
	}) {
		t.Fatalf("the parts as kept: %+v", heard)
	}
	// The content holds no name, and the model's lines name who is known.
	if words := SpokenWords(heard); words != "Hello. Are you there?\n\nYes. Here. Still.\n\nGood. Fine.\n\nFine." {
		t.Fatalf("the content: %q", words)
	}
	if lines := SpokenLines(heard); lines != "Speaker 1: Hello. Are you there?\nYes. Here. Still.\nAda: Good. Fine.\nSpeaker 2: Fine." {
		t.Fatalf("the lines a model reads: %q", lines)
	}
	if HeardParts([]SpokenPart{{Speaker: 1, Text: " "}}) != nil {
		t.Fatal("parts without words were kept")
	}
	// What a speaker said to someone else stays apart from what they said
	// to the assistant.
	aside := HeardParts([]SpokenPart{
		{Speaker: 1, Text: "Are you coming?", Overheard: true}, {Speaker: 1, Text: "Tonight?", Overheard: true}, {Speaker: 1, Text: "How far is it?"},
	})
	if !slices.Equal(aside, []SpokenPart{{Speaker: 1, Text: "Are you coming? Tonight?", Overheard: true}, {Speaker: 1, Text: "How far is it?"}}) {
		t.Fatalf("overheard parts as kept: %+v", aside)
	}
}

func TestOnlyTheWordsOfTwoKnownSpeakersMakeSeveral(t *testing.T) {
	said := func(parts ...SpokenPart) Message { return Message{Role: "user", Spoken: parts} }
	for name, tc := range map[string]struct {
		messages []Message
		several  bool
	}{
		"no spoken question":            {[]Message{{Role: "user", Content: "typed"}}, false},
		"one speaker in two questions":  {[]Message{said(SpokenPart{Speaker: 1, Text: "a"}), said(SpokenPart{Speaker: 1, Text: "b"}, SpokenPart{Text: "c"})}, false},
		"two speakers in one question":  {[]Message{said(SpokenPart{Speaker: 1, Text: "a"}, SpokenPart{Speaker: 2, Text: "b"})}, true},
		"two speakers in two questions": {[]Message{said(SpokenPart{Speaker: 2, Text: "a"}), {Role: "assistant"}, said(SpokenPart{Speaker: 1, Text: "b"})}, true},
		"a named and a numbered one":    {[]Message{said(SpokenPart{Name: "Ada", Text: "a"}, SpokenPart{Speaker: 1, Text: "b"})}, true},
	} {
		if got := SeveralSpeakers(tc.messages); got != tc.several {
			t.Errorf("%s: several speakers %v", name, got)
		}
	}
}
