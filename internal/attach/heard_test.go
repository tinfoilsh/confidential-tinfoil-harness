package attach

import (
	"strings"
	"testing"
)

// The pairs are transcripts the speech model gave for one recording, first
// as it read it best and then sampled.
func TestATranscriptIsHeardWhenTheSampledOneRepeatsIt(t *testing.T) {
	for name, tc := range map[string]struct {
		transcript, sampled string
		heard               bool
	}{
		"the same words":              {"Please remind me to call my sister tomorrow at 9.", "Please remind me to call my sister tomorrow at 9.", true},
		"other case and punctuation":  {"Bonjour! Pouvez-vous me dire quel temps il fera demain à Paris?", "bonjour. pouvez-vous me dire quel temps il fera demain à Paris", true},
		"one word":                    {"Okay.", "Okay.", true},
		"a misheard word among many":  {"Dütenmorgen, ich möchte einen Termin für nächste Woche vereinbaren.", "Guten Morgen, ich möchte einen Termin für nächste Woche vereinbaren.", true},
		"characters without spaces":   {"明日の午後三時に会議があります。", "明日の午後3時に会議があります", true},
		"silence, as the model fills": {"La mayoría de los casos de la enfermedad de Lyme se producen en el noreste de los Estados Unidos, en la región de los Grandes Lagos y en el norte de California.", "Cuando la intención es hacer de una empresa rentable, se divide en seis cuerpos.", false},
		"noise, answered as a chat":   {"I'm sorry, but I can't provide a response to that.", "I'm sorry for the confusion, but it's not quite clear what you would like me to do here.", false},
		"another language sampled":    {"Dütenmorgen, ich möchte einen Termin für nächste Woche vereinbaren.", "Good morning. I would like to make an appointment for next week.", false},
		"no words":                    {".", ".", false},
		"nothing sampled":             {"Bye.", "", false},
		"nothing at all":              {"", "", false},
	} {
		if got := heard(tc.transcript, tc.sampled); got != tc.heard {
			t.Errorf("%s: heard %v", name, got)
		}
	}
}

func TestOnlyTheFirstWordsOfALongTranscriptAreCompared(t *testing.T) {
	long, other := "", ""
	for range comparedWords {
		long += "same "
		other += "same "
	}
	// What follows the compared words may differ without the transcript
	// counting as made up.
	for range comparedWords {
		long += "left "
		other += "right "
	}
	if !heard(long, other) || len(spokenWords(long)) != comparedWords {
		t.Fatalf("a long transcript was compared over %d words", len(spokenWords(long)))
	}
	// A word and a character without a space after it end at the bound too.
	mixed := strings.Repeat("same ", comparedWords-2) + "last明日の午後"
	if got := spokenWords(mixed); len(got) != comparedWords || got[comparedWords-1] != "明" {
		t.Fatalf("a transcript of two scripts was compared over %d words, the last %q", len(got), got[len(got)-1])
	}
}
