package attach

import (
	"regexp"
	"strings"
	"unicode"
)

// productName is this product's name, and misheard how the speech model has
// written it for a user who said it: as one word that is none in any
// language.
const productName = "Tinfoil"

var misheard = regexp.MustCompile(`(?i)\bthin-?file\b`)

// The speech model writes a sentence of its own for a recording that holds
// no speech: the same one each time it reads the recording as it thinks
// best, and another each time its choices are sampled. Words that are in a
// recording come out the same both ways. So a recording is transcribed
// twice at once, and its transcript is kept only when the sampled one
// repeats it.
const (
	// sampledTemperature is how freely the second transcript's words are
	// chosen: enough for what the model makes up to change, and too little
	// for it to write speech in another language.
	sampledTemperature = "0.5"
	// groundedShare is how much of the longer transcript the two have to
	// hold in common, word for word and in order, for the words to count as
	// heard. Transcripts of speech shared nine words in ten or more when
	// this was measured, and what the model made up for silence and noise
	// three in ten or fewer.
	groundedShare = 0.5
	// comparedWords bounds the words of each transcript that are compared,
	// so that a long recording's transcripts are compared in little time.
	// The question is whether a recording holds speech at all: one that
	// begins with it keeps its transcript, whatever a later stretch of
	// silence added to it.
	comparedWords = 400
)

// unspaced are the scripts written without spaces between words, of which
// each character is compared as a word.
var unspaced = []*unicode.RangeTable{unicode.Han, unicode.Hiragana, unicode.Katakana, unicode.Thai, unicode.Lao, unicode.Khmer, unicode.Myanmar}

// spokenWords is a transcript's first words as they are compared: in lower
// case and without punctuation.
func spokenWords(transcript string) []string {
	var words []string
	var word strings.Builder
	end := func() {
		if word.Len() > 0 {
			words = append(words, word.String())
			word.Reset()
		}
	}
	for _, r := range transcript {
		if len(words) >= comparedWords {
			break
		}
		switch {
		case unicode.In(r, unspaced...):
			end()
			words = append(words, string(r))
		case unicode.IsLetter(r) || unicode.IsNumber(r) || unicode.IsMark(r):
			word.WriteRune(unicode.ToLower(r))
		default:
			end()
		}
	}
	end()
	return words[:min(len(words), comparedWords)]
}

// inCommon is how many words two transcripts hold in common in the same
// order: the length of their longest common subsequence.
func inCommon(one, other []string) int {
	longest := make([]int, len(other)+1)
	for _, word := range one {
		before := 0
		for at, twin := range other {
			kept := longest[at+1]
			if word == twin {
				longest[at+1] = before + 1
			} else {
				longest[at+1] = max(longest[at+1], longest[at])
			}
			before = kept
		}
	}
	return longest[len(other)]
}

// heard reports whether a transcript holds words that are in its recording:
// it has words, and the sampled transcript of the same recording repeats
// groundedShare of the longer of the two.
func heard(transcript, sampled string) bool {
	said, again := spokenWords(transcript), spokenWords(sampled)
	if len(said) == 0 {
		return false
	}
	return float64(inCommon(said, again)) >= groundedShare*float64(max(len(said), len(again)))
}
