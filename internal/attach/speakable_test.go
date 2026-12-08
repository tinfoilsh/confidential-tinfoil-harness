package attach

import (
	"strings"
	"testing"
)

// unclosedMath is the longest text read aloud as one paragraph of lines that
// each open math no later line closes.
var unclosedMath = strings.Repeat(`\$$`+"\n", MaxSpeechText/4)

func BenchmarkSpeakableTextWithUnclosedMath(b *testing.B) {
	for b.Loop() {
		speakableText(unclosedMath)
	}
}
