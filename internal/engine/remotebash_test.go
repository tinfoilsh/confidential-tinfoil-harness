package engine

import (
	"testing"
	"time"
)

// The model is told how long a command may run in words, as "5 minutes",
// not as Go formats a duration ("5m0s").
func TestACommandsTimeIsToldInWords(t *testing.T) {
	for d, want := range map[time.Duration]string{
		5 * time.Minute:       "5 minutes",
		time.Minute:           "1 minute",
		90 * time.Second:      "90 seconds",
		50 * time.Millisecond: "50ms",
	} {
		if got := inWords(d); got != want {
			t.Errorf("%v reads as %q, want %q", d, got, want)
		}
	}
}
