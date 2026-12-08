package inference

import (
	"strconv"
	"strings"
	"testing"
	"time"
)

// A word is counted in time that grows with its length, not with its
// square: a word of a few hundred kilobytes, which the tokenizer alone takes
// tens of seconds over, is counted at once.
func TestALongWordIsCountedAtOnce(t *testing.T) {
	word := strings.Repeat("a", 256<<10)
	started := time.Now()
	if count := Tokens(word); count < len(word)/8 {
		t.Fatalf("the word was counted as %d tokens", count)
	}
	if took := time.Since(started); took > 5*time.Second {
		t.Fatalf("counting the word took %v", took)
	}
}

// Text that is not UTF-8 has no rune for a piece to end at, and is counted
// all the same.
func TestTextThatIsNotUTF8IsCounted(t *testing.T) {
	if count := Tokens(strings.Repeat("\x80", 4*tokenizedPiece)); count == 0 {
		t.Fatal("bytes that are no text were counted as nothing")
	}
}

// BenchmarkTokens counts the tokens of one unbroken run of letters, the
// tokenizer's hardest text, and of prose, at sizes a request can hold.
func BenchmarkTokens(b *testing.B) {
	for _, size := range []int{1 << 20, 4 << 20, 16 << 20} {
		for name, text := range map[string]string{
			"run":   strings.Repeat("a", size),
			"prose": strings.Repeat("The quick brown fox jumps over the lazy dog. ", size/45),
		} {
			b.Run(name+"/"+strconv.Itoa(size>>20)+"MiB", func(b *testing.B) {
				b.SetBytes(int64(len(text)))
				for b.Loop() {
					Tokens(text)
				}
			})
		}
	}
}
