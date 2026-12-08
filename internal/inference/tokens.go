package inference

import (
	"strings"
	"sync"
	"unicode/utf8"

	"github.com/tiktoken-go/tokenizer"
)

var encoder = sync.OnceValue(func() tokenizer.Codec {
	enc, err := tokenizer.Get(tokenizer.Cl100kBase)
	if err != nil {
		panic(err)
	}
	return enc
})

// tokenizedPiece is the most text the tokenizer reads at once. It reads a
// word in time that grows with the square of the word's length, so text is
// read in pieces, each cut before a space where one can be: a word longer
// than a piece is counted in parts, a little high.
const tokenizedPiece = 256

// Tokens estimates how many tokens a model reads of s. Models tokenize
// differently, so a budget built on it keeps a margin.
func Tokens(s string) int {
	total := 0
	for s != "" {
		piece := s[:pieceEnd(s)]
		count, err := encoder().Count(piece)
		if err != nil {
			count = len(piece)
		}
		total, s = total+count, s[len(piece):]
	}
	return total
}

// pieceEnd is where the piece of s the tokenizer reads next ends.
func pieceEnd(s string) int {
	if len(s) <= tokenizedPiece {
		return len(s)
	}
	if space := strings.LastIndexAny(s[:tokenizedPiece], " \t\r\n"); space > 0 {
		return space
	}
	// A rune's first byte is within utf8.UTFMax of each of its bytes. Text
	// that is not UTF-8 has none to cut at, and is cut where the piece ends.
	for end := tokenizedPiece; end > tokenizedPiece-utf8.UTFMax; end-- {
		if utf8.RuneStart(s[end]) {
			return end
		}
	}
	return tokenizedPiece
}
