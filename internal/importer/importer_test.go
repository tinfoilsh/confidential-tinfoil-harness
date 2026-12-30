package importer

import (
	"encoding/json"
	"errors"
	"slices"
	"strings"
	"testing"
)

func TestRecordLimitAppliesToEachConversation(t *testing.T) {
	const small = `{"name":"one"}`
	const large = `{"name":"too long"}`
	var seen []string
	read := func(input string) error {
		seen = nil
		return Records(strings.NewReader(input), int64(len(small)), func(record json.RawMessage) error {
			seen = append(seen, string(record))
			return nil
		})
	}
	if err := read("[\n  " + small + ",\n  " + small + ",\n  " + small + "\n]"); err != nil || !slices.Equal(seen, []string{small, small, small}) {
		t.Fatalf("split history: %v, %v", seen, err)
	}
	if err := read(`[` + small + `,` + large + `]`); !errors.Is(err, ErrRecordTooLarge) || !slices.Equal(seen, []string{small}) {
		t.Fatalf("oversized second record: %v, %v", seen, err)
	}
}
