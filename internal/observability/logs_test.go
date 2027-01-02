package observability

import (
	"bytes"
	"fmt"
	"log"
	"log/slog"
	"strings"
	"testing"
)

func TestServingLogsKeepStatusWithoutPrivateFieldsOrErrorText(t *testing.T) {
	previous, output, flags := slog.Default(), log.Writer(), log.Flags()
	t.Cleanup(func() {
		slog.SetDefault(previous)
		log.SetOutput(output)
		log.SetFlags(flags)
	})
	var logs bytes.Buffer
	ServeLogs(&logs)
	const private = "private-document.pdf"
	slog.Warn("could not copy", "error", fmt.Errorf("read %s", private), "file", private, "status", 503)
	log.Printf("remote response: %s", private)
	got := logs.String()
	if strings.Contains(got, private) || !strings.Contains(got, "status=503") || !strings.Contains(got, "errorType=") {
		t.Fatalf("unexpected service log: %s", got)
	}
}
