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
	const file, detail, response = "private-document.pdf", "private-read-error", "private-response"
	logger := slog.With("file", file, "msg", "private-override", "status", 503)
	logger.Warn("could not copy", "error", fmt.Errorf("read %s: %s", file, detail), "time", "private-time", "level", "private-level")
	logger.WithGroup("private-group").Warn("retry", "model", "private-model")
	log.Printf("remote response: %s", response)
	got := logs.String()
	for _, forbidden := range []string{file, detail, response, "private-override", "private-time", "private-level", "private-group", "private-model"} {
		if strings.Contains(got, forbidden) {
			t.Errorf("log contains %s", forbidden)
		}
	}
	for _, want := range []string{`msg="could not copy"`, "level=WARN", "time=", "status=503", "errorType=", "msg=retry"} {
		if !strings.Contains(got, want) {
			t.Errorf("missing %s in service log: %s", want, got)
		}
	}
}
