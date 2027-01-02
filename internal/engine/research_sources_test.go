package engine

import (
	"bytes"
	"context"
	"fmt"
	"io"
	"log/slog"
	"strings"
	"testing"

	"github.com/tinfoilsh/confidential-tinfoil-harness/internal/bunker"
)

type failingSourceWriter struct {
	bunker.Session
	name string
}

func (w *failingSourceWriter) PutResearchSource(_ context.Context, _, name string, _ io.Reader) error {
	w.name = name
	return fmt.Errorf("cannot write %s: private-storage-detail", name)
}

func TestResearchWriteFailureKeepsSearchTermsOutOfLogs(t *testing.T) {
	var logs bytes.Buffer
	previous := slog.Default()
	slog.SetDefault(slog.New(slog.NewTextHandler(&logs, nil)))
	t.Cleanup(func() { slog.SetDefault(previous) })

	vault := newResearchVault(nil)
	vault.recordToolOutput("web_search", `{"query":"confidentialacquisition"}`, `{"results":[{"title":"report"}]}`)
	writer := new(failingSourceWriter)
	if err := vault.flush(t.Context(), writer, "chat"); err != nil {
		t.Fatal(err)
	}
	if !strings.Contains(writer.name, "confidentialacquisition") || !vault.hasPending() {
		t.Fatal("the private source was not left pending after a failed write")
	}
	if !strings.Contains(logs.String(), "could not be archived") || strings.Contains(logs.String(), "confidentialacquisition") || strings.Contains(logs.String(), "private-storage-detail") {
		t.Fatalf("unexpected research failure log: %s", logs.String())
	}
}
