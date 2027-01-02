package observability

import (
	"fmt"
	"io"
	"log"
	"log/slog"
)

// ServeLogs switches a process from startup diagnostics to handling private
// requests. Messages must be static. Library log.Printf calls can interpolate
// whole requests, so only structured logs go to the service log.
func ServeLogs(out io.Writer) {
	slog.SetDefault(slog.New(slog.NewTextHandler(out, &slog.HandlerOptions{ReplaceAttr: serviceField})))
	log.SetOutput(io.Discard)
}

func serviceField(_ []string, a slog.Attr) slog.Attr {
	// Errors can quote model responses, connector URLs and remote commands.
	if err, ok := a.Value.Any().(error); ok {
		return slog.String("errorType", fmt.Sprintf("%T", err))
	}
	switch a.Key {
	case slog.TimeKey, slog.LevelKey, slog.MessageKey, "stack":
		return a
	case "task", "model", "format", "code", "tool":
		if a.Value.Kind() == slog.KindString {
			return a
		}
	case "count", "deleted", "chats", "status", "elapsed", "duration", "callerPays", "canceled", "promptTokens", "completionTokens":
		switch a.Value.Kind() {
		case slog.KindInt64, slog.KindUint64, slog.KindDuration, slog.KindBool:
			return a
		}
	}
	return slog.Attr{}
}
