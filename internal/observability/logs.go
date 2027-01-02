package observability

import (
	"context"
	"fmt"
	"io"
	"log"
	"log/slog"
)

// ServeLogs switches a process from startup diagnostics to handling private
// requests. Messages must be static. Library log.Printf calls can interpolate
// whole requests, so only structured logs go to the service log.
func ServeLogs(out io.Writer) {
	slog.SetDefault(slog.New(serviceHandler{Handler: slog.NewTextHandler(out, nil)}))
	log.SetOutput(io.Discard)
}

// Filter the caller's attributes before TextHandler adds time, level and msg.
// Only top-level fields are allowed; group names are caller-supplied too.
type serviceHandler struct {
	slog.Handler
	grouped bool
}

func (h serviceHandler) Handle(ctx context.Context, r slog.Record) error {
	clean := slog.NewRecord(r.Time, r.Level, r.Message, r.PC)
	if !h.grouped {
		r.Attrs(func(a slog.Attr) bool {
			clean.AddAttrs(serviceField(a))
			return true
		})
	}
	return h.Handler.Handle(ctx, clean)
}

func (h serviceHandler) WithAttrs(attrs []slog.Attr) slog.Handler {
	if !h.grouped {
		for i, a := range attrs {
			attrs[i] = serviceField(a)
		}
		h.Handler = h.Handler.WithAttrs(attrs)
	}
	return h
}

func (h serviceHandler) WithGroup(name string) slog.Handler {
	h.grouped = h.grouped || name != ""
	return h
}

func serviceField(a slog.Attr) slog.Attr {
	// Errors can quote model responses, connector URLs and remote commands.
	if err, ok := a.Value.Any().(error); ok {
		return slog.String("errorType", fmt.Sprintf("%T", err))
	}
	switch a.Key {
	case "stack", "task", "model", "format", "code", "tool":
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
