package api

import (
	"encoding/json"
	"time"
)

// Object is JSON whose shape the harness does not own: tool output, model
// messages, downstream errors, and the model catalog.
type Object map[string]any

func Raw(v any) json.RawMessage { b, _ := json.Marshal(v); return b }

func Str(v any) string { s, _ := v.(string); return s }
func Obj(v any) Object {
	switch m := v.(type) {
	case Object:
		return m
	case map[string]any:
		return Object(m)
	}
	return Object{}
}
func Arr(v any) []any {
	a, _ := v.([]any)
	if values, ok := v.([]Object); ok {
		for _, value := range values {
			a = append(a, value)
		}
	}
	if a == nil {
		return []any{}
	}
	return a
}
func Bool(v any, fallback bool) bool {
	b, ok := v.(bool)
	if ok {
		return b
	}
	return fallback
}
func Int(v any) int {
	switch n := v.(type) {
	case float64:
		return int(n)
	case int:
		return n
	case int64:
		return int(n)
	case json.Number:
		i, _ := n.Int64()
		return int(i)
	}
	return 0
}

func Now() time.Time    { return time.Now().UTC() }
func Timestamp() string { return Now().Format(time.RFC3339Nano) }
func FirstString(values ...any) string {
	for _, v := range values {
		if s := Str(v); s != "" {
			return s
		}
	}
	return ""
}

// Values bounds how many values JSON text holds, counted without decoding
// it: each comma, and each opening bracket and brace, outside its strings.
// In valid JSON that is at least one for each array element and object
// member, so a reader bounds by it what decoding the text would make,
// before it does.
func Values(data []byte) int {
	count, quoted, escaped := 0, false, false
	for _, c := range data {
		switch {
		case escaped:
			escaped = false
		case quoted:
			escaped, quoted = c == '\\', c != '"'
		case c == '"':
			quoted = true
		case c == ',' || c == '[' || c == '{':
			count++
		}
	}
	return count
}

// Parsed is the JSON value b holds, or nil.
func Parsed(b []byte) any { var value any; json.Unmarshal(b, &value); return value }
