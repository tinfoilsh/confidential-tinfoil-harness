package api

import (
	"bytes"
	"encoding/json"
	"errors"
	"io"
	"net/http"
	"os"
	"reflect"
	"strconv"
	"strings"
	"time"
)

func Respond(w http.ResponseWriter, result any, err error) {
	w.Header().Set("Content-Type", "application/json")
	w.Header().Set("Cache-Control", "no-store")
	if secret, ok := result.(SecretResult); ok {
		defer secret.Clear()
		if err == nil {
			body := secret.AppendJSON(make([]byte, 0, 256))
			defer clear(body)
			w.Write(body)
			return
		}
	}
	if err != nil {
		e := AsError(err)
		if e.RetryAfter > 0 {
			w.Header().Set("Retry-After", strconv.Itoa(e.RetryAfter))
		}
		w.WriteHeader(e.HTTP)
		result = Object{"error": e}
	}
	if result == nil {
		result = Object{}
	}
	json.NewEncoder(w).Encode(result)
}

// SecretResult is a result that carries key material, such as the Bunker
// keys. Respond writes the JSON it appends, in place of encoding it, so
// that no buffer but its own, which it clears, holds the keys, and then
// clears the result.
type SecretResult interface {
	AppendJSON([]byte) []byte
	Clear()
}

const MaxRequestBody = 8 << 20

// ReadBody reads a request body of at most limit bytes that holds one JSON
// object.
func ReadBody(w http.ResponseWriter, r *http.Request, limit int64) (json.RawMessage, error) {
	r.Body = http.MaxBytesReader(w, r.Body, limit)
	body, err := ReadWipeable(r.Body)
	if err != nil {
		clear(body)
		return nil, BodyError(err, "Expected a JSON object")
	}
	if !IsObject(body) || !json.Valid(body) {
		clear(body)
		return nil, Err(400, "BAD_REQUEST", "Expected a JSON object")
	}
	return body, nil
}

const bodyReadChunk = 4 << 10

// ReadWipeable clears both the read scratch space and replaced growth buffers.
// The caller owns and clears the returned bytes.
func ReadWipeable(r io.Reader) ([]byte, error) {
	chunk := make([]byte, bodyReadChunk)
	defer clear(chunk)
	var buffer wipingBuffer
	_, err := io.CopyBuffer(&buffer, r, chunk)
	return buffer.data, err
}

type wipingBuffer struct{ data []byte }

func (b *wipingBuffer) Write(p []byte) (int, error) {
	if size := len(b.data) + len(p); size > cap(b.data) {
		next := make([]byte, len(b.data), max(size, 2*cap(b.data)))
		copy(next, b.data)
		clear(b.data)
		b.data = next
	}
	b.data = append(b.data, p...)
	return len(p), nil
}

// BodyError tells a body over the size limit, or one that stopped
// arriving, from a malformed one.
func BodyError(err error, malformed string) *Error {
	var tooLarge *http.MaxBytesError
	if errors.As(err, &tooLarge) {
		return Err(http.StatusRequestEntityTooLarge, "PAYLOAD_TOO_LARGE", "The request exceeds the size limit")
	}
	if errors.Is(err, os.ErrDeadlineExceeded) {
		return Err(http.StatusRequestTimeout, "REQUEST_TIMEOUT", "The request stopped sending its body")
	}
	return Err(400, "BAD_REQUEST", malformed)
}

// IdleBody ends a request whose body sends nothing for idle. The returned
// func lifts the limit once the body is read, so it cannot end the request
// after; left in place, it also bounds the server reading what a refused
// request still sends.
func IdleBody(w http.ResponseWriter, r *http.Request, idle time.Duration) func() {
	rc := http.NewResponseController(w)
	r.Body = &idleReader{ReadCloser: r.Body, rc: rc, idle: idle}
	return func() { rc.SetReadDeadline(time.Time{}) }
}

// idleReader gives each read of a body until the idle time to return.
type idleReader struct {
	io.ReadCloser
	rc   *http.ResponseController
	idle time.Duration
}

func (r *idleReader) Read(p []byte) (int, error) {
	r.rc.SetReadDeadline(time.Now().Add(r.idle))
	return r.ReadCloser.Read(p)
}

func IsObject(value json.RawMessage) bool {
	trimmed := bytes.TrimSpace(value)
	return len(trimmed) > 0 && trimmed[0] == '{'
}

// DecodeRequest decodes a JSON object into a request, naming the first
// field of the wrong type.
func DecodeRequest(body []byte, in any) error {
	return RequestError(json.Unmarshal(body, in))
}

// DecodeBody consumes the owned HTTP buffer after copying its fields.
func DecodeBody(body []byte, in any) error {
	defer clear(body)
	return DecodeRequest(body, in)
}

type KeyRequest struct {
	Key keyBytes `json:"key,omitempty"`
}

type keyBytes []byte

func (key *keyBytes) UnmarshalJSON(data []byte) error { return key.decode(data, "key") }

func (key *keyBytes) decode(data []byte, name string) error {
	clear(*key)
	*key = nil
	if bytes.Equal(data, []byte("null")) {
		return nil
	}
	if len(data) == 0 || data[0] != '"' {
		return Err(400, "BAD_REQUEST", name+" must be a base64 string")
	}
	if err := json.Unmarshal(data, (*[]byte)(key)); err != nil {
		return Err(400, "BAD_REQUEST", name+" must be a base64 string")
	}
	return nil
}

func (in *KeyRequest) ClearKey() {
	clear(in.Key)
	in.Key = nil
}

// BunkerKeysRequest carries a chat account's Bunker keys beside the content
// key, which the harness handles as it does the content key: they are kept
// as sent, read (Wire) only where a route serves Bunkers, so a harness that
// offers none reads past them as any member it does not know, and the
// route clears this copy once it has read it.
type BunkerKeysRequest struct {
	Bunker     bool            `json:"bunker,omitempty"`
	BunkerKeys json.RawMessage `json:"bunkerKeys,omitempty"`
}

// Wire is the keys the request sent, or nil when it sent none. The caller
// clears them.
func (in *BunkerKeysRequest) Wire() (*BunkerKeys, error) {
	if len(in.BunkerKeys) == 0 || string(in.BunkerKeys) == "null" {
		return nil, nil
	}
	if in.Bunker {
		return nil, Err(400, "BAD_REQUEST", "Send either bunker or bunkerKeys")
	}
	keys := new(BunkerKeys)
	if err := json.Unmarshal(in.BunkerKeys, keys); err != nil {
		keys.Clear()
		return nil, RequestError(err)
	}
	return keys, nil
}

// BunkerKeys are the Bunker keys as a request or response carries them:
// each the base64 encoding of 32 bytes.
type BunkerKeys struct {
	Owner     keyBytes `json:"owner"`
	Workspace keyBytes `json:"workspace"`
}

func (k *BunkerKeys) UnmarshalJSON(data []byte) error {
	var wire struct {
		Owner, Workspace json.RawMessage
	}
	defer func() { clear(wire.Owner); clear(wire.Workspace) }()
	if err := json.Unmarshal(data, &wire); err != nil {
		return Err(400, "BAD_REQUEST", "bunkerKeys must be an object")
	}
	k.Clear()
	if err := k.Owner.decode(wire.Owner, "bunkerKeys.owner"); err != nil {
		return err
	}
	return k.Workspace.decode(wire.Workspace, "bunkerKeys.workspace")
}

// Clear wipes both keys.
func (k *BunkerKeys) Clear() {
	clear(k.Owner)
	clear(k.Workspace)
	k.Owner, k.Workspace = nil, nil
}

func (in *BunkerKeysRequest) ClearBunkerKeys() {
	clear(in.BunkerKeys)
	in.BunkerKeys = nil
}

func RequestError(err error) error {
	var refused *Error
	if errors.As(err, &refused) {
		return refused
	}
	var mistyped *json.UnmarshalTypeError
	if err == nil || !errors.As(err, &mistyped) || mistyped.Field == "" {
		if err != nil {
			return Err(400, "BAD_REQUEST", "Expected a JSON object")
		}
		return nil
	}
	// A field path names list items by index; the field is the last name.
	path := strings.Split(mistyped.Field, ".")
	for len(path) > 1 {
		if _, err := strconv.Atoi(path[len(path)-1]); err != nil {
			break
		}
		path = path[:len(path)-1]
	}
	return Err(400, "BAD_REQUEST", path[len(path)-1]+" must be "+jsonKind(mistyped.Type))
}

func jsonKind(t reflect.Type) string {
	for t.Kind() == reflect.Pointer {
		t = t.Elem()
	}
	switch t.Kind() {
	case reflect.String:
		return "a string"
	case reflect.Bool:
		return "a boolean"
	case reflect.Slice, reflect.Array:
		return "an array"
	case reflect.Struct, reflect.Map:
		return "an object"
	}
	return "a number"
}

// Nullable is a field whose absence differs from null: null clears what
// absence leaves as it is.
type Nullable[T any] struct {
	Set, invalid bool
	Value        *T
}

func (n *Nullable[T]) UnmarshalJSON(b []byte) error {
	n.Set = true
	if string(b) == "null" {
		return nil
	}
	n.Value = new(T)
	if json.Unmarshal(b, n.Value) != nil {
		n.Value, n.invalid = nil, true
	}
	return nil
}

func (n Nullable[T]) IsZero() bool                 { return !n.Set }
func (n Nullable[T]) MarshalJSON() ([]byte, error) { return json.Marshal(n.Value) }

// check refuses a value of the wrong type, as decoding refuses other fields.
func (n Nullable[T]) Check(name string) error {
	if n.invalid {
		return Err(400, "BAD_REQUEST", name+" must be "+jsonKind(reflect.TypeFor[T]()))
	}
	return nil
}

// maxIDLength bounds the ids a caller names its rows with. A thread id is
// echoed into every frame of its run's log, so an unbounded one is an
// unbounded frame.
const maxIDLength = 128

// IsIdentifier holds a caller's id to printable ASCII, short of the length at
// which it stops being a name.
func IsIdentifier(s string) bool {
	if len(s) > maxIDLength {
		return false
	}
	for _, r := range s {
		if r < ' ' || r > '~' {
			return false
		}
	}
	return true
}

// RequireID refuses an id that cannot name a row. Ids become path segments
// of the control plane's URLs, so the dot segments are refused.
func RequireID(field, id string) error {
	if id == "" || id == "." || id == ".." || !IsIdentifier(id) || strings.ContainsAny(id, "/\\?#") {
		return Err(400, "BAD_REQUEST", field+" must be a valid identifier")
	}
	return nil
}
