package server

import (
	"bytes"
	"cmp"
	"encoding/binary"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"math"
	"net/http"
	"net/http/httptest"
	"reflect"
	"slices"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"
	"unicode/utf8"

	"github.com/tinfoilsh/confidential-tinfoil-harness/internal/api"
	"github.com/tinfoilsh/confidential-tinfoil-harness/internal/attach"
	"github.com/tinfoilsh/confidential-tinfoil-harness/internal/auth"
	"github.com/tinfoilsh/confidential-tinfoil-harness/internal/controlplane"
	"github.com/tinfoilsh/confidential-tinfoil-harness/internal/domain"
	usagereporting "github.com/tinfoilsh/usage-reporting-go"
)

func TestSpeechStreamsTheRoutersAudio(t *testing.T) {
	pcm := []byte{0x01, 0x00, 0xff, 0x7f, 0x00, 0x80}
	var got atomic.Value
	h := routerHarness(t, func(w http.ResponseWriter, r *http.Request) {
		var body map[string]any
		json.NewDecoder(r.Body).Decode(&body)
		got.Store(api.Object{"path": r.URL.Path, "auth": r.Header.Get("Authorization"), "body": body})
		w.Header().Set("Content-Type", "audio/pcm")
		w.Write(pcm[:2])
		w.(http.Flusher).Flush()
		w.Write(pcm[2:])
	})
	for _, tc := range []struct {
		user, auth string
		in         api.Object
	}{
		{"", "Bearer free_anonymous-key", api.Object{"text": "  Hello there.  "}},
		{"alice", "Bearer " + tradedTokenOf(chatTokenOf("alice")), api.Object{"text": "Hello there."}},
	} {
		response := postRoute(h, "/v1/speech", tc.in, tc.user)
		if response.Code != 200 || response.Header().Get("Content-Type") != "audio/pcm" || response.Header().Get("Cache-Control") != "no-store" || !bytes.Equal(response.Body.Bytes(), pcm) {
			t.Fatalf("HTTP %d %q: %x", response.Code, response.Header().Get("Content-Type"), response.Body.Bytes())
		}
		want := api.Object{"path": "/v1/audio/speech", "auth": tc.auth, "body": map[string]any{"model": "qwen3-tts", "voice": attach.SpeechVoice, "instructions": attach.SpeechInstructions, "input": "Hello there.", "response_format": "pcm", "stream_format": "audio"}}
		if !reflect.DeepEqual(got.Load(), want) {
			t.Fatalf("router got %v, want %v", got.Load(), want)
		}
	}
	var session struct {
		Features map[string]bool `json:"features"`
	}
	json.Unmarshal(postRoute(h, "/v1/session", api.Object{}, "").Body.Bytes(), &session)
	if !session.Features["speech"] {
		t.Fatal("the session does not advertise speech")
	}
}

func TestSpeechRefusesWhatTheClientWouldNotSend(t *testing.T) {
	var calls atomic.Int32
	h := routerHarness(t, func(w http.ResponseWriter, r *http.Request) {
		calls.Add(1)
		w.Header().Set("Content-Type", "audio/pcm")
		w.Write([]byte{0, 0})
	})
	for _, tc := range []struct {
		in   api.Object
		want int
		code string
	}{
		{api.Object{"text": strings.Repeat("a", attach.MaxSpeechText+1)}, 413, "PAYLOAD_TOO_LARGE"},
		{api.Object{"text": " \n "}, 400, "BAD_REQUEST"},
		{api.Object{}, 400, "BAD_REQUEST"},
		{api.Object{"text": 42}, 400, "BAD_REQUEST"},
		{api.Object{"messageId": "m1"}, 400, "BAD_REQUEST"},
		{api.Object{"threadId": "chat-1", "messageId": "m1", "key": keyBase64(randomKey())}, 401, "UNAUTHENTICATED"},
		{api.Object{"threadId": "chat-1", "messageId": "m1", "local": true}, 400, "BAD_REQUEST"},
		{api.Object{"threadId": "chat-1", "messageId": "m9", "local": true, "thread": priorThread()}, 404, "THREAD_NOT_FOUND"},
		// A device chat named by the id it holds is named by one a row could have.
		{api.Object{"messageId": "m1", "local": true, "thread": api.Object{"id": strings.Repeat("a", 129), "messages": []any{api.Object{"id": "m1", "role": "user", "content": "Hello"}}}}, 400, "BAD_REQUEST"},
		// A reply of only code has nothing to read, which its client tells apart from a request it got wrong.
		{api.Object{"threadId": "chat-1", "messageId": "m2", "local": true, "thread": api.Object{"messages": []any{api.Object{"id": "m2", "role": "assistant", "content": "```\ncode\n```"}}}}, 400, "NOTHING_TO_READ"},
	} {
		response := postRoute(h, "/v1/speech", tc.in, "")
		var body struct {
			Error api.Error `json:"error"`
		}
		json.Unmarshal(response.Body.Bytes(), &body)
		if response.Code != tc.want || body.Error.Code != tc.code {
			t.Errorf("%v: HTTP %d %s, want %d %s", tc.in, response.Code, body.Error.Code, tc.want, tc.code)
		}
	}
	r := httptest.NewRequest("POST", "/v1/speech", bytes.NewReader(api.Raw(api.Object{"text": "Hello"})))
	w := httptest.NewRecorder()
	h.routes().ServeHTTP(w, r)
	if w.Code != 401 || calls.Load() != 0 {
		t.Fatalf("speech without a credential: HTTP %d, router calls %d", w.Code, calls.Load())
	}
}

func TestSpeechPassesOnRefusalsWithTheirDelay(t *testing.T) {
	for _, tc := range []struct {
		name, contentType, retryAfter, body string
		status, want                        int
		code                                string
	}{
		{"rate limited", "application/json", "4", `{"error":{"message":"Rate limit reached for requests. Retry after 4 seconds.","type":"rate_limit_error","code":"rate_limit_exceeded"}}`, 429, 429, "RATE_LIMITED"},
		{"exhausted quota", "application/json", "", `{"error":{"message":"Daily request limit reached.","type":"insufficient_quota","code":"insufficient_quota"}}`, 429, 429, "QUOTA_EXHAUSTED"},
		{"not audio", "audio/wav", "", "RIFF", 200, 502, "UPSTREAM_REFUSED"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			h := routerHarness(t, func(w http.ResponseWriter, r *http.Request) {
				w.Header().Set("Content-Type", tc.contentType)
				if tc.retryAfter != "" {
					w.Header().Set("Retry-After", tc.retryAfter)
				}
				w.WriteHeader(tc.status)
				io.WriteString(w, tc.body)
			})
			response := postRoute(h, "/v1/speech", api.Object{"text": "Hello"}, "")
			var body struct {
				Error api.Error `json:"error"`
			}
			json.Unmarshal(response.Body.Bytes(), &body)
			if response.Code != tc.want || body.Error.Code != tc.code || response.Header().Get("Retry-After") != tc.retryAfter {
				t.Fatalf("HTTP %d Retry-After %q: %s", response.Code, response.Header().Get("Retry-After"), response.Body.String())
			}
		})
	}
}

// A message is read aloud from its markdown as it is spoken: its pieces are
// synthesized two at a time and stream back in order as one response, and
// its code never reaches the speech model.
func TestAMessageIsReadAloudInOrderWithoutItsCode(t *testing.T) {
	var mu sync.Mutex
	var asked []string
	second := make(chan struct{})
	another := sync.OnceFunc(func() { close(second) })
	var overlapped atomic.Bool
	h := routerHarness(t, func(w http.ResponseWriter, r *http.Request) {
		var body struct {
			Input string `json:"input"`
		}
		json.NewDecoder(r.Body).Decode(&body)
		mu.Lock()
		asked = append(asked, body.Input)
		mu.Unlock()
		if strings.HasPrefix(body.Input, "Sentence 1 ") {
			// The first piece answers only once another is asked for.
			select {
			case <-second:
				overlapped.Store(true)
			case <-time.After(5 * time.Second):
			}
		} else if strings.HasPrefix(body.Input, "Sentence ") {
			another()
		}
		w.Header().Set("Content-Type", "audio/pcm")
		io.WriteString(w, "<"+body.Input+">")
	})
	rows := h.store.Rows.(*memoryRows)
	key := rows.key
	reply := "# Trip plan\n\nPack light, see [the guide](https://guide.test) and [1](https://cite.test). More at https://bare.test.\n\n" +
		"```python\nprint(\"never read\")\n```\n\n![a map](https://img.test/map.png)\n\nUse `rsync` and compute $x^2$ steps.[^1]\n\n[^1]: A footnote nobody hears.\n"
	var long strings.Builder
	for i := 1; i <= 12; i++ {
		fmt.Fprintf(&long, "Sentence %d walks through the plan in enough detail to fill a piece. ", i)
	}
	thread := api.Object{"id": "chat-1", "title": "Trip", "messages": []any{api.Object{"id": "q", "role": "user", "content": "Plan it"}, api.Object{"id": "short", "role": "assistant", "content": reply}, api.Object{"id": "long", "role": "assistant", "content": long.String()}}}
	rows.rows[rowMapKey(&auth.Principal{ID: "alice"}, "chat", "chat-1")] = domain.StoredRow{ID: "chat-1", ETag: "1", Data: api.Raw(thread)}
	read := func(in api.Object, user string) (string, []string) {
		t.Helper()
		mu.Lock()
		asked = nil
		mu.Unlock()
		w := postRoute(h, "/v1/speech", in, user)
		if w.Code != 200 || w.Header().Get("Content-Type") != "audio/pcm" {
			t.Fatalf("HTTP %d %s", w.Code, w.Body.String())
		}
		mu.Lock()
		defer mu.Unlock()
		return w.Body.String(), asked
	}
	// Text a client selected reads by the same rules, without an account.
	for _, tc := range []struct {
		in   api.Object
		user string
	}{{api.Object{"key": keyBase64(key), "threadId": "chat-1", "messageId": "short"}, "alice"}, {api.Object{"text": reply}, ""}} {
		audio, pieces := read(tc.in, tc.user)
		if want := "Trip plan\nPack light, see the guide and . More at . Use rsync and compute x^2 steps."; len(pieces) != 1 || pieces[0] != want || audio != "<"+want+">" {
			t.Fatalf("%v was read as %q", tc.in, pieces)
		}
	}
	// A dollar sign no later one closes in its paragraph leaves math in the
	// next paragraph as math.
	if _, pieces := read(api.Object{"text": "It costs $5.\n\nCompute $x^2$ now."}, ""); !slices.Equal(pieces, []string{"It costs $5. Compute x^2 now."}) {
		t.Fatalf("math after an open dollar sign was read as %q", pieces)
	}
	for _, in := range []api.Object{{"key": keyBase64(key), "threadId": "chat-1", "messageId": "long"}, {"text": long.String()}} {
		audio, pieces := read(in, "alice")
		slices.SortFunc(pieces, func(a, b string) int { return cmp.Compare(leadingNumber(a), leadingNumber(b)) })
		inOrder := ""
		for _, piece := range pieces {
			inOrder += "<" + piece + ">"
		}
		if len(pieces) < 2 || strings.Join(pieces, " ") != strings.TrimSpace(long.String()) || audio != inOrder || !overlapped.Load() {
			t.Fatalf("%v was asked as %q (overlapping %v) and streamed as %q", in["messageId"], pieces, overlapped.Load(), audio)
		}
	}
	// A device chat's message reads the same, without an account, and
	// without its id, as released clients send it: an older record's messages
	// are then named by the id the record holds.
	legacy := api.Object{"id": "chat-1", "title": "Trip", "messages": []any{api.Object{"role": "user", "content": "Plan it"}, api.Object{"role": "assistant", "content": reply}}}
	for _, in := range []api.Object{{"local": true, "threadId": "chat-1", "thread": thread, "messageId": "short"}, {"local": true, "thread": thread, "messageId": "short"}, {"local": true, "thread": legacy, "messageId": "chat-1-message-1"}} {
		if device, _ := read(in, ""); !strings.HasPrefix(device, "<Trip plan\n") {
			t.Fatalf("the device chat's reply was read as %q", device)
		}
	}
}

// A reading counts as one request however many pieces it is read in: every
// piece reports usage under the reading, and only the first is billed, so a
// long reply does not use up a signed-out caller's daily requests.
func TestAReadingIsBilledOnce(t *testing.T) {
	var mu sync.Mutex
	usages := map[string]usagereporting.Context{}
	h := routerHarness(t, func(w http.ResponseWriter, r *http.Request) {
		var body struct {
			Input string `json:"input"`
		}
		json.NewDecoder(r.Body).Decode(&body)
		usage, signed, err := usagereporting.FromHeaders(r.Header, "test-usage-secret", time.Now(), time.Minute)
		if err != nil || !signed {
			t.Errorf("a piece carried no signed usage: %v", err)
		}
		mu.Lock()
		usages[body.Input] = usage
		mu.Unlock()
		w.Header().Set("Content-Type", "audio/pcm")
		io.WriteString(w, "a")
	})
	var long strings.Builder
	for i := 1; i <= 12; i++ {
		fmt.Fprintf(&long, "Sentence %d walks through the plan in enough detail to fill a piece. ", i)
	}
	if w := postRoute(h, "/v1/speech", api.Object{"text": long.String()}, ""); w.Code != 200 {
		t.Fatalf("HTTP %d %s", w.Code, w.Body.String())
	}
	mu.Lock()
	defer mu.Unlock()
	billed, reading := 0, ""
	for piece, usage := range usages {
		if usage.BillCustomerRequest {
			billed++
			if !strings.HasPrefix(piece, "Sentence 1 ") {
				t.Errorf("a later piece was billed: %q", piece)
			}
		}
		if reading == "" {
			reading = usage.ContextID
		}
		if usage.ContextID == "" || usage.ContextID != reading || usage.RootRequestID != reading || usage.ParentService != "harness" || usage.Depth != 1 || !usagereporting.VerifyAPIKeyHash("free_anonymous-key", usage.APIKeyHash) {
			t.Errorf("a piece reported usage as %+v", usage)
		}
	}
	if len(usages) < 2 || billed != 1 {
		t.Fatalf("%d of %d pieces were billed", billed, len(usages))
	}
}

// A piece the speech service fails before any of its audio arrives is asked
// for again, so a passing failure does not end the reading.
func TestSpeechAsksAgainForAPieceThatFailedBeforeItsAudio(t *testing.T) {
	var calls atomic.Int32
	h := routerHarness(t, func(w http.ResponseWriter, r *http.Request) {
		if calls.Add(1) == 1 {
			w.WriteHeader(http.StatusServiceUnavailable)
			return
		}
		w.Header().Set("Content-Type", "audio/pcm")
		io.WriteString(w, "<audio>")
	})
	if w := postRoute(h, "/v1/speech", api.Object{"text": "Hello there."}, ""); w.Code != 200 || w.Body.String() != "<audio>" || calls.Load() != 2 {
		t.Fatalf("HTTP %d %q after %d calls", w.Code, w.Body.String(), calls.Load())
	}
}

func TestSpeechExcludesFoldedMidWorkNarration(t *testing.T) {
	var mu sync.Mutex
	var asked []string
	h := routerHarness(t, func(w http.ResponseWriter, r *http.Request) {
		var body struct {
			Input string `json:"input"`
		}
		json.NewDecoder(r.Body).Decode(&body)
		mu.Lock()
		asked = append(asked, body.Input)
		mu.Unlock()
		w.Header().Set("Content-Type", "audio/pcm")
		io.WriteString(w, "<"+body.Input+">")
	})
	rows := h.store.Rows.(*memoryRows)
	key := rows.key
	thread := api.Object{
		"id":    "chat-bunker",
		"title": "Charts",
		"messages": []any{
			api.Object{"id": "u1", "role": "user", "content": "Build charts"},
			api.Object{
				"id":      "bunker-reply",
				"role":    "assistant",
				"content": "That crop caught only the bottom.All six files are written.Here are your six charts.",
				"timeline": []any{
					api.Object{"id": "t0", "type": "thinking", "content": "Plan the layout."},
					api.Object{"id": "b1", "type": "tool_call", "toolCallId": "b1", "name": domain.RemoteBashTool, "arguments": `{"script":"python3 plot.py","summary":"Rendering"}`},
					api.Object{"id": "c1", "type": "content", "content": "That crop caught only the bottom."},
					api.Object{"id": "b2", "type": "tool_call", "toolCallId": "b2", "name": domain.BunkerViewImageTool, "arguments": `{"path":"chart.png","summary":"Checking"}`},
					api.Object{"id": "c2", "type": "content", "content": "All six files are written."},
					api.Object{"id": "b3", "type": "tool_call", "toolCallId": "b3", "name": domain.BunkerExportTool, "arguments": `{"path":"chart.png","summary":"Exporting"}`},
					api.Object{"id": "c3", "type": "content", "content": "Here are your six charts."},
				},
			},
			api.Object{
				"id":      "separated-output",
				"role":    "assistant",
				"content": "Intro.Mid-work note.Here is the preview:Final answer.",
				"timeline": []any{
					api.Object{"id": "c0", "type": "content", "content": "Intro."},
					api.Object{"id": "s1", "type": "tool_call", "toolCallId": "s1", "name": "web_search", "arguments": `{"query":"one"}`},
					api.Object{"id": "c1", "type": "content", "content": "Mid-work note."},
					api.Object{"id": "s2", "type": "tool_call", "toolCallId": "s2", "name": "web_search", "arguments": `{"query":"two"}`},
					api.Object{"id": "c2", "type": "content", "content": "Here is the preview:"},
					api.Object{"id": "w1", "type": "tool_call", "toolCallId": "w1", "name": domain.ArtifactWidget, "arguments": `{}`},
					api.Object{"id": "c3", "type": "content", "content": "Final "},
					api.Object{"id": "c4", "type": "content", "content": "answer."},
				},
			},
			api.Object{
				"id":      "browser-reply",
				"role":    "assistant",
				"content": "Clicking the next button.The form is submitted.",
				"timeline": []any{
					api.Object{"id": "br1", "type": "tool_call", "toolCallId": "br1", "name": domain.BrowserTool, "arguments": `{"action":"read","tabId":1}`},
					api.Object{"id": "bc1", "type": "content", "content": "Clicking the next button."},
					api.Object{"id": "br2", "type": "tool_call", "toolCallId": "br2", "name": domain.BrowserTool, "arguments": `{"action":"click","tabId":1,"ref":"e1"}`},
					api.Object{"id": "bc2", "type": "content", "content": "The form is submitted."},
				},
			},
			api.Object{
				"id":      "only-folded",
				"role":    "assistant",
				"content": "Stopped mid-work.",
				"timeline": []any{
					api.Object{"id": "b1", "type": "tool_call", "toolCallId": "b1", "name": domain.RemoteBashTool, "arguments": `{"script":"echo 1","summary":"Step 1"}`},
					api.Object{"id": "c1", "type": "content", "content": "Stopped mid-work."},
					api.Object{"id": "b2", "type": "tool_call", "toolCallId": "b2", "name": domain.RemoteBashTool, "arguments": `{"script":"echo 2","summary":"Step 2"}`},
				},
			},
		},
	}
	rows.rows[rowMapKey(&auth.Principal{ID: "alice"}, "chat", "chat-bunker")] = domain.StoredRow{ID: "chat-bunker", ETag: "1", Data: api.Raw(thread)}

	read := func(in api.Object, user string) []string {
		t.Helper()
		mu.Lock()
		asked = nil
		mu.Unlock()
		w := postRoute(h, "/v1/speech", in, user)
		if w.Code != 200 {
			t.Fatalf("HTTP %d %s", w.Code, w.Body.String())
		}
		mu.Lock()
		defer mu.Unlock()
		return slices.Clone(asked)
	}

	if got := read(api.Object{"key": keyBase64(key), "threadId": "chat-bunker", "messageId": "bunker-reply"}, "alice"); !slices.Equal(got, []string{"Here are your six charts."}) {
		t.Fatalf("cloud Bunker reply read as %q", got)
	}
	if got := read(api.Object{"local": true, "thread": thread, "messageId": "bunker-reply"}, ""); !slices.Equal(got, []string{"Here are your six charts."}) {
		t.Fatalf("device Bunker reply read as %q", got)
	}
	if got := read(api.Object{"key": keyBase64(key), "threadId": "chat-bunker", "messageId": "separated-output"}, "alice"); !slices.Equal(got, []string{"Intro. Here is the preview:\nFinal answer."}) {
		t.Fatalf("separated output read as %q", got)
	}
	if got := read(api.Object{"key": keyBase64(key), "threadId": "chat-bunker", "messageId": "browser-reply"}, "alice"); !slices.Equal(got, []string{"The form is submitted."}) {
		t.Fatalf("browser reply read as %q", got)
	}
	if w := postRoute(h, "/v1/speech", api.Object{"key": keyBase64(key), "threadId": "chat-bunker", "messageId": "only-folded"}, "alice"); w.Code != 400 || !strings.Contains(w.Body.String(), "NOTHING_TO_READ") {
		t.Fatalf("all-folded reply returned HTTP %d %s", w.Code, w.Body.String())
	}
}

// A test tone: toneSeconds of toneHertz, as the speech service streams it,
// and how far a test lets its length and pitch drift.
const (
	speechSampleRate = 24000
	toneHertz        = 220
	toneSeconds      = 2
	toneTolerance    = 0.05
)

// tone is the test tone as mono 16-bit PCM.
func tone() []byte {
	pcm := []byte{}
	for i := range toneSeconds * speechSampleRate {
		pcm = binary.LittleEndian.AppendUint16(pcm, uint16(int16(8000*math.Sin(2*math.Pi*toneHertz*float64(i)/speechSampleRate))))
	}
	return pcm
}

// pitchOf is the frequency of a tone in mono 16-bit PCM, from how often it
// crosses zero going up.
func pitchOf(pcm []byte) float64 {
	rises := 0
	for i := 2; i+1 < len(pcm); i += 2 {
		if int16(binary.LittleEndian.Uint16(pcm[i-2:])) < 0 && int16(binary.LittleEndian.Uint16(pcm[i:])) >= 0 {
			rises++
		}
	}
	return float64(rises) / (float64(len(pcm)/2) / speechSampleRate)
}

// Audio read twice as fast takes half as long and keeps the voice's pitch,
// even when its samples arrive split across reads.
func TestSpeechReadsFasterWithoutRaisingThePitch(t *testing.T) {
	audio := tone()
	h := routerHarness(t, func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "audio/pcm")
		w.Write(audio[:len(audio)/3|1])
		w.(http.Flusher).Flush()
		w.Write(audio[len(audio)/3|1:])
	})
	w := postRoute(h, "/v1/speech", api.Object{"text": "Hello there.", "speed": 2}, "")
	seconds := float64(w.Body.Len()/2) / speechSampleRate
	if w.Code != 200 || math.Abs(seconds-toneSeconds/2.0) > toneSeconds/2.0*toneTolerance || math.Abs(pitchOf(w.Body.Bytes())-toneHertz) > toneHertz*toneTolerance {
		t.Fatalf("HTTP %d: %.2f s at %.0f Hz", w.Code, seconds, pitchOf(w.Body.Bytes()))
	}
	if w := postRoute(h, "/v1/speech", api.Object{"text": "Hello there.", "speed": 4}, ""); w.Code != 400 {
		t.Fatalf("an unknown speed: HTTP %d", w.Code)
	}
	// No audio played faster is still no audio.
	silent := routerHarness(t, func(w http.ResponseWriter, r *http.Request) { w.Header().Set("Content-Type", "audio/pcm") })
	if w := postRoute(silent, "/v1/speech", api.Object{"text": "Hello there.", "speed": 2}, ""); w.Code != 502 {
		t.Fatalf("no audio at twice the speed: HTTP %d, %d bytes", w.Code, w.Body.Len())
	}
}

// loopingAudioBytes is about a minute of audio, far more than a short
// sentence takes, as a speech model that runs on in a loop streams, and
// shortSentenceAudioBytes a little more than "Hello there." may be read with.
const (
	loopingAudioBytes       = 60 * 24000 * 2
	shortSentenceAudioBytes = 10 * 24000 * 2
)

// A voice that runs on past what its text takes is cut off soon after.
func TestSpeechCutsOffAVoiceThatRunsOn(t *testing.T) {
	h := routerHarness(t, func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "audio/pcm")
		w.Write(make([]byte, loopingAudioBytes))
	})
	if w := postRoute(h, "/v1/speech", api.Object{"text": "Hello there."}, ""); w.Code != 200 || w.Body.Len() == 0 || w.Body.Len() > shortSentenceAudioBytes {
		t.Fatalf("HTTP %d streamed %d bytes", w.Code, w.Body.Len())
	}
}

// widePieceCharacters is the most Chinese characters a piece holds: each
// takes about as long to read as two English ones, so a piece holds half as
// many, and never so many that its audio runs past what a piece may take.
const widePieceCharacters = 300

// Chinese text, whose sentences no space follows, is read in pieces of whole
// sentences no longer to read than an English piece.
func TestWideTextIsReadAloudInWholeSentences(t *testing.T) {
	var mu sync.Mutex
	var asked []string
	h := routerHarness(t, func(w http.ResponseWriter, r *http.Request) {
		var body struct {
			Input string `json:"input"`
		}
		json.NewDecoder(r.Body).Decode(&body)
		mu.Lock()
		asked = append(asked, body.Input)
		mu.Unlock()
		w.Header().Set("Content-Type", "audio/pcm")
		io.WriteString(w, "a")
	})
	text := strings.Repeat("今天我们讨论旅行计划的每一个细节，包括交通、住宿和预算。真的吗！？", 12)
	if w := postRoute(h, "/v1/speech", api.Object{"text": text}, ""); w.Code != 200 {
		t.Fatalf("HTTP %d %s", w.Code, w.Body.String())
	}
	mu.Lock()
	defer mu.Unlock()
	read := ""
	for _, piece := range asked {
		whole := strings.HasSuffix(piece, "。") || strings.HasSuffix(piece, "！？")
		if !whole || strings.HasPrefix(piece, "？") || strings.Contains(piece, "！ ？") || utf8.RuneCountInString(piece) > widePieceCharacters {
			t.Fatalf("the text was read in pieces %q", asked)
		}
		read += strings.ReplaceAll(piece, " ", "")
	}
	if len(asked) < 2 || utf8.RuneCountInString(read) != utf8.RuneCountInString(text) {
		t.Fatalf("the text was read in pieces %q", asked)
	}
}

// A piece that fails once audio has streamed cuts the response short, so
// its client does not take the audio for the whole message.
func TestSpeechThatFailsPartwayEndsIncomplete(t *testing.T) {
	h := routerHarness(t, func(w http.ResponseWriter, r *http.Request) {
		var body struct {
			Input string `json:"input"`
		}
		json.NewDecoder(r.Body).Decode(&body)
		if !strings.HasPrefix(body.Input, "Sentence 1 ") {
			w.WriteHeader(http.StatusInternalServerError)
			return
		}
		w.Header().Set("Content-Type", "audio/pcm")
		io.WriteString(w, "<first>")
	})
	server := httptest.NewServer(h.routes())
	t.Cleanup(server.Close)
	var long strings.Builder
	for i := 1; i <= 12; i++ {
		fmt.Fprintf(&long, "Sentence %d walks through the plan in enough detail to fill a piece. ", i)
	}
	req, _ := http.NewRequest("POST", server.URL+"/v1/speech", bytes.NewReader(api.Raw(api.Object{"text": long.String()})))
	signIn(req, "alice")
	resp, err := server.Client().Do(req)
	if err != nil {
		t.Fatal(err)
	}
	defer resp.Body.Close()
	audio, err := io.ReadAll(resp.Body)
	if resp.StatusCode != 200 || string(audio) != "<first>" || !errors.Is(err, io.ErrUnexpectedEOF) {
		t.Fatalf("HTTP %d streamed %q and ended with %v", resp.StatusCode, audio, err)
	}
}

// A reading outlasts the chat token it started with. The speech service
// takes that token for the first piece only, as when it expires while the
// reply is read, and a piece it refuses is asked for again with the token
// the control plane renews it into, so the reply is read to its end.
func TestAReadingOutlastsTheChatTokenItStartedWith(t *testing.T) {
	held, traded, renewed := chatTokenOf("alice"), issuedChatToken("alice", nil), issuedChatToken("alice", nil)
	var mu sync.Mutex
	var spoken []string
	h := routerHarness(t, func(w http.ResponseWriter, r *http.Request) {
		var body struct {
			Input string `json:"input"`
		}
		json.NewDecoder(r.Body).Decode(&body)
		presented := r.Header.Get("Authorization")
		if presented != "Bearer "+renewed && (presented != "Bearer "+traded || !strings.HasPrefix(body.Input, "Sentence 1 ")) {
			w.WriteHeader(http.StatusUnauthorized)
			return
		}
		mu.Lock()
		spoken = append(spoken, body.Input)
		mu.Unlock()
		w.Header().Set("Content-Type", "audio/pcm")
		io.WriteString(w, "<"+body.Input+">")
	})
	var calls atomic.Int32
	asked := renewing(h.store.Rows.(*memoryRows), func() (string, *controlplane.Error) {
		if calls.Add(1) == 1 {
			return traded, nil
		}
		return renewed, nil
	})
	server := httptest.NewServer(h.routes())
	t.Cleanup(server.Close)
	var long strings.Builder
	for i := 1; i <= 12; i++ {
		fmt.Fprintf(&long, "Sentence %d walks through the plan in enough detail to fill a piece. ", i)
	}
	req, _ := http.NewRequest("POST", server.URL+"/v1/speech", bytes.NewReader(api.Raw(api.Object{"text": long.String()})))
	signIn(req, "alice")
	resp, err := server.Client().Do(req)
	if err != nil {
		t.Fatal(err)
	}
	defer resp.Body.Close()
	audio, err := io.ReadAll(resp.Body)
	mu.Lock()
	defer mu.Unlock()
	slices.SortFunc(spoken, func(a, b string) int { return cmp.Compare(leadingNumber(a), leadingNumber(b)) })
	inOrder := ""
	for _, piece := range spoken {
		inOrder += "<" + piece + ">"
	}
	if err != nil || resp.StatusCode != 200 || len(spoken) < 2 || strings.Join(spoken, " ") != strings.TrimSpace(long.String()) || string(audio) != inOrder {
		t.Fatalf("HTTP %d read %d pieces as %q and ended with %v", resp.StatusCode, len(spoken), audio, err)
	}
	if got := asked(); !reflect.DeepEqual(got, []renewal{{"alice", held}, {"alice", traded}}) {
		t.Fatalf("the control plane was asked for %d renewals, not a trade of the client's token and a renewal of the reading's", len(got))
	}
}

// leadingNumber is the number a test sentence starts with.
func leadingNumber(piece string) int {
	n, _ := strconv.Atoi(strings.Fields(piece)[1])
	return n
}
