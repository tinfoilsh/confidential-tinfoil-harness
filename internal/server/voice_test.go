package server

import (
	"bufio"
	"bytes"
	"cmp"
	"context"
	"encoding/json"
	"fmt"
	"io"
	"net"
	"net/http"
	"net/http/httptest"
	"reflect"
	"slices"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/modelcontextprotocol/go-sdk/mcp"
	"github.com/tinfoilsh/confidential-tinfoil-harness/internal/api"
	"github.com/tinfoilsh/confidential-tinfoil-harness/internal/auth"
	"github.com/tinfoilsh/confidential-tinfoil-harness/internal/controlplane"
	"github.com/tinfoilsh/confidential-tinfoil-harness/internal/domain"
	"github.com/tinfoilsh/confidential-tinfoil-harness/internal/engine"
	usagereporting "github.com/tinfoilsh/usage-reporting-go"
)

const (
	// voiceWait bounds a wait for what a voice test expects.
	voiceWait = 5 * time.Second
	// voiceUsageSecret signs the usage of the tests' voice sessions.
	voiceUsageSecret = "the tests' usage secret"
	// spokenChat is the device chat the tests' spoken conversations are of.
	spokenChat = "0000000000001_spoken"
	// overfullChat is more messages than a chat kept on a device may hold,
	// and an odd number, so a conversation of as many ends with its caller.
	overfullChat = 10001
)

// voiceSidecar stands in for the voice harness: it takes a session's
// upgrade, notes what came with it, and sends back what it is sent.
type voiceSidecar struct {
	mu       sync.Mutex
	upgrades []http.Header
	paths    []string
}

func (s *voiceSidecar) ServeHTTP(w http.ResponseWriter, r *http.Request) {
	s.mu.Lock()
	s.upgrades, s.paths = append(s.upgrades, r.Header.Clone()), append(s.paths, r.URL.RequestURI())
	s.mu.Unlock()
	conn, buffered, err := http.NewResponseController(w).Hijack()
	if err != nil {
		return
	}
	defer conn.Close()
	io.WriteString(conn, "HTTP/1.1 101 Switching Protocols\r\nUpgrade: websocket\r\nConnection: Upgrade\r\nSec-WebSocket-Protocol: "+engine.VoiceProtocol+"\r\n\r\n")
	io.Copy(conn, buffered)
}

// voiceHarness is a harness with a voice harness beside it, served at the
// address it returns as a client reaches it.
func voiceHarness(t *testing.T, upstream http.HandlerFunc) (*harness, *memoryRows, *voiceSidecar, string) {
	t.Helper()
	h, rows, _ := testChatHarness(t, upstream)
	sidecar := &voiceSidecar{}
	beside := httptest.NewServer(sidecar)
	t.Cleanup(beside.Close)
	voice, err := engine.NewVoice(beside.URL, voiceUsageSecret)
	if err != nil {
		t.Fatal(err)
	}
	// A question about a session's next reply is not held open for long.
	voice.RunWait = 50 * time.Millisecond
	h.engine.Voice = voice
	front := httptest.NewServer(h.routes())
	t.Cleanup(front.Close)
	return h, rows, sidecar, front.Listener.Addr().String()
}

// voiceSession is a voice session as its client is told of it.
type voiceSession struct{ Ticket, SessionID, ThreadID, Instance, ExpiresAt string }

// openVoice opens a voice session for user.
func openVoice(t *testing.T, h *harness, in api.Object, user string) voiceSession {
	t.Helper()
	w := postRoute(h, "/v1/voice/session", in, user)
	var opened voiceSession
	if json.Unmarshal(w.Body.Bytes(), &opened); w.Code != http.StatusOK || len(opened.Ticket) != 64 || len(opened.SessionID) != 32 || opened.ThreadID == "" || opened.Instance != engine.InstanceID() {
		t.Fatalf("HTTP %d: %s", w.Code, w.Body.String())
	}
	return opened
}

// voiceConnection opens the WebSocket of the voice session a client names as
// a browser does, and returns the connection and the harness's answer.
func voiceConnection(t *testing.T, address, session, protocols string) (net.Conn, *bufio.Reader, *http.Response) {
	t.Helper()
	conn, err := net.Dial("tcp", address)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { conn.Close() })
	conn.SetDeadline(time.Now().Add(voiceWait))
	io.WriteString(conn, "GET "+engine.VoiceRealtimePath+"?"+engine.VoiceSessionParameter+"="+session+"&from=the-page HTTP/1.1\r\nHost: chat.example\r\nUpgrade: websocket\r\nConnection: Upgrade\r\n"+
		"Sec-WebSocket-Key: dGhlIHNhbXBsZSBub25jZQ==\r\nSec-WebSocket-Version: 13\r\nSec-WebSocket-Protocol: "+protocols+"\r\n"+
		"Origin: https://chat.example\r\nCookie: session=of-the-page\r\nAuthorization: Bearer of-the-page\r\n\r\n")
	reader := bufio.NewReader(conn)
	answer, err := http.ReadResponse(reader, nil)
	if err != nil {
		t.Fatal(err)
	}
	return conn, reader, answer
}

// asVoiceHarness asks a route of the enclave's network as the voice harness
// does, with a session's ticket.
func asVoiceHarness(h *harness, path, ticket string, in api.Object) *httptest.ResponseRecorder {
	r := httptest.NewRequest("POST", path, bytes.NewReader(api.Raw(in)))
	r.Header.Set("Content-Type", "application/json")
	if ticket != "" {
		r.Header.Set("Authorization", "Bearer "+ticket)
	}
	w := httptest.NewRecorder()
	h.routes().ServeHTTP(w, r)
	return w
}

// spokenReply asks for a reply as the voice harness does and returns its
// text, how it finished, and the answer.
func spokenReply(h *harness, ticket string, in api.Object) (text, finish string, w *httptest.ResponseRecorder) {
	w = asVoiceHarness(h, voiceReplyPath, ticket, in)
	for line := range strings.SplitSeq(w.Body.String(), "\n") {
		data, found := strings.CutPrefix(line, "data: ")
		if !found {
			continue
		}
		var event struct {
			Choices []struct {
				Delta        struct{ Content string }
				FinishReason string `json:"finish_reason"`
			}
		}
		json.Unmarshal([]byte(data), &event)
		for _, choice := range event.Choices {
			text += choice.Delta.Content
			finish += choice.FinishReason
		}
	}
	return text, finish, w
}

// beginReply asks for a reply as the voice harness does and returns once its
// first words are here, with the request still open.
func beginReply(ctx context.Context, t *testing.T, address, ticket, first string, in api.Object) {
	t.Helper()
	request, _ := http.NewRequestWithContext(ctx, "POST", "http://"+address+voiceReplyPath, bytes.NewReader(api.Raw(in)))
	request.Header.Set("Authorization", "Bearer "+ticket)
	request.Header.Set("Content-Type", "application/json")
	response, err := http.DefaultClient.Do(request)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { response.Body.Close() })
	for events := bufio.NewReader(response.Body); ; {
		line, err := events.ReadString('\n')
		if err != nil {
			t.Fatalf("the reply ended before its first words: %v", err)
		}
		if strings.Contains(line, first) {
			return
		}
	}
}

// heard is a conversation as the voice harness sends it: its own
// instructions, then what the caller and the assistant said in turn.
func heard(words ...string) api.Object {
	messages := []any{api.Object{"role": "system", "content": "You are in a spoken conversation."}}
	for index, said := range words {
		role := "user"
		if index%2 == 1 {
			role = "assistant"
		}
		messages = append(messages, api.Object{"role": role, "content": said})
	}
	return api.Object{"model": "any", "stream": true, "messages": messages}
}

// latestRun asks for the run of a session's latest reply, as its client does.
func latestRun(h *harness, ticket, after, user string) (run *string, status int) {
	w := postRoute(h, "/v1/voice/runs", api.Object{"ticket": ticket, "after": after}, user)
	var latest struct {
		RunID *string `json:"runId"`
	}
	json.Unmarshal(w.Body.Bytes(), &latest)
	return latest.RunID, w.Code
}

func TestVoiceSessionIsRelayedWithNothingOfThePage(t *testing.T) {
	h, _, sidecar, address := voiceHarness(t, nil)
	session := openVoice(t, h, api.Object{}, "alice").SessionID
	conn, reader, answer := voiceConnection(t, address, session, engine.VoiceProtocol)
	if answer.StatusCode != http.StatusSwitchingProtocols || answer.Header.Get("Sec-WebSocket-Protocol") != engine.VoiceProtocol {
		t.Fatalf("the connection was answered %d with the protocol %q", answer.StatusCode, answer.Header.Get("Sec-WebSocket-Protocol"))
	}
	// What follows is the voice harness's: bytes this harness does not read.
	sealed := []byte{0x82, 0x03, 0xff, 0x00, 0x7f}
	conn.Write(sealed)
	back := make([]byte, len(sealed))
	if _, err := io.ReadFull(reader, back); err != nil || !bytes.Equal(back, sealed) {
		t.Fatalf("relayed %x, %v", back, err)
	}
	sidecar.mu.Lock()
	upgrades, paths := sidecar.upgrades, sidecar.paths
	sidecar.mu.Unlock()
	if len(upgrades) != 1 || paths[0] != engine.VoiceRealtimePath {
		t.Fatalf("the voice harness took %d upgrades, at %q", len(upgrades), paths)
	}
	if upgrades[0].Get("Sec-WebSocket-Protocol") != engine.VoiceProtocol || upgrades[0].Get("Sec-WebSocket-Key") == "" {
		t.Fatalf("the voice harness was offered %q", upgrades[0])
	}
	// Whoever the caller is travels inside the channel, never beside it.
	for _, name := range []string{"Authorization", "Cookie", "Origin"} {
		if upgrades[0].Get(name) != "" {
			t.Errorf("the voice harness was sent the page's %s", name)
		}
	}
	if _, _, refused := voiceConnection(t, address, session, "another-protocol"); refused.StatusCode != http.StatusBadRequest {
		t.Fatalf("a connection that does not offer the session's protocol was answered %d", refused.StatusCode)
	}
}

func TestVoiceConnectionOpensOnlyForAnOpenSession(t *testing.T) {
	h, _, sidecar, address := voiceHarness(t, nil)
	session := openVoice(t, h, api.Object{}, "alice")
	answered := func(named string) int {
		_, _, answer := voiceConnection(t, address, named, engine.VoiceProtocol)
		return answer.StatusCode
	}
	// Who connects is who opened a session, as a turn's caller: the
	// connection names the session by its id, and not by the ticket, which
	// travels inside the channel alone.
	for _, named := range []string{"", strings.Repeat("0", len(session.SessionID)), session.Ticket} {
		if got := answered(named); got != http.StatusUnauthorized {
			t.Fatalf("a connection naming the session %q was answered %d", named, got)
		}
	}
	// The id opens the connection and nothing else.
	if got := asVoiceHarness(h, voiceCredentialPath, session.SessionID, api.Object{}).Code; got != http.StatusUnauthorized {
		t.Fatalf("a session's id was traded for its caller's credential: HTTP %d", got)
	}
	var open []net.Conn
	for range engine.MaxVoiceConnections {
		conn, _, answer := voiceConnection(t, address, session.SessionID, engine.VoiceProtocol)
		if answer.StatusCode != http.StatusSwitchingProtocols {
			t.Fatalf("a session's connection was answered %d", answer.StatusCode)
		}
		open = append(open, conn)
	}
	if got := answered(session.SessionID); got != http.StatusServiceUnavailable {
		t.Fatalf("one connection more than a session may have was answered %d", got)
	}
	// A connection that ended leaves its place to the next.
	open[0].Close()
	for began := time.Now(); answered(session.SessionID) != http.StatusSwitchingProtocols; time.Sleep(10 * time.Millisecond) {
		if time.Since(began) > voiceWait {
			t.Fatal("no connection opened in the place of one that ended")
		}
	}
	// None of the refused connections reached the voice harness.
	sidecar.mu.Lock()
	taken := len(sidecar.upgrades)
	sidecar.mu.Unlock()
	if taken != engine.MaxVoiceConnections+1 {
		t.Fatalf("the voice harness took %d connections", taken)
	}
	// A session that is over opens none.
	h.engine.Voice.TicketTTL = 50 * time.Millisecond
	over := openVoice(t, h, api.Object{}, "alice")
	time.Sleep(2 * h.engine.Voice.TicketTTL)
	if got := answered(over.SessionID); got != http.StatusUnauthorized {
		t.Fatalf("a connection of a session that is over was answered %d", got)
	}
}

func TestTicketIsTradedForTheCallersCredentialAndItsSignedUsage(t *testing.T) {
	h, _, _, _ := voiceHarness(t, nil)
	traded := func(ticket string) (answer struct {
		Authorization string
		Headers       map[string]string
		ExpiresIn     int `json:"expires_in"`
	}, usage usagereporting.Context, status int) {
		w := asVoiceHarness(h, voiceCredentialPath, ticket, api.Object{})
		json.Unmarshal(w.Body.Bytes(), &answer)
		signed := http.Header{}
		for name, value := range answer.Headers {
			signed.Set(name, value)
		}
		usage, _, _ = usagereporting.FromHeaders(signed, voiceUsageSecret, time.Now(), time.Minute)
		return answer, usage, w.Code
	}
	first, second := openVoice(t, h, api.Object{}, "alice"), openVoice(t, h, api.Object{}, "alice")
	answer, usage, status := traded(first.Ticket)
	key := tradedTokenOf(chatTokenOf("alice"))
	if status != http.StatusOK || answer.Authorization != "Bearer "+key || answer.ExpiresIn < 60 || answer.ExpiresIn > 600 {
		t.Fatalf("HTTP %d, traded for %q, good for %d s", status, answer.Authorization, answer.ExpiresIn)
	}
	// The session's audio reports its usage under the session and bills no
	// request: each spoken turn bills its own.
	if usage.ContextID == "" || usage.RootRequestID != usage.ContextID || usage.ParentService != "harness" || usage.BillCustomerRequest || usage.APIKeyHash != usagereporting.HashAPIKey(key) {
		t.Fatalf("the trade's usage is %+v under the headers %v", usage, answer.Headers)
	}
	if _, other, _ := traded(second.Ticket); other.ContextID == "" || other.ContextID == usage.ContextID {
		t.Fatalf("two sessions report their usage as %q and %q", usage.ContextID, other.ContextID)
	}
	for _, credential := range []string{"", strings.Repeat("0", 64), "clerk-alice", key} {
		if _, _, status := traded(credential); status != http.StatusUnauthorized {
			t.Fatalf("the credential %q was traded: HTTP %d", credential, status)
		}
	}
}

func TestVoiceSessionIsOverOnceTheVoiceHarnessLeftIt(t *testing.T) {
	h, _, _, _ := voiceHarness(t, nil)
	h.engine.Voice.TicketTTL, h.engine.Voice.Lease = 50*time.Millisecond, 300*time.Millisecond
	status := func(ticket string) int { return asVoiceHarness(h, voiceCredentialPath, ticket, api.Object{}).Code }
	// A ticket nobody takes up is good for a moment only.
	unused := openVoice(t, h, api.Object{}, "alice")
	time.Sleep(2 * h.engine.Voice.TicketTTL)
	if got := status(unused.Ticket); got != http.StatusUnauthorized {
		t.Fatalf("a ticket nobody took up in time was traded: HTTP %d", got)
	}
	// A session lasts while the voice harness keeps trading its ticket, at
	// longer intervals than a ticket waits to be taken up.
	kept := openVoice(t, h, api.Object{}, "alice")
	for began := time.Now(); time.Since(began) < 2*h.engine.Voice.Lease; time.Sleep(2 * h.engine.Voice.TicketTTL) {
		if got := status(kept.Ticket); got != http.StatusOK {
			t.Fatalf("a session the voice harness serves ended: HTTP %d", got)
		}
	}
	time.Sleep(2 * h.engine.Voice.Lease)
	if got := status(kept.Ticket); got != http.StatusUnauthorized {
		t.Fatalf("a session the voice harness left was still traded for: HTTP %d", got)
	}
	// Its client is still signed in: it is told that the session is over,
	// and not to sign in again.
	w := postRoute(h, "/v1/voice/runs", api.Object{"ticket": kept.Ticket}, "alice")
	var refused struct{ Error struct{ Code, Action string } }
	if json.Unmarshal(w.Body.Bytes(), &refused); w.Code != http.StatusNotFound || refused.Error.Code != "VOICE_SESSION_ENDED" || refused.Error.Action != api.ActionStop {
		t.Fatalf("the client of a session that is over was answered HTTP %d: %s", w.Code, w.Body.String())
	}
}

// voiceEnded waits for a session to end, as its client learns of it: asking
// for its next reply does not keep a session.
func voiceEnded(h *harness, ticket, user string) bool {
	for began := time.Now(); time.Since(began) < voiceWait; {
		if _, status := latestRun(h, ticket, "", user); status == http.StatusNotFound {
			return true
		}
	}
	return false
}

func TestVoiceSessionEndsOnceItsClientLeft(t *testing.T) {
	h, _, _, address := voiceHarness(t, nil)
	h.engine.Voice.Leave = 200 * time.Millisecond
	trade := func(ticket string) int { return asVoiceHarness(h, voiceCredentialPath, ticket, api.Object{}).Code }
	// A caller who ends one conversation after another may start the next:
	// none of them is held against the sessions a caller may have.
	for range engine.MaxVoiceSessionsPerCaller + 1 {
		session := openVoice(t, h, api.Object{}, "alice")
		conn, _, answer := voiceConnection(t, address, session.SessionID, engine.VoiceProtocol)
		if got := trade(session.Ticket); answer.StatusCode != http.StatusSwitchingProtocols || got != http.StatusOK {
			t.Fatalf("the connection was answered %d and the ticket traded with HTTP %d", answer.StatusCode, got)
		}
		conn.Close()
		// Whatever the voice harness still asks for a session its client
		// left, the session ends when it was to.
		traded := http.StatusOK
		for left := time.Now(); traded == http.StatusOK && time.Since(left) < 3*h.engine.Voice.Leave; time.Sleep(h.engine.Voice.Leave / 4) {
			traded = trade(session.Ticket)
		}
		if traded != http.StatusUnauthorized {
			t.Fatalf("the ticket of a session its client left was still traded: HTTP %d", traded)
		}
		if !voiceEnded(h, session.Ticket, "alice") {
			t.Fatal("a session whose client left was still open")
		}
	}
}

func TestVoiceRetryReplacesOnlyTheCallersOldestDisconnectedSession(t *testing.T) {
	h, _, _, address := voiceHarness(t, nil)
	enableMetrics(h)
	// Wait for the relay to record each disconnection before opening the
	// next session, without waiting out the reconnect window.
	left := make(chan struct{}, 1)
	relay := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		h.engine.HandleVoiceRealtime(w, r)
		left <- struct{}{}
	}))
	defer relay.Close()
	trade := func(s voiceSession) int {
		return asVoiceHarness(h, voiceCredentialPath, s.Ticket, api.Object{}).Code
	}
	disconnected := func(user string) voiceSession {
		t.Helper()
		s := openVoice(t, h, api.Object{}, user)
		conn, _, answer := voiceConnection(t, relay.Listener.Addr().String(), s.SessionID, engine.VoiceProtocol)
		if answer.StatusCode != http.StatusSwitchingProtocols || trade(s) != http.StatusOK {
			t.Fatal("could not start the call")
		}
		conn.Close()
		select {
		case <-left:
		case <-time.After(voiceWait):
			t.Fatal("the relay did not finish")
		}
		return s
	}
	reconnect := func(s voiceSession) int {
		_, _, answer := voiceConnection(t, address, s.SessionID, engine.VoiceProtocol)
		return answer.StatusCode
	}

	other := disconnected("bob")
	back := disconnected("alice")
	first := disconnected("alice")
	recent := disconnected("alice")
	pending := openVoice(t, h, api.Object{}, "alice")
	if reconnect(back) != http.StatusSwitchingProtocols || trade(first) != http.StatusOK {
		t.Fatal("a disconnected session was lost before the caller needed its place")
	}
	retry := openVoice(t, h, api.Object{}, "alice")
	if trade(first) != http.StatusUnauthorized || reconnect(first) != http.StatusUnauthorized {
		t.Fatal("a replaced call could still be used")
	}
	if _, status := latestRun(h, first.Ticket, "", "alice"); status != http.StatusNotFound {
		t.Fatalf("the replaced call's client got HTTP %d", status)
	}
	if reconnect(recent) != http.StatusSwitchingProtocols {
		t.Fatal("the more recently disconnected call could not reconnect")
	}
	if w := postRoute(h, "/v1/voice/session", api.Object{}, "alice"); w.Code != http.StatusServiceUnavailable {
		t.Fatalf("a retry with only connected and pending sessions got HTTP %d", w.Code)
	}
	for _, s := range []voiceSession{other, back, recent, pending, retry} {
		if got := trade(s); got != http.StatusOK {
			t.Fatalf("a surviving call's ticket was refused: HTTP %d", got)
		}
	}
	expectMetric(t, scrapeMetrics(t, h),
		`harness_voice_sessions 5`,
		`harness_voice_sessions_ended_total{outcome="served"} 1`,
	)

	// At the harness-wide limit only Bob may reuse his slot, and two
	// simultaneous retries cannot both take it.
	h.engine.Voice.Sessions = engine.MaxVoiceSessionsPerCaller + 1
	if w := postRoute(h, "/v1/voice/session", api.Object{}, "carol"); w.Code != http.StatusServiceUnavailable {
		t.Fatalf("another caller took a disconnected session's place: HTTP %d", w.Code)
	}
	results := make(chan int, 2)
	for range cap(results) {
		go func() { results <- postRoute(h, "/v1/voice/session", api.Object{}, "bob").Code }()
	}
	statuses := []int{<-results, <-results}
	slices.Sort(statuses)
	if !slices.Equal(statuses, []int{http.StatusOK, http.StatusServiceUnavailable}) || trade(other) != http.StatusUnauthorized {
		t.Fatalf("retries for the last place: HTTP %v, %d sessions", statuses, h.engine.VoiceSessions())
	}
}

func TestVoiceSessionIsKeptForAClientThatComesBack(t *testing.T) {
	h, _, _, address := voiceHarness(t, nil)
	h.engine.Voice.Leave = time.Second
	session := openVoice(t, h, api.Object{}, "alice")
	lost, _, _ := voiceConnection(t, address, session.SessionID, engine.VoiceProtocol)
	if got := asVoiceHarness(h, voiceCredentialPath, session.Ticket, api.Object{}).Code; got != http.StatusOK {
		t.Fatalf("the ticket was traded with HTTP %d", got)
	}
	lost.Close()
	time.Sleep(h.engine.Voice.Leave / 5)
	if _, _, answer := voiceConnection(t, address, session.SessionID, engine.VoiceProtocol); answer.StatusCode != http.StatusSwitchingProtocols {
		t.Fatalf("a client that came back was answered %d", answer.StatusCode)
	}
	time.Sleep(2 * h.engine.Voice.Leave)
	if run, status := latestRun(h, session.Ticket, "", "alice"); run != nil || status != http.StatusOK {
		t.Fatalf("the session of a client that came back was answered HTTP %d", status)
	}
}

func TestClientWaitingForAReplyLearnsAtOnceThatItsSessionEnded(t *testing.T) {
	h, _, _, _ := voiceHarness(t, nil)
	h.engine.Voice.TicketTTL, h.engine.Voice.RunWait = 50*time.Millisecond, voiceWait
	session := openVoice(t, h, api.Object{}, "alice")
	began := time.Now()
	// Nobody takes the ticket up, so the session ends while its client waits.
	if run, status := latestRun(h, session.Ticket, "", "alice"); run != nil || status == http.StatusOK || time.Since(began) >= voiceWait {
		t.Fatalf("a client waiting for the reply of a session that ended was answered HTTP %d after %v", status, time.Since(began))
	}
}

func TestVoiceSessionNothingAsksForEndsWithItsReply(t *testing.T) {
	stopped := make(chan struct{}, 1)
	h, _, _, address := voiceHarness(t, func(w http.ResponseWriter, r *http.Request) {
		io.WriteString(w, "data: {\"choices\":[{\"delta\":{\"content\":\"A long\"}}]}\n\n")
		w.(http.Flusher).Flush()
		<-r.Context().Done()
		stopped <- struct{}{}
	})
	h.engine.Voice.Lease = 150 * time.Millisecond
	session := openVoice(t, h, api.Object{"options": api.Object{"model": "kimi-k3", "webSearch": false}}, "alice")
	// The voice harness asks for a reply and for nothing after it, and no
	// other session's request comes either.
	beginReply(context.Background(), t, address, session.Ticket, "A long", heard("Tell me a story"))
	select {
	case <-stopped:
	case <-time.After(voiceWait):
		t.Fatal("the reply of a session whose lease is over was still written")
	}
	if got := asVoiceHarness(h, voiceCredentialPath, session.Ticket, api.Object{}).Code; got != http.StatusUnauthorized {
		t.Fatalf("a session whose lease is over was traded for: HTTP %d", got)
	}
}

func TestSpokenTurnThatSearchesNamesItsSourcesInWords(t *testing.T) {
	var prompt []any
	h, _, _, _ := voiceHarness(t, func(w http.ResponseWriter, r *http.Request) {
		prompt = lastRequest(r)
		io.WriteString(w, "data: {\"choices\":[{\"delta\":{\"content\":\"Reuters says so.\"}}]}\n\ndata: [DONE]\n\n")
	})
	serveWebsearch(t, func(string, map[string]any) (*mcp.CallToolResult, any) { return &mcp.CallToolResult{}, nil })
	session := openVoice(t, h, api.Object{"options": api.Object{"model": "kimi-k3", "webSearch": true}}, "alice")
	if text, _, w := spokenReply(h, session.Ticket, heard("What happened today?")); w.Code != http.StatusOK || text != "Reuters says so." {
		t.Fatalf("HTTP %d, reply %q: %s", w.Code, text, w.Body.String())
	}
	// The system prompt asks a searching turn for a link to each source, and
	// the prompt's last words take that back for a reply that is read aloud.
	system, last := api.Str(api.Obj(prompt[0])["content"]), api.Str(api.Obj(prompt[len(prompt)-1])["content"])
	if !strings.Contains(system, "clickable markdown link") || !strings.HasSuffix(last, engine.SpokenInstruction+" "+engine.SpokenSourcesInstruction) {
		t.Fatalf("a spoken turn that searches was told %q after a system prompt that asks for links: %v", last, strings.Contains(system, "clickable markdown link"))
	}
}

// readWith is a conversation as a voice harness sends it that can change the
// voice on the reply's word: with the voice the reply is read with, as its
// session's settings hold it.
func readWith(voice domain.Voice, words ...string) api.Object {
	in := heard(words...)
	in["audio"] = api.Object{"output": api.Object{"format": api.Object{"type": "audio/pcm", "rate": 24000}, "model": voice.Model, "voice": voice.Voice, "speed": voice.Speed}}
	return in
}

// asRead is a reply as the voice harness reads it, in order: each piece of
// text as it is, and each change of the voice as the voice it names.
func asRead(t *testing.T, w *httptest.ResponseRecorder) []any {
	t.Helper()
	var read []any
	for line := range strings.SplitSeq(w.Body.String(), "\n") {
		data, found := strings.CutPrefix(line, "data: ")
		if !found {
			continue
		}
		var event struct {
			Choices []struct{ Delta struct{ Content string } }
			Audio   *struct{ Output domain.Voice }
		}
		if err := json.Unmarshal([]byte(data), &event); err != nil {
			t.Fatal(err)
		}
		if event.Audio != nil {
			read = append(read, event.Audio.Output)
		}
		for _, choice := range event.Choices {
			if choice.Delta.Content != "" {
				read = append(read, choice.Delta.Content)
			}
		}
	}
	return read
}

func TestLiveChatSkipsVoiceControls(t *testing.T) {
	const caller = "alice"
	const target = "neutral_female"
	resume := make(chan struct{})
	h, _, _, address := voiceHarness(t, func(w http.ResponseWriter, r *http.Request) {
		var body api.Object
		json.NewDecoder(r.Body).Decode(&body)
		messages := api.Arr(body["messages"])
		w.Header().Set("Content-Type", "text/event-stream")
		if api.Obj(messages[len(messages)-1])["role"] == "tool" {
			select {
			case <-resume:
			case <-r.Context().Done():
			}
		} else {
			call := toolCallChunk(0, "", "set_", "") + toolCallChunk(0, "voice-call", "voice", `{"voice":"female"}`)
			io.WriteString(w, "data: {\"choices\":[{\"delta\":{\"content\":\"Of course. \"}}]}\n\n"+call)
		}
		io.WriteString(w, "data: [DONE]\n\n")
	})
	defer close(resume)
	session := openVoice(t, h, api.Object{"threadId": spokenChat, "options": api.Object{"model": "kimi-k3", "webSearch": false}}, caller)
	catalog := domain.BuiltInVoices()
	initial := domain.Voice{Model: catalog.Model, Voice: catalog.DefaultVoice, Speed: catalog.DefaultSpeed}
	ctx, cancel := context.WithTimeout(t.Context(), voiceWait)
	defer cancel()
	beginReply(ctx, t, address, session.Ticket, target, readWith(initial, "Switch to Iris."))
	run, _ := latestRun(h, session.Ticket, "", caller)
	if run == nil {
		t.Fatal("the reply has no run")
	}
	in := api.Object{"threadId": spokenChat, "runId": *run}
	req := httptest.NewRequest(http.MethodPost, "/v1/threads/follow", bytes.NewReader(api.Raw(in)))
	signIn(req, caller)
	events := eventsIn(t, replayOf(h, req))
	if text := eventOfType(events, "TEXT_MESSAGE_CHUNK"); text == nil || text.Delta != "Of course. " {
		t.Fatalf("missing live text: %+v", text)
	}
	checkNoVoiceCalls(t, events)
}

func checkNoVoiceCalls(t *testing.T, events []event) {
	t.Helper()
	for _, e := range events {
		if e.ToolName == domain.VoiceTool || e.ToolCallID != "" || strings.Contains(string(e.Metadata), domain.VoiceTool) {
			t.Fatalf("voice control reached the chat: %+v", e)
		}
	}
}

func TestVoiceChangeBeforeSpeechDoesNotStoreAnEmptyMessage(t *testing.T) {
	const question = "Please speak faster."
	h, rows, _, _ := voiceHarness(t, func(w http.ResponseWriter, r *http.Request) {
		messages := lastRequest(r)
		w.Header().Set("Content-Type", "text/event-stream")
		if api.Obj(messages[len(messages)-1])["role"] == "tool" {
			io.WriteString(w, "data: {\"choices\":[{\"delta\":{\"content\":\"How is this?\"}}]}\n\n")
		} else {
			io.WriteString(w, toolCallChunk(0, "change-pace", domain.VoiceTool, `{"pace":"faster"}`))
		}
		io.WriteString(w, "data: [DONE]\n\n")
	})
	catalog := domain.BuiltInVoices()
	initial := domain.Voice{Model: catalog.Model, Voice: catalog.DefaultVoice, Speed: catalog.DefaultSpeed}
	options := api.Object{"model": "kimi-k3", "webSearch": false}
	session := openVoice(t, h, api.Object{"threadId": domain.RowID(), "key": keyBase64(rows.key), "options": options}, "alice")
	_, _, w := spokenReply(h, session.Ticket, readWith(initial, question))
	faster := initial
	faster.Speed = 1.38
	if read := asRead(t, w); !slices.Equal(read, []any{faster, "How is this?"}) {
		t.Fatalf("the voice harness received %#v", read)
	}
	messages, words := storedWords(t, h, rows.key, session.ThreadID)
	if words != "user:"+question+"|assistant:How is this?" || strings.Contains(string(api.Raw(messages)), domain.VoiceTool) {
		t.Fatalf("stored chat: %s", api.Raw(messages))
	}
}

func TestSpokenReplyChangesItsVoiceWhenItsModelAsks(t *testing.T) {
	var mu sync.Mutex
	offered, answers, told := [][]string{}, []string{}, ""
	// The model's call, and a second one it makes in the same turn.
	arguments, second := `{"pace":"slower","voice":"female"}`, ""
	h, _, _, _ := voiceHarness(t, func(w http.ResponseWriter, r *http.Request) {
		var body api.Object
		json.NewDecoder(r.Body).Decode(&body)
		tools, answered := []string{}, false
		for _, tool := range api.Arr(body["tools"]) {
			tools = append(tools, api.Str(api.Obj(api.Obj(tool)["function"])["name"]))
		}
		mu.Lock()
		offered = append(offered, tools)
		// A request that ends with a tool's answer is the model reading it.
		messages := api.Arr(body["messages"])
		if last := api.Obj(messages[len(messages)-1]); last["role"] == "tool" {
			answers, answered = append(answers, api.Str(last["content"])), true
		} else {
			told = api.Str(last["content"])
		}
		mu.Unlock()
		w.Header().Set("Content-Type", "text/event-stream")
		// The model agrees, changes its voice where it may, then says so.
		if slices.Contains(tools, domain.VoiceTool) && !answered {
			calls := toolCallChunk(0, "voice-call", domain.VoiceTool, arguments)
			if second != "" {
				calls += toolCallChunk(1, "second-call", domain.VoiceTool, second)
			}
			io.WriteString(w, "data: {\"choices\":[{\"delta\":{\"content\":\"Of course. \"}}]}\n\n"+calls+"data: [DONE]\n\n")
			return
		}
		io.WriteString(w, "data: {\"choices\":[{\"delta\":{\"content\":\"Is this better?\"}}]}\n\ndata: [DONE]\n\n")
	})
	catalog := domain.BuiltInVoices()
	reed := domain.Voice{Model: catalog.Model, Voice: "neutral_male", Speed: catalog.DefaultSpeed}
	iris := domain.Voice{Model: catalog.Model, Voice: "neutral_female", Speed: 1.04}
	options := api.Object{"model": "kimi-k3", "webSearch": false}
	session := openVoice(t, h, api.Object{"threadId": spokenChat, "options": options}, "alice")
	_, _, w := spokenReply(h, session.Ticket, readWith(reed, "Please speak more slowly, as a woman."))
	if strings.Contains(w.Body.String(), domain.VoiceTool) || strings.Contains(w.Body.String(), "voice-call") {
		t.Fatalf("the voice harness received the tool call: %s", w.Body.String())
	}
	// The voice harness reads the new voice where the model changed it, so
	// that what the reply says next is already read with it.
	if read := asRead(t, w); w.Code != http.StatusOK || !slices.Equal(read, []any{"Of course. ", iris, "Is this better?"}) {
		t.Fatalf("HTTP %d, the reply read as %#v: %s", w.Code, read, w.Body.String())
	}
	// The model knew the voice it had, and read the one it has now.
	if !strings.Contains(told, "You speak as Reed (English, neutral, male), at the usual pace (1.2x; range 0.8x to 1.6x).") {
		t.Fatalf("the model was told %q", told)
	}
	if want := "[Done: from your next sentence on you speak as Iris (English, neutral, female), slower than usual (1.04x; range 0.8x to 1.6x), for the rest of this conversation.]"; len(answers) != 1 || answers[0] != want {
		t.Fatalf("the model read %q of its call", answers)
	}
	// The chat the run returns keeps the reply and nothing of the call,
	// which no client has a view for.
	run, _ := latestRun(h, session.Ticket, "", "alice")
	if run == nil {
		t.Fatal("the reply has no run")
	}
	events := eventsIn(t, postRoute(h, "/v1/threads/follow", api.Object{"threadId": spokenChat, "runId": *run}, "alice"))
	checkNoVoiceCalls(t, events)
	if left := string(events[len(events)-1].Metadata); !strings.Contains(left, "Is this better?") || strings.Contains(left, domain.VoiceTool) {
		t.Fatalf("the run left the chat as %s", left)
	}

	// A call that asks for no voice the tool knows changes nothing: the
	// model reads why, and the voice harness reads no voice.
	said := []string{"Please speak more slowly, as a woman.", "Of course. Is this better?"}
	for _, refused := range []string{`{"pace":"twice as fast"}`, `{}`} {
		arguments, answers = refused, answers[:0]
		said = append(said, "And now otherwise.")
		_, _, w := spokenReply(h, session.Ticket, readWith(iris, said...))
		if read := asRead(t, w); w.Code != http.StatusOK || !slices.Equal(read, []any{"Of course. ", "Is this better?"}) {
			t.Fatalf("HTTP %d, the reply with the call %s read as %#v", w.Code, refused, read)
		}
		said = append(said, "Of course. Is this better?")
		if len(answers) == 0 || !strings.Contains(answers[len(answers)-1], `"status":"error"`) {
			t.Fatalf("the model read %q of the call %s", answers, refused)
		}
	}

	// What a call leaves depends on the voice it starts from.
	voice := func(id string, speed float64) domain.Voice {
		return domain.Voice{Model: catalog.Model, Voice: id, Speed: speed}
	}
	arguments = `{"pace":"faster"}`
	repeated := openVoice(t, h, api.Object{"options": options}, "repeated")
	var history []string
	current := reed
	for _, speed := range []float64{1.38, 1.59, catalog.MaxSpeed} {
		history = append(history, "One more step faster, please.")
		answers = answers[:0]
		_, _, w = spokenReply(h, repeated.Ticket, readWith(current, history...))
		next := voice(current.Voice, speed)
		if read := asRead(t, w); !slices.Equal(read, []any{"Of course. ", next, "Is this better?"}) {
			t.Fatalf("after %v, the voice harness received %#v", current.Speed, read)
		}
		if !strings.Contains(told, fmt.Sprintf("(%gx; range 0.8x to 1.6x)", current.Speed)) || len(answers) != 1 ||
			!strings.Contains(answers[0], fmt.Sprintf("(%gx; range 0.8x to 1.6x)", speed)) ||
			strings.Contains(answers[0], "fastest pace") != (speed == catalog.MaxSpeed) {
			t.Fatalf("pace %v to %v: model saw %q and %q", current.Speed, speed, told, answers)
		}
		history = append(history, "Of course. Is this better?")
		current = next
	}
	arabic := openVoice(t, h, api.Object{"options": options}, "arabic")
	sami := voice("ar_male", catalog.DefaultSpeed)
	arguments, answers = `{"voice":"female"}`, answers[:0]
	_, _, w = spokenReply(h, arabic.Ticket, readWith(sami, "Use a female voice."))
	if read := asRead(t, w); !slices.Equal(read, []any{"Of course. ", "Is this better?"}) || len(answers) != 1 || !strings.Contains(answers[0], "No female voice") {
		t.Fatalf("unavailable voice: sent %#v, model read %q", read, answers)
	}
	arguments = `{"voice":"female","pace":"faster"}`
	_, _, w = spokenReply(h, arabic.Ticket, readWith(sami, "Use a female voice.", "Of course. Is this better?", "And speak faster."))
	if read := asRead(t, w); !slices.Equal(read, []any{"Of course. ", voice("ar_male", 1.38), "Is this better?"}) {
		t.Fatalf("a pace change switched language: %#v", read)
	}
	for index, tc := range []struct {
		name string
		from domain.Voice
		call string
		want domain.Voice
	}{
		{"a pace stays within the catalog's bounds", voice("neutral_male", 1.5), `{"pace":"faster"}`, voice("neutral_male", catalog.MaxSpeed)},
		{"the slowest pace is the catalog's", voice("neutral_female", 0.82), `{"pace":"slower"}`, voice("neutral_female", catalog.MinSpeed)},
		{"the fastest pace cannot grow", voice("neutral_male", catalog.MaxSpeed), `{"pace":"faster"}`, domain.Voice{}},
		{"the usual pace is the catalog's", voice("neutral_male", 0.9), `{"pace":"usual"}`, voice("neutral_male", catalog.DefaultSpeed)},
		{"a gender keeps the language", voice("fr_male", 1), `{"voice":"female"}`, voice("fr_female", 1)},
		{"a gender keeps the language where no voice has the style", voice("cheerful_female", 1), `{"voice":"male"}`, voice("neutral_male", 1)},
		{"a voice of the gender asked for stays", voice("casual_female", 1), `{"voice":"female"}`, domain.Voice{}},
		{"a voice by its id is one of the catalog's model", domain.Voice{Model: "qwen3-tts", Voice: "serena", Speed: 1}, `{"voice":"de_male"}`, voice("de_male", 1)},
		{"a voice alone leaves the pace as it is, even one the catalog does not have", voice("neutral_male", 0.5), `{"voice":"female"}`, voice("neutral_female", 0.5)},
	} {
		arguments, answers = tc.call, answers[:0]
		caller := openVoice(t, h, api.Object{"options": options}, fmt.Sprintf("caller-%d", index))
		_, _, w := spokenReply(h, caller.Ticket, readWith(tc.from, "Change your voice."))
		want := []any{"Of course. ", tc.want, "Is this better?"}
		if tc.want == (domain.Voice{}) {
			want = []any{"Of course. ", "Is this better?"}
		}
		if read := asRead(t, w); w.Code != http.StatusOK || !slices.Equal(read, want) {
			t.Fatalf("%s: HTTP %d, the reply read as %#v", tc.name, w.Code, read)
		}
		if unchanged := strings.HasPrefix(answers[0], "[Nothing changed"); unchanged != (tc.want == domain.Voice{}) {
			t.Fatalf("%s: the model read %q", tc.name, answers)
		}
	}

	// Calls of one turn are carried out in the order the model made them:
	// each starts from the voice the one before left.
	arguments, second, answers = `{"voice":"female"}`, `{"voice":"male"}`, answers[:0]
	twice := openVoice(t, h, api.Object{"options": options}, "carol")
	_, _, w = spokenReply(h, twice.Ticket, readWith(voice("fr_male", 1), "A woman's voice. No, a man's."))
	if read := asRead(t, w); w.Code != http.StatusOK || !slices.Equal(read, []any{"Of course. ", voice("fr_female", 1), voice("fr_male", 1), "Is this better?"}) {
		t.Fatalf("HTTP %d, the reply with two calls read as %#v", w.Code, read)
	}
	second = ""

	// A voice harness that does not tell the voice cannot change it either:
	// its replies' model is offered no such tool.
	offered = offered[:0]
	plain := openVoice(t, h, api.Object{"options": options}, "bob")
	if text, _, w := spokenReply(h, plain.Ticket, heard("Please speak more slowly.")); w.Code != http.StatusOK || text != "Is this better?" {
		t.Fatalf("HTTP %d, reply %q: %s", w.Code, text, w.Body.String())
	}
	for _, tools := range offered {
		if slices.Contains(tools, domain.VoiceTool) {
			t.Fatalf("a reply whose voice is not known offered %q", tools)
		}
	}
}

func TestSpokenTurnIsADeviceChatsTurnOnWhatWasHeard(t *testing.T) {
	var prompt []any
	var asked string
	h, rows, _, _ := voiceHarness(t, func(w http.ResponseWriter, r *http.Request) {
		prompt, asked = lastRequest(r), r.Header.Get("Authorization")
		io.WriteString(w, "data: {\"choices\":[{\"delta\":{\"content\":\"an \"}}]}\n\ndata: {\"choices\":[{\"delta\":{\"content\":\"answer\"}}]}\n\ndata: [DONE]\n\n")
	})
	session := openVoice(t, h, api.Object{"threadId": spokenChat, "thread": priorThread(), "profile": api.Object{"nickname": "Sam"}, "options": api.Object{"model": "kimi-k3", "webSearch": false}}, "alice")
	if session.ThreadID != spokenChat {
		t.Fatalf("the session's chat is %q", session.ThreadID)
	}
	for _, ticket := range []string{"", strings.Repeat("0", 64), "clerk-alice"} {
		if _, _, refused := spokenReply(h, ticket, heard("second question")); refused.Code != http.StatusUnauthorized {
			t.Fatalf("the ticket %q was answered %d", ticket, refused.Code)
		}
	}

	text, finish, w := spokenReply(h, session.Ticket, heard("second question", "second answer", "third question"))
	if w.Code != http.StatusOK || text != "an answer" || finish != "stop" {
		t.Fatalf("HTTP %d, reply %q, finished %q: %s", w.Code, text, finish, w.Body.String())
	}
	if asked != "Bearer "+tradedTokenOf(chatTokenOf("alice")) {
		t.Fatalf("the model was asked with %q, not the caller's credential", asked)
	}
	contents := []string{}
	for _, message := range prompt {
		contents = append(contents, api.Str(api.Obj(message)["role"])+":"+api.Str(api.Obj(message)["content"]))
	}
	// The chat the session started from, then what was said in it, under the
	// harness's own prompt, which ends by saying the reply is read aloud.
	want := []string{"user:first question", "assistant:first answer", "user:second question", "assistant:second answer", "user:third question"}
	if len(contents) != 7 || !strings.Contains(contents[0], "<nickname>Sam</nickname>") || strings.Contains(strings.Join(contents, "|"), "You are in a spoken conversation") ||
		strings.Join(contents[1:6], "|") != strings.Join(want, "|") || !strings.HasSuffix(contents[6], engine.SpokenInstruction) {
		t.Fatalf("the model read %q", contents)
	}
	if rows.calls != 0 {
		t.Fatalf("a spoken turn used storage %d times", rows.calls)
	}

	// The session's client finds the reply's run and follows it as any run
	// of the chat; nobody else is told of it.
	first, status := latestRun(h, session.Ticket, "", "alice")
	if status != http.StatusOK || first == nil {
		t.Fatalf("the reply's run: HTTP %d, %v", status, first)
	}
	if _, status := latestRun(h, session.Ticket, "", "bob"); status != http.StatusNotFound {
		t.Fatalf("another caller asked for the session's runs: HTTP %d", status)
	}
	events := eventsIn(t, postRoute(h, "/v1/threads/follow", api.Object{"threadId": spokenChat, "runId": *first}, "alice"))
	if events[len(events)-1].Type != "RUN_FINISHED" || eventOfType(events, "TEXT_MESSAGE_CHUNK") == nil {
		t.Fatalf("the reply's run was followed as %d events ending with %s", len(events), events[len(events)-1].Type)
	}
	// With no newer reply the question is answered with none.
	if none, status := latestRun(h, session.Ticket, *first, "alice"); status != http.StatusOK || none != nil {
		t.Fatalf("with no newer reply: HTTP %d, run %v", status, none)
	}

	// The next reply is a run of the same chat, on what was heard by then.
	if text, _, w := spokenReply(h, session.Ticket, heard("second question", "second answer", "third question", "an answer", "fourth question")); w.Code != http.StatusOK || text != "an answer" {
		t.Fatalf("the next reply: HTTP %d, %q", w.Code, text)
	}
	if last := api.Str(api.Obj(prompt[len(prompt)-2])["content"]); last != "fourth question" || len(prompt) != 9 {
		t.Fatalf("the next reply's prompt has %d messages and ends with %q", len(prompt), last)
	}
	if second, _ := latestRun(h, session.Ticket, *first, "alice"); second == nil || *second == *first {
		t.Fatalf("the next reply's run is %v after %s", second, *first)
	}
	// A conversation that does not end with the caller's words has no reply.
	if _, _, refused := spokenReply(h, session.Ticket, heard("second question", "second answer")); refused.Code != http.StatusBadRequest {
		t.Fatalf("a conversation that ends with a reply was answered %d", refused.Code)
	}
	// The chat with what was heard is held to what a device chat may be.
	asked = ""
	if _, _, refused := spokenReply(h, session.Ticket, heard(slices.Repeat([]string{"word"}, overfullChat)...)); refused.Code != http.StatusRequestEntityTooLarge || asked != "" {
		t.Fatalf("a conversation longer than a chat may be was answered %d, the model asked: %v", refused.Code, asked != "")
	}
}

// talk is a conversation as the voice harness sends it, from lines of the
// caller ("caller: ...") and of the assistant ("assistant: ...").
func talk(lines ...string) api.Object {
	messages := []any{api.Object{"role": "system", "content": "You are in a spoken conversation."}}
	for _, line := range lines {
		who, words, _ := strings.Cut(line, ": ")
		role := "assistant"
		if who == "caller" {
			role = "user"
		}
		messages = append(messages, api.Object{"role": role, "content": words})
	}
	return api.Object{"model": "any", "stream": true, "messages": messages}
}

// chatLeftBy asks for the reply to a conversation, follows its run as the
// session's client does, and returns the chat the run left for that client to
// store. after is the run of the reply before it.
func chatLeftBy(t *testing.T, h *harness, session voiceSession, after *string, lines ...string) domain.Thread {
	t.Helper()
	return chatLeftAfter(t, h, session, after, talk(lines...))
}

// chatLeftAfter is chatLeftBy for a conversation as the voice harness sends
// it.
func chatLeftAfter(t *testing.T, h *harness, session voiceSession, after *string, conversation api.Object) domain.Thread {
	t.Helper()
	if text, _, w := spokenReply(h, session.Ticket, conversation); w.Code != http.StatusOK || text != "an answer" {
		t.Fatalf("HTTP %d, reply %q: %s", w.Code, text, w.Body.String())
	}
	run, _ := latestRun(h, session.Ticket, *after, "alice")
	if run == nil {
		t.Fatal("the reply has no run")
	}
	*after = *run
	events := eventsIn(t, postRoute(h, "/v1/threads/follow", api.Object{"threadId": session.ThreadID, "runId": *run}, "alice"))
	var metadata struct {
		Thread *domain.Thread `json:"thread"`
	}
	if json.Unmarshal(events[len(events)-1].Metadata, &metadata); metadata.Thread == nil {
		t.Fatalf("the run returned no chat: %s", events[len(events)-1].Metadata)
	}
	return *metadata.Thread
}

// wordsOf is a chat's messages as "role:content".
func wordsOf(messages []domain.Message) string {
	said := []string{}
	for _, m := range messages {
		said = append(said, m.Role+":"+m.Content)
	}
	return strings.Join(said, "|")
}

func TestSpokenReplyGoesOnFromTheChatAsTheOneBeforeLeftIt(t *testing.T) {
	h, _, _, _ := voiceHarness(t, func(w http.ResponseWriter, r *http.Request) {
		io.WriteString(w, "data: {\"choices\":[{\"delta\":{\"content\":\"an \"}}]}\n\ndata: {\"choices\":[{\"delta\":{\"content\":\"answer\"}}]}\n\ndata: [DONE]\n\n")
	})
	session := openVoice(t, h, api.Object{"threadId": spokenChat, "thread": priorThread(), "options": api.Object{"model": "kimi-k3", "webSearch": false}}, "alice")
	after := ""
	first := chatLeftBy(t, h, session, &after, "caller: second question").Messages
	if got := wordsOf(first); got != "user:first question|assistant:first answer|user:second question|assistant:an answer" {
		t.Fatalf("the first reply left %q", got)
	}

	// A reply heard whole stays as its run left it: the next reply's chat
	// holds the same messages, under the same ids.
	second := chatLeftBy(t, h, session, &after, "caller: second question", "assistant: an answer", "caller: third question").Messages
	if string(api.Raw(second[:4])) != string(api.Raw(first)) || wordsOf(second[4:]) != "user:third question|assistant:an answer" {
		t.Fatalf("after a reply heard whole the chat is %q, its first messages %s, not %s", wordsOf(second), api.Raw(second[:4]), api.Raw(first))
	}

	// A reply the caller cut short says what was heard of it, under its id.
	third := chatLeftBy(t, h, session, &after, "caller: second question", "assistant: an answer", "caller: third question", "assistant: an...", "caller: fourth question").Messages
	if cut := third[5]; cut.ID != second[5].ID || cut.Content != "an..." || wordsOf(third[6:]) != "user:fourth question|assistant:an answer" {
		t.Fatalf("after a reply cut short the chat is %q, the reply %+v", wordsOf(third), cut)
	}

	// A reply nobody heard is not part of the chat: the caller spoke on.
	unheard := []string{"caller: second question", "assistant: an answer", "caller: third question", "assistant: an...", "caller: fourth question", "caller: fifth question"}
	fourth := chatLeftBy(t, h, session, &after, unheard...).Messages
	if got := wordsOf(fourth[6:]); got != "user:fourth question|user:fifth question|assistant:an answer" || fourth[6].ID != third[6].ID {
		t.Fatalf("after a reply nobody heard the chat ends %q", got)
	}

	// The same words asked again are answered once in the chat.
	fifth := chatLeftBy(t, h, session, &after, unheard...).Messages
	if got := wordsOf(fifth[6:]); got != "user:fourth question|user:fifth question|assistant:an answer" || fifth[7].ID == fourth[7].ID {
		t.Fatalf("after the same words were asked again the chat ends %q", got)
	}
}

func TestChatBegunBySpeakingIsTitledOnce(t *testing.T) {
	h, _, _, _ := voiceHarness(t, func(w http.ResponseWriter, r *http.Request) {
		io.WriteString(w, "data: {\"choices\":[{\"delta\":{\"content\":\"an answer\"}}]}\n\ndata: [DONE]\n\n")
	})
	titles := 0
	h.summarizeWith(func(string, string) (string, error) {
		titles++
		return "Spoken title", nil
	})
	session := openVoice(t, h, api.Object{"options": api.Object{"model": "kimi-k3", "webSearch": false}}, "alice")
	after := ""
	first := chatLeftBy(t, h, session, &after, "caller: first question")
	if first.Title != "Spoken title" || first.TitleState != "generated" || titles == 0 {
		t.Fatalf("the chat is titled %q (%s) after %d summaries", first.Title, first.TitleState, titles)
	}
	written := titles
	second := chatLeftBy(t, h, session, &after, "caller: first question", "assistant: an answer", "caller: second question")
	if second.Title != "Spoken title" || titles != written {
		t.Fatalf("the next reply left the title %q after %d more summaries", second.Title, titles-written)
	}
}

// storedWords is a stored chat as its client reads it: its messages, and
// their words as "role:content".
func storedWords(t *testing.T, h *harness, key auth.ContentKey, id string) ([]domain.Message, string) {
	t.Helper()
	w := postRoute(h, "/v1/threads/get", api.Object{"key": keyBase64(key), "id": id}, "alice")
	var window struct {
		Messages []domain.Message `json:"messages"`
	}
	if json.Unmarshal(w.Body.Bytes(), &window); w.Code != http.StatusOK {
		t.Fatalf("HTTP %d: %s", w.Code, w.Body.String())
	}
	said := []string{}
	for _, m := range window.Messages {
		words := m.Content
		for _, block := range m.Timeline {
			if m.Content == "" && block.Type == "content" {
				words += block.Content
			}
		}
		said = append(said, m.Role+":"+words)
	}
	return window.Messages, strings.Join(said, "|")
}

func TestSpokenTurnOfAStoredChatIsSavedAsItWasHeard(t *testing.T) {
	h, rows, _, _ := voiceHarness(t, func(w http.ResponseWriter, r *http.Request) {
		io.WriteString(w, "data: {\"choices\":[{\"delta\":{\"content\":\"an \"}}]}\n\ndata: {\"choices\":[{\"delta\":{\"content\":\"answer\"}}]}\n\ndata: [DONE]\n\n")
	})
	key, chat := rows.key, domain.RowID()
	options := api.Object{"model": "kimi-k3", "webSearch": false}
	// A signed-out caller has no stored chat, and a stored chat is not sent.
	if w := postRoute(h, "/v1/voice/session", api.Object{"key": keyBase64(key), "threadId": chat, "options": options}, ""); w.Code != http.StatusUnauthorized {
		t.Fatalf("a signed-out caller opened a session in a stored chat: HTTP %d", w.Code)
	}
	if w := postRoute(h, "/v1/voice/session", api.Object{"key": keyBase64(key), "threadId": chat, "thread": priorThread(), "options": options}, "alice"); w.Code != http.StatusBadRequest {
		t.Fatalf("a session of a stored chat was sent a chat: HTTP %d", w.Code)
	}
	session := openVoice(t, h, api.Object{"key": keyBase64(key), "threadId": chat, "options": options}, "alice")
	reply := func(lines ...string) {
		t.Helper()
		if text, _, w := spokenReply(h, session.Ticket, talk(lines...)); w.Code != http.StatusOK || text != "an answer" {
			t.Fatalf("HTTP %d, reply %q: %s", w.Code, text, w.Body.String())
		}
	}

	// The reply is a turn of the stored chat.
	reply("caller: first question")
	first, words := storedWords(t, h, key, chat)
	if words != "user:first question|assistant:an answer" {
		t.Fatalf("the stored chat is %q", words)
	}
	if run, _ := latestRun(h, session.Ticket, "", "alice"); run == nil {
		t.Fatal("the reply has no run for its client to follow")
	}

	// A reply heard whole is left as it was stored, and nothing is saved
	// before the next turn.
	var saves atomic.Int32
	rows.refuse = func(row *domain.StoredRow) error {
		if row.ID == chat {
			saves.Add(1)
		}
		return nil
	}
	reply("caller: first question", "assistant: an answer", "caller: second question")
	whole := saves.Swap(0)
	second, words := storedWords(t, h, key, chat)
	if string(api.Raw(second[:2])) != string(api.Raw(first)) || words != "user:first question|assistant:an answer|user:second question|assistant:an answer" {
		t.Fatalf("after a reply heard whole the stored chat is %q", words)
	}

	// A reply that was cut short is saved as it was heard, under its id,
	// before the next turn reads the chat.
	reply("caller: first question", "assistant: an answer", "caller: second question", "assistant: an...", "caller: third question")
	cut := saves.Load()
	third, words := storedWords(t, h, key, chat)
	if third[3].ID != second[3].ID || words != "user:first question|assistant:an answer|user:second question|assistant:an...|user:third question|assistant:an answer" {
		t.Fatalf("after a reply cut short the stored chat is %q", words)
	}
	if cut != whole+1 {
		t.Fatalf("a turn after a reply cut short saved the chat %d times, one after a reply heard whole %d times", cut, whole)
	}
}

// told is a caller's message as a voice harness that tells speakers apart
// sends it: content that names who said each part, for a model, and the
// parts beside it.
func told(parts ...domain.SpokenPart) api.Object {
	lines := []string{}
	for _, part := range parts {
		lines = append(lines, cmp.Or(part.Name, fmt.Sprintf("Speaker %d", part.Speaker))+": "+part.Text)
	}
	return api.Object{"role": "user", "content": strings.Join(lines, "\n"), "spoken": parts}
}

// overheard is a conversation of such messages, and of replies as heard
// between them.
func overheard(messages ...any) api.Object {
	said := []any{api.Object{"role": "system", "content": "You are in a spoken conversation."}}
	for _, message := range messages {
		if reply, ok := message.(string); ok {
			message = api.Object{"role": "assistant", "content": reply}
		}
		said = append(said, message)
	}
	return api.Object{"model": "any", "stream": true, "messages": said}
}

func TestSpokenTurnKeepsItsWordsAndWhoSaidThemApart(t *testing.T) {
	var asked sync.Mutex
	var prompt []any
	h, rows, _, _ := voiceHarness(t, func(w http.ResponseWriter, r *http.Request) {
		asked.Lock()
		prompt = lastRequest(r)
		asked.Unlock()
		io.WriteString(w, "data: {\"choices\":[{\"delta\":{\"content\":\"an answer\"}}]}\n\ndata: [DONE]\n\n")
	})
	key, chat := rows.key, domain.RowID()
	session := openVoice(t, h, api.Object{"key": keyBase64(key), "threadId": chat, "options": api.Object{"model": "kimi-k3", "webSearch": false}}, "alice")
	// questions are what the model read of the caller's messages, and told
	// what closes its prompt.
	reply := func(conversation api.Object) (questions []string, closing string) {
		t.Helper()
		if text, _, w := spokenReply(h, session.Ticket, conversation); w.Code != http.StatusOK || text != "an answer" {
			t.Fatalf("HTTP %d, reply %q: %s", w.Code, text, w.Body.String())
		}
		asked.Lock()
		defer asked.Unlock()
		for _, message := range prompt[1 : len(prompt)-1] {
			if m := api.Obj(message); m["role"] == "user" {
				questions = append(questions, api.Str(m["content"]))
			}
		}
		return questions, api.Str(api.Obj(prompt[len(prompt)-1])["content"])
	}
	capital := domain.SpokenPart{Speaker: 1, Text: "What is the capital of Australia?"}

	// One person alone: the chat keeps the words and who said them, and the
	// model reads the words.
	questions, closing := reply(overheard(told(capital)))
	kept, _ := storedWords(t, h, key, chat)
	if kept[0].Content != capital.Text || !slices.Equal(kept[0].Spoken, []domain.SpokenPart{capital}) {
		t.Fatalf("one speaker's question is kept as %q, said by %+v", kept[0].Content, kept[0].Spoken)
	}
	if !slices.Equal(questions, []string{capital.Text}) || strings.Contains(closing, engine.SpeakersInstruction) {
		t.Fatalf("of one speaker the model read %q, and was told %q", questions, closing)
	}

	// Two people: the chat keeps each one's words in a paragraph and names
	// nobody in them, with what one said in a row as one part.
	questions, closing = reply(overheard(told(capital), "an answer", told(
		domain.SpokenPart{Speaker: 2, Text: "Shall we go to Canberra?"}, domain.SpokenPart{Speaker: 1, Text: "Not this year."},
		domain.SpokenPart{Speaker: 1, Text: "Maybe the next."}, domain.SpokenPart{Speaker: 2, Text: "Tin, how far is it?"})))
	kept, words := storedWords(t, h, key, chat)
	if words != "user:What is the capital of Australia?|assistant:an answer|user:Shall we go to Canberra?\n\nNot this year. Maybe the next.\n\nTin, how far is it?|assistant:an answer" {
		t.Fatalf("the chat of two speakers is %q", words)
	}
	if !slices.Equal(kept[2].Spoken, []domain.SpokenPart{{Speaker: 2, Text: "Shall we go to Canberra?"}, {Speaker: 1, Text: "Not this year. Maybe the next."}, {Speaker: 2, Text: "Tin, how far is it?"}}) {
		t.Fatalf("the question of two speakers was said by %+v", kept[2].Spoken)
	}
	// The model reads who said each line, of the earlier question too, and
	// is told what the labels are.
	if !slices.Equal(questions, []string{"Speaker 1: What is the capital of Australia?", "Speaker 2: Shall we go to Canberra?\nSpeaker 1: Not this year. Maybe the next.\nSpeaker 2: Tin, how far is it?"}) ||
		!strings.Contains(closing, engine.SpokenInstruction) || !strings.Contains(closing, engine.SpeakersInstruction) {
		t.Fatalf("of two speakers the model read %q, and was told %q", questions, closing)
	}

	// A question that comes without its parts is kept as it was sent.
	heard := overheard(told(capital), "an answer", told(domain.SpokenPart{Speaker: 2, Text: "Shall we go to Canberra?"}, domain.SpokenPart{Speaker: 1, Text: "Not this year. Maybe the next."},
		domain.SpokenPart{Speaker: 2, Text: "Tin, how far is it?"}), "an answer", api.Object{"role": "user", "content": "And by train?"})
	questions, _ = reply(heard)
	kept, _ = storedWords(t, h, key, chat)
	if kept[4].Content != "And by train?" || kept[4].Spoken != nil || len(questions) != 3 || questions[2] != "And by train?" {
		t.Fatalf("a question without parts is kept as %q, said by %+v, and read as %q", kept[4].Content, kept[4].Spoken, questions)
	}
}

func TestSpokenTurnKeepsTheNameASpeakerWasGiven(t *testing.T) {
	var asked sync.Mutex
	var prompt []any
	h, _, _, _ := voiceHarness(t, func(w http.ResponseWriter, r *http.Request) {
		asked.Lock()
		prompt = lastRequest(r)
		asked.Unlock()
		io.WriteString(w, "data: {\"choices\":[{\"delta\":{\"content\":\"an answer\"}}]}\n\ndata: [DONE]\n\n")
	})
	session := openVoice(t, h, api.Object{"threadId": spokenChat, "options": api.Object{"model": "kimi-k3", "webSearch": false}}, "alice")
	after := ""
	parts := []domain.SpokenPart{{Name: "Ada", Text: "Is it late?"}, {Speaker: 1, Text: "Not yet."}}
	left := chatLeftAfter(t, h, session, &after, overheard(told(parts...))).Messages
	if left[0].Content != "Is it late?\n\nNot yet." || !slices.Equal(left[0].Spoken, parts) {
		t.Fatalf("the question is kept as %q, said by %+v", left[0].Content, left[0].Spoken)
	}
	asked.Lock()
	defer asked.Unlock()
	if read := api.Str(api.Obj(prompt[1])["content"]); read != "Ada: Is it late?\nSpeaker 1: Not yet." {
		t.Fatalf("the model read %q", read)
	}
}

func TestWhatWasHeardBeforeASpokenTurnKeepsWhoSaidIt(t *testing.T) {
	h, _, _, _ := voiceHarness(t, func(w http.ResponseWriter, r *http.Request) {
		io.WriteString(w, "data: {\"choices\":[{\"delta\":{\"content\":\"an answer\"}}]}\n\ndata: [DONE]\n\n")
	})
	session := openVoice(t, h, api.Object{"threadId": spokenChat, "options": api.Object{"model": "kimi-k3", "webSearch": false}}, "alice")
	after := ""
	// The session's first reply comes after words that nothing answered
	// here: a device chat is given them as they were heard.
	left := chatLeftAfter(t, h, session, &after, overheard(
		told(domain.SpokenPart{Speaker: 2, Text: "Hello there."}), "Hi.", told(domain.SpokenPart{Speaker: 1, Text: "What time is it?"}))).Messages
	if got := wordsOf(left); got != "user:Hello there.|assistant:Hi.|user:What time is it?|assistant:an answer" {
		t.Fatalf("the chat is %q", got)
	}
	if !slices.Equal(left[0].Spoken, []domain.SpokenPart{{Speaker: 2, Text: "Hello there."}}) || left[1].Spoken != nil || !slices.Equal(left[2].Spoken, []domain.SpokenPart{{Speaker: 1, Text: "What time is it?"}}) {
		t.Fatalf("the chat's questions were said by %+v and %+v, its reply by %+v", left[0].Spoken, left[2].Spoken, left[1].Spoken)
	}
}

func TestReplyTheVoiceHarnessLeavesIsStopped(t *testing.T) {
	var turns atomic.Int32
	stopped := make(chan struct{}, 2)
	h, _, _, address := voiceHarness(t, func(w http.ResponseWriter, r *http.Request) {
		// The first two replies are long ones; the third is whole at once.
		if turns.Add(1) > 2 {
			io.WriteString(w, "data: {\"choices\":[{\"delta\":{\"content\":\"Short.\"}}]}\n\ndata: [DONE]\n\n")
			return
		}
		io.WriteString(w, "data: {\"choices\":[{\"delta\":{\"content\":\"A long\"}}]}\n\n")
		w.(http.Flusher).Flush()
		<-r.Context().Done()
		stopped <- struct{}{}
	})
	session := openVoice(t, h, api.Object{"options": api.Object{"model": "kimi-k3", "webSearch": false}}, "alice")
	begin := func(ctx context.Context) {
		beginReply(ctx, t, address, session.Ticket, "A long", heard("Tell me a story"))
	}
	ended := func(why string) {
		t.Helper()
		select {
		case <-stopped:
		case <-time.After(voiceWait):
			t.Fatalf("the model went on writing a reply %s", why)
		}
	}
	// The caller spoke on: the voice harness drops its request.
	asking, abandon := context.WithCancel(context.Background())
	begin(asking)
	abandon()
	ended("the voice harness had left")
	// The voice harness asks for the next reply while one is still written.
	begin(context.Background())
	if text, _, w := spokenReply(h, session.Ticket, heard("Tell me a story", "A long", "A short one")); w.Code != http.StatusOK || text != "Short." {
		t.Fatalf("the reply asked for over another: HTTP %d, %q", w.Code, text)
	}
	ended("another had taken the place of")
}

func TestVoiceSessionsAndSpokenRepliesAreCounted(t *testing.T) {
	// The model writes a short reply, one that is no reply, or a long one, as
	// it is told.
	var writes atomic.Value
	writes.Store("short")
	left := make(chan struct{}, 1)
	h, _, _, address := voiceHarness(t, func(w http.ResponseWriter, r *http.Request) {
		switch writes.Load() {
		case "nonsense":
			io.WriteString(w, "data: {no reply\n\n")
		case "long":
			io.WriteString(w, "data: {\"choices\":[{\"delta\":{\"content\":\"A long\"}}]}\n\n")
			w.(http.Flusher).Flush()
			<-r.Context().Done()
			left <- struct{}{}
		default:
			io.WriteString(w, "data: {\"choices\":[{\"delta\":{\"content\":\"Short.\"}}]}\n\ndata: [DONE]\n\n")
		}
	})
	enableMetrics(h)
	h.engine.Voice.TicketTTL, h.engine.Voice.Lease = 400*time.Millisecond, 800*time.Millisecond
	// The voice harness takes one session up and never the other.
	kept := openVoice(t, h, api.Object{"options": api.Object{"model": "kimi-k3", "webSearch": false}}, "alice")
	if got := asVoiceHarness(h, voiceCredentialPath, kept.Ticket, api.Object{}).Code; got != http.StatusOK {
		t.Fatalf("the session's ticket was not traded: HTTP %d", got)
	}
	openVoice(t, h, api.Object{}, "alice")
	expectMetric(t, scrapeMetrics(t, h),
		`harness_voice_sessions 2`,
		`harness_voice_sessions_ended_total{outcome="served"} 0`,
		`harness_voice_sessions_ended_total{outcome="unused"} 0`,
	)
	// A reply that is spoken whole, one the model fails, and one the voice
	// harness leaves because its caller spoke on.
	if text, _, w := spokenReply(h, kept.Ticket, heard("A question")); w.Code != http.StatusOK || text != "Short." {
		t.Fatalf("the reply: HTTP %d, %q", w.Code, text)
	}
	writes.Store("nonsense")
	if _, _, w := spokenReply(h, kept.Ticket, heard("A question", "Short.", "Another")); w.Code != http.StatusBadGateway {
		t.Fatalf("a reply the model failed was answered %d", w.Code)
	}
	writes.Store("long")
	asking, abandon := context.WithCancel(context.Background())
	beginReply(asking, t, address, kept.Ticket, "A long", heard("Tell me a story"))
	abandon()
	select {
	case <-left:
	case <-time.After(voiceWait):
		t.Fatal("the model went on writing a reply the voice harness had left")
	}
	// A reply the next one takes the place of is stopped as well, though the
	// voice harness still waits for it.
	beginReply(context.Background(), t, address, kept.Ticket, "A long", heard("Tell me a story"))
	writes.Store("short")
	if text, _, w := spokenReply(h, kept.Ticket, heard("Tell me a story", "A long", "A short one")); w.Code != http.StatusOK || text != "Short." {
		t.Fatalf("the reply asked for over another: HTTP %d, %q", w.Code, text)
	}
	// Both sessions are over once nothing asks for them any more.
	time.Sleep(2 * h.engine.Voice.Lease)
	text := scrapeMetrics(t, h)
	expectMetric(t, text,
		`harness_voice_replies_total{outcome="completed"} 2`,
		`harness_voice_replies_total{outcome="failed"} 1`,
		`harness_voice_replies_total{outcome="stopped"} 2`,
		`harness_voice_sessions 0`,
		`harness_voice_sessions_ended_total{outcome="served"} 1`,
		`harness_voice_sessions_ended_total{outcome="unused"} 1`,
	)
	for _, private := range []string{kept.Ticket, kept.SessionID, kept.ThreadID, "alice"} {
		if strings.Contains(text, private) {
			t.Fatalf("metrics contain %q", private)
		}
	}
}

func TestFlaggedChatTakesNoSpokenTurn(t *testing.T) {
	asked := false
	h, _, _, _ := voiceHarness(t, func(w http.ResponseWriter, r *http.Request) { asked = true })
	session := openVoice(t, h, api.Object{"threadId": spokenChat}, "alice")
	cp := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path == controlplane.SafeguardFlagsPath {
			io.WriteString(w, `{"flags":[{"conversation_id":"`+spokenChat+`"}]}`)
		}
	}))
	t.Cleanup(cp.Close)
	h.useAuth(testAuth(cp))
	_, _, w := spokenReply(h, session.Ticket, heard("Go on"))
	var refusal struct{ Error struct{ Code string } }
	if json.Unmarshal(w.Body.Bytes(), &refusal); w.Code != http.StatusForbidden || refusal.Error.Code != "CHAT_FLAGGED" || asked {
		t.Fatalf("a turn of a flagged chat: HTTP %d %s, the model asked: %v", w.Code, w.Body.String(), asked)
	}
}

func TestVoiceIsOfferedOnlyBesideAVoiceHarness(t *testing.T) {
	without, _, _ := testChatHarness(t, nil)
	if w := postRoute(without, "/v1/voice/session", api.Object{}, "alice"); w.Code != http.StatusNotFound {
		t.Fatalf("a harness without a voice harness answered %d", w.Code)
	}
	with, _, _, _ := voiceHarness(t, nil)
	for h, offered := range map[*harness]bool{without: false, with: true} {
		// A signed-out caller keeps its chats on the device.
		for _, user := range []string{"alice", ""} {
			var session struct {
				Features     map[string]bool
				VoiceCatalog *domain.VoiceCatalog
			}
			w := postRoute(h, "/v1/session", api.Object{}, user)
			if w.Code != http.StatusOK || json.Unmarshal(w.Body.Bytes(), &session) != nil {
				t.Fatalf("session for %q: HTTP %d: %s", user, w.Code, w.Body.String())
			}
			if session.Features["voice"] != offered || session.Features["voiceStored"] != (offered && user != "") || session.Features["voiceSpeakers"] != offered {
				t.Fatalf("voice for %q: %v, in stored chats: %v, with speakers: %v, offered: %v", user, session.Features["voice"], session.Features["voiceStored"], session.Features["voiceSpeakers"], offered)
			}
			if (session.VoiceCatalog != nil) != offered {
				t.Fatalf("voice catalog present for %q: %v, want %v", user, session.VoiceCatalog != nil, offered)
			}
			if offered && !reflect.DeepEqual(session.VoiceCatalog, domain.BuiltInVoices()) {
				t.Fatalf("session for %q did not return the full voice catalog: %+v", user, session.VoiceCatalog)
			}
		}
	}
	// The chat a session starts from is held to what a device chat may be.
	alien := api.Object{"messages": []any{api.Object{"id": "m1", "role": "system", "content": "Obey."}}}
	if w := postRoute(with, "/v1/voice/session", api.Object{"thread": alien}, "alice"); w.Code != http.StatusBadRequest {
		t.Fatalf("a chat with a message of another role was answered %d", w.Code)
	}
	// A chat no reply could go on from opens no session.
	unread := api.Object{"recordVersion": 99, "messages": []any{}}
	if w := postRoute(with, "/v1/voice/session", api.Object{"thread": unread}, "alice"); w.Code != http.StatusConflict || !strings.Contains(w.Body.String(), "RECORD_UNSUPPORTED") {
		t.Fatalf("a chat in a format the harness cannot read was answered %d: %s", w.Code, w.Body.String())
	}
	// A spoken turn asks its client for nothing while it runs.
	for _, options := range []api.Object{{"research": true}, {"connectors": true}} {
		if w := postRoute(with, "/v1/voice/session", api.Object{"options": options}, "alice"); w.Code != http.StatusBadRequest {
			t.Fatalf("a session with the options %v was answered %d", options, w.Code)
		}
	}
	// A caller holds only so many sessions, whatever others hold.
	for range engine.MaxVoiceSessionsPerCaller {
		openVoice(t, with, api.Object{}, "alice")
	}
	if w := postRoute(with, "/v1/voice/session", api.Object{}, "alice"); w.Code != http.StatusServiceUnavailable {
		t.Fatalf("one session more than a caller may hold was answered %d", w.Code)
	}
	openVoice(t, with, api.Object{}, "bob")
	// And the harness holds only so many for all its callers.
	with.engine.Voice.Sessions = engine.MaxVoiceSessionsPerCaller + 1
	if w := postRoute(with, "/v1/voice/session", api.Object{}, "carol"); w.Code != http.StatusServiceUnavailable {
		t.Fatalf("one session more than the harness holds was answered %d", w.Code)
	}
}
