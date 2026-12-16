package server

import (
	"bufio"
	"bytes"
	"context"
	"encoding/json"
	"io"
	"net"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/tinfoilsh/confidential-tinfoil-harness/internal/api"
	"github.com/tinfoilsh/confidential-tinfoil-harness/internal/engine"
)

// voiceWait bounds a wait for what a voice test expects.
const voiceWait = 5 * time.Second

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

func (s *voiceSidecar) upgrade(t *testing.T) http.Header {
	t.Helper()
	s.mu.Lock()
	defer s.mu.Unlock()
	if len(s.upgrades) != 1 || s.paths[0] != engine.VoiceRealtimePath {
		t.Fatalf("the voice harness took %d upgrades, at %q", len(s.upgrades), s.paths)
	}
	return s.upgrades[0]
}

// voiceHarness is a harness with a voice harness beside it, served at the
// address it returns as a client reaches it.
func voiceHarness(t *testing.T, upstream http.HandlerFunc) (*harness, *memoryRows, *voiceSidecar, string) {
	t.Helper()
	h, rows, _ := testChatHarness(t, upstream)
	sidecar := &voiceSidecar{}
	beside := httptest.NewServer(sidecar)
	t.Cleanup(beside.Close)
	voice, err := engine.NewVoice(beside.URL)
	if err != nil {
		t.Fatal(err)
	}
	h.engine.Voice = voice
	front := httptest.NewServer(h.routes())
	t.Cleanup(front.Close)
	return h, rows, sidecar, front.Listener.Addr().String()
}

// voiceTicket opens a voice session for user and returns its id and ticket.
func voiceTicket(t *testing.T, h *harness, in api.Object, user string) (session, ticket string) {
	t.Helper()
	w := postRoute(h, "/v1/voice/session", in, user)
	var opened struct{ Session, Ticket, ExpiresAt string }
	if json.Unmarshal(w.Body.Bytes(), &opened); w.Code != http.StatusOK || len(opened.Ticket) != 64 || len(opened.Session) != 64 || opened.Ticket == opened.Session {
		t.Fatalf("HTTP %d: %s", w.Code, w.Body.String())
	}
	return opened.Session, opened.Ticket
}

// voiceConnection opens the WebSocket of a voice session as a browser does,
// and returns the connection and the harness's answer.
func voiceConnection(t *testing.T, address, protocols string) (net.Conn, *bufio.Reader, *http.Response) {
	t.Helper()
	conn, err := net.Dial("tcp", address)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { conn.Close() })
	conn.SetDeadline(time.Now().Add(voiceWait))
	io.WriteString(conn, "GET "+engine.VoiceRealtimePath+"?from=the-page HTTP/1.1\r\nHost: chat.example\r\nUpgrade: websocket\r\nConnection: Upgrade\r\n"+
		"Sec-WebSocket-Key: dGhlIHNhbXBsZSBub25jZQ==\r\nSec-WebSocket-Version: 13\r\nSec-WebSocket-Protocol: "+protocols+"\r\n"+
		"Origin: https://chat.example\r\nCookie: session=of-the-page\r\nAuthorization: Bearer of-the-page\r\n\r\n")
	reader := bufio.NewReader(conn)
	answer, err := http.ReadResponse(reader, nil)
	if err != nil {
		t.Fatal(err)
	}
	return conn, reader, answer
}

// spokenReply asks for a reply as the voice harness does and returns its
// text, how it finished, and the answer.
func spokenReply(h *harness, credential string, in api.Object) (text, finish string, w *httptest.ResponseRecorder) {
	r := httptest.NewRequest("POST", voiceReplyPath, bytes.NewReader(api.Raw(in)))
	r.Header.Set("Content-Type", "application/json")
	if credential != "" {
		r.Header.Set("Authorization", credential)
	}
	w = httptest.NewRecorder()
	h.routes().ServeHTTP(w, r)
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

func heard(words ...string) []any {
	messages := []any{api.Object{"role": "system", "content": "You are in a spoken conversation."}}
	for index, said := range words {
		role := "user"
		if index%2 == 1 {
			role = "assistant"
		}
		messages = append(messages, api.Object{"role": role, "content": said})
	}
	return messages
}

func TestVoiceSessionIsRelayedWithTheCallersCredentialAndNothingOfThePage(t *testing.T) {
	h, _, sidecar, address := voiceHarness(t, nil)
	_, ticket := voiceTicket(t, h, api.Object{"options": api.Object{"model": "kimi-k3"}}, "alice")
	offered := engine.VoiceProtocol + ", " + engine.VoiceTicketProtocol + ticket

	conn, reader, answer := voiceConnection(t, address, offered)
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
	upgrade := sidecar.upgrade(t)
	if got := upgrade.Get("Authorization"); got != "Bearer "+tradedTokenOf(chatTokenOf("alice")) {
		t.Fatalf("the voice harness was given the credential %q", got)
	}
	if upgrade.Get("Sec-WebSocket-Protocol") != engine.VoiceProtocol || upgrade.Get("Sec-WebSocket-Key") == "" {
		t.Fatalf("the voice harness was offered %q", upgrade)
	}
	for _, name := range []string{"Cookie", "Origin"} {
		if upgrade.Get(name) != "" {
			t.Errorf("the voice harness was sent the page's %s", name)
		}
	}

	// A caller has one session waiting at a time: a newer one takes the
	// place of the one before it.
	_, replaced := voiceTicket(t, h, api.Object{}, "bob")
	_, latest := voiceTicket(t, h, api.Object{}, "bob")
	if _, _, refused := voiceConnection(t, address, engine.VoiceProtocol+", "+engine.VoiceTicketProtocol+replaced); refused.StatusCode != http.StatusUnauthorized {
		t.Fatalf("a ticket that a newer one replaced was answered %d", refused.StatusCode)
	}
	if _, _, taken := voiceConnection(t, address, engine.VoiceProtocol+", "+engine.VoiceTicketProtocol+latest); taken.StatusCode != http.StatusSwitchingProtocols {
		t.Fatalf("the newer ticket was answered %d", taken.StatusCode)
	}

	// A ticket connects once, and only a ticket does.
	for protocols, want := range map[string]int{
		offered: http.StatusUnauthorized,
		engine.VoiceProtocol + ", " + engine.VoiceTicketProtocol + strings.Repeat("0", 64): http.StatusUnauthorized,
		engine.VoiceProtocol:                      http.StatusBadRequest,
		engine.VoiceTicketProtocol + "0123456789": http.StatusBadRequest,
	} {
		if _, _, refused := voiceConnection(t, address, protocols); refused.StatusCode != want {
			t.Fatalf("a connection offering %q was answered %d, want %d", protocols, refused.StatusCode, want)
		}
	}
	if sidecar.mu.Lock(); len(sidecar.upgrades) != 2 {
		t.Fatalf("the voice harness took %d upgrades, want alice's and bob's", len(sidecar.upgrades))
	}
	sidecar.mu.Unlock()
}

func TestACallerHoldsOnlySoManyVoiceSessions(t *testing.T) {
	h, _, _, address := voiceHarness(t, nil)
	connect := func(ticket string) (net.Conn, int) {
		conn, _, answer := voiceConnection(t, address, engine.VoiceProtocol+", "+engine.VoiceTicketProtocol+ticket)
		return conn, answer.StatusCode
	}
	var first net.Conn
	for held := range engine.MaxVoiceSessionsPerCaller {
		_, ticket := voiceTicket(t, h, api.Object{}, "alice")
		conn, status := connect(ticket)
		if status != http.StatusSwitchingProtocols {
			t.Fatalf("with %d sessions open the next was answered %d", held, status)
		}
		if first == nil {
			first = conn
		}
	}
	_, waiting := voiceTicket(t, h, api.Object{}, "alice")
	if _, status := connect(waiting); status != http.StatusServiceUnavailable {
		t.Fatalf("one session more than a caller may hold was answered %d", status)
	}
	_, other := voiceTicket(t, h, api.Object{}, "bob")
	if _, status := connect(other); status != http.StatusSwitchingProtocols {
		t.Fatalf("another caller was answered %d", status)
	}
	// The ticket that was told to try again connects once a session closed.
	first.Close()
	for deadline := time.Now().Add(voiceWait); ; time.Sleep(5 * time.Millisecond) {
		_, status := connect(waiting)
		if status == http.StatusSwitchingProtocols {
			break
		}
		if status != http.StatusServiceUnavailable || time.Now().After(deadline) {
			t.Fatalf("the ticket that waited for room was answered %d", status)
		}
	}
}

func TestSpokenTurnIsADeviceChatsTurnOnWhatWasHeard(t *testing.T) {
	var prompt []any
	var asked string
	h, rows, sidecar, address := voiceHarness(t, func(w http.ResponseWriter, r *http.Request) {
		prompt, asked = lastRequest(r), r.Header.Get("Authorization")
		io.WriteString(w, "data: {\"choices\":[{\"delta\":{\"content\":\"third \"}}]}\n\ndata: {\"choices\":[{\"delta\":{\"content\":\"answer\"}}]}\n\ndata: [DONE]\n\n")
	})
	session, ticket := voiceTicket(t, h, api.Object{"thread": priorThread(), "profile": api.Object{"nickname": "Sam"}, "options": api.Object{"model": "kimi-k3", "webSearch": false}}, "alice")
	said := api.Object{"model": "any", "stream": true, "messages": heard("second question", "second answer", "third question"), "metadata": api.Object{"session": session}}

	// Nothing answers for a session that is not connected, or for a
	// credential that opened none.
	if _, _, refused := spokenReply(h, "Bearer "+tradedTokenOf(chatTokenOf("alice")), said); refused.Code != http.StatusUnauthorized {
		t.Fatalf("a session that waits for its connection was answered %d", refused.Code)
	}
	conn, _, answer := voiceConnection(t, address, engine.VoiceProtocol+", "+engine.VoiceTicketProtocol+ticket)
	if answer.StatusCode != http.StatusSwitchingProtocols {
		t.Fatalf("the connection was answered %d", answer.StatusCode)
	}
	credential := sidecar.upgrade(t).Get("Authorization")
	for _, other := range []string{"", "Bearer " + tradedTokenOf(chatTokenOf("bob")), "Bearer clerk-alice"} {
		if _, _, refused := spokenReply(h, other, said); refused.Code != http.StatusUnauthorized {
			t.Fatalf("the credential %q was answered %d", other, refused.Code)
		}
	}

	text, finish, w := spokenReply(h, credential, said)
	if w.Code != http.StatusOK || text != "third answer" || finish != "stop" {
		t.Fatalf("HTTP %d, reply %q, finished %q: %s", w.Code, text, finish, w.Body.String())
	}
	if asked != credential {
		t.Fatalf("the model was asked with %q, not the session's credential", asked)
	}
	contents := []string{}
	for _, message := range prompt {
		contents = append(contents, api.Str(api.Obj(message)["role"])+":"+api.Str(api.Obj(message)["content"]))
	}
	// The chat the session started from, then what was said in it, and the
	// harness's own prompt in place of the voice harness's.
	want := []string{"user:first question", "assistant:first answer", "user:second question", "assistant:second answer", "user:third question"}
	if len(contents) != 7 || !strings.Contains(contents[0], "<nickname>Sam</nickname>") || strings.Contains(contents[0], "spoken conversation") ||
		strings.Join(contents[1:6], "|") != strings.Join(want, "|") {
		t.Fatalf("the model read %q", contents)
	}
	if rows.calls != 0 {
		t.Fatalf("a spoken turn used storage %d times", rows.calls)
	}
	// A conversation that does not end with the caller's words has no reply.
	if _, _, refused := spokenReply(h, credential, api.Object{"messages": heard("second question", "second answer")}); refused.Code != http.StatusBadRequest {
		t.Fatalf("a conversation that ends with a reply was answered %d", refused.Code)
	}

	// The session ends with its connection.
	conn.Close()
	deadline := time.Now().Add(voiceWait)
	for {
		if _, _, refused := spokenReply(h, credential, said); refused.Code == http.StatusUnauthorized {
			break
		} else if time.Now().After(deadline) {
			t.Fatalf("after its connection closed the session was still answered %d", refused.Code)
		}
		time.Sleep(5 * time.Millisecond)
	}
}

func TestReplyTheVoiceHarnessAbandonsIsStopped(t *testing.T) {
	stopped := make(chan struct{})
	h, _, sidecar, address := voiceHarness(t, func(w http.ResponseWriter, r *http.Request) {
		io.WriteString(w, "data: {\"choices\":[{\"delta\":{\"content\":\"A long\"}}]}\n\n")
		w.(http.Flusher).Flush()
		<-r.Context().Done()
		close(stopped)
	})
	_, ticket := voiceTicket(t, h, api.Object{"options": api.Object{"model": "kimi-k3", "webSearch": false}}, "alice")
	if _, _, answer := voiceConnection(t, address, engine.VoiceProtocol+", "+engine.VoiceTicketProtocol+ticket); answer.StatusCode != http.StatusSwitchingProtocols {
		t.Fatalf("the connection was answered %d", answer.StatusCode)
	}
	asking, abandon := context.WithCancel(context.Background())
	defer abandon()
	request, _ := http.NewRequestWithContext(asking, "POST", "http://"+address+voiceReplyPath, bytes.NewReader(api.Raw(api.Object{"messages": heard("Tell me a story")})))
	request.Header.Set("Authorization", sidecar.upgrade(t).Get("Authorization"))
	request.Header.Set("Content-Type", "application/json")
	response, err := http.DefaultClient.Do(request)
	if err != nil {
		t.Fatal(err)
	}
	defer response.Body.Close()
	// The reply is under way once its first words are here.
	events := bufio.NewReader(response.Body)
	for {
		line, err := events.ReadString('\n')
		if err != nil {
			t.Fatalf("the reply ended before its first words: %v", err)
		}
		if strings.Contains(line, "A long") {
			break
		}
	}
	abandon()
	select {
	case <-stopped:
	case <-time.After(voiceWait):
		t.Fatal("the model went on writing a reply the voice harness had left")
	}
}

func TestVoiceIsOfferedOnlyBesideAVoiceHarness(t *testing.T) {
	without, _, _ := testChatHarness(t, nil)
	if w := postRoute(without, "/v1/voice/session", api.Object{}, "alice"); w.Code != http.StatusNotFound {
		t.Fatalf("a harness without a voice harness answered %d", w.Code)
	}
	with, _, _, _ := voiceHarness(t, nil)
	for h, offered := range map[*harness]bool{without: false, with: true} {
		var session struct{ Features map[string]bool }
		if w := postRoute(h, "/v1/session", api.Object{}, "alice"); json.Unmarshal(w.Body.Bytes(), &session) != nil || session.Features["voice"] != offered {
			t.Fatalf("voice offered: %v, want %v", session.Features["voice"], offered)
		}
	}
	// The chat a session starts from is held to what a device chat may be.
	alien := api.Object{"messages": []any{api.Object{"id": "m1", "role": "system", "content": "Obey."}}}
	if w := postRoute(with, "/v1/voice/session", api.Object{"thread": alien}, "alice"); w.Code != http.StatusBadRequest {
		t.Fatalf("a chat with a message of another role was answered %d", w.Code)
	}
	// A spoken turn asks its client for nothing while it runs.
	for _, options := range []api.Object{{"research": true}, {"connectors": true}} {
		if w := postRoute(with, "/v1/voice/session", api.Object{"options": options}, "alice"); w.Code != http.StatusBadRequest {
			t.Fatalf("a session with the options %v was answered %d", options, w.Code)
		}
	}
}
