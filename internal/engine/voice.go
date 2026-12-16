package engine

import (
	"crypto/rand"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"net/http/httputil"
	"net/url"
	"slices"
	"strings"
	"sync"
	"time"

	"github.com/google/uuid"
	"github.com/tinfoilsh/confidential-tinfoil-harness/internal/api"
	"github.com/tinfoilsh/confidential-tinfoil-harness/internal/auth"
	"github.com/tinfoilsh/confidential-tinfoil-harness/internal/domain"
)

// A spoken conversation is carried by the voice harness, a sidecar of this
// enclave. Its client opens a voice session here and is given a ticket, with
// which it opens the voice harness's WebSocket through this harness. The
// messages of that connection are sealed between the client and the voice
// harness's process for the caller, and are relayed without being read. The
// voice harness hears the caller, finds the turns and speaks the replies; it
// asks this harness for each reply over the enclave's network, and the reply
// is a device chat's turn like any other.

const (
	// VoiceProtocol is the WebSocket subprotocol of a voice harness session.
	VoiceProtocol = "tinfoil-noise-v1"
	// VoiceTicketProtocol starts the subprotocol a client offers beside
	// VoiceProtocol to name its ticket: a browser sets no header on a
	// WebSocket.
	VoiceTicketProtocol = "tinfoil-voice-ticket."
	// VoiceRealtimePath is the voice harness's session endpoint, here and on
	// the sidecar.
	VoiceRealtimePath = "/v1/voice/realtime"
	// voiceTicketTTL is how long a ticket waits for its connection.
	voiceTicketTTL = time.Minute
	// voiceSecretBytes is the size of a ticket and of a session's id.
	voiceSecretBytes = 32
	// maxVoiceTickets bounds the sessions that wait for their connection,
	// maxVoiceSessions those whose connection is open, and
	// MaxVoiceSessionsPerCaller those of one caller: each holds the chat it
	// started from until it closes.
	maxVoiceTickets  = 4096
	maxVoiceSessions = 1024
	// MaxVoiceSessionsPerCaller is how many voice sessions one caller may
	// have open.
	MaxVoiceSessionsPerCaller = 4
	// maxVoiceReplyBody bounds what the voice harness sends to ask for a
	// reply: the conversation as it was heard.
	maxVoiceReplyBody = 16 << 20
	// voiceHeartbeat keeps a reply's stream open while its run works without
	// writing.
	voiceHeartbeat = 15 * time.Second
	// voiceRetryAfter is the seconds after which a client tries again when
	// the voice harness could not take it.
	voiceRetryAfter = 5
)

var (
	errVoiceOff      = api.Err(404, "VOICE_UNAVAILABLE", "This harness has no voice harness beside it")
	errVoiceTicket   = api.Err(401, "UNAUTHENTICATED", "The voice ticket is unknown, used or expired")
	errVoiceSession  = api.Err(401, "UNAUTHENTICATED", "No voice session is open with this credential")
	errVoiceBusy     = &api.Error{HTTP: 503, Code: "SERVICE_BUSY", Message: "Too many voice sessions are open or waiting to connect", Action: api.ActionRetry, RetryAfter: voiceRetryAfter}
	errVoiceUpgrade  = api.Err(400, "BAD_REQUEST", "A voice session is a WebSocket that offers "+VoiceProtocol+" and its ticket")
	errVoiceNoWords  = api.Err(400, "BAD_REQUEST", "The conversation ends with no words of the caller")
	errVoiceTemplate = api.Err(400, "BAD_REQUEST", "A spoken turn neither researches nor calls the tools of connected apps")
)

// Voice is the voice harness beside this one.
type Voice struct {
	// URL is where the sidecar listens, on a network of the enclave.
	URL *url.URL

	mu sync.Mutex
	// tickets holds the sessions that wait for their connection, and
	// connected those whose connection is open, by the hash of the
	// credential the voice harness holds for them and then by their id.
	tickets   map[string]*voiceSession
	connected map[[sha256.Size]byte]map[string]*voiceSession
}

// NewVoice returns the voice harness at address, or nil for no address.
func NewVoice(address string) (*Voice, error) {
	if address == "" {
		return nil, nil
	}
	at, err := url.Parse(address)
	if err != nil || at.Host == "" || at.Scheme != "http" && at.Scheme != "https" {
		return nil, fmt.Errorf("VOICE_URL must be an http or https URL of a host: %q", address)
	}
	return &Voice{URL: at, tickets: map[string]*voiceSession{}, connected: map[[sha256.Size]byte]map[string]*voiceSession{}}, nil
}

// voiceSession is one spoken conversation: who speaks, the credential their
// model calls carry, and the turn every reply starts from. It is held from
// its request until its connection closes, in memory only.
type voiceSession struct {
	id string
	// owner is the caller's scope: a caller has one session waiting for its
	// connection at a time.
	owner      string
	principal  *auth.Principal
	credential auth.Credential
	turn       TurnRequest
	expires    time.Time
	// reply is the run of the reply being written, which ends with the
	// connection.
	reply *Run
}

// VoiceSessionRequest opens a voice session with what each of its replies
// starts from, as a device chat's turn sends them: the chat so far, the
// caller's profile, the chat's preset and the turns' options.
type VoiceSessionRequest struct {
	Thread   json.RawMessage      `json:"thread,omitempty"`
	Profile  json.RawMessage      `json:"profile,omitempty"`
	PresetID api.Nullable[string] `json:"presetId,omitzero"`
	Options  turnOptions          `json:"options"`
}

type voiceSessionView struct {
	// Session names the session to the voice harness, as its metadata, and
	// Ticket opens its connection, once.
	Session   string `json:"session"`
	Ticket    string `json:"ticket"`
	ExpiresAt string `json:"expiresAt"`
}

func voiceSecret() string {
	secret := make([]byte, voiceSecretBytes)
	rand.Read(secret)
	return hex.EncodeToString(secret)
}

// HandleVoiceSession opens a voice session for its caller.
func (eng *Engine) HandleVoiceSession(w http.ResponseWriter, r *http.Request) {
	if eng.Voice == nil {
		api.Respond(w, nil, errVoiceOff)
		return
	}
	p, err := eng.Auth.Authenticate(r, true)
	if err != nil {
		api.Respond(w, nil, err)
		return
	}
	credential, err := eng.Auth.Inference(r.Context(), p)
	if err != nil {
		api.Respond(w, nil, auth.WithQuota(p, credential.Limit, err))
		return
	}
	body, err := api.ReadBody(w, r, domain.MaxTurnBody)
	defer clear(body)
	if err != nil {
		api.Respond(w, nil, err)
		return
	}
	in := &VoiceSessionRequest{}
	if err := api.DecodeBody(body, in); err != nil {
		api.Respond(w, nil, err)
		return
	}
	// A session holds its chat until it closes, so none opens while the
	// enclave is low on memory, as no turn starts then.
	if eng.lowOnMemory() {
		api.Respond(w, nil, errBusy)
		return
	}
	// A session's turns are device chat sends that the caller's words fill
	// in: the harness stores nothing of them, and asks its client for
	// nothing while one runs.
	if in.Options.Research || in.Options.Connectors {
		api.Respond(w, nil, errVoiceTemplate)
		return
	}
	turn := &TurnRequest{ClientRequestID: uuid.NewString(), ThreadID: domain.RowID(), Kind: "send", Local: true,
		Thread: in.Thread, Profile: in.Profile, PresetID: in.PresetID, Options: in.Options}
	if turn.Options.Locale == "" {
		turn.Options.Locale = r.Header.Get("Accept-Language")
	}
	if err := turn.Validate(); err != nil {
		api.Respond(w, nil, err)
		return
	}
	if err := turn.validateContent(); err != nil {
		api.Respond(w, nil, err)
		return
	}
	if turn.Thread != nil {
		if _, err := domain.ReadDeviceThread(turn.ThreadID, turn.Thread); err != nil {
			api.Respond(w, nil, err)
			return
		}
	}
	session := &voiceSession{id: voiceSecret(), owner: p.Scope(), principal: p, credential: credential, turn: *turn, expires: api.Now().Add(voiceTicketTTL)}
	ticket := voiceSecret()
	eng.Voice.mu.Lock()
	for waiting, other := range eng.Voice.tickets {
		if !other.expires.After(api.Now()) || other.owner == session.owner {
			delete(eng.Voice.tickets, waiting)
		}
	}
	full := len(eng.Voice.tickets) >= maxVoiceTickets
	if !full {
		eng.Voice.tickets[ticket] = session
	}
	eng.Voice.mu.Unlock()
	if full {
		api.Respond(w, nil, errVoiceBusy)
		return
	}
	api.Respond(w, voiceSessionView{Session: session.id, Ticket: ticket, ExpiresAt: session.expires.UTC().Format(time.RFC3339)}, nil)
}

// redeem takes the session a ticket opens, once, and holds it as connected.
// While as many sessions are open as may be, the ticket is refused and
// kept, for its client to try again.
func (v *Voice) redeem(ticket string) (*voiceSession, error) {
	v.mu.Lock()
	defer v.mu.Unlock()
	session := v.tickets[ticket]
	if session == nil || !session.expires.After(api.Now()) {
		delete(v.tickets, ticket)
		return nil, errVoiceTicket
	}
	open, own := 0, 0
	for _, sessions := range v.connected {
		for _, other := range sessions {
			open++
			if other.owner == session.owner {
				own++
			}
		}
	}
	if open >= maxVoiceSessions || own >= MaxVoiceSessionsPerCaller {
		return nil, errVoiceBusy
	}
	delete(v.tickets, ticket)
	holder := sha256.Sum256([]byte(session.credential.Key))
	if v.connected[holder] == nil {
		v.connected[holder] = map[string]*voiceSession{}
	}
	v.connected[holder][session.id] = session
	return session, nil
}

// HandleVoiceRealtime relays a voice session's WebSocket to the voice
// harness and back. What it relays is sealed between the client and the
// voice harness; the credential the voice harness's model calls carry is
// added here and never reaches the client.
func (eng *Engine) HandleVoiceRealtime(w http.ResponseWriter, r *http.Request) {
	if eng.Voice == nil {
		api.Respond(w, nil, errVoiceOff)
		return
	}
	var ticket string
	var offered []string
	for _, list := range r.Header.Values("Sec-WebSocket-Protocol") {
		for name := range strings.SplitSeq(list, ",") {
			name = strings.TrimSpace(name)
			if secret, named := strings.CutPrefix(name, VoiceTicketProtocol); named {
				ticket = secret
			}
			offered = append(offered, name)
		}
	}
	if !strings.EqualFold(r.Header.Get("Upgrade"), "websocket") || !slices.Contains(offered, VoiceProtocol) || ticket == "" {
		api.Respond(w, nil, errVoiceUpgrade)
		return
	}
	session, err := eng.Voice.redeem(ticket)
	if err != nil {
		api.Respond(w, nil, err)
		return
	}
	defer eng.closeVoice(session)
	relay := &httputil.ReverseProxy{
		Rewrite: func(out *httputil.ProxyRequest) {
			out.SetURL(eng.Voice.URL)
			out.Out.URL.Path, out.Out.URL.RawPath, out.Out.URL.RawQuery = VoiceRealtimePath, "", ""
			// The voice harness is sent what the upgrade needs and the
			// credential, and nothing else a browser attached.
			upgrade := http.Header{}
			for _, name := range []string{"Connection", "Upgrade", "Sec-WebSocket-Key", "Sec-WebSocket-Version"} {
				upgrade[http.CanonicalHeaderKey(name)] = out.Out.Header.Values(name)
			}
			upgrade.Set("Sec-WebSocket-Protocol", VoiceProtocol)
			upgrade.Set("Authorization", "Bearer "+string(session.credential.Key))
			out.Out.Header = upgrade
		},
		ErrorHandler: func(w http.ResponseWriter, _ *http.Request, _ error) {
			api.Respond(w, nil, &api.Error{HTTP: 502, Code: "VOICE_UNAVAILABLE", Message: "The voice harness could not be reached", Action: api.ActionRetry, RetryAfter: voiceRetryAfter})
		},
	}
	relay.ServeHTTP(w, r)
}

// closeVoice forgets a session whose connection closed and stops the reply
// it was being written.
func (eng *Engine) closeVoice(session *voiceSession) {
	holder := sha256.Sum256([]byte(session.credential.Key))
	eng.Voice.mu.Lock()
	delete(eng.Voice.connected[holder], session.id)
	if len(eng.Voice.connected[holder]) == 0 {
		delete(eng.Voice.connected, holder)
	}
	reply := session.reply
	eng.Voice.mu.Unlock()
	if reply != nil {
		eng.stopRun(reply)
	}
}

// stopRun cancels a run that is still writing its reply.
func (eng *Engine) stopRun(r *Run) {
	eng.Live.mu.Lock()
	defer eng.Live.mu.Unlock()
	if eng.removeQueued(r) || r.Thread.Active != r || r.ending {
		return
	}
	r.cancelled = true
	r.Log.stop()
}

// voiceReplyRequest is how the voice harness asks for a reply: a chat
// completions request whose messages are the conversation as it was heard,
// and whose metadata names the session when its caller has several.
type voiceReplyRequest struct {
	Messages []spokenMessage `json:"messages"`
	Metadata struct {
		Session string `json:"session"`
	} `json:"metadata"`
}

// spokenMessage is a message of a chat completions request, as far as a
// reply reads it.
type spokenMessage struct {
	Role    string  `json:"role"`
	Content *string `json:"content"`
}

// asked finds the connected session a request of the voice harness is for:
// the one its credential opened, by its id when that credential opened
// several.
func (v *Voice) asked(credential, id string) *voiceSession {
	v.mu.Lock()
	defer v.mu.Unlock()
	sessions := v.connected[sha256.Sum256([]byte(credential))]
	if session := sessions[id]; session != nil {
		return session
	}
	if id == "" && len(sessions) == 1 {
		for _, session := range sessions {
			return session
		}
	}
	return nil
}

// writing notes the run of the reply a session is being written, which its
// connection's end stops, and reports whether the session is still connected.
func (v *Voice) writing(session *voiceSession, reply *Run) bool {
	v.mu.Lock()
	defer v.mu.Unlock()
	if v.connected[sha256.Sum256([]byte(session.credential.Key))][session.id] != session {
		return false
	}
	session.reply = reply
	return true
}

// spokenTurn is the turn that answers a conversation as it was heard: the
// session's own turn, on its device chat with what was said since the session
// opened, sending the caller's latest words.
func (s *voiceSession) spokenTurn(in *voiceReplyRequest) (*TurnRequest, error) {
	// The voice harness's own instructions and its tools are not the
	// chat's: this harness writes the prompt.
	said := slices.DeleteFunc(slices.Clone(in.Messages), func(m spokenMessage) bool {
		return m.Role != "user" && m.Role != "assistant" || m.Content == nil || strings.TrimSpace(*m.Content) == ""
	})
	if len(said) == 0 || said[len(said)-1].Role != "user" {
		return nil, errVoiceNoWords
	}
	turn := s.turn
	// Each reply is a run of a chat of its own, so that one that was
	// interrupted holds no later one back.
	turn.ThreadID, turn.ClientRequestID, turn.Kind = domain.RowID(), uuid.NewString(), "send"
	turn.Content = said[len(said)-1].Content
	thread := newThread(turn.ThreadID, nil, nil)
	if s.turn.Thread != nil {
		var err error
		if thread, err = domain.ReadDeviceThread(turn.ThreadID, s.turn.Thread); err != nil {
			return nil, err
		}
	}
	// A chat is named by the client that keeps it, not by each of its
	// spoken turns.
	if thread.TitleState == "placeholder" {
		thread.TitleState = "generated"
	}
	for _, message := range said[:len(said)-1] {
		heard := domain.Message{ID: uuid.NewString(), Role: message.Role, CreatedAt: api.Timestamp(), Content: *message.Content}
		if message.Role == "assistant" {
			heard.Timeline = []domain.Block{{ID: uuid.NewString(), Type: "content", Content: *message.Content}}
		}
		thread.Messages = append(thread.Messages, heard)
	}
	device := domain.DeviceThread(&thread)
	turn.Thread = api.Raw(device)
	return &turn, nil
}

// HandleVoiceReply writes the reply the voice harness asks for, as a chat
// completions stream of its text. The voice harness reaches it on the
// enclave's network with the credential of the session's connection; the
// shim forwards no request to it.
func (eng *Engine) HandleVoiceReply(w http.ResponseWriter, r *http.Request) {
	if eng.Voice == nil {
		api.Respond(w, nil, errVoiceOff)
		return
	}
	credential, bearer := strings.CutPrefix(r.Header.Get("Authorization"), "Bearer ")
	body, err := api.ReadBody(w, r, maxVoiceReplyBody)
	defer clear(body)
	if err != nil {
		api.Respond(w, nil, err)
		return
	}
	in := &voiceReplyRequest{}
	if err := json.Unmarshal(body, in); err != nil {
		api.Respond(w, nil, api.Err(400, "BAD_REQUEST", "Expected a chat completions request"))
		return
	}
	var session *voiceSession
	if bearer && credential != "" {
		session = eng.Voice.asked(credential, in.Metadata.Session)
	}
	if session == nil {
		api.Respond(w, nil, errVoiceSession)
		return
	}
	turn, err := session.spokenTurn(in)
	if err == nil {
		// What was heard since is held to what a device chat may be.
		err = turn.validateContent()
	}
	if err != nil {
		api.Respond(w, nil, err)
		return
	}
	run, err := eng.AcceptTurn(r.Context(), session.principal, session.credential, auth.ContentKey{}, turn)
	if err != nil {
		api.Respond(w, nil, auth.WithQuota(session.principal, api.RateLimit{}, err))
		return
	}
	defer run.Log.Frames.Detach()
	// A session whose connection closed meanwhile has no reply to write.
	if !eng.Voice.writing(session, run) {
		eng.stopRun(run)
		api.Respond(w, nil, errVoiceSession)
		return
	}
	if !eng.streamReply(w, r, run) {
		// The voice harness left: its caller spoke on, or is gone.
		eng.stopRun(run)
	}
}

// unsent is what a reader that sent written bytes of a reply has yet to send
// of it, in what the run's log gives it next, and the error the run ended
// with if that holds it. A reader behind a fold of the log is given the run
// from its start again, as a checkpoint with its deltas merged: what it has
// yet to send is what follows the text it sent. whole is false when the
// checkpoint holds less of the reply than was sent.
func unsent(checkpoint, frames [][]byte, written int) (text string, failure *replyFrame, whole bool) {
	if len(checkpoint) > 0 {
		before, failed := spokenText(checkpoint)
		if len(before) < written {
			return "", nil, false
		}
		text, failure = before[written:], failed
	}
	after, failed := spokenText(frames)
	if failed != nil {
		failure = failed
	}
	return text + after, failure, true
}

// spokenText is the text of the reply in a run's frames, and the error the
// run ended with if they hold it.
func spokenText(frames [][]byte) (string, *replyFrame) {
	var text strings.Builder
	var failure *replyFrame
	for _, data := range frames {
		var frame replyFrame
		json.Unmarshal(data, &frame)
		switch {
		case frame.Type == "TEXT_MESSAGE_CHUNK" && frame.Role == "assistant":
			text.WriteString(frame.Delta)
		case frame.Type == "RUN_ERROR":
			failure = &frame
		}
	}
	return text.String(), failure
}

// replyFrame is what a reply's stream reads of a run's frame.
type replyFrame struct {
	Type    string `json:"type"`
	Role    string `json:"role"`
	Delta   string `json:"delta"`
	Code    string `json:"code"`
	Message string `json:"message"`
	Action  string `json:"action"`
}

// streamReply sends a run's reply as a chat completions stream: the text
// the model writes, and nothing of its reasoning, tools or widgets. It
// reports whether it sent the run to its end.
func (eng *Engine) streamReply(w http.ResponseWriter, r *http.Request, run *Run) bool {
	flush := http.NewResponseController(w)
	heartbeat := time.NewTicker(voiceHeartbeat)
	defer heartbeat.Stop()
	opened := false
	open := func() {
		if !opened {
			w.Header().Set("Content-Type", "text/event-stream")
			w.Header().Set("Cache-Control", "no-store")
			opened = true
		}
	}
	// Each event has its cursor, as a run's have.
	sent := 0
	chunk := func(payload any) error {
		open()
		_, err := fmt.Fprintf(w, "id: %d\ndata: %s\n\n", sent, api.Raw(payload))
		sent++
		return err
	}
	// written is how much of the reply's text was sent, in bytes.
	written := 0
	write := func(text string) error {
		if text == "" {
			return nil
		}
		written += len(text)
		return chunk(api.Object{"choices": []any{api.Object{"delta": api.Object{"content": text}}}})
	}
	var failure *replyFrame
	for from := 0; ; {
		checkpoint, frames, first, wake, closed, done := run.Log.Frames.Read(from)
		text, failed, whole := unsent(checkpoint, frames, written)
		done()
		if !whole {
			return false
		}
		if failed != nil {
			failure = failed
		}
		err := write(text)
		if err != nil {
			return false
		}
		from = first + len(frames)
		if opened {
			if err := flush.Flush(); err != nil {
				return false
			}
		}
		if closed != nil {
			switch {
			case failure != nil && !opened:
				api.Respond(w, nil, api.Err(http.StatusBadGateway, failure.Code, failure.Message).WithAction(failure.Action))
			case failure != nil:
				chunk(api.Object{"error": api.Object{"code": failure.Code, "message": failure.Message}})
			default:
				chunk(api.Object{"choices": []any{api.Object{"delta": api.Object{}, "finish_reason": "stop"}}})
			}
			return true
		}
		select {
		case <-wake:
		case <-heartbeat.C:
			open()
			if _, err := io.WriteString(w, ": keep-alive\n\n"); err != nil {
				return false
			}
			if err := flush.Flush(); err != nil {
				return false
			}
		case <-r.Context().Done():
			return false
		}
	}
}
