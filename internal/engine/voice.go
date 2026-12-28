package engine

import (
	"context"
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
	usagereporting "github.com/tinfoilsh/usage-reporting-go"
)

// A spoken conversation is carried by the voice harness, a sidecar of this
// enclave. Its client opens a voice session here and is given a ticket, then
// opens the voice harness's WebSocket through this harness, which relays it
// without reading it: its messages are sealed between the client and the
// voice harness's process for the caller. The client's first sealed message
// carries the ticket, and the voice harness trades it here, over the
// enclave's network, for what its model calls carry. It hears the caller,
// finds the turns and speaks the replies; it asks this harness for each
// reply, which is a turn of the session's chat like any other, on the chat
// as the reply before it left it and as the caller heard it. The chat is
// one its client keeps and sent as the session opened, or one this harness
// stores, whose content key the session then holds while it lasts.

const (
	// VoiceProtocol is the WebSocket subprotocol of a voice harness session.
	VoiceProtocol = "tinfoil-noise-v1"
	// VoiceRealtimePath is the voice harness's session endpoint, here and on
	// the sidecar.
	VoiceRealtimePath = "/v1/voice/realtime"
	// voiceTicketTTL is how long a session waits for the voice harness to
	// take up its ticket, and voiceLease how long it lasts after the voice
	// harness last traded the ticket or asked for a reply.
	voiceTicketTTL = time.Minute
	voiceLease     = 10 * time.Minute
	// voiceLeave is how long a session lasts once its client has no
	// connection to it any more: time for a client that lost its connection
	// to open another.
	voiceLeave = 15 * time.Second
	// voiceCredentialLife is how long what a ticket was traded for is good:
	// under the time the router takes a signed usage context for.
	voiceCredentialLife = 5 * time.Minute
	// voiceRunWait is how long a client's question about a session's next
	// reply is held open for one to start.
	voiceRunWait = 20 * time.Second
	// voiceTurnWait is how long a reply waits for the one before it, which
	// it stops, to end.
	voiceTurnWait = 5 * time.Second
	// voiceSecretBytes is the size of a ticket.
	voiceSecretBytes = 32
	// maxVoiceSessions bounds the sessions the harness holds, each with the
	// chat it started from.
	maxVoiceSessions = 1024
	// MaxVoiceSessionsPerCaller is how many voice sessions one caller may
	// have.
	MaxVoiceSessionsPerCaller = 4
	// MaxVoiceConnections is how many connections a session may have open:
	// its own, and the one its client opens before a lost one is known gone.
	MaxVoiceConnections = 2
	// VoiceSessionParameter is where a connection's address names its session.
	VoiceSessionParameter = "session"
	// maxVoiceReplyBody bounds what the voice harness sends to ask for a
	// reply: the conversation as it was heard.
	maxVoiceReplyBody = 16 << 20
	// voiceHeartbeat keeps a reply's stream open while its run works without
	// writing.
	voiceHeartbeat = 15 * time.Second
	// voiceRetryAfter is the seconds after which a client tries again when
	// the voice harness could not take it.
	voiceRetryAfter = 5
	// voiceUsageService is the service a session's audio reports its usage
	// under, as a run's model turns do.
	voiceUsageService = "harness"
)

var (
	errVoiceOff     = api.Err(404, "VOICE_UNAVAILABLE", "This harness has no voice harness beside it")
	errVoiceSession = api.Err(401, "UNAUTHENTICATED", "The voice ticket is unknown or its session is over")
	errVoiceUnnamed = api.Err(401, "UNAUTHENTICATED", "The connection names no voice session that is open")
	// errVoiceEnded answers a client that asks about a session that is over.
	// Its caller is signed in, and is not asked to sign in again.
	errVoiceEnded   = api.Err(404, "VOICE_SESSION_ENDED", "The voice session is over, or its ticket is unknown")
	errVoiceCrowded = &api.Error{HTTP: 503, Code: "SERVICE_BUSY", Message: "The voice session has too many connections open", Action: api.ActionRetry, RetryAfter: voiceRetryAfter}
	errVoiceBusy    = &api.Error{HTTP: 503, Code: "SERVICE_BUSY", Message: "Too many voice sessions are open", Action: api.ActionRetry, RetryAfter: voiceRetryAfter}
	errVoiceUpgrade = api.Err(400, "BAD_REQUEST", "A voice session is a WebSocket that offers "+VoiceProtocol)
	errVoiceNoWords = api.Err(400, "BAD_REQUEST", "The conversation ends with no words of the caller")
	errVoiceOptions = api.Err(400, "BAD_REQUEST", "A spoken turn neither researches nor calls the tools of connected apps")
	errVoiceRunning = api.Err(409, "RUN_IN_FLIGHT", "The chat has a running reply")
)

// Voice is the voice harness beside this one.
type Voice struct {
	// URL is where the sidecar listens, on a network of the enclave.
	URL *url.URL
	// UsageSecret signs the usage a session's audio reports.
	UsageSecret string
	// TicketTTL, Lease, Leave and RunWait are voiceTicketTTL, voiceLease,
	// voiceLeave and voiceRunWait, and Sessions is maxVoiceSessions, unless a
	// test lowers them.
	TicketTTL, Lease, Leave, RunWait time.Duration
	Sessions                         int

	// AdmitGlobal and ReleaseGlobal, when set in a per-caller worker process,
	// register and release opaque session and ticket routing entries in the
	// front process while enforcing the enclave-wide voice session bound.
	AdmitGlobal   func(sessionID string, ticketHash [sha256.Size]byte, replacedID string, replacedHash [sha256.Size]byte) bool
	ReleaseGlobal func(sessionID string, ticketHash [sha256.Size]byte)

	mu sync.Mutex
	// sessions holds the open sessions by the hash of their ticket, and named
	// holds them by their id.
	sessions map[[sha256.Size]byte]*voiceSession
	named    map[string]*voiceSession
}

// NewVoice returns the voice harness at address, or nil for no address.
func NewVoice(address, usageSecret string) (*Voice, error) {
	if address == "" {
		return nil, nil
	}
	at, err := url.Parse(address)
	if err != nil || at.Host == "" || at.Scheme != "http" && at.Scheme != "https" {
		return nil, fmt.Errorf("VOICE_URL must be an http or https URL of a host: %q", address)
	}
	return &Voice{URL: at, UsageSecret: usageSecret, TicketTTL: voiceTicketTTL, Lease: voiceLease, Leave: voiceLeave, RunWait: voiceRunWait, Sessions: maxVoiceSessions,
		sessions: map[[sha256.Size]byte]*voiceSession{}, named: map[string]*voiceSession{}}, nil
}

// voiceSession is one spoken conversation: who speaks, the access their
// model calls are made with, the turn every reply is made from and the chat
// the next one goes on from. It is held in memory from its request until the
// voice harness has left it for the length of its lease, or its client has
// left it for a moment.
type voiceSession struct {
	// id names the session where its client connects, and connections is how
	// many of those are open. gone is when the session ends because its
	// client, which was connected, no longer is; zero otherwise.
	id          string
	connections int
	gone        time.Time
	// taken is set once the voice harness has asked for the session.
	taken bool
	// owner is the caller's scope.
	owner     string
	principal *auth.Principal
	// credential is the caller's as the session opened, and access keeps it
	// current for as long as the session lasts.
	credential auth.Credential
	access     *auth.Access
	// usageID names the session in the usage its audio reports.
	usageID string
	turn    TurnRequest
	// key is the content key of a chat the harness stores, which each reply's
	// turn reads and saves it with: the session's client is not there to
	// send it again. It is zeroed as the session ends, and never set for a
	// chat kept on a device.
	key auth.ContentKey
	// timer ends the session when its time is over.
	timer *time.Timer
	// reply is the run of the latest reply, and started is closed when a
	// reply's run starts, and made anew. over is set once the session
	// ended, which closes started for the last time.
	reply   *Run
	started chan struct{}
	over    bool
	// released closes when the session replaced in the same chat has
	// finished writing its last reply. Its transcript belongs to that call.
	released <-chan struct{}
	// turns has the session's replies start one after the other: each goes
	// on from the chat as the one before it left it, which the fields below
	// hold.
	turns sync.Mutex
	// chat is the session's device chat as its latest reply left it, and nil
	// until one did: the first goes on from the chat the session opened
	// with. A stored chat is read where it is stored.
	chat *domain.Thread
	// asked is where the caller's words that the latest reply answered are
	// in the conversation the voice harness sends, and -1 before any reply.
	// turnID names that reply's turn, and so the message of those words.
	asked  int
	turnID string
}

// VoiceSessionRequest opens a voice session with what its first reply starts
// from, as a turn sends them. A device chat's sends the chat and its id, the
// caller's profile, the chat's preset and the turns' options. A stored
// chat's sends its content key in place of the chat and the profile, and the
// project a new chat is filed under.
type VoiceSessionRequest struct {
	api.KeyRequest
	ThreadID  string               `json:"threadId,omitempty"`
	Thread    json.RawMessage      `json:"thread,omitempty"`
	Profile   json.RawMessage      `json:"profile,omitempty"`
	ProjectID *string              `json:"projectId,omitempty"`
	PresetID  api.Nullable[string] `json:"presetId,omitzero"`
	Options   turnOptions          `json:"options"`
}

type voiceSessionView struct {
	// Ticket is the credential of the session's client at the voice harness.
	Ticket string `json:"ticket"`
	// SessionID names the session in the address its client connects to. It
	// opens that connection and nothing else: no reply and no credential.
	SessionID string `json:"sessionId"`
	ExpiresAt string `json:"expiresAt"`
	// ThreadID is the chat the session's replies are runs of, and Instance
	// the harness instance that holds the session and those runs.
	ThreadID string `json:"threadId"`
	Instance string `json:"instance"`
}

func voiceSecret() string {
	secret := make([]byte, voiceSecretBytes)
	rand.Read(secret)
	return hex.EncodeToString(secret)
}

// endVoice drops a session whose time is over, whether or not anything asks
// for it again, and stops the reply it was being written.
// v.mu is held. A replacement can beat an expiry already waiting for v.mu.
func (eng *Engine) endVoice(v *Voice, key [sha256.Size]byte, session *voiceSession) <-chan struct{} {
	return eng.endVoiceWithGlobal(v, key, session, true)
}

func (eng *Engine) endVoiceWithGlobal(v *Voice, key [sha256.Size]byte, session *voiceSession, releaseGlobal bool) <-chan struct{} {
	if session.over {
		return nil
	}
	session.timer.Stop()
	delete(v.sessions, key)
	delete(v.named, session.id)
	// Whoever waits for the session's next reply learns that none comes.
	session.over = true
	close(session.started)
	eng.Metrics.EndVoiceSession(session.taken)
	// A turn can hold session.turns while saving its chat and take v.mu
	// itself. Neither the session registry nor a new call waits for it.
	// Release outside v.mu when the session ends without being replaced in
	// AdmitGlobal.
	if releaseGlobal && v.ReleaseGlobal != nil {
		id := session.id
		go v.ReleaseGlobal(id, key)
	}
	released := make(chan struct{})
	go eng.finishVoice(session, released)
	return released
}

func (eng *Engine) finishVoice(session *voiceSession, released chan struct{}) {
	defer close(released)
	defer func() { api.Rescued("voice session cleanup", recover()) }()
	// A reply that would start now is refused its chat.
	session.turns.Lock()
	clear(session.key[:])
	reply := session.reply
	session.turns.Unlock()
	if reply != nil {
		eng.stopRun(reply)
		<-reply.Finished
	} else if session.released != nil {
		// Another retry may replace this one before its first turn.
		<-session.released
	}
}

// makeRoomForVoice preserves the reconnect window until the caller needs a
// slot. Only a session that lost its last connection has a reconnect deadline.
// v.mu is held through insertion of the new session.
func (eng *Engine) makeRoomForVoice(v *Voice, next *voiceSession) bool {
	own, oldest, key := v.oldestDisconnectedLocked(next.owner)
	if own < MaxVoiceSessionsPerCaller && len(v.sessions) < v.Sessions {
		return true
	}
	if oldest == nil {
		return false
	}
	released := eng.endVoice(v, key, oldest)
	if oldest.turn.ThreadID == next.turn.ThreadID {
		next.released = released
	}
	return true
}

func (v *Voice) oldestDisconnectedLocked(owner string) (own int, oldest *voiceSession, key [sha256.Size]byte) {
	for k, session := range v.sessions {
		if session.owner != owner {
			continue
		}
		own++
		if session.connections != 0 || session.gone.IsZero() {
			continue
		}
		if oldest == nil || session.gone.Before(oldest.gone) {
			oldest, key = session, k
		}
	}
	return own, oldest, key
}

// held returns the session a ticket names, and extends its lease: the voice
// harness is still serving it.
func (v *Voice) held(ticket string) *voiceSession {
	v.mu.Lock()
	defer v.mu.Unlock()
	session := v.sessions[sha256.Sum256([]byte(ticket))]
	// A session whose timer went off is over, though its end waits for v.mu.
	if session == nil || !session.timer.Stop() {
		return nil
	}
	session.timer.Reset(v.lasting(session))
	session.taken = true
	return session
}

// lasting is how long a session lasts from when the voice harness asks for
// it: its lease, or what is left of the moment a session has once its client
// is gone, which nothing the voice harness asks makes longer. v.mu is held.
func (v *Voice) lasting(session *voiceSession) time.Duration {
	if !session.gone.IsZero() {
		return time.Until(session.gone)
	}
	return v.Lease
}

// VoiceSessions is how many voice sessions are open.
func (eng *Engine) VoiceSessions() int {
	if eng.Voice == nil {
		return 0
	}
	eng.Voice.mu.Lock()
	defer eng.Voice.mu.Unlock()
	return len(eng.Voice.sessions)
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
	defer in.ClearKey()
	if err := api.DecodeBody(body, in); err != nil {
		api.Respond(w, nil, err)
		return
	}
	// A session holds its chat until it is over, so none opens while the
	// enclave is low on memory, as no turn starts then.
	if eng.lowOnMemory() {
		api.Respond(w, nil, errBusy)
		return
	}
	// A session's turns are sends that the caller's words fill in, and ask
	// their client for nothing while one runs.
	if in.Options.Research || in.Options.Connectors {
		api.Respond(w, nil, errVoiceOptions)
		return
	}
	// A request that sends a content key is of a chat the harness stores,
	// as a turn's is; a signed-out caller has none.
	stored := len(in.Key) != 0
	var content auth.ContentKey
	if stored {
		if p.Anonymous {
			api.Respond(w, nil, auth.ErrAnonymousCloud)
			return
		}
		if content, err = auth.DecodeContentKey(in.Key); err != nil {
			api.Respond(w, nil, err)
			return
		}
	}
	defer clear(content[:])
	in.ClearKey()
	turn := &TurnRequest{ClientRequestID: uuid.NewString(), ThreadID: in.ThreadID, Kind: "send", Local: !stored,
		Thread: in.Thread, Profile: in.Profile, ProjectID: in.ProjectID, PresetID: in.PresetID, Options: in.Options, spoken: true}
	if turn.ThreadID == "" {
		turn.ThreadID = domain.RowID()
	}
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
	v := eng.Voice
	session := &voiceSession{id: api.Token(), owner: p.Scope(), principal: p, credential: credential, access: eng.Store.ChatAccess(eng.Auth, p, credential),
		usageID: "voice_" + api.Token(), turn: *turn, key: content, started: make(chan struct{}), asked: -1}
	ticket, expires := voiceSecret(), api.Now().Add(v.TicketTTL)
	key := sha256.Sum256([]byte(ticket))
	insertSessionLocked := func() {
		v.sessions[key], v.named[session.id] = session, session
		session.timer = time.AfterFunc(v.TicketTTL, func() {
			v.mu.Lock()
			defer v.mu.Unlock()
			eng.endVoice(v, key, session)
		})
	}
	room := false
	if v.AdmitGlobal == nil {
		v.mu.Lock()
		if eng.makeRoomForVoice(v, session) {
			insertSessionLocked()
			room = true
		}
		v.mu.Unlock()
	} else if v.AdmitGlobal(session.id, key, "", [sha256.Size]byte{}) {
		v.mu.Lock()
		if eng.makeRoomForVoice(v, session) {
			insertSessionLocked()
			room = true
		}
		v.mu.Unlock()
		if !room && v.ReleaseGlobal != nil {
			v.ReleaseGlobal(session.id, key)
		}
	} else {
		// Global voice capacity is full; swap in this caller's oldest disconnected
		// reconnectable session without releasing its global slot separately.
		var replacedID string
		var replacedKey [sha256.Size]byte
		v.mu.Lock()
		_, oldest, oldKey := v.oldestDisconnectedLocked(session.owner)
		if oldest != nil {
			replacedID, replacedKey = oldest.id, oldKey
		}
		v.mu.Unlock()
		if replacedID != "" && v.AdmitGlobal(session.id, key, replacedID, replacedKey) {
			var restoreOld bool
			v.mu.Lock()
			if cur := v.sessions[replacedKey]; cur != nil && !cur.over && cur.connections == 0 && !cur.gone.IsZero() {
				released := eng.endVoiceWithGlobal(v, replacedKey, cur, false)
				if cur.turn.ThreadID == session.turn.ThreadID {
					session.released = released
				}
				insertSessionLocked()
				room = true
			} else if cur != nil && !cur.over {
				restoreOld = true
			} else if eng.makeRoomForVoice(v, session) {
				insertSessionLocked()
				room = true
			}
			v.mu.Unlock()
			if !room {
				if restoreOld {
					_ = v.AdmitGlobal(replacedID, replacedKey, session.id, key)
				} else if v.ReleaseGlobal != nil {
					v.ReleaseGlobal(session.id, key)
				}
			}
		}
	}
	if !room {
		clear(session.key[:])
		api.Respond(w, nil, errVoiceBusy)
		return
	}
	api.Respond(w, voiceSessionView{Ticket: ticket, SessionID: session.id, ExpiresAt: expires.UTC().Format(time.RFC3339), ThreadID: turn.ThreadID, Instance: InstanceID()}, nil)
}

// HandleVoiceRealtime relays a voice session's WebSocket to the voice
// harness and back. What it relays is sealed between the client and the
// voice harness, the client's ticket included, and nothing a browser
// attached to its request goes with it. A browser can attach no credential
// to a WebSocket, so the connection names its session instead, which a
// caller opened as it sends a turn: only such a caller's connection reaches
// the voice harness, and a session has few of them.
func (eng *Engine) HandleVoiceRealtime(w http.ResponseWriter, r *http.Request) {
	if eng.Voice == nil {
		api.Respond(w, nil, errVoiceOff)
		return
	}
	offered := false
	for _, list := range r.Header.Values("Sec-WebSocket-Protocol") {
		for name := range strings.SplitSeq(list, ",") {
			offered = offered || strings.TrimSpace(name) == VoiceProtocol
		}
	}
	if !strings.EqualFold(r.Header.Get("Upgrade"), "websocket") || !offered {
		api.Respond(w, nil, errVoiceUpgrade)
		return
	}
	v := eng.Voice
	v.mu.Lock()
	session, refusal := v.named[r.URL.Query().Get(VoiceSessionParameter)], errVoiceUnnamed
	switch {
	case session == nil:
	case session.connections >= MaxVoiceConnections:
		refusal = errVoiceCrowded
	default:
		session.connections++
		// A client that comes back in time has its session as before it
		// left: for its lease, or for as long as its ticket waits.
		if !session.gone.IsZero() && session.timer.Stop() {
			session.gone = time.Time{}
			if session.taken {
				session.timer.Reset(v.Lease)
			} else {
				session.timer.Reset(v.TicketTTL)
			}
		}
		refusal = nil
	}
	v.mu.Unlock()
	if refusal != nil {
		api.Respond(w, nil, refusal)
		return
	}
	defer func() {
		v.mu.Lock()
		session.connections--
		// The conversation is over once its client is gone: its session ends
		// unless the client comes back, and no longer counts among those its
		// caller may have.
		if session.connections == 0 && session.timer.Stop() {
			session.gone = time.Now().Add(v.Leave)
			session.timer.Reset(v.Leave)
		}
		v.mu.Unlock()
	}()
	relay := &httputil.ReverseProxy{
		Rewrite: func(out *httputil.ProxyRequest) {
			out.SetURL(eng.Voice.URL)
			out.Out.URL.Path, out.Out.URL.RawPath, out.Out.URL.RawQuery = VoiceRealtimePath, "", ""
			upgrade := http.Header{}
			for _, name := range []string{"Connection", "Upgrade", "Sec-WebSocket-Key", "Sec-WebSocket-Version"} {
				upgrade[http.CanonicalHeaderKey(name)] = out.Out.Header.Values(name)
			}
			upgrade.Set("Sec-WebSocket-Protocol", VoiceProtocol)
			out.Out.Header = upgrade
		},
		ErrorHandler: func(w http.ResponseWriter, _ *http.Request, _ error) {
			api.Respond(w, nil, &api.Error{HTTP: 502, Code: "VOICE_UNAVAILABLE", Message: "The voice harness could not be reached", Action: api.ActionRetry, RetryAfter: voiceRetryAfter})
		},
	}
	relay.ServeHTTP(w, r)
}

// ticketOf is the ticket a request of the voice harness carries.
func ticketOf(r *http.Request) string {
	ticket, _ := strings.CutPrefix(r.Header.Get("Authorization"), "Bearer ")
	return ticket
}

// voiceCredentialView is what a ticket is traded for: what the voice
// harness's model calls carry, and the seconds it is good for.
type voiceCredentialView struct {
	Authorization string            `json:"authorization"`
	Headers       map[string]string `json:"headers"`
	ExpiresIn     int               `json:"expires_in"`
}

// HandleVoiceCredential trades a session's ticket for what the voice
// harness's model calls carry: the caller's credential as it is now, which
// no client holds, and a usage context that has the session's audio report
// its usage without billing a request of its own. The voice harness reaches
// the route on the enclave's network; the shim forwards no request to it.
func (eng *Engine) HandleVoiceCredential(w http.ResponseWriter, r *http.Request) {
	if eng.Voice == nil {
		api.Respond(w, nil, errVoiceOff)
		return
	}
	session := eng.Voice.held(ticketOf(r))
	if session == nil {
		api.Respond(w, nil, errVoiceSession)
		return
	}
	key, err := session.access.Key(r.Context())
	if err != nil {
		api.Respond(w, nil, auth.WithQuota(session.principal, session.credential.Limit, err))
		return
	}
	signed := http.Header{}
	usage := usagereporting.Context{ContextID: session.usageID, RootRequestID: session.usageID, ParentService: voiceUsageService,
		APIKeyHash: usagereporting.HashAPIKey(string(key)), Depth: 1, IssuedAt: api.Now()}
	if err := usagereporting.SetHeaders(signed, usage, eng.Voice.UsageSecret); err != nil {
		api.Respond(w, nil, api.Err(503, "VOICE_UNAVAILABLE", "The session's usage could not be signed").WithAction(api.ActionRetry))
		return
	}
	headers := map[string]string{}
	for name := range signed {
		headers[name] = signed.Get(name)
	}
	api.Respond(w, voiceCredentialView{Authorization: "Bearer " + string(key), Headers: headers, ExpiresIn: int(voiceCredentialLife.Seconds())}, nil)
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
// completions request whose messages are the conversation as it was heard.
// One that can change the voice on the reply's word also tells the voice
// the reply is read with, as a session's settings name it.
type voiceReplyRequest struct {
	Messages []spokenMessage `json:"messages"`
	Audio    *struct {
		Output *domain.Voice `json:"output"`
	} `json:"audio"`
}

// voice is the voice the reply is read with, or nil when the voice harness
// did not tell it whole.
func (in *voiceReplyRequest) voice() *domain.Voice {
	if in.Audio == nil || in.Audio.Output == nil || in.Audio.Output.Model == "" || in.Audio.Output.Voice == "" || in.Audio.Output.Speed <= 0 {
		return nil
	}
	return in.Audio.Output
}

// spokenMessage is a message of a chat completions request, as far as a
// reply reads it. Spoken is who said each part of a caller's message, which
// a voice harness that tells speakers apart sends beside the content.
type spokenMessage struct {
	Role    string              `json:"role"`
	Content *string             `json:"content"`
	Spoken  []domain.SpokenPart `json:"spoken"`
}

// asKept is a heard message as a chat keeps it. A caller's message that
// came with its parts is their words alone, in place of the content the
// voice harness wrote for a model, which names the speakers.
func (m spokenMessage) asKept() spokenMessage {
	parts := domain.HeardParts(m.Spoken)
	if m.Spoken = nil; m.Role != "user" || len(parts) == 0 {
		return m
	}
	words := domain.SpokenWords(parts)
	m.Content, m.Spoken = &words, parts
	return m
}

// spokenTurn is the turn that answers a conversation as it was heard: the
// session's own turn, on its chat as the reply before it left it and as the
// caller heard it, sending the caller's latest words. before is the run of
// that reply, once it ended, and the turn's caller words are at the place in
// the conversation that is returned with it. A device chat goes with the
// turn. A stored chat is read where it is stored: heard is what brings it to
// what the caller heard first, and nil when it already is.
func (s *voiceSession) spokenTurn(in *voiceReplyRequest, before *Run) (turn *TurnRequest, asked int, heard func(*domain.Thread) error, err error) {
	// The voice harness's own instructions and its tools are not the
	// chat's: this harness writes the prompt.
	said := slices.DeleteFunc(slices.Clone(in.Messages), func(m spokenMessage) bool {
		return m.Role != "user" && m.Role != "assistant" || m.Content == nil || strings.TrimSpace(*m.Content) == ""
	})
	if len(said) == 0 || said[len(said)-1].Role != "user" {
		return nil, 0, nil, errVoiceNoWords
	}
	for index := range said {
		said[index] = said[index].asKept()
	}
	last := len(said) - 1
	next := s.turn
	next.ClientRequestID = uuid.NewString()
	next.Content, next.speakers = said[last].Content, said[last].Spoken
	next.voice = in.voice()
	written := ""
	if before != nil {
		written = before.written
	}
	if !next.Local {
		if !heardAsWritten(said[:last], s.asked, written) {
			previous, turnID := s.asked, s.turnID
			heard = func(t *domain.Thread) error {
				asHeard(t, said[:last], previous, turnID, written)
				return nil
			}
		}
		return &next, last, heard, nil
	}
	var thread domain.Thread
	switch {
	case s.chat != nil:
		// A turn that is refused leaves the session's chat as it was.
		thread = s.chat.Clone()
	case s.turn.Thread != nil:
		if thread, err = domain.ReadDeviceThread(next.ThreadID, s.turn.Thread); err != nil {
			return nil, 0, nil, err
		}
	default:
		thread = newThread(next.ThreadID, nil, nil)
	}
	asHeard(&thread, said[:last], s.asked, s.turnID, written)
	device := domain.DeviceThread(&thread)
	next.Thread = api.Raw(device)
	return &next, last, nil, nil
}

// heardAsWritten reports whether a chat already is as asHeard would leave
// it: nothing was said before the session's first reply, or the latest reply
// was heard whole and nothing else was said since.
func heardAsWritten(heard []spokenMessage, asked int, written string) bool {
	switch {
	case asked < 0:
		return len(heard) == 0
	case asked >= len(heard):
		// A conversation the voice harness holds less of adds nothing; the
		// same words asked again take their turn out of the chat.
		return asked > len(heard)
	}
	rest := heard[asked+1:]
	return len(rest) == 1 && rest[0].Role == "assistant" && strings.TrimSpace(*rest[0].Content) == strings.TrimSpace(written)
}

// asHeard brings a chat up to the conversation that came before the caller's
// latest words. heard is that conversation as the voice harness sends it,
// whole each time. The chat holds it up to the words at asked, which the
// turn named turnID answered with a reply that wrote written; before any
// reply, asked is -1 and the chat holds none of it. What follows in heard is
// what the caller heard of that reply, if anything, and what they said that
// got no reply.
func asHeard(t *domain.Thread, heard []spokenMessage, asked int, turnID, written string) {
	if asked < 0 {
		appendHeard(t, heard)
		return
	}
	// A conversation the voice harness holds less of than the chat does
	// adds nothing to it.
	if asked > len(heard) {
		return
	}
	at := t.MessageIndex(turnID)
	switch {
	case at < 0:
		// The turn left nothing in the chat, as one that could not start:
		// its words were heard like the rest.
		appendHeard(t, heard[asked:])
	case asked == len(heard):
		// The same words are asked again, with nothing heard since: the turn
		// that answers them now takes the place of the one that did.
		t.Messages = t.Messages[:at]
	default:
		rest := heard[asked+1:]
		if len(rest) > 0 && rest[0].Role == "assistant" {
			replyAsHeard(t, at, *rest[0].Content, written)
			rest = rest[1:]
		} else {
			// Nobody heard the reply: the caller spoke on from their own
			// words.
			t.Messages = append(t.Messages[:at+1], slices.DeleteFunc(t.Messages[at+1:], func(m domain.Message) bool { return m.Role == "assistant" })...)
		}
		appendHeard(t, rest)
	}
}

// appendHeard adds messages to a chat as they were heard: their words alone,
// and who said them when the voice harness told.
func appendHeard(t *domain.Thread, heard []spokenMessage) {
	for _, message := range heard {
		said := domain.Message{ID: uuid.NewString(), Role: message.Role, CreatedAt: api.Timestamp(), Content: *message.Content, Spoken: message.Spoken}
		if message.Role == "assistant" {
			said.Timeline = []domain.Block{{ID: uuid.NewString(), Type: "content", Content: *message.Content}}
		}
		t.Messages = append(t.Messages, said)
	}
}

// replyAsHeard leaves the reply to the message at index at as its caller
// heard it. One heard whole stays as its run wrote it, with what it did
// besides. One that was cut short keeps that and its id, and says what was
// heard of it; the places its citations pointed to are gone with the text.
func replyAsHeard(t *domain.Thread, at int, heard, written string) {
	if strings.TrimSpace(heard) == strings.TrimSpace(written) {
		return
	}
	reply := -1
	for index := len(t.Messages) - 1; index > at; index-- {
		if t.Messages[index].Role == "assistant" {
			reply = index
			break
		}
	}
	if reply < 0 {
		appendHeard(t, []spokenMessage{{Role: "assistant", Content: &heard}})
		return
	}
	domain.ReplaceReplyText(&t.Messages[reply], heard)
	t.Messages[reply].Annotations = nil
}

// HandleVoiceReply writes the reply the voice harness asks for, as a chat
// completions stream of its text. The voice harness reaches it on the
// enclave's network with the session's ticket; the shim forwards no request
// to it. A session's replies are runs of one chat, one at a time: a reply
// asked for while the one before it is still written stops that one.
func (eng *Engine) HandleVoiceReply(w http.ResponseWriter, r *http.Request) {
	if eng.Voice == nil {
		api.Respond(w, nil, errVoiceOff)
		return
	}
	session := eng.Voice.held(ticketOf(r))
	if session == nil {
		api.Respond(w, nil, errVoiceSession)
		return
	}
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
	run, err := eng.spokenReply(r, session, in)
	if err != nil {
		if r.Context().Err() == nil {
			api.Respond(w, nil, auth.WithQuota(session.principal, api.RateLimit{}, err))
		}
		return
	}
	defer run.Log.Frames.Detach()
	sent, failed := eng.streamReply(w, r, run)
	if !sent {
		// The voice harness left: its caller spoke on, or is gone.
		eng.stopRun(run)
	}
	eng.Metrics.FinishVoiceReply(sent, failed)
}

// spokenReply starts the run of the reply a voice session is asked for, once
// the reply before it ended: the new one goes on from the chat as that one
// left it.
func (eng *Engine) spokenReply(r *http.Request, session *voiceSession, in *voiceReplyRequest) (*Run, error) {
	session.turns.Lock()
	defer session.turns.Unlock()
	eng.Voice.mu.Lock()
	if session.over {
		eng.Voice.mu.Unlock()
		return nil, errVoiceSession
	}
	// While this turn holds session.turns, only the end of the session
	// can close started.
	before, ended := session.reply, session.started
	eng.Voice.mu.Unlock()
	wait := session.released
	if before != nil {
		eng.stopRun(before)
		wait = before.Finished
	}
	if wait != nil {
		select {
		case <-wait:
		case <-ended:
			return nil, errVoiceSession
		case <-time.After(voiceTurnWait):
			return nil, errBusy
		case <-r.Context().Done():
			return nil, r.Context().Err()
		}
		// Both channels may have closed before the select ran.
		eng.Voice.mu.Lock()
		over := session.over
		eng.Voice.mu.Unlock()
		if over {
			return nil, errVoiceSession
		}
		if before != nil && before.left != nil {
			// The chat the session opened with is held no longer.
			session.chat, session.turn.Thread = before.left, nil
		}
	}
	turn, asked, heard, err := session.spokenTurn(in, before)
	if err != nil {
		return nil, err
	}
	// What was heard since is held to what a device chat may be.
	if err := turn.validateContent(); err != nil {
		return nil, err
	}
	if heard != nil {
		// A stored chat no turn has saved yet holds nothing to change.
		commit, cancel := context.WithTimeout(context.WithoutCancel(r.Context()), CommitTimeout)
		_, err := eng.Store.MutateThread(commit, session.principal, session.key, turn.ThreadID, heard)
		cancel()
		if err != nil && api.AsError(err).HTTP != http.StatusNotFound {
			return nil, err
		}
		select {
		case <-ended:
			return nil, errVoiceSession
		default:
		}
	}
	run, err := eng.AcceptTurn(r.Context(), session.principal, session.credential, session.key, turn)
	if err != nil {
		return nil, err
	}
	// A turn that waits behind another reply of the chat, one its client
	// asked for in writing, would go on from that reply and not from what
	// was heard.
	if run.Queued {
		eng.stopRun(run)
		run.Log.Frames.Detach()
		return nil, errVoiceRunning
	}
	eng.Voice.mu.Lock()
	session.reply = run
	if session.over {
		eng.Voice.mu.Unlock()
		// The session ended as the run started, and nothing else would stop
		// the run.
		eng.stopRun(run)
		run.Log.Frames.Detach()
		return nil, errVoiceSession
	}
	session.asked, session.turnID = asked, turn.ClientRequestID
	close(session.started)
	session.started = make(chan struct{})
	eng.Voice.mu.Unlock()
	return run, nil
}

// VoiceRunsRequest asks for the run of a session's latest reply, other than
// the one its client knows.
type VoiceRunsRequest struct {
	Ticket string `json:"ticket"`
	After  string `json:"after,omitempty"`
}

type voiceRunView struct {
	// RunID is the run of the session's latest reply, which its client
	// follows as any run of the chat; null when none started in time.
	RunID *string `json:"runId"`
}

// HandleVoiceRuns tells a session's client the run of its latest reply, as
// soon as it is another than the one the client names: the client follows
// that run to show what the reply does besides being spoken.
func (eng *Engine) HandleVoiceRuns(w http.ResponseWriter, r *http.Request) {
	if eng.Voice == nil {
		api.Respond(w, nil, errVoiceOff)
		return
	}
	p, err := eng.Auth.Authenticate(r, true)
	if err != nil {
		api.Respond(w, nil, err)
		return
	}
	body, err := api.ReadBody(w, r, api.MaxRequestBody)
	defer clear(body)
	if err != nil {
		api.Respond(w, nil, err)
		return
	}
	in := &VoiceRunsRequest{}
	if err := api.DecodeBody(body, in); err != nil {
		api.Respond(w, nil, err)
		return
	}
	v := eng.Voice
	waited := time.After(v.RunWait)
	for {
		v.mu.Lock()
		session := v.sessions[sha256.Sum256([]byte(in.Ticket))]
		var reply *Run
		var started chan struct{}
		if session != nil && session.owner == p.Scope() {
			reply, started = session.reply, session.started
		}
		v.mu.Unlock()
		switch {
		case started == nil:
			api.Respond(w, nil, errVoiceEnded)
			return
		case reply != nil && reply.Log.ID != in.After:
			api.Respond(w, voiceRunView{RunID: &reply.Log.ID}, nil)
			return
		}
		select {
		case <-started:
		case <-waited:
			api.Respond(w, voiceRunView{}, nil)
			return
		case <-r.Context().Done():
			return
		}
	}
}

// Classify each event when written so a resumed follower need not have
// seen the start of a call to know whether its arguments and result are private.
func (s *Stream) voiceEvent(event domain.Event) bool {
	switch e := event.(type) {
	case domain.ToolCallStart:
		if e.ToolCallName != domain.VoiceTool {
			delete(s.voiceCalls, e.ToolCallID)
			return false
		}
		if s.voiceCalls == nil {
			s.voiceCalls = make(map[string]bool)
		}
		s.voiceCalls[e.ToolCallID] = true
		return true
	case domain.ToolCallArgs:
		return s.voiceCalls[e.ToolCallID]
	case domain.ToolCallEnd:
		return s.voiceCalls[e.ToolCallID]
	case domain.ToolCallResult:
		if s.voiceCalls[e.ToolCallID] {
			delete(s.voiceCalls, e.ToolCallID)
			return true
		}
	}
	return false
}

// spokenPart is a piece of a reply as its stream sends it: text the model
// wrote, or the voice that what follows it is read with.
type spokenPart struct {
	text  string
	voice *domain.Voice
}

// unsent is what a reader that sent written bytes of a reply's text, and
// revoiced changes of its voice, has yet to send of it, in what the run's
// log gives it next, and the error the run ended with if that holds it. A
// reader behind a fold of the log is given the run from its start again, as
// a checkpoint with its deltas merged: what it has yet to send is what
// follows the parts it sent. whole is false when the checkpoint holds less
// of the reply than was sent.
func unsent(checkpoint, frames [][]byte, calls map[string]bool, written, revoiced int) (parts []spokenPart, failure *replyFrame, whole bool) {
	if len(checkpoint) > 0 {
		before, failed := spokenParts(checkpoint, calls)
		for _, part := range before {
			switch {
			case part.voice != nil && revoiced > 0:
				revoiced--
			case part.voice != nil:
				parts = append(parts, part)
			default:
				sent := min(written, len(part.text))
				written -= sent
				if part.text = part.text[sent:]; part.text != "" {
					parts = append(parts, part)
				}
			}
		}
		if written > 0 || revoiced > 0 {
			return nil, nil, false
		}
		failure = failed
	}
	after, failed := spokenParts(frames, calls)
	if failed != nil {
		failure = failed
	}
	return append(parts, after...), failure, true
}

// spokenParts is the reply in a run's frames, in order, and the error the
// run ended with if they hold it: the text the model wrote, and the voice
// each call of the voice tool left, which the call's result tells. calls
// holds the calls of the voice tool that the frames read so far opened.
func spokenParts(frames [][]byte, calls map[string]bool) ([]spokenPart, *replyFrame) {
	var parts []spokenPart
	var failure *replyFrame
	for _, data := range frames {
		var frame replyFrame
		json.Unmarshal(data, &frame)
		switch {
		case frame.Type == "TEXT_MESSAGE_CHUNK" && frame.Role == "assistant":
			parts = append(parts, spokenPart{text: frame.Delta})
		case frame.Type == "TOOL_CALL_START":
			calls[frame.ToolCallID] = frame.ToolCallName == domain.VoiceTool
		case frame.Type == "TOOL_CALL_RESULT" && calls[frame.ToolCallID]:
			delete(calls, frame.ToolCallID)
			// A call that was refused, or asked for the voice in place, left
			// the voice as it was, and results in no voice.
			var voice domain.Voice
			if json.Unmarshal(frame.Content, &voice) == nil && voice.Voice != "" {
				parts = append(parts, spokenPart{voice: &voice})
			}
		case frame.Type == "RUN_ERROR":
			failure = &frame
		}
	}
	return parts, failure
}

// replyFrame is what a reply's stream reads of a run's frame.
type replyFrame struct {
	Type         string          `json:"type"`
	Role         string          `json:"role"`
	Delta        string          `json:"delta"`
	ToolCallID   string          `json:"toolCallId"`
	ToolCallName string          `json:"toolCallName"`
	Content      json.RawMessage `json:"content"`
	Code         string          `json:"code"`
	Message      string          `json:"message"`
	Action       string          `json:"action"`
}

// streamReply sends a run's reply as a chat completions stream: the text
// the model writes, and nothing of its reasoning, tools or widgets. A voice
// the model changed its own to is sent where the change was made, as the
// voice harness names a session's voice, so that what follows is read with
// it. It reports whether it sent the run to its end, and whether that end
// was a failure.
func (eng *Engine) streamReply(w http.ResponseWriter, r *http.Request, run *Run) (bool, bool) {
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
	// revoiced is how many changes of the voice were sent, and calls the
	// calls of the voice tool the run has opened.
	revoiced, calls := 0, map[string]bool{}
	var failure *replyFrame
	for from := 0; ; {
		checkpoint, frames, first, wake, closed, done := run.Log.Frames.read(from, true)
		parts, failed, whole := unsent(checkpoint, frames, calls, written, revoiced)
		done()
		if !whole {
			return false, false
		}
		if failed != nil {
			failure = failed
		}
		for _, part := range parts {
			err := write(part.text)
			if part.voice != nil {
				revoiced++
				err = chunk(api.Object{"audio": api.Object{"output": part.voice}})
			}
			if err != nil {
				return false, false
			}
		}
		from = first + len(frames)
		if opened {
			if err := flush.Flush(); err != nil {
				return false, false
			}
		}
		if closed != nil {
			var left error
			switch {
			case failure != nil && !opened:
				api.Respond(w, nil, api.Err(http.StatusBadGateway, failure.Code, failure.Message).WithAction(failure.Action))
			case failure != nil:
				left = chunk(api.Object{"error": api.Object{"code": failure.Code, "message": failure.Message}})
			default:
				left = chunk(api.Object{"choices": []any{api.Object{"delta": api.Object{}, "finish_reason": "stop"}}})
			}
			if left == nil && opened {
				left = flush.Flush()
			}
			// A run that was stopped ends as one that finished does, and
			// neither it nor a reply whose end was not taken was sent whole.
			return left == nil && run.stopped.Err() == nil, failure != nil
		}
		select {
		case <-wake:
		case <-heartbeat.C:
			open()
			if _, err := io.WriteString(w, ": keep-alive\n\n"); err != nil {
				return false, false
			}
			if err := flush.Flush(); err != nil {
				return false, false
			}
		case <-r.Context().Done():
			return false, false
		}
	}
}
