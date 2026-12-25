package server

import (
	"bytes"
	"context"
	"crypto/sha256"
	"encoding/binary"
	"encoding/json"
	"errors"
	"io"
	"net"
	"net/http"
	"net/url"
	"os"
	"strconv"
	"sync"
	"sync/atomic"
	"time"

	"code.dny.dev/ssrf"
	"github.com/tinfoilsh/confidential-tinfoil-harness/internal/api"
	"github.com/tinfoilsh/confidential-tinfoil-harness/internal/archives"
	"github.com/tinfoilsh/confidential-tinfoil-harness/internal/confine"
	"github.com/tinfoilsh/confidential-tinfoil-harness/internal/convert"
	"github.com/tinfoilsh/confidential-tinfoil-harness/internal/observability"
	"github.com/tinfoilsh/confidential-tinfoil-harness/internal/spawn"
)

const (
	linkDescriptor   = 3
	helperDescriptor = 4

	linkBoot      byte = 1
	linkReady     byte = 2
	linkBind      byte = 3
	linkBound     byte = 4
	linkRequest   byte = 5
	linkIdleCheck byte = 6
	linkExiting   byte = 7
	linkStillBusy byte = 8
	linkShutdown  byte = 9
	linkExited    byte = 10
	linkAccepted  byte = 11

	helperConvert        byte = 1
	helperDialBunker     byte = 2
	helperScratchTake    byte = 3
	helperScratchRelease byte = 4
	helperClaimImport    byte = 5
	helperImportEnded    byte = 6
	helperVoiceAdmit     byte = 7
	helperVoiceRelease   byte = 8
	helperMetrics        byte = 9
	helperCancel         byte = 10

	bunkerDialTimeout     = 20 * time.Second
	deliveryAckTimeout    = 10 * time.Second
	deliveryConfirmedByte = byte(1)
)

// bootConfig carries what a newly spawned worker or archive process needs to
// initialize before its environment is empty and its filesystem is locked.
type bootConfig struct {
	InstanceID  string            `json:"instanceId"`
	ScratchSize int64             `json:"scratchSize"`
	Env         map[string]string `json:"env"`

	// Test-only local service overrides; always empty in production.
	TestRouterURL   string        `json:"testRouterUrl,omitempty"`
	TestControlURL  string        `json:"testControlUrl,omitempty"`
	TestIssuerURL   string        `json:"testIssuerUrl,omitempty"`
	TestChatPubKey  []byte        `json:"testChatPubKey,omitempty"`
	AllowLocalDial  bool          `json:"allowLocalDial,omitempty"`
	ConverterBinary string        `json:"converterBinary,omitempty"`
	ImportRetention time.Duration `json:"importRetention,omitempty"`
	TestHeldTTL     time.Duration `json:"testHeldTtl,omitempty"`
	TestImageRead   time.Duration `json:"testImageRead,omitempty"`
}

func (cfg *bootConfig) getenv(key string) string {
	if cfg == nil || cfg.Env == nil {
		return ""
	}
	return cfg.Env[key]
}

// allowedTCPPorts extracts the TCP ports a confined worker must be allowed to
// dial: HTTPS (443) plus any configured enclave sidecar or test endpoint URLs.
func allowedTCPPorts(urls ...string) []uint16 {
	ports := []uint16{confine.HTTPSPort}
	for _, raw := range urls {
		if raw == "" {
			continue
		}
		u, err := url.Parse(raw)
		if err != nil || u.Host == "" {
			continue
		}
		portStr := u.Port()
		if portStr == "" {
			switch u.Scheme {
			case "http":
				portStr = "80"
			case "https":
				portStr = "443"
			}
		}
		if p, err := strconv.ParseUint(portStr, 10, 16); err == nil && p > 0 {
			ports = append(ports, uint16(p))
		}
	}
	return ports
}

type convertReq struct {
	Mode   string `json:"mode"`
	Remote bool   `json:"remote"`
}

type convertResp struct {
	Busy bool   `json:"busy,omitempty"`
	Err  string `json:"err,omitempty"`
}

type dialReq struct {
	Addr string `json:"addr"`
}

type dialResp struct {
	Err string `json:"err,omitempty"`
}

type scratchReq struct {
	Held  int64 `json:"held,omitempty"`
	Bytes int64 `json:"bytes"`
}

type scratchResp struct {
	Code string `json:"code,omitempty"`
}

type boolResp struct {
	OK bool `json:"ok"`
}

type voiceAdmitReq struct {
	SessionID    string            `json:"sessionId"`
	TicketHash   [sha256.Size]byte `json:"ticketHash"`
	ReplacedID   string            `json:"replacedId,omitempty"`
	ReplacedHash [sha256.Size]byte `json:"replacedHash,omitempty"`
}

type voiceReleaseReq struct {
	SessionID  string            `json:"sessionId"`
	TicketHash [sha256.Size]byte `json:"ticketHash"`
}

type metricsReport struct {
	Event  *observability.Event `json:"event,omitempty"`
	Gauges bool                 `json:"gauges,omitempty"`
	Active int                  `json:"active"`
	Queued int                  `json:"queued"`
	Held   int                  `json:"held"`
	Voice  int                  `json:"voice"`
}

func frameHelperPacket(id uint64, payload []byte) []byte {
	out := make([]byte, 8+len(payload))
	binary.BigEndian.PutUint64(out[:8], id)
	copy(out[8:], payload)
	return out
}

func unframeHelperPacket(raw []byte) (uint64, []byte, bool) {
	if len(raw) < 8 {
		return 0, nil, false
	}
	return binary.BigEndian.Uint64(raw[:8]), raw[8:], true
}

type helperReply struct {
	payload []byte
	files   []*os.File
}

type pendingCall struct {
	ready        chan struct{}
	rep          helperReply
	delivered    bool
	canceled     bool
	scratchBytes int64
}

// helperClient lets a confined worker request privileged or enclave-global
// actions from the front process over its inherited helper descriptor without
// opening new sockets inside the confined process.
type helperClient struct {
	conn *spawn.PacketConn
	seq  atomic.Uint64
	done chan struct{}

	mu      sync.Mutex
	closed  bool
	pending map[uint64]*pendingCall
}

func newHelperClient(file *os.File) (*helperClient, error) {
	conn, err := spawn.OpenPacketConn(file)
	if err != nil {
		return nil, err
	}
	c := &helperClient{
		conn:    conn,
		done:    make(chan struct{}),
		pending: map[uint64]*pendingCall{},
	}
	go c.readReplies()
	return c, nil
}

func (c *helperClient) Close() error { return c.conn.Close() }

func (c *helperClient) readReplies() {
	defer func() { api.Rescued("helper replies", recover()) }()
	defer func() {
		c.mu.Lock()
		c.closed = true
		clear(c.pending)
		c.mu.Unlock()
		close(c.done)
	}()
	for {
		kind, raw, files, err := c.conn.Receive()
		if err != nil {
			for _, f := range files {
				f.Close()
			}
			return
		}
		id, payload, ok := unframeHelperPacket(raw)
		if !ok {
			for _, f := range files {
				f.Close()
			}
			continue
		}
		var lateScratch int64
		c.mu.Lock()
		p := c.pending[id]
		delete(c.pending, id)
		if p == nil || p.canceled {
			if p != nil && kind == helperScratchTake && p.scratchBytes > 0 {
				var resp scratchResp
				if json.Unmarshal(payload, &resp) == nil && resp.Code == "" {
					lateScratch = p.scratchBytes
				}
			}
			c.mu.Unlock()
			for _, f := range files {
				f.Close()
			}
			if lateScratch > 0 {
				c.Release(lateScratch)
			}
			continue
		}
		p.rep = helperReply{payload: payload, files: files}
		p.delivered = true
		close(p.ready)
		c.mu.Unlock()
	}
}

func (c *helperClient) call(ctx context.Context, kind byte, req any, out any, extra ...*os.File) ([]*os.File, error) {
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	var payload []byte
	var scratchBytes int64
	if req != nil {
		if sr, ok := req.(scratchReq); ok {
			scratchBytes = sr.Bytes
		}
		var err error
		payload, err = json.Marshal(req)
		if err != nil {
			return nil, err
		}
	}
	id := c.seq.Add(1)
	p := &pendingCall{ready: make(chan struct{}), scratchBytes: scratchBytes}

	c.mu.Lock()
	if c.closed {
		c.mu.Unlock()
		return nil, io.EOF
	}
	c.pending[id] = p
	c.mu.Unlock()

	if err := c.conn.Send(kind, frameHelperPacket(id, payload), extra...); err != nil {
		c.mu.Lock()
		delete(c.pending, id)
		c.mu.Unlock()
		return nil, err
	}

	select {
	case <-p.ready:
		if out != nil && len(p.rep.payload) > 0 {
			if err := json.Unmarshal(p.rep.payload, out); err != nil {
				for _, f := range p.rep.files {
					f.Close()
				}
				return nil, err
			}
		}
		return p.rep.files, nil
	case <-c.done:
		return nil, io.EOF
	case <-ctx.Done():
		_ = c.conn.Send(helperCancel, frameHelperPacket(id, nil))
		var lateFiles []*os.File
		var lateScratch int64
		c.mu.Lock()
		p.canceled = true
		delete(c.pending, id)
		if p.delivered {
			lateFiles = p.rep.files
			p.rep.files = nil
			if kind == helperScratchTake && p.scratchBytes > 0 {
				var resp scratchResp
				if json.Unmarshal(p.rep.payload, &resp) == nil && resp.Code == "" {
					lateScratch = p.scratchBytes
				}
			}
		}
		c.mu.Unlock()
		for _, f := range lateFiles {
			f.Close()
		}
		if lateScratch > 0 {
			c.Release(lateScratch)
		}
		return nil, ctx.Err()
	}
}

// Convert runs image-convert via the front's enclave-wide converter pools while
// streaming input and output directly over anonymous pipes.
func (c *helperClient) Convert(ctx context.Context, mode string, input []byte, maxOutput int, remote bool) ([]byte, error) {
	stdinR, stdinW, err := os.Pipe()
	if err != nil {
		return nil, convert.ErrUnconvertible
	}
	stdoutR, stdoutW, err := os.Pipe()
	if err != nil {
		stdinR.Close()
		stdinW.Close()
		return nil, convert.ErrUnconvertible
	}

	callCtx, cancelCall := context.WithCancel(ctx)
	defer cancelCall()

	type outcome struct {
		resp convertResp
		err  error
	}
	done := make(chan outcome, 1)
	go func() {
		var resp convertResp
		_, callErr := c.call(callCtx, helperConvert, convertReq{Mode: mode, Remote: remote}, &resp, stdinR, stdoutW)
		stdinR.Close()
		stdoutW.Close()
		done <- outcome{resp: resp, err: callErr}
	}()

	go func() {
		_, _ = io.Copy(stdinW, bytes.NewReader(input))
		stdinW.Close()
	}()

	out, readErr := io.ReadAll(io.LimitReader(stdoutR, int64(maxOutput)+1))
	stdoutR.Close()
	if readErr != nil || len(out) > maxOutput {
		cancelCall()
	}
	res := <-done
	if ctx.Err() != nil {
		clear(out)
		return nil, ctx.Err()
	}
	if res.resp.Busy {
		clear(out)
		return nil, convert.ErrBusy
	}
	if res.err != nil || res.resp.Err != "" || readErr != nil || len(out) > maxOutput {
		clear(out)
		return nil, convert.ErrUnconvertible
	}
	return out, nil
}

// DialBunker asks the front to open a public TCP connection to addr and pass
// the connected socket back so the worker performs the attested SSH handshake.
func (c *helperClient) DialBunker(ctx context.Context, addr string) (net.Conn, error) {
	var resp dialResp
	files, err := c.call(ctx, helperDialBunker, dialReq{Addr: addr}, &resp)
	if err != nil {
		return nil, err
	}
	if resp.Err != "" || len(files) != 1 {
		for _, f := range files {
			f.Close()
		}
		if resp.Err != "" {
			return nil, errors.New(resp.Err)
		}
		return nil, errors.New("bunker dial returned no socket")
	}
	defer files[0].Close()
	return net.FileConn(files[0])
}

// Take implements archives.ScratchQuota.
func (c *helperClient) Take(ctx context.Context, held, n int64) error {
	var resp scratchResp
	if _, err := c.call(ctx, helperScratchTake, scratchReq{Held: held, Bytes: n}, &resp); err != nil {
		if ctx.Err() != nil {
			return ctx.Err()
		}
		return api.Err(503, "TEMP_SPACE_BUSY", "Other archives are using this service's temporary space; retry shortly")
	}
	switch resp.Code {
	case "":
		return nil
	case "ARCHIVE_TOO_LARGE":
		return api.Err(413, "ARCHIVE_TOO_LARGE", "The archive needs more temporary space than this service has")
	default:
		return &api.Error{HTTP: 503, Code: "TEMP_SPACE_BUSY", Message: "Other archives are using this service's temporary space; retry shortly", Action: api.ActionRetry, RetryAfter: 30}
	}
}

// Release implements archives.ScratchQuota.
func (c *helperClient) Release(n int64) {
	if n <= 0 {
		return
	}
	payload, _ := json.Marshal(scratchReq{Bytes: n})
	_ = c.conn.Send(helperScratchRelease, payload)
}

func (c *helperClient) ClaimCloudImport() bool {
	var resp boolResp
	if _, err := c.call(context.Background(), helperClaimImport, nil, &resp); err != nil {
		return false
	}
	return resp.OK
}

func (c *helperClient) CloudImportEnded() {
	_ = c.conn.Send(helperImportEnded, nil)
}

func (c *helperClient) AdmitVoice(sessionID string, ticketHash [sha256.Size]byte, replacedID string, replacedHash [sha256.Size]byte) bool {
	var resp boolResp
	req := voiceAdmitReq{SessionID: sessionID, TicketHash: ticketHash, ReplacedID: replacedID, ReplacedHash: replacedHash}
	if _, err := c.call(context.Background(), helperVoiceAdmit, req, &resp); err != nil {
		return false
	}
	return resp.OK
}

func (c *helperClient) ReleaseVoice(sessionID string, ticketHash [sha256.Size]byte) {
	payload, _ := json.Marshal(voiceReleaseReq{SessionID: sessionID, TicketHash: ticketHash})
	_ = c.conn.Send(helperVoiceRelease, payload)
}

func (c *helperClient) ReportMetrics(report metricsReport) {
	payload, _ := json.Marshal(report)
	_ = c.conn.Send(helperMetrics, payload)
}

var _ archives.ScratchQuota = (*helperClient)(nil)

// publicBunkerDialer opens TCP connections to public internet addresses only,
// preventing a worker from using Bunker dials to reach internal enclave networks.
func publicBunkerDialer(allowLocal bool) func(ctx context.Context, addr string) (net.Conn, error) {
	if allowLocal {
		return func(ctx context.Context, addr string) (net.Conn, error) {
			return (&net.Dialer{Timeout: bunkerDialTimeout}).DialContext(ctx, "tcp", addr)
		}
	}
	guard := ssrf.New(ssrf.WithAnyPort())
	dialer := &net.Dialer{Timeout: bunkerDialTimeout, Control: guard.Safe}
	return func(ctx context.Context, addr string) (net.Conn, error) {
		return dialer.DialContext(ctx, "tcp", addr)
	}
}

// chanListener feeds passed AF_UNIX stream connections into an http.Server.
type chanListener struct {
	conns  chan net.Conn
	closed chan struct{}
	once   sync.Once
}

func newChanListener() *chanListener {
	return &chanListener{
		conns:  make(chan net.Conn, 64),
		closed: make(chan struct{}),
	}
}

func (l *chanListener) Accept() (net.Conn, error) {
	select {
	case conn, ok := <-l.conns:
		if !ok {
			return nil, net.ErrClosed
		}
		return conn, nil
	case <-l.closed:
		return nil, net.ErrClosed
	}
}

func (l *chanListener) Offer(conn net.Conn) bool {
	select {
	case <-l.closed:
		conn.Close()
		return false
	default:
	}
	select {
	case l.conns <- conn:
		return true
	case <-l.closed:
		conn.Close()
		return false
	}
}

func (l *chanListener) Close() error {
	l.once.Do(func() { close(l.closed) })
	return nil
}

func (l *chanListener) Addr() net.Addr { return &net.UnixAddr{Name: "worker", Net: "unix"} }

type proxiedConnContextKey struct{}

type proxiedConn struct {
	net.Conn
	ackMu sync.Mutex
	ack   net.Conn
}

func (c *proxiedConn) takeAck() net.Conn {
	c.ackMu.Lock()
	defer c.ackMu.Unlock()
	ack := c.ack
	c.ack = nil
	return ack
}

func (c *proxiedConn) Close() error {
	if ack := c.takeAck(); ack != nil {
		_ = ack.Close()
	}
	return c.Conn.Close()
}

type trackedRequestBody struct {
	io.ReadCloser
	contentLength int64
	readBytes     atomic.Int64
	sawEOF        atomic.Bool
}

func (b *trackedRequestBody) Read(p []byte) (int, error) {
	n, err := b.ReadCloser.Read(p)
	if n > 0 {
		b.readBytes.Add(int64(n))
	}
	if errors.Is(err, io.EOF) {
		b.sawEOF.Store(true)
	}
	return n, err
}

func (b *trackedRequestBody) consumed() bool {
	if b == nil {
		return true
	}
	if b.sawEOF.Load() {
		return true
	}
	return b.contentLength >= 0 && b.readBytes.Load() >= b.contentLength
}

type proxyResponseWriter struct {
	http.ResponseWriter
	writeFailed *atomic.Bool
}

func (w *proxyResponseWriter) Unwrap() http.ResponseWriter { return w.ResponseWriter }

func (w *proxyResponseWriter) Write(p []byte) (int, error) {
	n, err := w.ResponseWriter.Write(p)
	if err != nil {
		w.writeFailed.Store(true)
	}
	return n, err
}
