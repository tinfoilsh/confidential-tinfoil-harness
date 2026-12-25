package bunker

import (
	"context"
	"crypto/ed25519"
	"errors"
	"fmt"
	"net"
	"strings"
	"time"

	"golang.org/x/crypto/ssh"

	"github.com/tinfoilsh/confidential-tinfoil-harness/internal/api"
)

// User is the account the harness signs in to a Bunker as.
const User = "sandbox"

// DialFunc opens the TCP connection SSH runs over, to addr, a host and port.
type DialFunc func(ctx context.Context, addr string) (net.Conn, error)

func defaultDial(ctx context.Context, addr string) (net.Conn, error) {
	return (&net.Dialer{Timeout: handshakeTimeout}).DialContext(ctx, "tcp", addr)
}

// handshakeTimeout bounds one connection and SSH handshake.
const handshakeTimeout = 20 * time.Second

// errHostKey is a Bunker that showed a host key other than the one pinned.
var errHostKey = errors.New("bunker: the Bunker's SSH host key is not the attested one")

// errSignIn is a Bunker that refused the owner key.
var errSignIn = errors.New("bunker: the Bunker refused the owner key")

// signIn opens SSH to addr as User, accepting only hostKey and signing with
// the Ed25519 key owner seeds. The private key is cleared once the
// handshake ends: x/crypto/ssh keeps the client's configuration, and so its
// signer, for the connection's life, and the signer wraps the cleared bytes.
func signIn(ctx context.Context, dial DialFunc, addr string, hostKey ssh.PublicKey, owner *[32]byte) (*ssh.Client, error) {
	if hostKey == nil {
		return nil, errHostKey
	}
	private := ed25519.NewKeyFromSeed(owner[:])
	defer clear(private)
	signer, err := ssh.NewSignerFromKey(private)
	if err != nil {
		return nil, err
	}
	pinned := ssh.FixedHostKey(hostKey)
	mismatch := false
	config := &ssh.ClientConfig{
		User: User,
		Auth: []ssh.AuthMethod{ssh.PublicKeys(signer)},
		HostKeyCallback: func(host string, remote net.Addr, key ssh.PublicKey) error {
			if err := pinned(host, remote, key); err != nil {
				mismatch = true
				return errHostKey
			}
			return nil
		},
		HostKeyAlgorithms: hostKeyAlgorithms(hostKey),
		Timeout:           handshakeTimeout,
	}
	conn, err := dial(ctx, addr)
	if err != nil {
		return nil, fmt.Errorf("%w: %v", ErrConnectionLost, err)
	}
	deadline := time.Now().Add(handshakeTimeout)
	if d, ok := ctx.Deadline(); ok && d.Before(deadline) {
		deadline = d
	}
	conn.SetDeadline(deadline)
	stop := context.AfterFunc(ctx, func() { conn.Close() })
	c, chans, reqs, err := ssh.NewClientConn(conn, addr, config)
	stopped := stop()
	if err != nil {
		conn.Close()
		switch {
		case mismatch:
			return nil, errHostKey
		case !stopped:
			return nil, ctx.Err()
		case strings.Contains(err.Error(), "unable to authenticate"):
			return nil, errSignIn
		}
		return nil, fmt.Errorf("%w: %v", ErrConnectionLost, err)
	}
	conn.SetDeadline(time.Time{})
	client := ssh.NewClient(c, chans, reqs)
	go keepAlive(client, keepAliveInterval)
	return client, nil
}

// keepAliveInterval is how often a connection asks the Bunker whether it is
// still there, and how long it waits for the answer before closing the
// connection, so a call on a Bunker that vanished fails within it instead
// of waiting on TCP.
const keepAliveInterval = 15 * time.Second

// keepAlive closes client once the Bunker stops answering keepalives,
// until the connection closes.
func keepAlive(client *ssh.Client, every time.Duration) {
	defer func() { api.Rescued("Bunker keepalive", recover()) }()
	closed := make(chan struct{})
	go func() {
		defer close(closed)
		defer func() {
			if api.Rescued("Bunker connection wait", recover()) != nil {
				client.Close()
			}
		}()
		client.Wait()
	}()
	tick := time.NewTicker(every)
	defer tick.Stop()
	for {
		select {
		case <-closed:
			return
		case <-tick.C:
		}
		answered := make(chan error, 1)
		go func() {
			defer func() {
				if err := api.Rescued("Bunker keepalive probe", recover()); err != nil {
					answered <- err
				}
			}()
			_, _, err := client.SendRequest("keepalive@openssh.com", true, nil)
			answered <- err
		}()
		select {
		case err := <-answered:
			if err != nil {
				client.Close()
				return
			}
		case <-time.After(every):
			client.Close()
			return
		case <-closed:
			return
		}
	}
}

// hostKeyAlgorithms are the signature algorithms the pinned key signs with,
// so the server is asked for that key alone.
func hostKeyAlgorithms(key ssh.PublicKey) []string {
	if key.Type() == ssh.KeyAlgoRSA {
		return []string{ssh.KeyAlgoRSASHA512, ssh.KeyAlgoRSASHA256}
	}
	return []string{key.Type()}
}
