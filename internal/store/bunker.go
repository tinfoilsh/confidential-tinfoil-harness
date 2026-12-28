package store

import (
	"context"
	"crypto/rand"
	"encoding/base64"
	"encoding/json"
	"errors"
	"strconv"

	"github.com/tinfoilsh/confidential-tinfoil-harness/internal/api"
	"github.com/tinfoilsh/confidential-tinfoil-harness/internal/auth"
	"github.com/tinfoilsh/confidential-tinfoil-harness/internal/bunker"
	"github.com/tinfoilsh/confidential-tinfoil-harness/internal/seal"
)

// A chat account's Bunker keys are sealed under its content key, in seal
// scope bunker, for the control plane to keep on the row of the account's
// Bunker, which stores them when it creates the Bunker. The keys are
// handled as the content key is: the plaintext is cleared once sealed or
// opened, and nothing here keeps them.

// bunkerKeysVersion is the version of the sealed keys this harness writes;
// it opens none newer.
const bunkerKeysVersion = 2

var errBunkerKeysUnsupported = api.Err(422, "RECORD_UNSUPPORTED", "The Bunker keys cannot be read")

// PrepareBunkerCleanup checks ownership even when the chat row and the
// tombstone can be committed without opening the workspace.
func (s *Store) PrepareBunkerCleanup(ctx context.Context, p *auth.Principal, key auth.ContentKey, client bunker.Client, caller bunker.Caller) (bunker.Session, bool, error) {
	defer clear(key[:])
	record, err := client.StoredKeys(ctx, caller)
	if err != nil || record == nil {
		return nil, false, err
	}
	keys, err := openBunkerKeys(p, key, record.Sealed)
	if err != nil {
		return nil, false, err
	}
	defer keys.Zero()
	if record.DeferredCleanup {
		return nil, true, nil
	}
	session, err := client.Connect(ctx, caller, keys, bunker.SealedKeys{Sealed: record.Sealed, KeyID: keyID(key)})
	return session, false, err
}

// ConnectBunker opens the account's sealed keys only for the connection.
// A deletion can use a stopped Bunker but must never provision a new one.
func (s *Store) ConnectBunker(ctx context.Context, p *auth.Principal, key auth.ContentKey, client bunker.Client, caller bunker.Caller) (bunker.Session, error) {
	defer clear(key[:])
	kept, err := client.StoredKeys(ctx, caller)
	if err != nil {
		return nil, err
	}
	if kept == nil {
		keys := new(bunker.Keys)
		defer keys.Zero()
		rand.Read(keys.Owner[:])
		rand.Read(keys.Workspace[:])
		sealed, err := sealBunkerKeys(p, key, keys)
		if err != nil {
			return nil, err
		}
		session, err := client.Connect(ctx, caller, keys, sealed)
		if !errors.Is(err, bunker.ErrKeyMismatch) {
			return session, err
		}
		// Another run won the first ensure. Only its sealed record can
		// unlock the volume; never retry a command or generate another pair.
		kept, err = client.StoredKeys(ctx, caller)
		if err != nil {
			return nil, err
		}
		if kept == nil {
			return nil, bunker.ErrUnavailable
		}
	}
	keys, err := openBunkerKeys(p, key, kept.Sealed)
	if err != nil {
		return nil, err
	}
	defer keys.Zero()
	return client.Connect(ctx, caller, keys, bunker.SealedKeys{Sealed: kept.Sealed, KeyID: keyID(key)})
}

// EnsureBunker creates or starts the account's Bunker and renews its lease
// without waiting for SSH readiness.
func (s *Store) EnsureBunker(ctx context.Context, p *auth.Principal, key auth.ContentKey, client bunker.Client, caller bunker.Caller) (bunker.Status, error) {
	defer clear(key[:])
	kept, err := client.StoredKeys(ctx, caller)
	if err != nil {
		return "", err
	}
	if kept == nil {
		keys := new(bunker.Keys)
		defer keys.Zero()
		rand.Read(keys.Owner[:])
		rand.Read(keys.Workspace[:])
		sealed, err := sealBunkerKeys(p, key, keys)
		if err != nil {
			return "", err
		}
		status, _, err := client.Ensure(ctx, caller, keys, sealed)
		if !errors.Is(err, bunker.ErrKeyMismatch) {
			return status, err
		}
		kept, err = client.StoredKeys(ctx, caller)
		if err != nil {
			return "", err
		}
		if kept == nil {
			return "", bunker.ErrUnavailable
		}
	}
	keys, err := openBunkerKeys(p, key, kept.Sealed)
	if err != nil {
		return "", err
	}
	defer keys.Zero()
	status, _, err := client.Ensure(ctx, caller, keys, bunker.SealedKeys{Sealed: kept.Sealed, KeyID: keyID(key)})
	return status, err
}

// SealBunkerKeys seals keys under the content key, for the account's
// Bunker to keep.
func sealBunkerKeys(p *auth.Principal, key auth.ContentKey, keys *bunker.Keys) (bunker.SealedKeys, error) {
	defer clear(key[:])
	plaintext := bunkerKeysPlaintext(keys)
	defer seal.Zero(plaintext)
	kid := keyID(key)
	sealed, err := seal.Encrypt(key[:], plaintext, seal.AAD{KeyIDHex: kid, Scope: seal.ScopeBunker, ID: seal.BunkerKeysID, ClerkUserID: p.Account()})
	if err != nil {
		return bunker.SealedKeys{}, err
	}
	return bunker.SealedKeys{Sealed: sealed, KeyID: kid}, nil
}

// OpenBunkerKeys opens the sealed keys the account's Bunker keeps. Keys
// sealed under another content key are refused as a row sealed so is
// (KEY_MISMATCH), and keys that otherwise do not open as unreadable. The
// caller zeroes the keys.
func openBunkerKeys(p *auth.Principal, key auth.ContentKey, sealed []byte) (*bunker.Keys, error) {
	// The client key routes must never export a harness-generated pair.
	defer clear(key[:])
	kid := keyID(key)
	opened, err := seal.DecryptV2(sealed, []seal.Key{{Bytes: key[:], KeyIDHex: kid}}, seal.AAD{Scope: seal.ScopeBunker, ID: seal.BunkerKeysID, ClerkUserID: p.Account()})
	if errors.Is(err, seal.ErrNoMatchingKey) {
		e := api.Err(409, "KEY_MISMATCH", "The Bunker keys are sealed under another content key")
		e.KeyID = opened.KeyIDHex
		return nil, e
	}
	if err != nil {
		return nil, errBunkerKeysUnsupported
	}
	defer seal.Zero(opened.Plaintext)
	return readBunkerKeys(opened.Plaintext)
}

// bunkerKeysPlaintext is the keys as they are sealed, written by hand so
// that no buffer but the one returned, which the caller clears, holds
// them.
func bunkerKeysPlaintext(keys *bunker.Keys) []byte {
	encoded := base64.StdEncoding.EncodedLen(len(keys.Owner))
	data := make([]byte, 0, 64+2*encoded)
	data = append(data, `{"recordVersion":`...)
	data = strconv.AppendInt(data, bunkerKeysVersion, 10)
	data = append(data, `,"owner":"`...)
	data = base64.StdEncoding.AppendEncode(data, keys.Owner[:])
	data = append(data, `","workspace":"`...)
	data = base64.StdEncoding.AppendEncode(data, keys.Workspace[:])
	return append(data, `"}`...)
}

// readBunkerKeys reads the keys as they were sealed. The caller clears
// data.
func readBunkerKeys(data []byte) (*bunker.Keys, error) {
	var stored struct {
		RecordVersion int    `json:"recordVersion"`
		Owner         []byte `json:"owner"`
		Workspace     []byte `json:"workspace"`
	}
	err := json.Unmarshal(data, &stored)
	defer func() { clear(stored.Owner); clear(stored.Workspace) }()
	// Version 1 records contain client-chosen keys, even when the seal is valid.
	if err != nil || stored.RecordVersion != bunkerKeysVersion {
		return nil, errBunkerKeysUnsupported
	}
	keys := new(bunker.Keys)
	if len(stored.Owner) != len(keys.Owner) || len(stored.Workspace) != len(keys.Workspace) {
		return nil, errBunkerKeysUnsupported
	}
	copy(keys.Owner[:], stored.Owner)
	copy(keys.Workspace[:], stored.Workspace)
	return keys, nil
}
