// Package bunkerstub is an in-memory bunker.Client for the harness's tests:
// it keeps each chat's files, answers commands as a test scripts them,
// records every call, and can be told to report a Bunker starting,
// unavailable, or stopped after its lease lapsed.
package bunkerstub

import (
	"bytes"
	"context"
	"crypto/sha256"
	"errors"
	"fmt"
	"io"
	"io/fs"
	"maps"
	"slices"
	"strings"
	"sync"
	"time"

	"github.com/tinfoilsh/confidential-tinfoil-harness/internal/bunker"
)

// Condition is how the stub's Bunkers answer.
type Condition int

const (
	// Ready Bunkers start at once and answer every call.
	Ready Condition = iota
	// Starting Bunkers report starting: Ensure starts one and reports
	// bunker.StatusStarting, and Connect refuses with bunker.ErrStarting.
	// Sessions already open still answer.
	Starting
	// Unavailable Bunkers cannot be reached: every call, and every call of
	// a session already open, fails with bunker.ErrUnavailable.
	Unavailable
)

// Call is one call the stub was made, as a test reads it back.
type Call struct {
	// Op is the method called: Ensure, Connect, Renew, Exists,
	// CreateChat, DeleteChat, DeleteAllChats, RunCommand, PutFile, GetFile,
	// Files or Close.
	Op string
	// Account is the chat account the call reached.
	Account string
	// ChatID is the chat named.
	ChatID string
	// Path is PutFile's name or GetFile's path.
	Path string
	// Script is RunCommand's script.
	Script string
	// Mounts are RunCommand's read-only project mounts.
	Mounts []bunker.ReadOnlyMount
}

// Command is a RunCommand or RunSubtaskCommand as the stub's Answer answers it.
type Command struct {
	Account, ChatID, SubtaskID, Script string
}

// Stub is a bunker.Client whose Bunkers live in memory, one per chat
// account. It keeps no key: only the owner public key each Bunker was
// created with and a digest of the workspace key that unlocks it, which
// later calls must match, and the sealed keys it was created with.
type Stub struct {
	// Answer answers each RunCommand; nil answers every command with exit
	// code 0 and no output. It is called without the stub's lock held, so
	// it may read and write the chat's files with Files and Put.
	Answer func(ctx context.Context, c Command) (bunker.Result, error)

	mu        sync.Mutex
	condition Condition
	bunkers   map[string]*fakeBunker
	calls     []Call
}

type fakeBunker struct {
	owner     string
	workspace [32]byte
	status    bunker.Status
	// generation advances each time the Bunker stops, which ends the
	// sessions opened before.
	generation int
	starts     int
	renewals   int
	sealed     []byte
	chats      map[string]map[string][]byte
	projects   map[string]map[string]map[string][]byte
	sources    map[string]map[string][]byte
}

var _ bunker.Client = (*Stub)(nil)

// New is a stub whose Bunkers are Ready.
func New() *Stub { return &Stub{bunkers: map[string]*fakeBunker{}} }

// Set has the stub's Bunkers answer as c says from now on.
func (s *Stub) Set(c Condition) {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.condition = c
}

// Lapse stops the account's Bunker as the control plane's reaper does once
// its lease lapses: the sessions open on it fail with bunker.ErrUnavailable,
// Renew fails until a call starts it again, and Ensure or Connect starts it.
func (s *Stub) Lapse(account string) {
	s.mu.Lock()
	defer s.mu.Unlock()
	if b := s.bunkers[account]; b != nil {
		b.status = bunker.StatusStopped
		b.generation++
	}
}

// Calls are every call the stub was made, in order.
func (s *Stub) Calls() []Call {
	s.mu.Lock()
	defer s.mu.Unlock()
	return slices.Clone(s.calls)
}

func (s *Stub) ResetCalls() {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.calls = nil
}

// CallsOf are the calls of one method, in order.
func (s *Stub) CallsOf(op string) []Call {
	var of []Call
	for _, c := range s.Calls() {
		if c.Op == op {
			of = append(of, c)
		}
	}
	return of
}

// Status is the account's Bunker's status, and whether it has one.
func (s *Stub) Status(account string) (bunker.Status, bool) {
	s.mu.Lock()
	defer s.mu.Unlock()
	if b := s.bunkers[account]; b != nil {
		return b.status, true
	}
	return "", false
}

// Starts is how many times the account's Bunker was created or started.
func (s *Stub) Starts(account string) int {
	s.mu.Lock()
	defer s.mu.Unlock()
	if b := s.bunkers[account]; b != nil {
		return b.starts
	}
	return 0
}

// Renewals is how many times the account's Bunker's lease was renewed, by
// Renew, Ensure or Connect.
func (s *Stub) Renewals(account string) int {
	s.mu.Lock()
	defer s.mu.Unlock()
	if b := s.bunkers[account]; b != nil {
		return b.renewals
	}
	return 0
}

// OwnerKey is the owner public key the account's Bunker was created with.
func (s *Stub) OwnerKey(account string) string {
	s.mu.Lock()
	defer s.mu.Unlock()
	if b := s.bunkers[account]; b != nil {
		return b.owner
	}
	return ""
}

// Chats are the chats with a directory in the account's Bunker, sorted.
func (s *Stub) Chats(account string) []string {
	s.mu.Lock()
	defer s.mu.Unlock()
	if b := s.bunkers[account]; b != nil {
		return slices.Sorted(maps.Keys(b.chats))
	}
	return nil
}

// Files are a copy of a chat's files by path, or nil when the chat has no
// directory.
func (s *Stub) Files(account, chatID string) map[string][]byte {
	s.mu.Lock()
	defer s.mu.Unlock()
	b := s.bunkers[account]
	if b == nil || b.chats[chatID] == nil {
		return nil
	}
	files := map[string][]byte{}
	for name, data := range b.chats[chatID] {
		files[name] = slices.Clone(data)
	}
	return files
}

// ResearchSources are a copy of a chat's archived research source files by
// filename, or nil when nothing was archived.
func (s *Stub) ResearchSources(account, chatID string) map[string][]byte {
	s.mu.Lock()
	defer s.mu.Unlock()
	b := s.bunkers[account]
	if b == nil || b.sources[chatID] == nil {
		return nil
	}
	files := make(map[string][]byte, len(b.sources[chatID]))
	for name, data := range b.sources[chatID] {
		files[name] = slices.Clone(data)
	}
	return files
}

// ProjectVersions are a copy of the staged files under projectKey, by
// versionKey and filename, or nil when nothing is staged.
func (s *Stub) ProjectVersions(account, projectKey string) map[string]map[string][]byte {
	s.mu.Lock()
	defer s.mu.Unlock()
	b := s.bunkers[account]
	if b == nil || b.projects[projectKey] == nil {
		return nil
	}
	out := make(map[string]map[string][]byte, len(b.projects[projectKey]))
	for ver, files := range b.projects[projectKey] {
		byName := make(map[string][]byte, len(files))
		for name, data := range files {
			byName[name] = slices.Clone(data)
		}
		out[ver] = byName
	}
	return out
}

// MountedFiles returns a copy of each file referenced by mounts by MountName.
func (s *Stub) MountedFiles(account string, mounts []bunker.ReadOnlyMount) map[string][]byte {
	s.mu.Lock()
	defer s.mu.Unlock()
	b := s.bunkers[account]
	if b == nil || len(mounts) == 0 {
		return nil
	}
	out := make(map[string][]byte, len(mounts))
	for _, m := range mounts {
		if data, ok := b.projects[m.CacheKey][m.VersionKey][m.SourceName]; ok {
			out[m.MountName] = slices.Clone(data)
		}
	}
	return out
}

// Sealed is the sealed keys the account's Bunker was created with.
func (s *Stub) Sealed(account string) []byte {
	s.mu.Lock()
	defer s.mu.Unlock()
	if b := s.bunkers[account]; b != nil {
		return slices.Clone(b.sealed)
	}
	return nil
}

// Put writes a file into a chat's directory, making the directory and,
// with keys, the Bunker, as a test seeds them.
func (s *Stub) Put(account, chatID, name string, data []byte, keys *bunker.Keys) error {
	clean, err := bunker.CleanPath(name)
	if err != nil {
		return err
	}
	if err := bunker.CheckChatID(chatID); err != nil {
		return err
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	b := s.bunkers[account]
	if b == nil {
		if keys.IsZero() {
			return errors.New("bunkerstub: the account has no Bunker; seed one with its keys")
		}
		b = s.create(account, keys, nil)
	}
	if b.chats[chatID] == nil {
		b.chats[chatID] = map[string][]byte{}
	}
	b.chats[chatID][clean] = slices.Clone(data)
	return nil
}

// create makes the account's Bunker with keys, keeping sealed; s.mu is
// held.
func (s *Stub) create(account string, keys *bunker.Keys, sealed []byte) *fakeBunker {
	b := &fakeBunker{owner: keys.OwnerPublicKey(), workspace: sha256.Sum256(keys.Workspace[:]), status: bunker.StatusStopped, sealed: slices.Clone(sealed),
		chats:    map[string]map[string][]byte{},
		projects: map[string]map[string]map[string][]byte{},
		sources:  map[string]map[string][]byte{}}
	s.bunkers[account] = b
	return b
}

func (s *Stub) record(c Call) { s.calls = append(s.calls, c) }

// start creates or starts the account's Bunker under keys, which must be
// the ones it was created with, and renews its lease; s.mu is held.
func (s *Stub) start(op string, caller bunker.Caller, keys *bunker.Keys, sealed bunker.SealedKeys) (*fakeBunker, error) {
	account := caller.AccountID()
	if keys.IsZero() {
		return nil, fmt.Errorf("bunkerstub: %s without keys", op)
	}
	if len(sealed.Sealed) == 0 || sealed.KeyID == "" {
		return nil, fmt.Errorf("bunkerstub: %s without sealed keys", op)
	}
	if s.condition == Unavailable {
		return nil, bunker.ErrUnavailable
	}
	b := s.bunkers[account]
	if b == nil {
		b = s.create(account, keys, sealed.Sealed)
	}
	if b.owner != keys.OwnerPublicKey() {
		return nil, fmt.Errorf("bunkerstub: the Bunker was created with another owner key: %w", bunker.ErrKeyMismatch)
	}
	// Only a session unlocks the volume, so only it checks the workspace
	// key, as a real Bunker's does.
	if op == "Connect" && b.workspace != sha256.Sum256(keys.Workspace[:]) {
		return nil, fmt.Errorf("bunkerstub: the workspace key does not unlock the Bunker: %w", bunker.ErrUnavailable)
	}
	if b.status != bunker.StatusRunning && b.status != bunker.StatusStarting {
		b.starts++
	}
	b.status = bunker.StatusRunning
	if s.condition == Starting {
		b.status = bunker.StatusStarting
	}
	b.renewals++
	return b, nil
}

func (s *Stub) Ensure(ctx context.Context, caller bunker.Caller, keys *bunker.Keys, sealed bunker.SealedKeys) (bunker.Status, []byte, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.record(Call{Op: "Ensure", Account: caller.AccountID()})
	if err := ctx.Err(); err != nil {
		return "", nil, err
	}
	b, err := s.start("Ensure", caller, keys, sealed)
	if err != nil {
		return "", nil, err
	}
	return b.status, slices.Clone(b.sealed), nil
}

func (s *Stub) Connect(ctx context.Context, caller bunker.Caller, keys *bunker.Keys, sealed bunker.SealedKeys) (bunker.Session, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	account := caller.AccountID()
	s.record(Call{Op: "Connect", Account: account})
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	b, err := s.start("Connect", caller, keys, sealed)
	if err != nil {
		return nil, err
	}
	if b.status != bunker.StatusRunning {
		return nil, bunker.ErrStarting
	}
	return &session{stub: s, account: account, generation: b.generation}, nil
}

func (s *Stub) Exists(ctx context.Context, caller bunker.Caller) (bool, error) {
	record, err := s.StoredKeys(ctx, caller)
	return record != nil, err
}

func (s *Stub) StoredKeys(ctx context.Context, caller bunker.Caller) (*bunker.KeyRecord, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	account := caller.AccountID()
	s.record(Call{Op: "Exists", Account: account})
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	if s.condition == Unavailable {
		return nil, bunker.ErrUnavailable
	}
	if b := s.bunkers[account]; b != nil {
		return &bunker.KeyRecord{Sealed: slices.Clone(b.sealed)}, nil
	}
	return nil, nil
}

func (s *Stub) Decommission(ctx context.Context, caller bunker.Caller) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	account := caller.AccountID()
	s.record(Call{Op: "Decommission", Account: account})
	if err := ctx.Err(); err != nil {
		return err
	}
	if s.condition == Unavailable {
		return bunker.ErrUnavailable
	}
	delete(s.bunkers, account)
	return nil
}

func (s *Stub) Renew(ctx context.Context, caller bunker.Caller) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	account := caller.AccountID()
	s.record(Call{Op: "Renew", Account: account})
	if err := ctx.Err(); err != nil {
		return err
	}
	b := s.bunkers[account]
	switch {
	case s.condition == Unavailable:
		return bunker.ErrUnavailable
	case b == nil:
		return fmt.Errorf("bunkerstub: the account has no Bunker: %w", bunker.ErrUnavailable)
	case b.status == bunker.StatusStopped:
		return fmt.Errorf("bunkerstub: the Bunker stopped: %w", bunker.ErrUnavailable)
	}
	b.renewals++
	return nil
}

// session is a connection to one account's Bunker, which ends when the
// Bunker stops.
type session struct {
	stub       *Stub
	account    string
	generation int
	closed     bool
}

var errClosed = errors.New("bunkerstub: the session is closed")

// open is the session's Bunker once the call is recorded and may go ahead;
// stub.mu is held.
func (x *session) open(ctx context.Context, c Call) (*fakeBunker, error) {
	s := x.stub
	c.Account = x.account
	s.record(c)
	if x.closed {
		return nil, errClosed
	}
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	b := s.bunkers[x.account]
	if s.condition == Unavailable || b == nil || b.generation != x.generation {
		return nil, bunker.ErrUnavailable
	}
	return b, nil
}

// chat is a chat's directory, which must have been made.
func chat(b *fakeBunker, chatID string) (map[string][]byte, error) {
	if err := bunker.CheckChatID(chatID); err != nil {
		return nil, err
	}
	files := b.chats[chatID]
	if files == nil {
		return nil, fmt.Errorf("bunkerstub: chat %s has no directory: %w", chatID, fs.ErrNotExist)
	}
	return files, nil
}

func (x *session) CreateChat(ctx context.Context, chatID string) error {
	x.stub.mu.Lock()
	defer x.stub.mu.Unlock()
	b, err := x.open(ctx, Call{Op: "CreateChat", ChatID: chatID})
	if err != nil {
		return err
	}
	if err := bunker.CheckChatID(chatID); err != nil {
		return err
	}
	if b.chats[chatID] == nil {
		b.chats[chatID] = map[string][]byte{}
	}
	return nil
}

func (x *session) DeleteChat(ctx context.Context, chatID string) error {
	x.stub.mu.Lock()
	defer x.stub.mu.Unlock()
	b, err := x.open(ctx, Call{Op: "DeleteChat", ChatID: chatID})
	if err != nil {
		return err
	}
	if err := bunker.CheckChatID(chatID); err != nil {
		return err
	}
	delete(b.chats, chatID)
	delete(b.projects, chatID)
	delete(b.sources, chatID)
	return nil
}

func (x *session) DeleteAllChats(ctx context.Context) error {
	x.stub.mu.Lock()
	defer x.stub.mu.Unlock()
	b, err := x.open(ctx, Call{Op: "DeleteAllChats"})
	if err != nil {
		return err
	}
	clear(b.chats)
	clear(b.projects)
	clear(b.sources)
	return nil
}

func checkInputMounts(b *fakeBunker, chatID string, mounts []bunker.ReadOnlyMount) error {
	if len(mounts) == 0 {
		return nil
	}
	mounted := make(map[string]bool, len(mounts))
	for _, m := range mounts {
		if _, pathErr := bunker.ProjectInputPath(m.CacheKey, m.VersionKey, m.SourceName); pathErr != nil {
			return pathErr
		}
		dst, dstErr := m.Destination(chatID)
		if dstErr != nil {
			return dstErr
		}
		if mounted[dst] {
			return fmt.Errorf("bunkerstub: duplicate mount %q", m.MountName)
		}
		if _, ok := b.projects[m.CacheKey][m.VersionKey][m.SourceName]; !ok {
			return fmt.Errorf("bunkerstub: missing input mount %s/%s/%s: %w", m.CacheKey, m.VersionKey, m.SourceName, fs.ErrNotExist)
		}
		mounted[dst] = true
	}
	return nil
}

func (x *session) RunCommand(ctx context.Context, chatID, script string, mounts ...bunker.ReadOnlyMount) (bunker.Result, error) {
	x.stub.mu.Lock()
	b, err := x.open(ctx, Call{Op: "RunCommand", ChatID: chatID, Script: script, Mounts: slices.Clone(mounts)})
	if err == nil {
		_, err = chat(b, chatID)
	}
	if err == nil {
		err = checkInputMounts(b, chatID, mounts)
	}
	answer := x.stub.Answer
	x.stub.mu.Unlock()
	if err != nil {
		return bunker.Result{}, err
	}
	if answer == nil {
		return bunker.Result{Stdout: []byte{}, Stderr: []byte{}}, nil
	}
	result, err := answer(ctx, Command{Account: x.account, ChatID: chatID, Script: script})
	// A Bunker that stopped while the command ran lost it partway, as a
	// real one's connection does.
	x.stub.mu.Lock()
	defer x.stub.mu.Unlock()
	if b := x.stub.bunkers[x.account]; err == nil && (b == nil || b.generation != x.generation) {
		return bunker.Result{}, fmt.Errorf("bunkerstub: the Bunker stopped while the command ran: %w: %w", bunker.ErrUnavailable, bunker.ErrInterrupted)
	}
	return result, err
}

func (x *session) RunSubtaskCommand(ctx context.Context, chatID, subtaskID, script string, mounts ...bunker.ReadOnlyMount) (bunker.Result, error) {
	if err := bunker.CheckSubtaskID(subtaskID); err != nil {
		return bunker.Result{}, err
	}
	x.stub.mu.Lock()
	b, err := x.open(ctx, Call{Op: "RunSubtaskCommand", ChatID: chatID, Path: subtaskID, Script: script, Mounts: slices.Clone(mounts)})
	if err == nil {
		_, err = chat(b, chatID)
	}
	if err == nil {
		err = checkInputMounts(b, chatID, mounts)
	}
	answer := x.stub.Answer
	x.stub.mu.Unlock()
	if err != nil {
		return bunker.Result{}, err
	}
	if answer == nil {
		return bunker.Result{Stdout: []byte{}, Stderr: []byte{}}, nil
	}
	result, err := answer(ctx, Command{Account: x.account, ChatID: chatID, SubtaskID: subtaskID, Script: script})
	x.stub.mu.Lock()
	defer x.stub.mu.Unlock()
	if b := x.stub.bunkers[x.account]; err == nil && (b == nil || b.generation != x.generation) {
		return bunker.Result{}, fmt.Errorf("bunkerstub: the Bunker stopped while the command ran: %w: %w", bunker.ErrUnavailable, bunker.ErrInterrupted)
	}
	return result, err
}

func (x *session) PutSubtaskFile(ctx context.Context, chatID, subtaskID, name string, r io.Reader) error {
	if _, err := bunker.SubtaskFilePath(chatID, subtaskID, name); err != nil {
		return err
	}
	clean, _ := bunker.CleanPath(name)
	rel := "subtasks/" + subtaskID + "/" + clean
	data, readErr := io.ReadAll(r)
	x.stub.mu.Lock()
	defer x.stub.mu.Unlock()
	b, err := x.open(ctx, Call{Op: "PutSubtaskFile", ChatID: chatID, Path: rel})
	if err != nil {
		return err
	}
	if readErr != nil {
		return readErr
	}
	files, err := chat(b, chatID)
	if err != nil {
		return err
	}
	files[rel] = data
	return nil
}

func (x *session) PutFile(ctx context.Context, chatID, name string, r io.Reader) error {
	clean, err := bunker.CleanPath(name)
	if err == nil && strings.Contains(clean, "/") {
		err = fmt.Errorf("bunkerstub: PutFile writes only at the top of the chat's directory: %q", name)
	}
	if err != nil {
		x.stub.mu.Lock()
		x.stub.record(Call{Op: "PutFile", Account: x.account, ChatID: chatID, Path: name})
		x.stub.mu.Unlock()
		return err
	}
	// The file is read before the lock is taken, as a transfer is.
	data, readErr := io.ReadAll(r)
	x.stub.mu.Lock()
	defer x.stub.mu.Unlock()
	b, err := x.open(ctx, Call{Op: "PutFile", ChatID: chatID, Path: name})
	if err != nil {
		return err
	}
	if readErr != nil {
		return readErr
	}
	files, err := chat(b, chatID)
	if err != nil {
		return err
	}
	files[clean] = data
	return nil
}

func (x *session) GetFile(ctx context.Context, chatID, path string) (io.ReadCloser, error) {
	x.stub.mu.Lock()
	defer x.stub.mu.Unlock()
	b, err := x.open(ctx, Call{Op: "GetFile", ChatID: chatID, Path: path})
	if err != nil {
		return nil, err
	}
	clean, err := bunker.CleanPath(path)
	if err != nil {
		return nil, err
	}
	files, err := chat(b, chatID)
	if err != nil {
		return nil, err
	}
	data, ok := files[clean]
	if !ok {
		// A path some file is below is a directory.
		for name := range files {
			if strings.HasPrefix(name, clean+"/") {
				return nil, fmt.Errorf("bunkerstub: %s is a directory: %w", clean, bunker.ErrNotFile)
			}
		}
		return nil, fmt.Errorf("bunkerstub: %s: %w", clean, fs.ErrNotExist)
	}
	return io.NopCloser(bytes.NewReader(slices.Clone(data))), nil
}

func (x *session) Files(ctx context.Context, chatID string) (map[string]int64, error) {
	x.stub.mu.Lock()
	defer x.stub.mu.Unlock()
	b, err := x.open(ctx, Call{Op: "Files", ChatID: chatID})
	if err != nil {
		return nil, err
	}
	files, err := chat(b, chatID)
	if err != nil {
		return nil, err
	}
	listed := map[string]int64{}
	for name, data := range files {
		if top, _, nested := strings.Cut(name, "/"); nested {
			listed[top] = -1
		} else {
			listed[name] = int64(len(data))
		}
	}
	return listed, nil
}

func (x *session) ProjectFiles(ctx context.Context, projectKey string, versions ...string) (map[string]map[string]int64, error) {
	x.stub.mu.Lock()
	defer x.stub.mu.Unlock()
	b, err := x.open(ctx, Call{Op: "ProjectFiles", Path: projectKey})
	if err != nil {
		return nil, err
	}
	if _, err := bunker.InputDir(projectKey); err != nil {
		return nil, err
	}
	for _, version := range versions {
		if err := bunker.CheckCacheKey(version); err != nil {
			return nil, err
		}
	}
	out := map[string]map[string]int64{}
	for ver, files := range b.projects[projectKey] {
		if len(versions) != 0 && !slices.Contains(versions, ver) {
			continue
		}
		byName := make(map[string]int64, len(files))
		for name, data := range files {
			byName[name] = int64(len(data))
		}
		out[ver] = byName
	}
	return out, nil
}

func (x *session) PutProjectFile(ctx context.Context, projectKey, versionKey, name string, r io.Reader) error {
	if _, err := bunker.ProjectInputPath(projectKey, versionKey, name); err != nil {
		x.stub.mu.Lock()
		x.stub.record(Call{Op: "PutProjectFile", Account: x.account, Path: name})
		x.stub.mu.Unlock()
		return err
	}
	clean, _ := bunker.CleanPath(name)
	data, readErr := io.ReadAll(r)
	x.stub.mu.Lock()
	defer x.stub.mu.Unlock()
	b, err := x.open(ctx, Call{Op: "PutProjectFile", Path: projectKey + "/" + versionKey + "/" + clean})
	if err != nil {
		return err
	}
	if readErr != nil {
		return readErr
	}
	if b.projects[projectKey] == nil {
		b.projects[projectKey] = map[string]map[string][]byte{}
	}
	if b.projects[projectKey][versionKey] == nil {
		b.projects[projectKey][versionKey] = map[string][]byte{}
	}
	b.projects[projectKey][versionKey][clean] = data
	return nil
}

func (x *session) GetProjectFile(ctx context.Context, projectKey, versionKey, name string) (io.ReadCloser, error) {
	if _, err := bunker.ProjectInputPath(projectKey, versionKey, name); err != nil {
		return nil, err
	}
	clean, _ := bunker.CleanPath(name)
	x.stub.mu.Lock()
	defer x.stub.mu.Unlock()
	b, err := x.open(ctx, Call{Op: "GetProjectFile", Path: projectKey + "/" + versionKey + "/" + clean})
	if err != nil {
		return nil, err
	}
	data, ok := b.projects[projectKey][versionKey][clean]
	if !ok {
		return nil, fs.ErrNotExist
	}
	return io.NopCloser(bytes.NewReader(slices.Clone(data))), nil
}

func (x *session) PruneProjectVersions(ctx context.Context, projectKey string, keep map[string]bool) error {
	x.stub.mu.Lock()
	defer x.stub.mu.Unlock()
	b, err := x.open(ctx, Call{Op: "PruneProjectVersions", Path: projectKey})
	if err != nil {
		return err
	}
	if _, err := bunker.InputDir(projectKey); err != nil {
		return err
	}
	for ver := range keep {
		if err := bunker.CheckCacheKey(ver); err != nil {
			return err
		}
	}
	if len(keep) == 0 {
		delete(b.projects, projectKey)
		return nil
	}
	for ver := range b.projects[projectKey] {
		if !keep[ver] {
			delete(b.projects[projectKey], ver)
		}
	}
	return nil
}

func (x *session) ResearchSources(ctx context.Context, chatID string) (map[string]int64, error) {
	x.stub.mu.Lock()
	defer x.stub.mu.Unlock()
	b, err := x.open(ctx, Call{Op: "ResearchSources", ChatID: chatID})
	if err != nil {
		return nil, err
	}
	if err := bunker.CheckChatID(chatID); err != nil {
		return nil, err
	}
	out := make(map[string]int64, len(b.sources[chatID]))
	for name, data := range b.sources[chatID] {
		out[name] = int64(len(data))
	}
	return out, nil
}

func (x *session) PutResearchSource(ctx context.Context, chatID, name string, r io.Reader) error {
	if _, err := bunker.ResearchSourcePath(chatID, name); err != nil {
		x.stub.mu.Lock()
		x.stub.record(Call{Op: "PutResearchSource", Account: x.account, ChatID: chatID, Path: name})
		x.stub.mu.Unlock()
		return err
	}
	clean, _ := bunker.CleanPath(name)
	data, readErr := io.ReadAll(r)
	x.stub.mu.Lock()
	defer x.stub.mu.Unlock()
	b, err := x.open(ctx, Call{Op: "PutResearchSource", ChatID: chatID, Path: clean})
	if err != nil {
		return err
	}
	if readErr != nil {
		return readErr
	}
	if b.sources[chatID] == nil {
		b.sources[chatID] = map[string][]byte{}
	}
	b.sources[chatID][clean] = data
	return nil
}

func (x *session) GetResearchSource(ctx context.Context, chatID, name string) (io.ReadCloser, error) {
	if _, err := bunker.ResearchSourcePath(chatID, name); err != nil {
		return nil, err
	}
	clean, _ := bunker.CleanPath(name)
	x.stub.mu.Lock()
	defer x.stub.mu.Unlock()
	b, err := x.open(ctx, Call{Op: "GetResearchSource", ChatID: chatID, Path: clean})
	if err != nil {
		return nil, err
	}
	data, ok := b.sources[chatID][clean]
	if !ok {
		return nil, fs.ErrNotExist
	}
	return io.NopCloser(bytes.NewReader(slices.Clone(data))), nil
}

// The attestation every stub session reports.
var (
	ConfigDigest = strings.Repeat("5d", 32)
	Release      = "v0.1.61"
	VerifiedAt   = time.Date(2026, 12, 17, 12, 0, 0, 0, time.UTC)
)

func (x *session) Attestation() bunker.Attestation {
	return bunker.Attestation{ConfigDigest: ConfigDigest, Release: Release, VerifiedAt: VerifiedAt}
}

func (x *session) Close() error {
	x.stub.mu.Lock()
	defer x.stub.mu.Unlock()
	x.stub.record(Call{Op: "Close", Account: x.account})
	x.closed = true
	return nil
}
