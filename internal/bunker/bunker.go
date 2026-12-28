// Package bunker reaches a chat account's Bunker: the confidential VM that
// holds its chats' files and runs the commands a reply's remote_bash calls
// send. One Bunker serves each chat account, a user's own or one workspace
// seat's, and holds each chat's files under its own directory.
//
// The harness opens a Bunker with keys it generates and seals under the
// chat account's content key. Only the sealed record persists.
package bunker

import (
	"context"
	"errors"
	"io"
	"time"

	"github.com/tinfoilsh/confidential-tinfoil-harness/internal/api"
	"github.com/tinfoilsh/confidential-tinfoil-harness/internal/auth"
	"github.com/tinfoilsh/confidential-tinfoil-harness/internal/controlplane"
)

// Status is where a Bunker is in its life, as the control plane reports
// it. A Bunker the control plane reports stopping is reported starting: it
// will start again once it has stopped.
type Status string

const (
	StatusStarting Status = "starting"
	StatusRunning  Status = "running"
	StatusStopped  Status = "stopped"
	StatusFailed   Status = "failed"
)

// SealedKeys are a chat account's Bunker keys sealed under its content key
// (store.Store.SealBunkerKeys), which the control plane keeps on the row of
// the account's Bunker: stored when ensure creates the row, and returned by
// ensure and status, so the account's clients read back the keys its
// Bunker was created with. KeyID is the id of the content key they are
// sealed under.
type SealedKeys struct {
	Sealed []byte
	KeyID  string
}

// CommandTimeout bounds one command: the engine ends a command at it, and
// the sandbox's own timeout ends it a little later should the harness not
// (sandboxGrace).
const CommandTimeout = 5 * time.Minute

// Result is what a command run in a chat's sandbox returned. Stdout and
// Stderr are each capped at MaxOutput, keeping their start and end around
// a cut marker (CutMiddle); Truncated is set when either was cut.
type Result struct {
	ExitCode  int
	Stdout    []byte
	Stderr    []byte
	Truncated bool
}

// Caller is who a Bunker call acts for: the user, in the workspace their
// request names, as the control plane's other calls name them, with the chat
// token they hold, which the control plane's Bunker routes also require.
// ChatToken is asked for the token as each call goes out, so a run's calls
// carry the token its access keeps current (auth.Access.Key); a request's
// calls carry the one it was sent with (HeldToken).
type Caller struct {
	Account   controlplane.Caller
	ChatToken func(ctx context.Context) (auth.Secret, error)
}

// HeldToken is a request's chat token, as a Caller asks for it.
func HeldToken(token auth.Secret) func(context.Context) (auth.Secret, error) {
	return func(context.Context) (auth.Secret, error) { return token, nil }
}

// AccountID is the chat account whose Bunker the caller reaches.
func (c Caller) AccountID() string {
	return auth.ChatWorkspaceAccountID(c.Account.UserID, c.Account.OrgID)
}

type KeyRecord struct {
	Sealed          []byte
	DeferredCleanup bool
}

// Client reaches one chat account's Bunker at a time. Every call names the
// account by its Caller; the keys are the caller's, which the call uses and
// does not keep.
type Client interface {
	// Ensure creates or starts the Bunker and renews its lease, without
	// waiting for it to be ready. A Bunker it creates keeps sealed; it
	// returns the Bunker's status and the sealed keys the Bunker keeps, or
	// none while the Bunker is stopping, since one a start fresh is tearing
	// down keeps keys that are no longer the account's.
	Ensure(ctx context.Context, caller Caller, keys *Keys, sealed SealedKeys) (Status, []byte, error)
	// Connect returns a session on a ready, attested, unlocked Bunker,
	// starting it, as Ensure does, and waiting if needed, over a connection
	// of its own, which closes with the session. It renews the lease.
	Connect(ctx context.Context, caller Caller, keys *Keys, sealed SealedKeys) (Session, error)
	// Renew extends the lease while work is in flight.
	Renew(ctx context.Context, caller Caller) error
	// Exists reports whether the account has a Bunker, without creating
	// or starting one, so a delete reaches only a Bunker that is there.
	Exists(ctx context.Context, caller Caller) (bool, error)
	// StoredKeys reads the sealed record without starting the Bunker. Only
	// a missing Bunker permits generation of a new pair.
	StoredKeys(ctx context.Context, caller Caller) (*KeyRecord, error)
	// Decommission marks the account's Bunker and its workspace volume for
	// deletion without starting compute.
	Decommission(ctx context.Context, caller Caller) error
}

// ReadOnlyMount binds one staged project file read-only at
// SandboxProjectDir/MountName inside a chat's sandbox.
// It also binds cached chat uploads at SandboxUploadsDir/MountName.
// CacheKey is the project hash for project files or the current chat's ID
// for uploads; Destination rejects uploads belonging to another chat.
type ReadOnlyMount struct {
	CacheKey   string
	VersionKey string
	SourceName string
	MountName  string
}

// Session is a connection to a ready Bunker. Chat ids are checked with
// CheckChatID, and names and paths with CleanPath, before they reach the
// Bunker.
type Session interface {
	// CreateChat makes the chat's directory; it is idempotent. Every call
	// on a chat's directory follows a CreateChat on the same session.
	CreateChat(ctx context.Context, chatID string) error
	// DeleteChat removes the chat's directory and everything in it; a
	// chat without one is left as it is.
	DeleteChat(ctx context.Context, chatID string) error
	// DeleteAllChats removes every chat's directory and cached project inputs.
	DeleteAllChats(ctx context.Context) error
	// RunCommand runs script in the chat's sandbox until ctx ends, with any
	// mounts bound read-only under SandboxProjectDir. A connection lost once
	// the command may have started fails with an error wrapping both
	// ErrUnavailable and ErrInterrupted: the script may have partly run, so it
	// must not be run again unasked.
	RunCommand(ctx context.Context, chatID, script string, mounts ...ReadOnlyMount) (Result, error)
	// RunSubtaskCommand runs script in an isolated subtask sandbox where only
	// subtasks/<subtaskID> is writable and the parent chat directory, research
	// sources, and project mounts are read-only.
	RunSubtaskCommand(ctx context.Context, chatID, subtaskID, script string, mounts ...ReadOnlyMount) (Result, error)
	// PutSubtaskFile writes one plain file inside subtasks/<subtaskID>/.
	PutSubtaskFile(ctx context.Context, chatID, subtaskID, name string, r io.Reader) error
	// PutFile writes a file at name, a plain name with no directory, at
	// the top of the chat's directory.
	PutFile(ctx context.Context, chatID, name string, r io.Reader) error
	// GetFile reads the file at path, relative to the chat's directory.
	GetFile(ctx context.Context, chatID, path string) (io.ReadCloser, error)
	// Files are the names at the top of the chat's directory, each with a
	// regular file's size, or -1 for anything else there.
	Files(ctx context.Context, chatID string) (map[string]int64, error)
	// ProjectFiles lists staged files under projectKey as versionKey -> name -> size.
	ProjectFiles(ctx context.Context, projectKey string, versions ...string) (map[string]map[string]int64, error)
	// PutProjectFile writes one staged file into projectKey/versionKey/name.
	PutProjectFile(ctx context.Context, projectKey, versionKey, name string, r io.Reader) error
	// GetProjectFile reads one staged file from projectKey/versionKey/name.
	GetProjectFile(ctx context.Context, projectKey, versionKey, name string) (io.ReadCloser, error)
	// PruneProjectVersions removes staged version directories under projectKey
	// whose names are not in keep, removing the project directory when keep is empty.
	PruneProjectVersions(ctx context.Context, projectKey string, keep map[string]bool) error
	// ResearchSources lists staged research source files for chatID by name -> size.
	ResearchSources(ctx context.Context, chatID string) (map[string]int64, error)
	// PutResearchSource writes one harness-archived research source file for chatID.
	PutResearchSource(ctx context.Context, chatID, name string, r io.Reader) error
	// GetResearchSource reads one harness-archived research source file for chatID.
	GetResearchSource(ctx context.Context, chatID, name string) (io.ReadCloser, error)
	// Attestation is what the session's connection verified of its Bunker
	// as it opened; zero for a session opened without attestation.
	Attestation() Attestation
	Close() error
}

// Attestation is what a connection verified of its Bunker: the SHA-256 of
// its configuration, lowercase hex, the sandbox release it verified that
// configuration as, and when.
type Attestation struct {
	ConfigDigest string
	Release      string
	VerifiedAt   time.Time
}

// The refusals a Bunker operation answers with. A Client returns
// ErrStarting or ErrUnavailable, or an error wrapping one, for every failure
// to reach the Bunker. They are shared values: copy one before changing it.
var (
	// ErrStarting refuses work while the Bunker is not ready; the client may
	// send the request again.
	ErrStarting = &api.Error{HTTP: 503, Code: "BUNKER_STARTING", Message: "The Tinfoil Bunker is starting; try again shortly", Action: api.ActionRetry, RetryAfter: 5}
	// ErrUnavailable refuses work when the Bunker could not be started or
	// reached.
	ErrUnavailable = api.Err(503, "BUNKER_UNAVAILABLE", "The Tinfoil Bunker could not be reached")
	// ErrInterrupted marks a command whose connection was lost after it
	// may have started.
	ErrInterrupted = errors.New("bunker: the connection was lost while the command ran")
	// ErrNotFile refuses to read a path that names something other than a
	// regular file within the chat's directory: a directory, a link leading
	// out of it, a FIFO, or a file that cannot be read. The session stays
	// sound.
	ErrNotFile = errors.New("bunker: not a regular file in the chat's directory")
	// ErrKeyMismatch refuses keys that are not the ones the account's
	// Bunker was created with.
	ErrKeyMismatch = api.Err(409, "BUNKER_KEY_MISMATCH", "The stored keys do not open the account's Tinfoil Bunker")
)
