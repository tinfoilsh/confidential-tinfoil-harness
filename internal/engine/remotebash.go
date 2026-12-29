package engine

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"log/slog"
	"strings"
	"time"

	"github.com/tinfoilsh/confidential-tinfoil-harness/internal/api"
	"github.com/tinfoilsh/confidential-tinfoil-harness/internal/bunker"
	"github.com/tinfoilsh/confidential-tinfoil-harness/internal/domain"
	"github.com/tinfoilsh/confidential-tinfoil-harness/internal/store"
)

// A reply that reaches the caller's Bunker runs commands in the chat's
// directory there with remote_bash. The model reads what a command printed
// and its exit code; the client shows the call's summary and whether it
// ran, and the chat keeps the script and the result, as later turns read
// them again.

const remoteBashTool = domain.RemoteBashTool

const bunkerInstructions = `Use remote_bash for work on files. Keep commands, code, intermediate output and debugging in the Bunker. Give each step a short, plain-language summary. Do not write progress updates or play-by-play narration in chat between tool calls; each call's summary shows progress, so write your chat reply once the work and exports are done. In chat, explain the result and any important limitations. Include code or detailed steps when the user asks for them.

Scope the work to the user's requested outcome. Before using tools, identify what is required, what is optional, and how to tell when the result is ready. Estimate the time and steps needed, then take the simplest reliable path. For straightforward work, check the result and deliver it promptly. Take more time when the task's complexity, risks, or evidence justify it. Each additional step should resolve a concrete need. Avoid repeating checks or polishing a result that already meets the request. When the user steers you, update the scope and build on the work already done.

When the user requests a file, create it, verify the result, then call bunker_export for each requested deliverable before finishing your reply. Check that each export returned an attachmentId. A working path or a successful command alone does not deliver a file. If an export fails, fix the problem if possible or tell the user which files could not be attached. Never claim a file is attached without a successful export. Keep drafts, scratch files and unrelated inputs private.

When the user asks what you can do or what the Bunker is for, say that you can write code and run it on their private files, and tailor a few concrete examples rather than reciting a fixed list—such as running a retirement simulation on their own savings and spending, backtesting a private trading strategy on historical price data, scanning a raw DNA file for specific genetic variants, building a churn model from customer records, or reproducing and fixing a bug in unreleased code.`

const bunkerArtifactInstruction = "Exported files are attached for download and are not rendered as live previews. For a self-contained HTML page, interactive app, SVG picture, or Mermaid diagram that the user will view or run in chat, use " + domain.ArtifactWidget + " instead of (or in addition to, if they also asked for a downloadable file) " + bunkerExportTool + "."

var remoteBashDeclaration = api.Raw(api.Object{"type": "function", "function": api.Object{
	"name": remoteBashTool,
	"description": "Run a bash script in this chat's private working directory in a Tinfoil Bunker, a private computer for this chat, which keeps its working files. " +
		"Request uploads with chatFiles and project documents with projectFiles on each call. Use their read-only paths under " + bunker.SandboxUploadsDir + " and " + bunker.SandboxProjectDir + " respectively. Files a script writes in the working directory are kept for later calls in this chat. " +
		"To give the user a file you made, write it here and call bunker_export. " +
		"Each call runs in a fresh sandbox: background processes do not outlive the call, and nothing outside the directory is kept. " +
		"There is no network access and no sudo, so nothing can be installed; check that a program is there with command -v before relying on it. " +
		"Many libraries for Python, R, Julia, Haskell, Ruby, Perl, Lua and Node, and many Rust crates and Go modules, are preinstalled, so import them or add them as dependencies directly. " +
		"Start a Go module that has several dependencies from copies of go.mod and go.sum in $SANDBOX_GO_MOD. " +
		"For JavaScript import rather than require, first run this, which keeps packages already there: mkdir -p node_modules && ln -sf ${SANDBOX_NODE_MODULES:?}/* $SANDBOX_NODE_MODULES/.bin node_modules/ || true. " +
		"A call that runs longer than 5 minutes is stopped. " +
		"The result is JSON with the script's exitCode, stdout and stderr, and truncated when output was cut.",
	"parameters": api.Object{"type": "object", "properties": api.Object{
		"script":       api.Object{"type": "string", "description": "The bash script to run. It starts in the chat's directory."},
		"projectFiles": projectFilesArgument,
		"chatFiles":    chatFilesArgument,
		"summary":      api.Object{"type": "string", "description": "What the script does, in a few plain words for the user, shown while it runs, such as \"Counting the rows in sales.csv\". No code, commands or options."},
	}, "required": []string{"script", "summary"}},
}})

// remoteBashOutput is what the model reads of a command that ran, and what
// its client is sent: RemoteBashResult in the protocol.
type remoteBashOutput struct {
	ExitCode  int    `json:"exitCode"`
	Stdout    string `json:"stdout"`
	Stderr    string `json:"stderr"`
	Truncated bool   `json:"truncated"`
	// NotCopied names the chat's files the run could not copy into the
	// working directory, once, on the first result after it tried.
	NotCopied []string `json:"notCopied,omitempty"`
}

// bunkerToolFailure is what the model reads of a Bunker tool's call that
// did not run, or did not finish, and what its client is sent:
// BunkerToolFailure in the protocol. Code names a Bunker that is starting,
// could not be reached, or refused the turn's Bunker keys, as the errors of
// the same name do, a call the user stopped by stopping the reply, or a
// command whose connection was lost while it ran, when that is why; it is
// absent otherwise.
type bunkerToolFailure struct {
	Error string `json:"error"`
	Code  string `json:"code,omitempty"`
}

const (
	missingScript  = "remote_bash needs a script: call it again with the bash script to run."
	missingSummary = "remote_bash needs a summary: call it again with a few plain words for the user saying what the script does, with no code."
	bunkerStarting = "The Tinfoil Bunker is still starting, so the call did not run. Call %s again once; if it is still starting, tell the user the Tinfoil Bunker is starting and to try again in a minute."
	bunkerDown     = "The Tinfoil Bunker could not be reached and the call did not run. Call %s again once; if it fails again, tell the user the Tinfoil Bunker is unavailable."
	commandStopped = "The call was stopped because the reply was stopped."
	commandTimeout = "The command ran longer than %s and was stopped. Run something quicker, or split the work into shorter commands."
	commandCut     = "The connection to the Tinfoil Bunker was lost while the command ran, so it may have partly run. Check what it changed before running it again."
	bunkerKeysOff  = "The stored keys do not open the Tinfoil Bunker, so the call did not run. Do not call remote_bash or bunker_export again in this reply; tell the user the Tinfoil Bunker could not be opened."
	bunkerFailed   = "The call to the Tinfoil Bunker failed and did not run. Call %s again once; if it fails again, tell the user it did not work."
)

// The codes of a call the user stopped, and of a command that may have
// partly run, which a client tells apart from a Bunker that failed.
const (
	callStopped     = "BUNKER_CALL_STOPPED"
	callInterrupted = "BUNKER_CALL_INTERRUPTED"
)

// errCommandTimeout is the cause of a command's context once its time ran
// out.
var errCommandTimeout = errors.New("remote_bash: the command ran out of time")

// callRemoteBash runs a remote_bash call. A call that cannot run, or does
// not finish, answers why, which the model can act on, and leaves the run
// going, as a tool that fails does.
func callRemoteBash(ctx context.Context, out *Stream, b *runBunker, call ToolCall) json.RawMessage {
	var args bashArguments
	parseErr := json.Unmarshal([]byte(domain.HistoryArgs(call.Args)), &args)
	var result []byte
	switch {
	case parseErr != nil:
		result = encodeCompact(bunkerToolFailure{Error: errInputArguments.Error()})
	case strings.TrimSpace(args.Script) == "":
		result = encodeCompact(bunkerToolFailure{Error: missingScript})
	case strings.TrimSpace(args.Summary) == "":
		result = encodeCompact(bunkerToolFailure{Error: missingSummary})
	default:
		ran, err := b.run(ctx, args)
		if err != nil {
			result = encodeCompact(b.failure(ctx, err, remoteBashTool))
		} else {
			result = remoteBashResult(ran, b.takeNotCopied())
		}
	}
	return answerBunkerCall(out, call, result, b.metadata(nil))
}

// answerBunkerCall sends a Bunker tool call's result to the client, with
// metadata the model does not read, and answers it to the model.
func answerBunkerCall(out *Stream, call ToolCall, result []byte, metadata json.RawMessage) json.RawMessage {
	out.emit(domain.ToolCallResult{MessageID: "msg_" + api.Token(), ToolCallID: call.ID, Role: "tool", Content: result, Metadata: metadata})
	return answered(call.ID, clip(string(result), MaxToolOutput))
}

// inWords is a duration as the model reads it, such as "5 minutes".
func inWords(d time.Duration) string {
	plural := func(n time.Duration, unit string) string {
		if n == 1 {
			return "1 " + unit
		}
		return fmt.Sprintf("%d %ss", n, unit)
	}
	switch {
	case d >= time.Minute && d%time.Minute == 0:
		return plural(d/time.Minute, "minute")
	case d >= time.Second && d%time.Second == 0:
		return plural(d/time.Second, "second")
	}
	return d.String()
}

// failure is what a Bunker tool's call that did not run, or did not
// finish, answers.
func (b *runBunker) failure(ctx context.Context, err error, tool string) bunkerToolFailure {
	for _, reason := range []error{errProjectSelection, errUploadSelection, errInputSize, errInputLimit, errProjectRead, errUploadRead} {
		if errors.Is(err, reason) {
			return bunkerToolFailure{Error: reason.Error()}
		}
	}
	if errors.Is(err, store.ErrDocumentChanged) {
		return bunkerToolFailure{Error: "The project document changed during this turn. Start a new turn to read the current version."}
	}
	switch code := api.AsError(err).Code; {
	case ctx.Err() != nil:
		return bunkerToolFailure{Error: commandStopped, Code: callStopped}
	case errors.Is(err, errCommandTimeout):
		return bunkerToolFailure{Error: fmt.Sprintf(commandTimeout, inWords(b.timeout))}
	case errors.Is(err, bunker.ErrInterrupted):
		return bunkerToolFailure{Error: commandCut, Code: callInterrupted}
	case code == bunker.ErrStarting.Code:
		return bunkerToolFailure{Error: fmt.Sprintf(bunkerStarting, tool), Code: code}
	case code == bunker.ErrUnavailable.Code:
		slog.Warn("the Bunker could not be reached", "tool", tool, "error", err)
		return bunkerToolFailure{Error: fmt.Sprintf(bunkerDown, tool), Code: code}
	case code == bunker.ErrKeyMismatch.Code:
		return bunkerToolFailure{Error: bunkerKeysOff, Code: code}
	default:
		slog.Warn("a Bunker tool call could not run", "tool", tool, "error", err)
		return bunkerToolFailure{Error: fmt.Sprintf(bunkerFailed, tool)}
	}
}

// run runs script in the chat's directory, for as long as the run's
// timeout allows.
func (b *runBunker) run(ctx context.Context, args bashArguments) (bunker.Result, error) {
	var result bunker.Result
	err := b.use(ctx, func(session bunker.Session) error {
		mounts, err := b.inputMounts(ctx, session, args)
		if err != nil {
			return err
		}
		commandCtx, cancel := context.WithTimeoutCause(ctx, b.timeout, errCommandTimeout)
		defer cancel()
		result, err = session.RunCommand(commandCtx, b.chatID, args.Script, mounts...)
		b.observeCommand(result, err)
		if err != nil && ctx.Err() == nil && errors.Is(context.Cause(commandCtx), errCommandTimeout) {
			return errCommandTimeout
		}
		return err
	})
	return result, err
}

func (b *runBunker) observeCommand(result bunker.Result, err error) {
	if err == nil && result.ExitCode == 0 {
		b.firstCommand.Do(func() { b.metrics.BunkerFirstCommand(b.admittedAt) })
	}
}

// remoteBashResult is a command's result as the model reads it, within
// MaxToolOutput: output past it is cut from the middle of stdout and
// stderr, each keeping its start and end, with a note of how much was cut
// (bunker.CutMiddle, which also cuts what RunCommand returns). Stderr keeps
// at least a quarter of the room it needs.
func remoteBashResult(r bunker.Result, notCopied []string) []byte {
	shown := remoteBashOutput{ExitCode: r.ExitCode, Stdout: string(r.Stdout), Stderr: string(r.Stderr), Truncated: r.Truncated, NotCopied: notCopied}
	encoded := encodeCompact(shown)
	budget := len(r.Stdout) + len(r.Stderr)
	for len(encoded) > MaxToolOutput && budget > 0 {
		budget = int(int64(budget) * MaxToolOutput / int64(len(encoded)) * 9 / 10)
		errRoom := min(len(r.Stderr), max(budget/4, budget-len(r.Stdout)))
		shown.Stdout, shown.Stderr, shown.Truncated = bunker.CutMiddle(r.Stdout, budget-errRoom), bunker.CutMiddle(r.Stderr, errRoom), true
		encoded = encodeCompact(shown)
	}
	return encoded
}

// encodeCompact is v as JSON, without escaping the HTML characters a
// command's output is full of.
func encodeCompact(v any) []byte {
	var buf bytes.Buffer
	encoder := json.NewEncoder(&buf)
	encoder.SetEscapeHTML(false)
	_ = encoder.Encode(v)
	return bytes.TrimSuffix(buf.Bytes(), []byte("\n"))
}
