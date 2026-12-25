package server

import (
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"net/http"
	"slices"
	"strings"
	"testing"

	"github.com/tinfoilsh/confidential-tinfoil-harness/internal/api"
	"github.com/tinfoilsh/confidential-tinfoil-harness/internal/bunker"
	"github.com/tinfoilsh/confidential-tinfoil-harness/internal/bunker/bunkerstub"
	"github.com/tinfoilsh/confidential-tinfoil-harness/internal/domain"
	"github.com/tinfoilsh/confidential-tinfoil-harness/internal/engine"
)

func publishArtifactCall(index int, id string, args api.Object) string {
	return toolCallChunk(index, id, domain.BunkerPublishArtifactTool, string(api.Raw(args)))
}

func TestBunkerPublishArtifactEmitsStandardPreviewPersistsAndRevises(t *testing.T) {
	h, _, key, stub, model := fileHarness(t)
	keptAtControlplane(h)
	h.models.Catalog.Get().EnabledWidgets = []string{domain.ArtifactWidget}

	v1HTML := "<!doctype html><html><body><h1>Q4 Revenue: $12M</h1></body></html>"
	v2HTML := "<!doctype html><html><body><h1>Q4 Revenue: $14M (Revised)</h1></body></html>"

	var stagedRead []byte
	stub.Answer = func(_ context.Context, c bunkerstub.Command) (bunker.Result, error) {
		switch c.Script {
		case "write v1":
			_ = stub.Put(c.Account, c.ChatID, "dashboard.html", []byte(v1HTML), nil)
		case "edit v2":
			for name, data := range stub.Files(c.Account, c.ChatID) {
				if strings.HasPrefix(name, "artifact-") && strings.HasSuffix(name, ".html") {
					stagedRead = slices.Clone(data)
					_ = stub.Put(c.Account, c.ChatID, name, []byte(v2HTML), nil)
				}
			}
		}
		return bunker.Result{Stdout: []byte("ok\n")}, nil
	}

	model.next(
		remoteBashCall(0, "gen", "write v1", "Building Q4 dashboard") +
			publishArtifactCall(1, "pub1", api.Object{
				"path":    "dashboard.html",
				"title":   "Q4 Dashboard",
				"kind":    "html",
				"summary": "Publishing Q4 dashboard",
			}),
	)

	in1 := bunkerTurn(key)
	in1["widgets"] = []any{domain.ArtifactWidget}
	chatID := api.Str(in1["threadId"])
	events1 := finishedRun(t, h, "/v1/threads/turn", in1)

	// Confirm bunker_publish_artifact was offered and system prompt mentions it.
	if tools := offered(model.sent()[0]); !slices.Contains(tools, domain.BunkerPublishArtifactTool) {
		t.Fatalf("expected %s offered on Bunker artifact turn, got %v", domain.BunkerPublishArtifactTool, tools)
	}
	sysPrompt := api.Str(api.Obj(api.Arr(model.sent()[0]["messages"])[0])["content"])
	if !strings.Contains(sysPrompt, domain.BunkerPublishArtifactTool) {
		t.Fatalf("expected %s in system prompt", domain.BunkerPublishArtifactTool)
	}

	// Verify event order: pub1 completes before the synthetic render_artifact_preview begins.
	pubResultIdx, previewStartIdx, previewEndIdx, previewResultIdx := -1, -1, -1, -1
	var previewID string
	var artifactID string
	for i, e := range events1 {
		switch {
		case e.Type == "TOOL_CALL_RESULT" && e.ToolCallID == "pub1":
			pubResultIdx = i
			var res struct {
				ArtifactID string `json:"artifactId"`
				Title      string `json:"title"`
				Kind       string `json:"kind"`
				Path       string `json:"path"`
				Size       int    `json:"size"`
			}
			if err := json.Unmarshal(e.Content, &res); err != nil {
				t.Fatalf("unmarshal pub1 result: %v (%s)", err, e.Content)
			}
			if !domain.IsArtifactID(res.ArtifactID) || res.Title != "Q4 Dashboard" || res.Kind != "html" || res.Path != "dashboard.html" || res.Size != len(v1HTML) {
				t.Fatalf("unexpected pub1 result: %+v", res)
			}
			artifactID = res.ArtifactID
		case e.Type == "TOOL_CALL_START" && e.ToolName == domain.ArtifactWidget:
			previewStartIdx = i
			previewID = e.ToolCallID
		case e.Type == "TOOL_CALL_END" && e.ToolCallID == previewID && previewID != "":
			previewEndIdx = i
		case e.Type == "TOOL_CALL_RESULT" && e.ToolCallID == previewID && previewID != "":
			previewResultIdx = i
			if got := api.Str(api.Obj(api.Parsed(e.Content))["artifactId"]); got != artifactID {
				t.Fatalf("preview result artifactId %q != publish result %q", got, artifactID)
			}
		}
	}
	if pubResultIdx < 0 || previewStartIdx <= pubResultIdx || previewEndIdx <= previewStartIdx || previewResultIdx <= previewEndIdx {
		t.Fatalf("invalid event order: pubResult=%d previewStart=%d previewEnd=%d previewResult=%d", pubResultIdx, previewStartIdx, previewEndIdx, previewResultIdx)
	}

	// Artifact must be persisted in the controlplane artifact store and fetchable by artifactId.
	got1 := postRoute(h, "/v1/artifacts/get", api.Object{"key": keyBase64(key), "artifactId": artifactID}, "alice")
	if got1.Code != http.StatusOK || !strings.Contains(got1.Body.String(), "Q4 Revenue: $12M") {
		t.Fatalf("get published artifact v1: HTTP %d %s", got1.Code, got1.Body.String())
	}

	// Sharing the chat must strip bunker_publish_artifact private path/result while keeping render_artifact_preview visible.
	fakeShares(t, h)
	link := postRoute(h, "/v1/threads/share", api.Object{"key": keyBase64(key), "threadId": chatID}, "alice")
	_, fragment, ok := strings.Cut(api.Str(api.Obj(api.Parsed(link.Body.Bytes()))["url"]), "#")
	if link.Code != http.StatusOK || !ok {
		t.Fatalf("share: HTTP %d %s", link.Code, link.Body.String())
	}
	opened := postRoute(h, "/v1/shares/open", api.Object{"shareId": chatID, "fragment": fragment}, "")
	if opened.Code != http.StatusOK {
		t.Fatalf("open share: HTTP %d %s", opened.Code, opened.Body.String())
	}
	var shared domain.SharedThread
	if err := json.Unmarshal(opened.Body.Bytes(), &shared); err != nil {
		t.Fatal(err)
	}
	sharedPublish, sharedPreview := 0, 0
	for _, b := range shared.Messages[1].Timeline {
		switch b.Name {
		case domain.BunkerPublishArtifactTool:
			sharedPublish++
			if len(b.Result) != 0 || len(b.Metadata) != 0 || !strings.Contains(b.Arguments, "Publishing Q4 dashboard") || strings.Contains(b.Arguments, "dashboard.html") {
				t.Fatalf("shared bunker_publish_artifact step kept private fields: %+v", b)
			}
		case domain.ArtifactWidget:
			sharedPreview++
			if !strings.Contains(b.Arguments, "Q4 Revenue: $12M") {
				t.Fatalf("shared render_artifact_preview lost artifact source: %s", b.Arguments)
			}
		}
	}
	if sharedPublish != 1 || sharedPreview != 1 {
		t.Fatalf("expected 1 shared publish and 1 shared preview block, got publish=%d preview=%d", sharedPublish, sharedPreview)
	}

	// Turn 2 after a Bunker restart (Lapse): artifact must be auto-staged in the working directory and revisable.
	stub.Lapse("alice")
	expectedStaged := fmt.Sprintf("artifact-%s-q4-dashboard.html", artifactID[:8])
	model.next(
		remoteBashCall(0, "ed", "edit v2", "Updating Q4 dashboard") +
			publishArtifactCall(1, "pub2", api.Object{
				"path":       expectedStaged,
				"title":      "Q4 Dashboard",
				"kind":       "html",
				"artifactId": artifactID,
				"summary":    "Publishing revised Q4 dashboard",
			}),
	)
	in2 := bunkerTurnOf(key, chatID)
	in2["widgets"] = []any{domain.ArtifactWidget}
	finishedRun(t, h, "/v1/threads/turn", in2)

	turn2Sent := string(api.Raw(model.sent()[len(model.sent())-2]["messages"]))
	if !strings.Contains(turn2Sent, "editable copy in the Bunker working directory as "+expectedStaged) {
		t.Fatalf("turn 2 prompt did not note staged artifact path %s:\n%s", expectedStaged, turn2Sent)
	}
	if string(stagedRead) != v1HTML {
		t.Fatalf("staged artifact bytes on turn 2 = %q, want %q", string(stagedRead), v1HTML)
	}
	got2 := postRoute(h, "/v1/artifacts/get", api.Object{"key": keyBase64(key), "artifactId": artifactID}, "alice")
	if got2.Code != http.StatusOK || !strings.Contains(got2.Body.String(), "Q4 Revenue: $14M (Revised)") {
		t.Fatalf("get revised artifact v2: HTTP %d %s", got2.Code, got2.Body.String())
	}
}

func TestBunkerStagesPreExistingAndReadArtifactsWithoutWakingPrematurely(t *testing.T) {
	h, _, key, stub, model := fileHarness(t)
	keptAtControlplane(h)
	h.models.Catalog.Get().EnabledWidgets = []string{domain.ArtifactWidget}

	svgSource := `<svg viewBox="0 0 100 100" xmlns="http://www.w3.org/2000/svg"><circle cx="50" cy="50" r="40"/></svg>`
	widgetArgs := string(api.Raw(api.Object{
		"title":  "Circle Diagram",
		"source": api.Object{"type": "svg", "svg": svgSource},
	}))

	// Chat 1 creates an SVG artifact WITHOUT Bunker (like prod web / iOS).
	model.next(toolCallChunk(0, "draw1", domain.ArtifactWidget, widgetArgs))
	in1 := sendInput(key)
	in1["widgets"] = []any{domain.ArtifactWidget}
	chat1 := api.Str(in1["threadId"])
	events1 := finishedRun(t, h, "/v1/threads/turn", in1)
	var artifactID string
	for _, e := range events1 {
		if e.Type == "TOOL_CALL_RESULT" && e.ToolCallID == "draw1" {
			artifactID = api.Str(api.Obj(api.Parsed(e.Content))["artifactId"])
		}
	}
	if !domain.IsArtifactID(artifactID) {
		t.Fatalf("missing artifactId from non-Bunker draw: %q", artifactID)
	}
	expectedName := fmt.Sprintf("artifact-%s-circle-diagram.svg", artifactID[:8])

	// Chat 2 enables Bunker and calls read_artifact ONLY (no remote_bash):
	// must NOT wake/connect the Bunker, yet must return bunkerPath to the model.
	model.next(toolCallChunk(0, "rd1", "read_artifact", string(api.Raw(api.Object{"artifactId": artifactID}))))
	in2 := bunkerTurn(key)
	in2["widgets"] = []any{domain.ArtifactWidget}
	chat2 := api.Str(in2["threadId"])
	finishedRun(t, h, "/v1/threads/turn", in2)

	if connects := len(stub.CallsOf("Connect")); connects != 0 {
		t.Fatalf("read_artifact alone woke the Bunker (%d Connect calls)", connects)
	}
	var readRes struct {
		BunkerPath string `json:"bunkerPath"`
	}
	msgs := api.Arr(model.sent()[len(model.sent())-1]["messages"])
	lastTool := api.Str(api.Obj(msgs[len(msgs)-1])["content"])
	if err := json.Unmarshal([]byte(lastTool), &readRes); err != nil || readRes.BunkerPath != expectedName {
		t.Fatalf("read_artifact on Bunker turn reported %q (parsed %+v), want bunkerPath %q", lastTool, readRes, expectedName)
	}

	// Chat 2 next turn calls read_artifact and remote_bash in the SAME turn:
	// serialized execution must stage the pending artifact before remote_bash runs.
	var seenInChat2 []byte
	stub.Answer = func(_ context.Context, c bunkerstub.Command) (bunker.Result, error) {
		seenInChat2 = slices.Clone(stub.Files(c.Account, c.ChatID)[expectedName])
		return bunker.Result{Stdout: []byte("ok\n")}, nil
	}
	model.next(
		toolCallChunk(0, "rd2", "read_artifact", string(api.Raw(api.Object{"artifactId": artifactID}))) +
			remoteBashCall(1, "check2", "cat "+expectedName, "Reading cross-chat artifact"),
	)
	in2b := bunkerTurnOf(key, chat2)
	in2b["widgets"] = []any{domain.ArtifactWidget}
	finishedRun(t, h, "/v1/threads/turn", in2b)
	if string(seenInChat2) != svgSource {
		t.Fatalf("cross-chat artifact not staged into chat 2: got %q, want %q", string(seenInChat2), svgSource)
	}

	// Chat 1 with Bunker enabled but WITHOUT render_artifact_preview widget must NOT stage prior artifacts.
	var seenWithoutWidget []byte
	stub.Answer = func(_ context.Context, c bunkerstub.Command) (bunker.Result, error) {
		seenWithoutWidget = slices.Clone(stub.Files(c.Account, c.ChatID)[expectedName])
		return bunker.Result{Stdout: []byte("ok\n")}, nil
	}
	model.next(remoteBashCall(0, "check1_no_widget", "ls", "Checking workspace without artifact widget"))
	finishedRun(t, h, "/v1/threads/turn", bunkerTurnOf(key, chat1))
	if seenWithoutWidget != nil {
		t.Fatalf("artifact was staged when render_artifact_preview widget was disabled")
	}

	// Chat 1 retroactively enables Bunker WITH render_artifact_preview: pre-existing artifact is staged automatically.
	var seenInChat1 []byte
	stub.Answer = func(_ context.Context, c bunkerstub.Command) (bunker.Result, error) {
		seenInChat1 = slices.Clone(stub.Files(c.Account, c.ChatID)[expectedName])
		return bunker.Result{Stdout: []byte("ok\n")}, nil
	}
	model.next(remoteBashCall(0, "check1", "cat "+expectedName, "Inspecting pre-existing artifact"))
	in1b := bunkerTurnOf(key, chat1)
	in1b["widgets"] = []any{domain.ArtifactWidget}
	finishedRun(t, h, "/v1/threads/turn", in1b)
	if string(seenInChat1) != svgSource {
		t.Fatalf("pre-existing chat 1 artifact not staged retroactively: got %q, want %q", string(seenInChat1), svgSource)
	}
}

func TestBunkerPublishArtifactGatingAndErrors(t *testing.T) {
	h, _, key, stub, model := fileHarness(t)
	keptAtControlplane(h)
	h.models.Catalog.Get().EnabledWidgets = []string{domain.ArtifactWidget}

	// 1. Non-Bunker turn with render_artifact_preview enabled must NOT offer bunker_publish_artifact.
	model.next()
	plain := sendInput(key)
	plain["widgets"] = []any{domain.ArtifactWidget}
	finishedRun(t, h, "/v1/threads/turn", plain)
	if tools := offered(model.sent()[len(model.sent())-1]); slices.Contains(tools, domain.BunkerPublishArtifactTool) {
		t.Fatalf("non-Bunker turn offered %s: %v", domain.BunkerPublishArtifactTool, tools)
	}

	// 2. Bunker turn WITHOUT render_artifact_preview enabled must NOT offer bunker_publish_artifact.
	model.next()
	finishedRun(t, h, "/v1/threads/turn", bunkerTurn(key))
	if tools := offered(model.sent()[len(model.sent())-1]); slices.Contains(tools, domain.BunkerPublishArtifactTool) {
		t.Fatalf("Bunker turn without artifact widget offered %s: %v", domain.BunkerPublishArtifactTool, tools)
	}

	// 3. Error cases return structured failures with zero stray render_artifact_preview blocks, while a valid code artifact succeeds.
	pyCode := "def greet(name: str) -> str:\n    return f'Hello, {name}!'\n"
	stub.Answer = func(_ context.Context, c bunkerstub.Command) (bunker.Result, error) {
		_ = stub.Put(c.Account, c.ChatID, "empty.md", []byte{}, nil)
		_ = stub.Put(c.Account, c.ChatID, "blob.bin", []byte{0x00, 0xff, 0xfe, 0x01}, nil)
		_ = stub.Put(c.Account, c.ChatID, "huge.md", bytes.Repeat([]byte("a"), engine.MaxBunkerArtifact+1), nil)
		_ = stub.Put(c.Account, c.ChatID, "noext", []byte("hello"), nil)
		_ = stub.Put(c.Account, c.ChatID, "greet.py", []byte(pyCode), nil)
		return bunker.Result{Stdout: []byte("ok\n")}, nil
	}
	model.next(
		remoteBashCall(0, "seed", "seed", "Creating test files") +
			publishArtifactCall(1, "trav", api.Object{"path": "../secret.html", "title": "Bad", "kind": "html", "summary": "Bad path"}) +
			publishArtifactCall(2, "miss", api.Object{"path": "missing.md", "title": "Missing", "kind": "markdown", "summary": "Missing file"}) +
			publishArtifactCall(3, "empty", api.Object{"path": "empty.md", "title": "Empty", "kind": "markdown", "summary": "Empty file"}) +
			publishArtifactCall(4, "bin", api.Object{"path": "blob.bin", "title": "Binary", "kind": "markdown", "summary": "Binary file"}) +
			publishArtifactCall(5, "huge", api.Object{"path": "huge.md", "title": "Huge", "kind": "markdown", "summary": "Oversized file"}) +
			publishArtifactCall(6, "badid", api.Object{"path": "greet.py", "title": "Unknown", "kind": "code", "artifactId": "ffffffffffffffff", "summary": "Unknown artifact"}) +
			publishArtifactCall(7, "badkind", api.Object{"path": "greet.py", "title": "BadKind", "kind": "url", "summary": "Bad kind"}) +
			publishArtifactCall(8, "nolang", api.Object{"path": "noext", "title": "NoLang", "kind": "code", "summary": "Missing language"}) +
			publishArtifactCall(9, "good", api.Object{"path": "greet.py", "title": "Greeter", "kind": "code", "summary": "Publishing Python greeter"}),
	)
	in := bunkerTurn(key)
	in["widgets"] = []any{domain.ArtifactWidget}
	events := finishedRun(t, h, "/v1/threads/turn", in)

	for _, tc := range []struct {
		id, want string
	}{
		{"trav", "relative to it"},
		{"miss", "There is no file"},
		{"empty", "empty"},
		{"bin", "UTF-8"},
		{"huge", "larger than"},
		{"badid", "No artifact"},
		{"badkind", "must be one of"},
		{"nolang", "needs a language"},
	} {
		got := readBy(t, model, tc.id)
		if !strings.Contains(got.Error, tc.want) {
			t.Fatalf("error case %s: got %+v, want substring %q", tc.id, got, tc.want)
		}
	}

	previewStarts := 0
	var goodArgs string
	for _, e := range events {
		if e.Type == "TOOL_CALL_START" && e.ToolName == domain.ArtifactWidget {
			previewStarts++
		}
		if e.Type == "TOOL_CALL_ARGS" && strings.Contains(api.Str(e.Delta), "def greet") {
			goodArgs = api.Str(e.Delta)
		}
	}
	if previewStarts != 1 {
		t.Fatalf("expected exactly 1 render_artifact_preview block (for good only), got %d", previewStarts)
	}
	if !strings.Contains(goodArgs, `"language":"python"`) || !strings.Contains(goodArgs, `"filename":"greet.py"`) {
		t.Fatalf("code artifact did not infer python language and greet.py filename: %s", goodArgs)
	}
}

func TestArtifactReplayCompactsSupersededAndLargeStagedSources(t *testing.T) {
	h, _, key, stub, model := fileHarness(t)
	keptAtControlplane(h)
	h.models.Catalog.Get().EnabledWidgets = []string{domain.ArtifactWidget}
	h.models.Catalog.Get().Models[0]["budgetWindow"] = 1 << 16

	largeHTML := "<!doctype html><html><body>LARGE_ARTIFACT_BODY_" + strings.Repeat("x", 4000) + "</body></html>"
	smallSVG := `<svg viewBox="0 0 10 10"><circle cx="5" cy="5" r="4"/>SMALL_SVG_BODY</svg>`

	// 1. Bunker chat with one large (>2 KB) artifact and one small (<=2 KB) artifact:
	// Turn 2 must compact the large staged artifact on replay (pointing to its Bunker path)
	// while keeping the small artifact inline so follow-ups need not wake the Bunker.
	stub.Answer = func(_ context.Context, c bunkerstub.Command) (bunker.Result, error) {
		_ = stub.Put(c.Account, c.ChatID, "big.html", []byte(largeHTML), nil)
		_ = stub.Put(c.Account, c.ChatID, "tiny.svg", []byte(smallSVG), nil)
		return bunker.Result{Stdout: []byte("ok\n")}, nil
	}
	model.next(
		remoteBashCall(0, "gen", "make both", "Building artifacts") +
			publishArtifactCall(1, "pubBig", api.Object{"path": "big.html", "title": "Big Dashboard", "kind": "html", "summary": "Publishing dashboard"}) +
			publishArtifactCall(2, "pubTiny", api.Object{"path": "tiny.svg", "title": "Tiny Icon", "kind": "svg", "summary": "Publishing icon"}),
	)
	in1 := bunkerTurn(key)
	in1["widgets"] = []any{domain.ArtifactWidget}
	chatBunker := api.Str(in1["threadId"])
	events1 := finishedRun(t, h, "/v1/threads/turn", in1)
	var bigID string
	for _, e := range events1 {
		if e.Type == "TOOL_CALL_RESULT" && e.ToolCallID == "pubBig" {
			bigID = api.Str(api.Obj(api.Parsed(e.Content))["artifactId"])
		}
	}
	if !domain.IsArtifactID(bigID) {
		t.Fatalf("missing big artifactId: %q", bigID)
	}

	model.next()
	in2 := bunkerTurnOf(key, chatBunker)
	in2["widgets"] = []any{domain.ArtifactWidget}
	finishedRun(t, h, "/v1/threads/turn", in2)

	replayedBunker := string(api.Raw(model.sent()[len(model.sent())-1]["messages"]))
	if strings.Contains(replayedBunker, "LARGE_ARTIFACT_BODY_") {
		t.Fatal("large Bunker-staged artifact source was replayed in full instead of compacted")
	}
	if !strings.Contains(replayedBunker, fmt.Sprintf("editable copy in Bunker working directory at artifact-%s-big-dashboard.html", bigID[:8])) {
		t.Fatalf("compacted Bunker artifact stub missing staged path:\n%s", replayedBunker)
	}
	if !strings.Contains(replayedBunker, "SMALL_SVG_BODY") {
		t.Fatal("small artifact (<= 2 KB) was unexpectedly compacted")
	}
	// Stored artifact must remain complete and untouched.
	gotBig := postRoute(h, "/v1/artifacts/get", api.Object{"key": keyBase64(key), "artifactId": bigID}, "alice")
	if gotBig.Code != http.StatusOK || !strings.Contains(gotBig.Body.String(), "LARGE_ARTIFACT_BODY_") {
		t.Fatalf("stored large artifact lost body: HTTP %d", gotBig.Code)
	}

	// 2. Non-Bunker chat revising an artifact v1 -> v2:
	// Turn 3 must compact superseded v1 while keeping latest v2 inline.
	v1Body := "V1_SUPERSEDED_BODY_" + strings.Repeat("a", 400)
	v2Body := "V2_CURRENT_BODY_" + strings.Repeat("b", 400)
	model.next(toolCallChunk(0, "d1", domain.ArtifactWidget, string(api.Raw(api.Object{
		"title":  "Report",
		"source": api.Object{"type": "markdown", "markdown": v1Body},
	}))))
	p1 := sendInput(key)
	p1["widgets"] = []any{domain.ArtifactWidget}
	chatPlain := api.Str(p1["threadId"])
	evP1 := finishedRun(t, h, "/v1/threads/turn", p1)
	var plainID string
	for _, e := range evP1 {
		if e.Type == "TOOL_CALL_RESULT" && e.ToolCallID == "d1" {
			plainID = api.Str(api.Obj(api.Parsed(e.Content))["artifactId"])
		}
	}
	model.next(toolCallChunk(0, "d2", domain.ArtifactWidget, string(api.Raw(api.Object{
		"title":      "Report",
		"artifactId": plainID,
		"source":     api.Object{"type": "markdown", "markdown": v2Body},
	}))))
	p2 := sendInput(key)
	p2["threadId"], p2["widgets"] = chatPlain, []any{domain.ArtifactWidget}
	finishedRun(t, h, "/v1/threads/turn", p2)

	model.next()
	p3 := sendInput(key)
	p3["threadId"], p3["widgets"] = chatPlain, []any{domain.ArtifactWidget}
	finishedRun(t, h, "/v1/threads/turn", p3)

	replayedPlain := string(api.Raw(model.sent()[len(model.sent())-1]["messages"]))
	if strings.Contains(replayedPlain, "V1_SUPERSEDED_BODY_") {
		t.Fatal("superseded artifact v1 source was replayed in full instead of compacted")
	}
	if !strings.Contains(replayedPlain, "superseded by a newer version of artifact "+plainID) {
		t.Fatalf("superseded artifact v1 missing omitted stub:\n%s", replayedPlain)
	}
	if !strings.Contains(replayedPlain, "V2_CURRENT_BODY_") {
		t.Fatal("latest artifact v2 source on non-Bunker chat was unexpectedly compacted")
	}
}
