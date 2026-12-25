package server

import (
	"bytes"
	"context"
	"encoding/json"
	"io"
	"net/http"
	"slices"
	"strings"
	"testing"

	"github.com/tinfoilsh/confidential-tinfoil-harness/internal/api"
	"github.com/tinfoilsh/confidential-tinfoil-harness/internal/auth"
	"github.com/tinfoilsh/confidential-tinfoil-harness/internal/bunker"
	"github.com/tinfoilsh/confidential-tinfoil-harness/internal/bunker/bunkerstub"
	"github.com/tinfoilsh/confidential-tinfoil-harness/internal/domain"
)

func viewImageCall(index int, id, path, summary string) string {
	return toolCallChunk(index, id, domain.BunkerViewImageTool, string(api.Raw(api.Object{"path": path, "summary": summary})))
}

func TestBunkerViewImageInspectsEphemerallyAndStaysOutOfHistoryAndShares(t *testing.T) {
	h, rows, key, stub, model := fileHarness(t)
	h.models.Catalog.Get().Models[0]["multimodal"] = true

	chartPNG := pngOf(banded(400, 300))
	tallStripPNG := pngOf(banded(800, 3000))

	stub.Answer = func(_ context.Context, c bunkerstub.Command) (bunker.Result, error) {
		switch c.Script {
		case "make charts":
			_ = stub.Put(c.Account, c.ChatID, "plots/revenue.png", chartPNG, nil)
			_ = stub.Put(c.Account, c.ChatID, "plots/tall.png", tallStripPNG, nil)
		case "finalize":
			return bunker.Result{Stdout: []byte("done\n")}, nil
		}
		return bunker.Result{Stdout: []byte("ok\n")}, nil
	}

	// Step 1: remote_bash creates plots/revenue.png and bunker_view_image inspects it in the same turn (must run sequentially).
	// Step 2: model sees revenue.png, then inspects tall.png (multi-tile) and runs another bash command.
	// Step 3: model sees tall.png tiles (and must NOT still see revenue.png), then finishes.
	model.next(
		remoteBashCall(0, "gen", "make charts", "Generating charts")+
			viewImageCall(1, "view1", "plots/revenue.png", "Checking the revenue chart"),
		viewImageCall(0, "view2", "plots/tall.png", "Inspecting the tall figure"),
		remoteBashCall(0, "fin", "finalize", "Finishing up"),
	)

	in := bunkerTurn(key)
	chatID := api.Str(in["threadId"])
	finishedRun(t, h, "/v1/threads/turn", in)

	sent := model.sent()
	if len(sent) != 4 {
		t.Fatalf("expected 4 model turns, got %d", len(sent))
	}
	// Vision Bunker turn must offer bunker_view_image alongside remote_bash and bunker_export.
	tools := offered(sent[0])
	if !slices.Contains(tools, domain.BunkerViewImageTool) {
		t.Fatalf("vision Bunker turn missed %s: %v", domain.BunkerViewImageTool, tools)
	}
	sysPrompt := api.Str(api.Obj(api.Arr(sent[0]["messages"])[0])["content"])
	if !strings.Contains(sysPrompt, domain.BunkerViewImageTool) {
		t.Fatalf("vision Bunker system prompt did not mention %s", domain.BunkerViewImageTool)
	}

	// Turn 2 must receive the ephemeral JPEG for plots/revenue.png.
	turn2 := string(api.Raw(sent[1]["messages"]))
	if !strings.Contains(turn2, "Image from Tinfoil Bunker (plots/revenue.png).") || !strings.Contains(turn2, "data:image/jpeg;base64,") {
		t.Fatalf("model did not receive inspected image on turn 2: %s", turn2)
	}
	// Turn 3 must receive the multi-tile tall.png AND must have cleared plots/revenue.png.
	turn3 := string(api.Raw(sent[2]["messages"]))
	if strings.Contains(turn3, "Image from Tinfoil Bunker (plots/revenue.png).") {
		t.Fatal("previous inspected image was not cleared before turn 3")
	}
	if !strings.Contains(turn3, "Image from Tinfoil Bunker (plots/tall.png).") || strings.Count(turn3, `"type":"image_url"`) < 2 {
		t.Fatalf("expected multiple tiles for tall strip image on turn 3, got %d image_url parts", strings.Count(turn3, `"type":"image_url"`))
	}
	// Turn 4 (after a non-image tool round) must have cleared tall.png as well.
	turn4 := string(api.Raw(sent[3]["messages"]))
	if strings.Contains(turn4, `"type":"image_url"`) {
		t.Fatal("ephemeral inspected image lingered after subsequent tool round")
	}

	// Stored chat history must keep compact JSON metadata with no base64 image data.
	stored := storedChat(t, rows, key, chatID)
	rawStored := string(api.Raw(stored))
	if strings.Contains(rawStored, "data:image/jpeg;base64,") {
		t.Fatal("stored chat persisted ephemeral bunker_view_image bytes")
	}
	var view1Result struct {
		Path     string `json:"path"`
		FileName string `json:"fileName"`
		Size     int    `json:"size"`
		Width    int    `json:"width"`
		Height   int    `json:"height"`
		Tiles    int    `json:"tiles"`
	}
	foundView1 := false
	for _, b := range stored.Messages[1].Timeline {
		if b.ToolCallID == "view1" {
			foundView1 = true
			if err := json.Unmarshal(b.Result, &view1Result); err != nil {
				t.Fatalf("unmarshal view1 result: %v (%s)", err, b.Result)
			}
		}
	}
	if !foundView1 || view1Result.Path != "plots/revenue.png" || view1Result.FileName != "revenue.png" || view1Result.Size != len(chartPNG) || view1Result.Width != 400 || view1Result.Height != 300 || view1Result.Tiles != 1 {
		t.Fatalf("unexpected view1 result: %+v", view1Result)
	}

	// Sharing the thread must strip the private Bunker path and result, keeping only summary.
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
	if strings.Contains(opened.Body.String(), "plots/revenue.png") {
		t.Fatalf("shared chat leaked private bunker_view_image path: %s", opened.Body.String())
	}
	var shared domain.SharedThread
	if err := json.Unmarshal(opened.Body.Bytes(), &shared); err != nil {
		t.Fatal(err)
	}
	sharedViews := 0
	for _, b := range shared.Messages[1].Timeline {
		if b.Name == domain.BunkerViewImageTool {
			sharedViews++
			if len(b.Result) != 0 || len(b.Metadata) != 0 || !strings.Contains(b.Arguments, "summary") || strings.Contains(b.Arguments, "path") {
				t.Fatalf("shared bunker_view_image step kept private fields: %+v", b)
			}
		}
	}
	if sharedViews != 2 {
		t.Fatalf("expected 2 shared bunker_view_image steps, got %d", sharedViews)
	}
}

func TestBunkerViewImageErrorsAndNonVisionGating(t *testing.T) {
	h, _, key, stub, model := fileHarness(t)
	h.models.Catalog.Get().Models[0]["multimodal"] = false

	// Non-vision model (multimodal: false) must NOT be offered bunker_view_image.
	model.next()
	finishedRun(t, h, "/v1/threads/turn", bunkerTurn(key))
	if tools := offered(model.sent()[0]); slices.Contains(tools, domain.BunkerViewImageTool) {
		t.Fatalf("non-vision Bunker turn was offered %s: %v", domain.BunkerViewImageTool, tools)
	}

	// Enable vision and verify error cases return structured failures without breaking the session.
	h.models.Catalog.Get().Models[0]["multimodal"] = true
	goodPNG := pngOf(banded(32, 32))
	stub.Answer = func(_ context.Context, c bunkerstub.Command) (bunker.Result, error) {
		_ = stub.Put(c.Account, c.ChatID, "not-image.txt", []byte("hello world"), nil)
		_ = stub.Put(c.Account, c.ChatID, "ok.png", goodPNG, nil)
		return bunker.Result{Stdout: []byte("ok\n")}, nil
	}
	model.next(
		remoteBashCall(0, "seed", "seed", "Creating test files") +
			viewImageCall(1, "traversal", "../etc/passwd", "Invalid path") +
			viewImageCall(2, "missing", "missing.png", "Missing image") +
			viewImageCall(3, "corrupt", "not-image.txt", "Text file") +
			viewImageCall(4, "valid", "ok.png", "Valid image"),
	)
	finishedRun(t, h, "/v1/threads/turn", bunkerTurn(key))

	for _, tc := range []struct {
		id, want string
	}{
		{"traversal", "relative to it"},
		{"missing", "There is no file"},
		{"corrupt", "could not be decoded"},
	} {
		got := readBy(t, model, tc.id)
		if !strings.Contains(got.Error, tc.want) {
			t.Fatalf("error case %s: got %+v, want substring %q", tc.id, got, tc.want)
		}
	}
	// The valid call right after those failures must still succeed in the same turn.
	sent := model.sent()
	last := string(api.Raw(sent[len(sent)-1]["messages"]))
	if !strings.Contains(last, "Image from Tinfoil Bunker (ok.png).") || !strings.Contains(last, "data:image/jpeg;base64,") {
		t.Fatalf("valid bunker_view_image after errors failed to reach model: %s", last)
	}
}

func TestBunkerViewImageReadsMountedProjectImageDirectly(t *testing.T) {
	model := scripted(contentChunk("ok"))
	h, rows, key := testChatHarness(t, func(w http.ResponseWriter, r *http.Request) {
		raw, _ := io.ReadAll(r.Body)
		if body := api.Obj(api.Parsed(raw)); body["stream"] == false {
			_ = json.NewEncoder(w).Encode(api.Object{"choices": []api.Object{{"message": api.Object{"content": "A UI mockup."}}}})
			return
		}
		r.Body = io.NopCloser(bytes.NewReader(raw))
		model.ServeHTTP(w, r)
	})
	h.models.Catalog.Get().Models[0]["multimodal"] = true
	h.models.Offer.Get()[0].Vision = true
	stub := useBunker(h)
	p := &auth.Principal{ID: "alice"}
	projectID := "proj-img"
	rows.rows[rowMapKey(p, "project", projectID)] = domain.StoredRow{
		ID: projectID, ETag: "1",
		Data: api.Raw(api.Object{"name": "Design Review"}),
	}
	diagramPNG := pngOf(banded(320, 240))
	w := uploadRoute(h, "/v1/projects/documents/upload", "mockup.png", diagramPNG, map[string]string{
		"key":       keyBase64(key),
		"projectId": projectID,
	}, "alice")
	if w.Code != http.StatusOK {
		t.Fatalf("upload project image: HTTP %d %s", w.Code, w.Body.String())
	}

	// Call bunker_view_image directly on /workspace/project/mockup.png as the VERY FIRST Bunker call (no remote_bash).
	model.next(
		viewImageCall(0, "proj_ok", "/workspace/project/mockup.png", "Inspecting project mockup") +
			viewImageCall(1, "proj_missing", "/workspace/project/unmounted.png", "Missing project file") +
			viewImageCall(2, "proj_trav", "/workspace/project/../secret.png", "Traversal attempt"),
	)
	in := bunkerTurn(key)
	in["projectId"] = projectID
	finishedRun(t, h, "/v1/threads/turn", in)

	if len(stub.CallsOf("RunCommand")) != 0 {
		t.Fatalf("expected direct project image view without RunCommand, got %d calls", len(stub.CallsOf("RunCommand")))
	}
	sent := model.sent()
	turn2 := string(api.Raw(sent[len(sent)-1]["messages"]))
	if !strings.Contains(turn2, "Image from Tinfoil Bunker (/workspace/project/mockup.png).") || !strings.Contains(turn2, "data:image/jpeg;base64,") {
		t.Fatalf("mounted project image did not reach vision model: %s", turn2)
	}
	if got := readBy(t, model, "proj_missing"); !strings.Contains(got.Error, "There is no file") {
		t.Fatalf("unmounted project file: got %+v", got)
	}
	if got := readBy(t, model, "proj_trav"); !strings.Contains(got.Error, "relative to it") {
		t.Fatalf("project path traversal: got %+v", got)
	}
}
