package server

import (
	"bytes"
	"context"
	"encoding/base64"
	"fmt"
	"image"
	"image/color"
	"image/jpeg"
	"net/http"
	"strings"
	"testing"

	"github.com/tinfoilsh/confidential-tinfoil-harness/internal/api"
	"github.com/tinfoilsh/confidential-tinfoil-harness/internal/auth"
	"github.com/tinfoilsh/confidential-tinfoil-harness/internal/domain"
	"github.com/tinfoilsh/confidential-tinfoil-harness/internal/engine"
)

func countSentImages(body api.Object) int {
	total := 0
	for _, entry := range api.Arr(body["messages"]) {
		for _, part := range api.Arr(api.Obj(entry)["content"]) {
			if api.Str(api.Obj(part)["type"]) == "image_url" {
				total++
			}
		}
	}
	return total
}

func tinyJPEGBase64(t *testing.T) string {
	return distinctJPEGBase64(t, 0)
}

func distinctJPEGBase64(t *testing.T, seed int) string {
	t.Helper()
	img := image.NewRGBA(image.Rect(0, 0, 16, 16))
	c := color.RGBA{R: uint8((seed * 37) % 256), G: uint8((seed * 73) % 256), B: uint8((seed * 131) % 256), A: 255}
	for y := range 16 {
		for x := range 16 {
			img.SetRGBA(x, y, color.RGBA{R: c.R ^ uint8(x*13), G: c.G ^ uint8(y*17), B: c.B ^ uint8((x+y)*7), A: 255})
		}
	}
	var buf bytes.Buffer
	if err := jpeg.Encode(&buf, img, nil); err != nil {
		t.Fatal(err)
	}
	return base64.StdEncoding.EncodeToString(buf.Bytes())
}

func TestRequestMediaCapPrioritizesExplicitAndScannedOverDigitalPDFPages(t *testing.T) {
	model := scripted(contentChunk("ok"))
	h, _, key := testChatHarness(t, model.ServeHTTP)
	def := h.models.Catalog.Get().Models[0]
	def["multimodal"], def["budgetWindow"] = true, 200000

	imgB64 := tinyJPEGBase64(t)
	makePages := func(prefix string, count int, scanned bool) []api.Object {
		pages := make([]api.Object, count)
		for i := range count {
			text := fmt.Sprintf("%s_PAGE_%d_TEXT", prefix, i+1)
			if scanned {
				text = ""
			}
			pages[i] = api.Object{
				"page":       i + 1,
				"text":       text,
				"image":      fmt.Sprintf("%s_IMG_%d", prefix, i+1),
				"is_scanned": scanned,
			}
		}
		return pages
	}

	// 45 digital pages + 44 digital pages (89 total) + 2 scanned pages + 1 explicit image = 92 media items.
	in := sendInput(key)
	in["attachments"] = []any{
		api.Object{"id": "att_pdf1", "kind": "document", "fileName": "paper1.pdf", "mimeType": "application/pdf", "pages": makePages("P1", 45, false)},
		api.Object{"id": "att_pdf2", "kind": "document", "fileName": "paper2.pdf", "mimeType": "application/pdf", "pages": makePages("P2", 44, false)},
		api.Object{"id": "att_scan", "kind": "document", "fileName": "scan.pdf", "mimeType": "application/pdf", "pages": makePages("SC", 2, true)},
		api.Object{"id": "att_photo", "kind": "image", "fileName": "diagram.jpg", "mimeType": "image/jpeg", "base64": imgB64},
	}
	finishedRun(t, h, "/v1/threads/turn", in)

	sent := model.sent()[0]
	if got := countSentImages(sent); got != engine.MaxRequestMediaItems {
		t.Fatalf("expected %d media items sent to model, got %d", engine.MaxRequestMediaItems, got)
	}
	raw := string(api.Raw(sent["messages"]))
	// Explicit image and both scanned pages must be kept.
	if !strings.Contains(raw, "data:image/jpeg;base64,") {
		t.Fatal("explicit uploaded image was dropped")
	}
	for _, want := range []string{"data:image/png;base64,SC_IMG_1", "data:image/png;base64,SC_IMG_2"} {
		if !strings.Contains(raw, want) {
			t.Fatalf("scanned page image %s was dropped", want)
		}
	}
	// All 89 pages of extracted digital text must remain intact even where page PNGs were dropped.
	if !strings.Contains(raw, "page images omitted to fit the 64-image request limit") {
		t.Fatal("expected omitted-page note in prompt")
	}
	for i := 1; i <= 45; i++ {
		if want := fmt.Sprintf("P1_PAGE_%d_TEXT", i); !strings.Contains(raw, want) {
			t.Fatalf("missing extracted text %q in prompt", want)
		}
	}
	for i := 1; i <= 44; i++ {
		if want := fmt.Sprintf("P2_PAGE_%d_TEXT", i); !strings.Contains(raw, want) {
			t.Fatalf("missing extracted text %q in prompt", want)
		}
	}
	// Trailing digital pages past the 64-item budget must have their PNGs dropped.
	if strings.Contains(raw, "data:image/png;base64,P2_IMG_44") {
		t.Fatal("excess digital PDF page PNG was not dropped")
	}
}

func TestRequestMediaCapRefusesOverLimitExplicitImagesAndTrimsOlderTurns(t *testing.T) {
	model := scripted(contentChunk("ok"), contentChunk("ok"))
	h, _, key := testChatHarness(t, model.ServeHTTP)
	def := h.models.Catalog.Get().Models[0]
	def["multimodal"], def["budgetWindow"] = true, 200000
	imgB64 := tinyJPEGBase64(t)

	// 65 explicit images in one message must be refused with 413 CONTEXT_TOO_LARGE before reaching the model.
	tooMany := make([]any, engine.MaxRequestMediaItems+1)
	for i := range tooMany {
		tooMany[i] = api.Object{"id": fmt.Sprintf("att_over_%d", i), "kind": "image", "fileName": fmt.Sprintf("img%d.jpg", i), "mimeType": "image/jpeg", "base64": imgB64}
	}
	inOver := sendInput(key)
	inOver["attachments"] = tooMany
	w := postRoute(h, "/v1/threads/turn", inOver, "alice")
	if w.Code != http.StatusRequestEntityTooLarge || refusalOf(w).Code != "CONTEXT_TOO_LARGE" || refusalOf(w).Action != api.ActionRevise {
		t.Fatalf("65 explicit images in one turn: HTTP %d %s", w.Code, w.Body.String())
	}
	if len(model.sent()) != 0 {
		t.Fatalf("over-limit explicit image turn reached the model")
	}

	// 40 explicit images on turn 1 + 30 explicit images on turn 2 = 70 across history -> trimmed to 64, keeping all 30 from turn 2.
	makeImages := func(prefix string, count, offset int) []any {
		out := make([]any, count)
		for i := range count {
			out[i] = api.Object{"id": fmt.Sprintf("att_%s_%d", prefix, i), "kind": "image", "fileName": fmt.Sprintf("%s-%d.jpg", prefix, i), "mimeType": "image/jpeg", "base64": distinctJPEGBase64(t, offset+i)}
		}
		return out
	}
	in1 := sendInput(key)
	in1["attachments"] = makeImages("first", 40, 1)
	finishedRun(t, h, "/v1/threads/turn", in1)
	chatID := api.Str(in1["threadId"])

	in2 := sendInput(key)
	in2["threadId"] = chatID
	in2["attachments"] = makeImages("second", 30, 100)
	finishedRun(t, h, "/v1/threads/turn", in2)

	sent := model.sent()
	secondReq := sent[len(sent)-1]
	if got := countSentImages(secondReq); got != engine.MaxRequestMediaItems {
		t.Fatalf("two-turn explicit images: expected %d sent, got %d", engine.MaxRequestMediaItems, got)
	}
	var userMsgs []api.Object
	for _, m := range api.Arr(secondReq["messages"]) {
		if obj := api.Obj(m); api.Str(obj["role"]) == "user" && len(api.Arr(obj["content"])) > 0 {
			userMsgs = append(userMsgs, obj)
		}
	}
	if len(userMsgs) != 2 {
		t.Fatalf("expected 2 user messages in turn 2 request, got %d", len(userMsgs))
	}
	countMsgImages := func(m api.Object) int {
		n := 0
		for _, part := range api.Arr(m["content"]) {
			if api.Str(api.Obj(part)["type"]) == "image_url" {
				n++
			}
		}
		return n
	}
	if got := countMsgImages(userMsgs[0]); got != 34 {
		t.Fatalf("expected 34 older first-turn images kept, got %d", got)
	}
	if got := countMsgImages(userMsgs[1]); got != 30 {
		t.Fatalf("expected all 30 newer second-turn images kept, got %d", got)
	}
	firstRaw := string(api.Raw(userMsgs[0]))
	secondRaw := string(api.Raw(userMsgs[1]))
	if strings.Contains(secondRaw, "omitted to fit") {
		t.Fatalf("second-turn message unexpectedly omitted an image: %s", secondRaw)
	}
	for i := 34; i < 40; i++ {
		want := fmt.Sprintf("[Image first-%d.jpg omitted to fit the 64-image request limit.]", i)
		if !strings.Contains(firstRaw, want) {
			t.Fatalf("expected %q in trimmed first-turn message", want)
		}
	}
	// Verify every second-turn image carries distinct converted image bytes (not duplicates or older turn copies).
	seenURLs := map[string]bool{}
	for _, part := range api.Arr(userMsgs[1]["content"]) {
		if api.Str(api.Obj(part)["type"]) == "image_url" {
			seenURLs[api.Str(api.Obj(api.Obj(part)["image_url"])["url"])] = true
		}
	}
	if len(seenURLs) != 30 {
		t.Fatalf("expected 30 distinct second-turn image payloads, got %d", len(seenURLs))
	}
	for _, part := range api.Arr(userMsgs[0]["content"]) {
		if api.Str(api.Obj(part)["type"]) == "image_url" {
			if seenURLs[api.Str(api.Obj(api.Obj(part)["image_url"])["url"])] {
				t.Fatal("first-turn and second-turn image payloads unexpectedly overlapped")
			}
		}
	}
}

func TestRequestMediaCapEnforcesLimitWhenBrowserScreenshotPushesOver64(t *testing.T) {
	sent := make(chan []any, 1)
	h, _, _ := testChatHarness(t, toolTurns(toolCallChunk(0, "snap", domain.BrowserTool, `{"action":"screenshot","tabId":1}`), sent))
	def := h.models.Catalog.Get().Models[0]
	def["multimodal"], def["budgetWindow"] = true, 200000
	imgB64 := tinyJPEGBase64(t)

	imgs := make([]any, engine.MaxRequestMediaItems)
	for i := range imgs {
		imgs[i] = api.Object{"id": fmt.Sprintf("att_b_%d", i), "kind": "image", "fileName": fmt.Sprintf("b%d.jpg", i), "mimeType": "image/jpeg", "base64": imgB64}
	}
	in := browserInput()
	in["attachments"] = imgs

	run, err := h.engine.AcceptTurn(context.Background(), &auth.Principal{ID: "alice", JWT: "clerk-alice"}, chatCredential("alice"), auth.ContentKey{}, requestOf[engine.TurnRequest](in))
	if err != nil {
		t.Fatal(err)
	}
	defer run.Log.Frames.Detach()
	request := awaitBrowser(t, run.Log, 1)
	reply := browserReply(run, request, "Current viewport")
	api.Obj(reply["result"])["image"] = imgB64
	if w := postRoute(h, "/v1/threads/browser/result", reply, "alice"); w.Code != http.StatusOK {
		t.Fatalf("browser screenshot reply: HTTP %d %s", w.Code, w.Body.String())
	}
	awaitFrame(t, run.Log, "RUN_FINISHED")
	<-run.Finished

	messages := <-sent
	gotImages := 0
	foundScreenshot := false
	for _, msg := range messages {
		content := api.Arr(api.Obj(msg)["content"])
		isViewport := false
		for _, part := range content {
			p := api.Obj(part)
			if strings.Contains(api.Str(p["text"]), "Current browser viewport") {
				isViewport = true
			}
			if api.Str(p["type"]) == "image_url" {
				gotImages++
				if isViewport {
					foundScreenshot = true
				}
			}
		}
	}
	if gotImages != engine.MaxRequestMediaItems {
		t.Fatalf("expected %d media items after browser screenshot, got %d", engine.MaxRequestMediaItems, gotImages)
	}
	if !foundScreenshot {
		t.Fatal("latest browser screenshot was dropped instead of an older history image")
	}
}
