package server

import (
	"bytes"
	"context"
	"encoding/base64"
	"fmt"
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
	t.Helper()
	var buf bytes.Buffer
	if err := jpeg.Encode(&buf, banded(16, 16), nil); err != nil {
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
	for _, want := range []string{"P1_PAGE_1_TEXT", "P1_PAGE_45_TEXT", "P2_PAGE_1_TEXT", "P2_PAGE_44_TEXT", "page images omitted to fit the 64-image request limit"} {
		if !strings.Contains(raw, want) {
			t.Fatalf("expected %q in prompt", want)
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
	makeImages := func(prefix string, count int) []any {
		out := make([]any, count)
		for i := range count {
			out[i] = api.Object{"id": fmt.Sprintf("att_%s_%d", prefix, i), "kind": "image", "fileName": fmt.Sprintf("%s-%d.jpg", prefix, i), "mimeType": "image/jpeg", "base64": imgB64}
		}
		return out
	}
	in1 := sendInput(key)
	in1["attachments"] = makeImages("first", 40)
	finishedRun(t, h, "/v1/threads/turn", in1)
	chatID := api.Str(in1["threadId"])

	in2 := sendInput(key)
	in2["threadId"] = chatID
	in2["attachments"] = makeImages("second", 30)
	finishedRun(t, h, "/v1/threads/turn", in2)

	sent := model.sent()
	secondReq := sent[len(sent)-1]
	if got := countSentImages(secondReq); got != engine.MaxRequestMediaItems {
		t.Fatalf("two-turn explicit images: expected %d sent, got %d", engine.MaxRequestMediaItems, got)
	}
	if !strings.Contains(string(api.Raw(secondReq["messages"])), "omitted to fit the 64-image request limit") {
		t.Fatal("expected omitted older images to be noted")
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
