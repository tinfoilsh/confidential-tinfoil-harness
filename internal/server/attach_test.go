package server

import (
	"bytes"
	"context"
	"encoding/base64"
	"encoding/binary"
	"encoding/json"
	"fmt"
	"hash/crc32"
	"image"
	"image/color"
	"image/draw"
	"image/jpeg"
	"image/png"
	"io"
	"maps"
	"math"
	"mime/multipart"
	"net"
	"net/http"
	"net/http/httptest"
	"path/filepath"
	"runtime"
	"slices"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/tinfoilsh/confidential-tinfoil-harness/internal/api"
	"github.com/tinfoilsh/confidential-tinfoil-harness/internal/attach"
	"github.com/tinfoilsh/confidential-tinfoil-harness/internal/auth"
	"github.com/tinfoilsh/confidential-tinfoil-harness/internal/convert"
	"github.com/tinfoilsh/confidential-tinfoil-harness/internal/convert/converttest"
	"github.com/tinfoilsh/confidential-tinfoil-harness/internal/domain"
	"github.com/tinfoilsh/confidential-tinfoil-harness/internal/inference"
	usagereporting "github.com/tinfoilsh/usage-reporting-go"
)

func routerHarness(t *testing.T, router http.HandlerFunc) *harness {
	t.Helper()
	h, _, _ := testChatHarness(t, nil)
	server := httptest.NewServer(router)
	t.Cleanup(server.Close)
	h.models.Services["router"] = &inference.Service{URL: server.URL, Client: &http.Client{Transport: &auth.CallerTransport{Inner: server.Client().Transport, UsageSecret: "test-usage-secret"}}}
	return h
}

func TestDocumentsConvertThroughTheRouter(t *testing.T) {
	var reply atomic.Value
	h := routerHarness(t, func(w http.ResponseWriter, r *http.Request) {
		file, header, err := r.FormFile("files")
		data, _ := io.ReadAll(file)
		if err != nil || r.URL.Path != "/v1/convert/file" || r.URL.Query().Get("mode") != "text" || r.URL.Query().Get("page_labels") != "true" || header.Filename != "report.pdf" || string(data) != "%PDF-1.7 report" || r.Header.Get("Authorization") != "Bearer free_anonymous-key" {
			t.Errorf("router got %s %s?%s auth %q", r.Method, r.URL.Path, r.URL.RawQuery, r.Header.Get("Authorization"))
		}
		io.WriteString(w, reply.Load().(string))
	})
	ctx := auth.WithCallerKey(context.Background(), "free_anonymous-key")
	for _, tc := range []struct {
		name, reply string
		text        any
		pages       int
	}{
		{"text without pages", `{"document":{"md_content":"[PDF page 1 of 2]\n\n# Report\n\n---\n\n[PDF page 2 of 2]\n\nOCR","pages":null},"status":"success"}`, "[PDF page 1 of 2]\n\n# Report\n\n---\n\n[PDF page 2 of 2]\n\nOCR", 0},
		{"pages without text", `{"document":{"pages":[{"page":1,"image":"aW1hZ2U=","is_scanned":true}]},"status":"success"}`, nil, 1},
	} {
		t.Run(tc.name, func(t *testing.T) {
			reply.Store(tc.reply)
			descriptor, _, err := h.attachments.Preprocess(ctx, "report.pdf", []byte("%PDF-1.7 report"))
			if err != nil {
				t.Fatal(err)
			}
			fields := api.Obj(api.Parsed(api.Raw(descriptor)))
			text, hasText := fields["textContent"]
			pages, hasPages := fields["pages"]
			if hasText != (tc.text != nil) || text != tc.text || hasPages != (tc.pages > 0) || len(api.Arr(pages)) != tc.pages {
				t.Fatalf("descriptor kept absent fields or lost present ones: %v", descriptor)
			}
		})
	}
}

// Spreadsheets, OpenDocument files, e-books and RTF are converted as the
// other documents are, for a message and for a project, and one that does
// not start as files of its type do is refused without being converted.
func TestMoreDocumentTypesConvertWhenTheirContentsMatch(t *testing.T) {
	var conversions atomic.Int32
	h := routerHarness(t, func(w http.ResponseWriter, r *http.Request) {
		conversions.Add(1)
		_, header, err := r.FormFile("files")
		if err != nil {
			t.Error(err)
			return
		}
		w.Write(api.Raw(api.Object{"document": api.Object{"md_content": "# " + header.Filename}, "status": "success"}))
	})
	rows := h.store.Rows.(*memoryRows)
	rows.rows[rowMapKey(&auth.Principal{ID: "alice"}, "project", "trip")] = domain.StoredRow{ID: "trip", ETag: "1", Data: api.Raw(api.Object{"name": "Trip"})}
	project := map[string]string{"key": keyBase64(rows.key), "projectId": "trip"}
	zipped := "PK\x03\x04\x14\x00\x00\x00\x00\x00"
	const mismatch = "The file contents do not match the document type"
	for _, tc := range []struct {
		name, data, text, refusal string
		fields                    map[string]string
	}{
		{"notes.odt", zipped + "mimetypeapplication/vnd.oasis.opendocument.text", "# notes.odt", "", nil},
		{"budget.ods", zipped + "mimetypeapplication/vnd.oasis.opendocument.spreadsheet", "# budget.ods", "", nil},
		{"talk.odp", zipped + "mimetypeapplication/vnd.oasis.opendocument.presentation", "# talk.odp", "", nil},
		{"budget.xls", "\xd0\xcf\x11\xe0\xa1\xb1\x1a\xe1\x00\x00", "# budget.xls", "", nil},
		{"letter.rtf", `{\rtf1\ansi Dear {\b Sam}}`, "# letter.rtf", "", nil},
		{"guide.epub", zipped + "mimetypeapplication/epub+zip", "# guide.epub", "", project},
		{"notes.odt", "Dear Sam", "", mismatch, nil},
		{"budget.ods", "Dear Sam", "", mismatch, nil},
		{"talk.odp", "Dear Sam", "", mismatch, nil},
		{"budget.xls", "Dear Sam", "", mismatch, nil},
		{"letter.rtf", "Dear Sam", "", mismatch, nil},
		{"guide.epub", "Dear Sam", "", mismatch, project},
	} {
		route := "/v1/attachments/upload"
		if tc.fields != nil {
			route = "/v1/projects/documents/upload"
		}
		before := conversions.Load()
		w := uploadRoute(h, route, tc.name, []byte(tc.data), tc.fields, "alice")
		var got struct {
			Attachment domain.Attachment `json:"attachment"`
			Content    string            `json:"content"`
			Error      api.Error         `json:"error"`
		}
		json.Unmarshal(w.Body.Bytes(), &got)
		converted := conversions.Load() != before
		status, code := http.StatusOK, ""
		if tc.refusal != "" {
			status, code = http.StatusUnsupportedMediaType, "ATTACHMENT_UNSUPPORTED"
		}
		if w.Code != status || got.Error.Code != code || got.Error.Message != tc.refusal || converted != (tc.refusal == "") || got.Attachment.TextContent+got.Content != tc.text || tc.fields == nil && tc.refusal == "" && got.Attachment.Kind != "document" {
			t.Errorf("%s: converted=%v HTTP %d %s", tc.name, converted, w.Code, w.Body.String())
		}
	}
}

func TestFreeUploadsLimitBothFileAndConvertedSize(t *testing.T) {
	var calls atomic.Int32
	h := routerHarness(t, func(w http.ResponseWriter, r *http.Request) {
		calls.Add(1)
		io.WriteString(w, `{"document":{"md_content":"`+strings.Repeat(" word", 4097)+`"},"status":"success"}`)
	})
	const path = "/v1/attachments/upload"
	for _, user := range []string{"", "alice"} {
		var session sessionView
		if err := json.Unmarshal(postRoute(h, "/v1/session", api.Object{}, user).Body.Bytes(), &session); err != nil {
			t.Fatal(err)
		}
		groups := session.Composer.Attachments
		if len(groups) != len(attach.AttachmentGroups) || len(groups) == 0 {
			t.Fatalf("missing upload groups: %v", groups)
		}
		for i, group := range groups {
			want := attach.AttachmentGroups[i].MaxBytes
			if user == "" {
				want = 1 << 20
			}
			if group.MaxBytes != want {
				t.Fatalf("client limit %d, want %d", group.MaxBytes, want)
			}
		}
	}
	for _, tc := range []struct {
		file      []byte
		wantCalls int32
	}{
		{append([]byte("%PDF-1.7"), make([]byte, 1<<20)...), 0},
		{[]byte("%PDF-1.7 compressed"), 1},
	} {
		w := uploadRoute(h, path, "report.pdf", tc.file, nil, "")
		if e := refusalOf(w); w.Code != 413 || e.Code != "ATTACHMENT_TOO_LARGE" || e.Kind != "free_chat" || e.Action != "revise" || calls.Load() != tc.wantCalls {
			t.Fatalf("HTTP %d %+v after %d conversions", w.Code, e, calls.Load())
		}
	}
	for _, tc := range []struct {
		user  string
		words int
	}{{"", 4096}, {"alice", 4097}} {
		text := strings.Repeat(" word", tc.words)
		w := uploadRoute(h, path, "notes.txt", []byte(text), nil, tc.user)
		if w.Code != 200 || api.Obj(api.Obj(api.Parsed(w.Body.Bytes()))["attachment"])["textContent"] != text {
			t.Fatalf("lost allowed upload of %d words: HTTP %d", tc.words, w.Code)
		}
	}
}

func TestDocumentConversionWaitsOutCapacityRejections(t *testing.T) {
	for _, tc := range []struct {
		name, retryAfter, body string
		status, calls          int
		code, upstream         string
	}{
		{"parser busy", "1", `{"error":{"message":"parser busy","type":"rate_limit_error","param":null,"code":"document_parser_busy"}}`, 429, 2, "", ""},
		{"no delay given", "", `{"error":{"message":"parser busy","type":"rate_limit_error","param":null,"code":"document_parser_busy"}}`, 429, 1, "RATE_LIMITED", "document_parser_busy"},
		{"delay past the deadline", "30", `{"error":{"message":"The model 'doc-upload' is temporarily unavailable.","type":"service_unavailable_error","code":"model_unavailable"}}`, 503, 1, "MODEL_UNAVAILABLE", ""},
		{"exhausted quota", "1", `{"error":{"message":"Daily request limit reached.","type":"insufficient_quota","code":"insufficient_quota"}}`, 429, 1, "QUOTA_EXHAUSTED", ""},
		{"conversion failure", "1", `{"error":{"message":"Could not extract content from the document. Try exporting it again or uploading a text version.","type":"server_error","param":null,"code":"document_extraction_failed"}}`, 502, 1, "UPSTREAM_REFUSED", "document_extraction_failed"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			deadline := attach.ConversionDeadline
			attach.ConversionDeadline = 10 * time.Second
			t.Cleanup(func() { attach.ConversionDeadline = deadline })
			var calls atomic.Int32
			h := routerHarness(t, func(w http.ResponseWriter, r *http.Request) {
				if calls.Add(1) > 1 {
					io.WriteString(w, `{"document":{"md_content":"converted"},"status":"success"}`)
					return
				}
				if tc.retryAfter != "" {
					w.Header().Set("Retry-After", tc.retryAfter)
				}
				w.WriteHeader(tc.status)
				io.WriteString(w, tc.body)
			})
			response := uploadRoute(h, "/v1/attachments/upload", "report.pdf", []byte("%PDF-1.7 report"), nil, "")
			var body struct {
				Attachment struct {
					TextContent string `json:"textContent"`
				} `json:"attachment"`
				Error api.Error `json:"error"`
			}
			json.Unmarshal(response.Body.Bytes(), &body)
			if int(calls.Load()) != tc.calls || body.Error.Code != tc.code || body.Error.Upstream != tc.upstream {
				t.Fatalf("calls=%d HTTP %d %s", calls.Load(), response.Code, response.Body.String())
			}
			if tc.code == "" && (response.Code != 200 || body.Attachment.TextContent != "converted") {
				t.Fatalf("retried conversion failed: HTTP %d %s", response.Code, response.Body.String())
			}
			if tc.code == "UPSTREAM_REFUSED" && body.Error.Message != "Could not extract content from the document. Try exporting it again or uploading a text version." {
				t.Fatalf("lost the document failure message: %s", response.Body.String())
			}
		})
	}
}

func TestDocumentConversionStopsWaitingWithItsCaller(t *testing.T) {
	var calls atomic.Int32
	h := routerHarness(t, func(w http.ResponseWriter, r *http.Request) {
		calls.Add(1)
		w.Header().Set("Retry-After", "5")
		w.WriteHeader(http.StatusTooManyRequests)
		io.WriteString(w, `{"error":{"message":"parser busy","type":"rate_limit_error","param":null,"code":"document_parser_busy"}}`)
	})
	ctx, cancel := context.WithCancel(auth.WithCallerKey(context.Background(), "free_anonymous-key"))
	defer cancel()
	time.AfterFunc(100*time.Millisecond, cancel)
	began := time.Now()
	_, err := h.attachments.Convert(ctx, "report.pdf", []byte("%PDF-1.7 report"))
	if api.AsError(err).Code != "RATE_LIMITED" || calls.Load() != 1 || time.Since(began) < 100*time.Millisecond || time.Since(began) > 2*time.Second {
		t.Fatalf("waited %v after its caller left: calls=%d err=%v", time.Since(began), calls.Load(), err)
	}
}

func TestRecordingsTranscribeThroughTheRouter(t *testing.T) {
	var plain, sampled atomic.Int32
	h := routerHarness(t, func(w http.ResponseWriter, r *http.Request) {
		file, header, err := r.FormFile("file")
		data, _ := io.ReadAll(file)
		if err != nil || r.URL.Path != "/v1/audio/transcriptions" || r.FormValue("model") != "voxtral-small-24b" || r.FormValue("response_format") != "text" || header.Filename != "memo.mp3" || string(data) != "ID3 audio" || r.Header.Get("Authorization") != "Bearer "+tradedTokenOf(chatTokenOf("alice")) {
			t.Errorf("router got %s %s model %q auth %q", r.Method, r.URL.Path, r.FormValue("model"), r.Header.Get("Authorization"))
		}
		switch r.FormValue("temperature") {
		case "":
			plain.Add(1)
		case "0.5":
			sampled.Add(1)
		default:
			t.Errorf("router got the temperature %q", r.FormValue("temperature"))
		}
		io.WriteString(w, "the transcript\n")
	})
	response := uploadRoute(h, "/v1/transcriptions", "memo.mp3", []byte("ID3 audio"), nil, "alice")
	if response.Code != 200 || response.Body.String() != "{\"text\":\"the transcript\\n\"}\n" {
		t.Fatalf("HTTP %d %s", response.Code, response.Body.String())
	}
	// The recording is read once as the model reads it best and once with
	// its choices sampled.
	if plain.Load() != 1 || sampled.Load() != 1 {
		t.Fatalf("the router transcribed the recording %d times plainly and %d times sampled", plain.Load(), sampled.Load())
	}
}

// For a recording without speech the speech model writes a sentence of its
// own, and another one when its choices are sampled: such a recording
// answers no text, and one whose words come out the same both times answers
// them as the model read them best.
func TestARecordingsTranscriptIsKeptOnlyWhenItIsRepeated(t *testing.T) {
	for name, tc := range map[string]struct {
		plain, sampled string
		unchecked      bool
		text           string
	}{
		"silence":         {"La mayoría de los casos de la enfermedad de Lyme se producen en el noreste de los Estados Unidos.", "Cuando la intención es hacer de una empresa rentable, se divide en seis cuerpos.", false, ""},
		"no words":        {".", ".", false, ""},
		"speech":          {"Please remind me to call my sister.", "please remind me to call my sister", false, "Please remind me to call my sister."},
		"no second read":  {"Please remind me to call my sister.", "", true, "Please remind me to call my sister."},
		"nothing sampled": {"Bye.", "", false, ""},
	} {
		t.Run(name, func(t *testing.T) {
			h := routerHarness(t, func(w http.ResponseWriter, r *http.Request) {
				r.FormFile("file")
				switch {
				case r.FormValue("temperature") == "":
					io.WriteString(w, tc.plain)
				case tc.unchecked:
					w.WriteHeader(http.StatusServiceUnavailable)
				default:
					io.WriteString(w, tc.sampled)
				}
			})
			response := uploadRoute(h, "/v1/transcriptions", "memo.webm", []byte("webm audio"), nil, "alice")
			var body struct {
				Text *string `json:"text"`
			}
			if json.Unmarshal(response.Body.Bytes(), &body); response.Code != 200 || body.Text == nil || *body.Text != tc.text {
				t.Fatalf("HTTP %d %s, want the text %q", response.Code, response.Body.String(), tc.text)
			}
		})
	}
}

// A recording counts as one request though it is transcribed twice: both
// transcripts report usage under the recording, and only the one that is
// kept is billed, so that the check costs its caller nothing.
func TestARecordingIsBilledOnce(t *testing.T) {
	var mu sync.Mutex
	usages := map[bool]usagereporting.Context{}
	h := routerHarness(t, func(w http.ResponseWriter, r *http.Request) {
		r.FormFile("file")
		usage, signed, err := usagereporting.FromHeaders(r.Header, "test-usage-secret", time.Now(), time.Minute)
		if err != nil || !signed {
			t.Errorf("a transcript carried no signed usage: %v", err)
		}
		mu.Lock()
		usages[r.FormValue("temperature") != ""] = usage
		mu.Unlock()
		io.WriteString(w, "Please remind me to call my sister.")
	})
	if response := uploadRoute(h, "/v1/transcriptions", "memo.webm", []byte("webm audio"), nil, "alice"); response.Code != 200 {
		t.Fatalf("HTTP %d %s", response.Code, response.Body.String())
	}
	mu.Lock()
	defer mu.Unlock()
	kept, sampled := usages[false], usages[true]
	if len(usages) != 2 || !kept.BillCustomerRequest || sampled.BillCustomerRequest {
		t.Fatalf("the kept transcript was billed %v and the sampled one %v, of %d transcripts", kept.BillCustomerRequest, sampled.BillCustomerRequest, len(usages))
	}
	for _, usage := range usages {
		if usage.ContextID == "" || usage.ContextID != kept.ContextID || usage.RootRequestID != usage.ContextID || usage.ParentService != "harness" || usage.Depth != 1 || usage.APIKeyHash == "" || usage.APIKeyHash != kept.APIKeyHash {
			t.Fatalf("a transcript's usage is not the recording's: %+v, beside %+v", usage, kept)
		}
	}
}

// A speech model that keeps talking fails its transcription at the deadline
// and is asked to stop, rather than holding its caller until it ends.
func TestATranscriptionThatRunsOnFailsAtItsDeadline(t *testing.T) {
	deadline := attach.TranscriptionDeadline
	attach.TranscriptionDeadline = 100 * time.Millisecond
	t.Cleanup(func() { attach.TranscriptionDeadline = deadline })
	// A recording is transcribed twice, and both transcripts are asked to stop.
	const transcripts = 2
	stopped := make(chan struct{}, transcripts)
	h := routerHarness(t, func(w http.ResponseWriter, r *http.Request) {
		io.Copy(io.Discard, r.Body)
		select {
		case <-r.Context().Done():
			stopped <- struct{}{}
		case <-time.After(10 * time.Second):
		}
	})
	began := time.Now()
	response := uploadRoute(h, "/v1/transcriptions", "memo.mp3", []byte("ID3 audio"), nil, "alice")
	var body struct {
		Error api.Error `json:"error"`
	}
	json.Unmarshal(response.Body.Bytes(), &body)
	if response.Code != http.StatusGatewayTimeout || body.Error.Code != "UPSTREAM_REFUSED" || body.Error.Action != api.ActionRetry || time.Since(began) > 5*time.Second {
		t.Fatalf("after %v: HTTP %d %s", time.Since(began), response.Code, response.Body.String())
	}
	for asked := 0; asked < transcripts; asked++ {
		select {
		case <-stopped:
		case <-time.After(5 * time.Second):
			t.Fatalf("the speech model was asked to stop %d of its %d transcripts", asked, transcripts)
		}
	}
}

// Each group of files the session's composer offers is what uploads take,
// up to the group's size, and text, which is read whole, has its own.
func TestTheComposerOffersWhatUploadsAccept(t *testing.T) {
	h := routerHarness(t, func(w http.ResponseWriter, r *http.Request) { w.WriteHeader(http.StatusServiceUnavailable) })
	// Small limits stand in for the real ones, which take tens of MiB to reach.
	for i, g := range attach.AttachmentGroups {
		saved := g.MaxBytes
		g.MaxBytes = 16 * (i + 1)
		t.Cleanup(func() { g.MaxBytes = saved })
	}
	var session struct {
		Composer struct {
			Attachments, ProjectDocuments []attach.UploadGroup
			PasteAsFileChars              int
			DictationMaxSeconds           int
			DictationSegmentSeconds       int
		} `json:"composer"`
	}
	json.Unmarshal(postRoute(h, "/v1/session", api.Object{}, "").Body.Bytes(), &session)
	offered := session.Composer
	limitOf := func(groups []attach.UploadGroup, ext string) int {
		for _, g := range groups {
			if slices.Contains(g.Accept, ext) {
				return g.MaxBytes
			}
		}
		return 0
	}
	if slices.Contains([]int{limitOf(offered.Attachments, ".png"), limitOf(offered.Attachments, ".pdf"), limitOf(offered.Attachments, ".mp3"), limitOf(offered.ProjectDocuments, ".pdf"), limitOf(offered.ProjectDocuments, ".txt")}, 0) ||
		limitOf(offered.Attachments, ".txt") == limitOf(offered.Attachments, ".png") || limitOf(offered.Attachments, ".srt") != limitOf(offered.Attachments, ".txt") || limitOf(offered.ProjectDocuments, ".png") == 0 || offered.PasteAsFileChars == 0 || offered.DictationMaxSeconds == 0 || offered.DictationSegmentSeconds == 0 {
		t.Fatalf("the composer offers %+v", offered)
	}
	if limitOf(offered.Attachments, ".heic") != limitOf(offered.Attachments, ".png") || limitOf(offered.Attachments, ".heif") != limitOf(offered.Attachments, ".png") {
		t.Fatalf("the composer does not offer iPhone photos as images: %+v", offered.Attachments)
	}
	refusal := func(name string, size int) api.Error {
		data := bytes.Repeat([]byte("x"), size)
		// A file of no type uploads take is refused unless it reads as text.
		if filepath.Ext(name) == ".exe" {
			data[0] = 0
		}
		w := uploadRoute(h, "/v1/attachments/upload", name, data, nil, "alice")
		var body struct {
			Error api.Error `json:"error"`
		}
		json.Unmarshal(w.Body.Bytes(), &body)
		return body.Error
	}
	const unknownType = "Unsupported file type"
	if refusal("file.exe", 1).Message != unknownType {
		t.Fatal("an unknown file type was not refused as one")
	}
	for _, groups := range [][]attach.UploadGroup{offered.Attachments, offered.ProjectDocuments} {
		for _, g := range groups {
			for _, ext := range g.Accept {
				if e := refusal("file"+ext, g.MaxBytes); e.Code == "ATTACHMENT_TOO_LARGE" || e.Message == unknownType {
					t.Errorf("uploads refuse a %s of %d bytes: %s", ext, g.MaxBytes, e.Message)
				}
				if e := refusal("file"+ext, g.MaxBytes+1); e.Code != "ATTACHMENT_TOO_LARGE" {
					t.Errorf("uploads take a %s over its %d bytes: %s", ext, g.MaxBytes, e.Code)
				}
			}
		}
	}
}

// A client that scales an image down as the session's composer says before
// uploading it keeps all the copy models read would keep of the image: the
// copy of what it uploads is the size of the image's own. A long image it
// uploads no larger than that copy, which the harness keeps as it is.
func TestAnImageScaledAsTheComposerSaysKeepsWhatModelsRead(t *testing.T) {
	h, _, _ := testChatHarness(t, nil)
	var session struct {
		Composer struct {
			Attachments []attach.UploadGroup
		} `json:"composer"`
	}
	json.Unmarshal(postRoute(h, "/v1/session", api.Object{}, "").Body.Bytes(), &session)
	var images attach.UploadGroup
	for _, g := range session.Composer.Attachments {
		if slices.Contains(g.Accept, ".png") {
			images = g
		}
	}
	for _, tc := range []struct {
		width, height int
		long          bool
	}{
		{4096, 3072, false},
		{1179, 2556, false},
		{1024, 2 * convert.ModelStripSide, true},
		{3072, 12000, true},
	} {
		scale := min(1, float64(images.ImageMaxSide)/float64(min(tc.width, tc.height)), float64(images.ImageMaxLongSide)/float64(max(tc.width, tc.height)))
		width, height := max(1, int(float64(tc.width)*scale)), max(1, int(float64(tc.height)*scale))
		var source bytes.Buffer
		png.Encode(&source, image.NewGray(image.Rect(0, 0, width, height)))
		var uploaded struct {
			Attachment domain.Attachment `json:"attachment"`
		}
		json.Unmarshal(uploadRoute(h, "/v1/attachments/upload", "image.png", source.Bytes(), nil, "alice").Body.Bytes(), &uploaded)
		copyWidth, copyHeight := convert.ModelCopySize(tc.width, tc.height)
		if copied := decodedImage(uploaded.Attachment.Base64); copied != fmt.Sprintf("jpeg %dx%d <nil>", copyWidth, copyHeight) || tc.long && (copyWidth != width || copyHeight != height) {
			t.Errorf("an image of %dx%d uploaded at %dx%d: a copy for models of %s, not %dx%d", tc.width, tc.height, width, height, copied, copyWidth, copyHeight)
		}
	}
}

// A file of a type uploads do not take is read as text when it sniffs as
// text, and text that is not all UTF-8 is read with replacement characters,
// as the web client read both. A turn takes such a file back.
func TestFilesThatReadAsTextAreTakenAsText(t *testing.T) {
	h, rows, key := testChatHarness(t, nil)
	mostlyText := append(bytes.Repeat([]byte("a"), 99), 0xff)
	for _, tc := range []struct {
		name string
		data []byte
		text string
		code string
	}{
		{"Dockerfile", []byte("FROM scratch\n"), "FROM scratch\n", ""},
		{"notes.custom", mostlyText, strings.Repeat("a", 99) + "\ufffd", ""},
		{"sales.csv", []byte("caf\xe9,3"), "caf\ufffd,3", ""},
		{"program.bin", []byte("MZ\x00\x01"), "", "ATTACHMENT_UNSUPPORTED"},
		{"noise.dat", bytes.Repeat([]byte{'a', 0xff}, 50), "", "ATTACHMENT_UNSUPPORTED"},
	} {
		w := uploadRoute(h, "/v1/attachments/upload", tc.name, tc.data, nil, "alice")
		var got struct {
			Attachment domain.Attachment `json:"attachment"`
			Error      api.Error         `json:"error"`
		}
		json.Unmarshal(w.Body.Bytes(), &got)
		if got.Error.Code != tc.code || got.Attachment.TextContent != tc.text || tc.code == "" && (got.Attachment.Kind != "document" || got.Attachment.FileName != tc.name) {
			t.Errorf("%s: HTTP %d %s", tc.name, w.Code, w.Body.String())
		}
	}
	// Text that replacement characters make longer than the limit is refused
	// at upload rather than by the turn that sends it.
	saved := attach.TextUploads.MaxBytes
	attach.TextUploads.MaxBytes = 8
	w := uploadRoute(h, "/v1/attachments/upload", "notes.txt", []byte("\xffa\xffa\xffa"), nil, "alice")
	attach.TextUploads.MaxBytes = saved
	if w.Code != http.StatusRequestEntityTooLarge || !strings.Contains(w.Body.String(), "ATTACHMENT_TOO_LARGE") {
		t.Errorf("text longer than its limit once read: HTTP %d %s", w.Code, w.Body.String())
	}
	in := sendInput(key)
	in["attachments"] = []any{api.Object{"id": "att_docker", "kind": "document", "fileName": "Dockerfile", "mimeType": "text/plain; charset=utf-8", "textContent": "FROM scratch\n"}}
	events := eventsIn(t, postRoute(h, "/v1/threads/turn", in, "alice"))
	if last := events[len(events)-1]; last.Type != "RUN_FINISHED" {
		t.Fatalf("a turn attaching a text file of no known type ended with %+v", last)
	}
	if held := storedChat(t, rows, key, events[0].ThreadID).Messages[0].Attachments; len(held) != 1 || held[0].FileName != "Dockerfile" {
		t.Fatalf("the chat holds %+v", held)
	}
}

// A file of a text type uploads take is read whole as text, and one that
// holds binary data, as a binary property list does, is refused as not text.
func TestTextTypesAreReadWholeUnlessBinary(t *testing.T) {
	h, _, _ := testChatHarness(t, nil)
	captions := "1\n00:00:01,000 --> 00:00:02,500\nWelcome aboard\n"
	binaryPlist := "bplist00\xd1\x01\x02TNameUNotes\x08\x0b\x10\x00\x00\x00\x00\x00\x00\x01\x01\x00\x00\x00\x00\x00\x00\x00\x03\x00\x00\x00\x00\x00\x00\x00\x00\x00\x00\x00\x00\x00\x00\x00\x16"
	for _, tc := range []struct{ name, data, text, code, message string }{
		{"captions.srt", captions, captions, "", ""},
		{"Info.plist", binaryPlist, "", "ATTACHMENT_UNSUPPORTED", "Text uploads must contain UTF-8 text"},
	} {
		w := uploadRoute(h, "/v1/attachments/upload", tc.name, []byte(tc.data), nil, "alice")
		var got struct {
			Attachment domain.Attachment `json:"attachment"`
			Error      api.Error         `json:"error"`
		}
		json.Unmarshal(w.Body.Bytes(), &got)
		if got.Error.Code != tc.code || got.Error.Message != tc.message || got.Attachment.TextContent != tc.text || tc.code == "" && got.Attachment.Kind != "document" {
			t.Errorf("%s: HTTP %d %s", tc.name, w.Code, w.Body.String())
		}
	}
}

// An upload a turn sends back is held to what uploads make: a file of a
// type they take, of a kind its type makes, no larger than they take, and an
// image with its bytes, no larger than the copy an upload makes for models. A
// copy already within it is kept as it is, as a long strip longer than a
// photo's copy is.
func TestATurnsUploadIsHeldToWhatUploadsMake(t *testing.T) {
	h, rows, key := testChatHarness(t, nil)
	picture := func(width, height int) []byte {
		var b bytes.Buffer
		png.Encode(&b, image.NewRGBA(image.Rect(0, 0, width, height)))
		return b.Bytes()
	}
	turn := func(attachments ...api.Object) *httptest.ResponseRecorder {
		in := sendInput(key)
		api.Obj(in["options"])["model"] = "auto"
		sent := []any{}
		for _, a := range attachments {
			sent = append(sent, a)
		}
		in["attachments"] = sent
		return postRoute(h, "/v1/threads/turn", in, "alice")
	}
	large, small, strip := picture(2000, 1000), picture(100, 10), picture(2000, 10)
	events := eventsIn(t, turn(api.Object{"id": "att_large", "kind": "image", "fileName": "large.png", "mimeType": "image/png", "base64": base64.StdEncoding.EncodeToString(large), "thumbnail": "dGh1bWI="},
		api.Object{"id": "att_small", "kind": "image", "fileName": "small.png", "mimeType": "image/png", "base64": base64.StdEncoding.EncodeToString(small), "thumbnail": "dGh1bWI="},
		api.Object{"id": "att_strip", "kind": "image", "fileName": "strip.png", "mimeType": "image/png", "base64": base64.StdEncoding.EncodeToString(strip), "thumbnail": "dGh1bWI="}))
	chat := storedChat(t, rows, key, events[0].ThreadID)
	dimensions := func(encoded []byte) string {
		config, format, err := image.DecodeConfig(bytes.NewReader(encoded))
		return fmt.Sprintf("%s %dx%d %v", format, config.Width, config.Height, err)
	}
	stored := chat.Messages[0].Attachments
	thumbnail, _ := base64.StdEncoding.DecodeString(stored[0].Thumbnail)
	if copied := attachmentBytes(t, rows, stored[0]); dimensions(copied) != "jpeg 1536x768 <nil>" || dimensions(thumbnail) != "jpeg 256x128 <nil>" {
		t.Fatalf("a large image was kept as %s with a thumbnail of %s", dimensions(copied), dimensions(thumbnail))
	}
	for i, sent := range [][]byte{small, strip} {
		if kept := stored[i+1]; !bytes.Equal(attachmentBytes(t, rows, kept), sent) || kept.Thumbnail != "dGh1bWI=" {
			t.Fatalf("an image within the bounds was changed: %+v", kept)
		}
	}
	// Small limits stand in for the real ones, which take tens of MiB to reach.
	for _, g := range []*attach.UploadGroup{&attach.TextUploads, &attach.ImageUploads} {
		saved := g.MaxBytes
		g.MaxBytes = 64
		t.Cleanup(func() { g.MaxBytes = saved })
	}
	for _, tc := range []struct {
		name       string
		attachment api.Object
		code       string
	}{
		{"unknown type", api.Object{"kind": "document", "fileName": "run.exe", "base64": base64.StdEncoding.EncodeToString([]byte{0, 1, 2})}, "ATTACHMENT_UNSUPPORTED"},
		{"wrong kind", api.Object{"kind": "image", "fileName": "notes.txt", "textContent": "text"}, "ATTACHMENT_UNSUPPORTED"},
		{"long text", api.Object{"kind": "document", "fileName": "notes.txt", "textContent": strings.Repeat("x", 65)}, "ATTACHMENT_TOO_LARGE"},
		{"large image", api.Object{"kind": "image", "fileName": "small.png", "base64": base64.StdEncoding.EncodeToString(small)}, "ATTACHMENT_TOO_LARGE"},
		{"not an image", api.Object{"kind": "image", "fileName": "photo.png", "base64": base64.StdEncoding.EncodeToString([]byte("not an image"))}, "ATTACHMENT_UNSUPPORTED"},
		{"image without its bytes", api.Object{"kind": "image", "fileName": "photo.png", "thumbnail": "dGh1bWI="}, "BAD_REQUEST"},
	} {
		tc.attachment["id"] = "att_refused"
		w := turn(tc.attachment)
		var refused struct {
			Error api.Error `json:"error"`
		}
		json.Unmarshal(w.Body.Bytes(), &refused)
		if refused.Error.Code != tc.code {
			t.Errorf("%s: HTTP %d %s", tc.name, w.Code, w.Body.String())
		}
	}
	events = eventsIn(t, turn(api.Object{"id": "att_text", "kind": "document", "fileName": "notes.txt", "textContent": strings.Repeat("x", 64)}))
	if events[len(events)-1].Type != "RUN_FINISHED" {
		t.Fatalf("text at the limit ended with %+v", events[len(events)-1])
	}
	held := storedChat(t, rows, key, events[0].ThreadID).Messages[0].Attachments
	if len(held) != 1 || held[0].FileName != "notes.txt" {
		t.Fatalf("the chat holds %+v", held)
	}
	if content, err := attach.DecodeDocument(attachmentBytes(t, rows, held[0])); err != nil || content.TextContent != strings.Repeat("x", 64) {
		t.Fatalf("the stored document holds %+v: %v", content, err)
	}
}

// declaredPNG is a PNG that declares its size but holds one pixel, so only
// decoding it whole fails.
func declaredPNG(width, height int) []byte {
	var b bytes.Buffer
	png.Encode(&b, image.NewGray(image.Rect(0, 0, 1, 1)))
	data := b.Bytes()
	binary.BigEndian.PutUint32(data[16:], uint32(width))
	binary.BigEndian.PutUint32(data[20:], uint32(height))
	binary.BigEndian.PutUint32(data[29:], crc32.ChecksumIEEE(data[12:29]))
	return data
}

// declaredTIFF is a TIFF header that declares a grey image of its size,
// without the image.
func declaredTIFF(width, height uint32) []byte {
	// Each entry is a tag, its type (3 short, 4 long), a count of one, and
	// its value.
	entries := [][3]uint32{{256, 4, width}, {257, 4, height}, {258, 3, 8}, {259, 3, 1}, {262, 3, 1}, {273, 4, 8}, {277, 3, 1}, {278, 4, height}, {279, 4, 1}}
	data := binary.LittleEndian.AppendUint16([]byte("II*\x00\x08\x00\x00\x00"), uint16(len(entries)))
	for _, e := range entries {
		data = binary.LittleEndian.AppendUint16(data, uint16(e[0]))
		data = binary.LittleEndian.AppendUint16(data, uint16(e[1]))
		data = binary.LittleEndian.AppendUint32(data, 1)
		data = binary.LittleEndian.AppendUint32(data, e[2])
	}
	return binary.LittleEndian.AppendUint32(data, 0)
}

// The images a turn sends to be resized hold together no more pixels than
// one image may, and a turn past that is refused before any is decoded.
func TestATurnResizesNoMorePixelsThanOneImageHolds(t *testing.T) {
	h, _, key := testChatHarness(t, nil)
	const width = 5000
	for _, tc := range []struct {
		height, status int
		code           string
	}{
		{attach.MaxTurnResizePixels / 2 / width, 415, "ATTACHMENT_UNSUPPORTED"},
		{attach.MaxTurnResizePixels/2/width + 1, 413, "ATTACHMENT_TOO_LARGE"},
	} {
		encoded := base64.StdEncoding.EncodeToString(declaredPNG(width, tc.height))
		in := sendInput(key)
		in["attachments"] = []any{
			api.Object{"id": "att_first", "kind": "image", "fileName": "first.png", "base64": encoded},
			api.Object{"id": "att_second", "kind": "image", "fileName": "second.png", "base64": encoded},
		}
		w := postRoute(h, "/v1/threads/turn", in, "alice")
		var refused struct {
			Error api.Error `json:"error"`
		}
		json.Unmarshal(w.Body.Bytes(), &refused)
		if w.Code != tc.status || refused.Error.Code != tc.code {
			t.Errorf("two images of %dx%d: HTTP %d %s", width, tc.height, w.Code, w.Body.String())
		}
	}
	// An image declaring more pixels than a count holds is past the budget,
	// not under it.
	in := sendInput(key)
	in["attachments"] = []any{api.Object{"id": "att_vast", "kind": "image", "fileName": "vast.tiff", "base64": base64.StdEncoding.EncodeToString(declaredTIFF(math.MaxUint32, math.MaxUint32))}}
	w := postRoute(h, "/v1/threads/turn", in, "alice")
	var refused struct {
		Error api.Error `json:"error"`
	}
	if json.Unmarshal(w.Body.Bytes(), &refused); w.Code != 413 || refused.Error.Code != "ATTACHMENT_TOO_LARGE" {
		t.Errorf("an image of %dx%d: HTTP %d %.300s", uint32(math.MaxUint32), uint32(math.MaxUint32), w.Code, w.Body.String())
	}
}

// An upload refuses an image longer on one side than it may resize before
// decoding it, and resizes one of that length.
func TestAnUploadRefusesAnImageTooLongToResize(t *testing.T) {
	h, _, _ := testChatHarness(t, nil)
	const longestSide = 65_535
	// Each image decodes, so only the check before decoding refuses one.
	long := func(width, height int) []byte {
		var source bytes.Buffer
		png.Encode(&source, image.NewGray(image.Rect(0, 0, width, height)))
		return source.Bytes()
	}
	for _, size := range []image.Point{{1, longestSide + 1}, {longestSide + 1, 1}} {
		w := uploadRoute(h, "/v1/attachments/upload", "long.png", long(size.X, size.Y), nil, "alice")
		var refused struct {
			Error api.Error `json:"error"`
		}
		json.Unmarshal(w.Body.Bytes(), &refused)
		if w.Code != 415 || refused.Error.Code != "ATTACHMENT_UNSUPPORTED" || !strings.Contains(refused.Error.Message, "pixel limit") {
			t.Errorf("an image of %dx%d: HTTP %d %s", size.X, size.Y, w.Code, w.Body.String())
		}
	}
	w := uploadRoute(h, "/v1/attachments/upload", "tall.png", long(1, longestSide), nil, "alice")
	var uploaded struct {
		Attachment domain.Attachment `json:"attachment"`
	}
	json.Unmarshal(w.Body.Bytes(), &uploaded)
	modelCopy, _ := base64.StdEncoding.DecodeString(uploaded.Attachment.Base64)
	if config, _, err := image.DecodeConfig(bytes.NewReader(modelCopy)); err != nil || config.Width != 1 || config.Height != convert.ModelStripSide {
		t.Fatalf("an image of 1x%d: HTTP %d, a copy for models of %+v: %v", longestSide, w.Code, config, err)
	}
}

// An upload keeps the copy models read of a photo, and of a phone's
// screenshot, no longer than ModelImageSide, as it always has, and of a long
// image as a strip that keeps its width up to ModelImageSide, so its text
// stays legible.
func TestALongImageKeepsItsWidthForModels(t *testing.T) {
	h, _, _ := testChatHarness(t, nil)
	for _, tc := range []struct {
		name          string
		width, height int
		copied        string
	}{
		{"photo.png", 4000, 3000, "jpeg 1536x1152 <nil>"},
		{"screenshot.png", 1179, 2556, "jpeg 708x1536 <nil>"},
		{"scrolling.png", 1000, 8000, "jpeg 1000x8000 <nil>"},
		{"retina.png", 2000, 8000, "jpeg 1536x6144 <nil>"},
	} {
		var source bytes.Buffer
		png.Encode(&source, image.NewGray(image.Rect(0, 0, tc.width, tc.height)))
		var uploaded struct {
			Attachment domain.Attachment `json:"attachment"`
		}
		w := uploadRoute(h, "/v1/attachments/upload", tc.name, source.Bytes(), nil, "alice")
		if json.Unmarshal(w.Body.Bytes(), &uploaded); decodedImage(uploaded.Attachment.Base64) != tc.copied {
			t.Errorf("an image of %dx%d: HTTP %d, a copy for models of %s", tc.width, tc.height, w.Code, decodedImage(uploaded.Attachment.Base64))
		}
	}
}

// An image keeps one form from its upload to every place a chat holds or
// shows it: the upload's descriptor carries the copy models read, a stored
// chat keeps that copy in its blob, and views and device chats name the
// same fields without the bytes or the blob's key.
func TestAnImageKeepsOneFormFromUploadToView(t *testing.T) {
	h, rows, key := testChatHarness(t, nil)
	var source bytes.Buffer
	png.Encode(&source, image.NewRGBA(image.Rect(0, 0, 2000, 1000)))
	upload := uploadRoute(h, "/v1/attachments/upload", "photo.png", source.Bytes(), nil, "alice")
	var uploaded struct {
		Attachment api.Object `json:"attachment"`
	}
	json.Unmarshal(upload.Body.Bytes(), &uploaded)
	sent := uploaded.Attachment
	shown := []string{"fileName", "id", "kind", "mimeType", "size", "thumbnail"}
	if got := slices.Sorted(maps.Keys(sent)); upload.Code != 200 || !slices.Equal(got, slices.Sorted(slices.Values(append(shown, "base64")))) || sent["kind"] != "image" || api.Int(sent["size"]) != source.Len() {
		t.Fatalf("upload: HTTP %d %v", upload.Code, sent)
	}
	modelCopy, _ := base64.StdEncoding.DecodeString(api.Str(sent["base64"]))
	if config, format, err := image.DecodeConfig(bytes.NewReader(modelCopy)); err != nil || format != "jpeg" || config.Width != 1536 {
		t.Fatalf("the upload's copy for models is %s %+v: %v", format, config, err)
	}
	fieldsOf := func(a any) []string { return slices.Sorted(maps.Keys(api.Obj(a))) }
	in := sendInput(key)
	api.Obj(in["options"])["model"] = "auto"
	in["attachments"] = []any{sent}
	events := finishedRun(t, h, "/v1/threads/turn", in)
	thread := events[0].ThreadID
	row, _ := rows.Load(context.Background(), &auth.Principal{ID: "alice"}, key, "chat", thread)
	stored := api.Obj(api.Arr(api.Obj(api.Arr(rowJSON(row)["messages"])[0])["attachments"])[0])
	if got := fieldsOf(stored); !slices.Equal(got, []string{"encryptionKey", "fileName", "id", "kind", "mimeType", "size", "storageThreadId", "thumbnail"}) || stored["thumbnail"] != sent["thumbnail"] || !bytes.Equal(attachmentBytes(t, rows, mustRead(domain.ReadThreadRow(row)).Messages[0].Attachments[0]), modelCopy) {
		t.Fatalf("the chat stored %v", stored)
	}
	var window struct {
		Messages []api.Object `json:"messages"`
	}
	json.Unmarshal(postRoute(h, "/v1/threads/get", api.Object{"key": keyBase64(key), "id": thread}, "alice").Body.Bytes(), &window)
	views := []any{api.Arr(api.Obj(api.Arr(eventOfType(events, "MESSAGES_SNAPSHOT").Messages)[0])["attachments"])[0], api.Arr(window.Messages[0]["attachments"])[0]}
	local := localInput("", nil)
	api.Obj(local["options"])["model"] = "auto"
	local["attachments"] = []any{sent}
	views = append(views, api.Arr(api.Obj(api.Arr(endedThread(t, h, local, "RUN_FINISHED")["messages"])[0])["attachments"])[0])
	for _, view := range views {
		if got := fieldsOf(view); !slices.Equal(got, shown) || api.Obj(view)["thumbnail"] != sent["thumbnail"] || api.Obj(view)["fileName"] != "photo.png" {
			t.Fatalf("an attachment is shown as %v", view)
		}
	}
}

// bandColors are the colors banded paints, far enough apart that a JPEG of
// them reads back as the band each pixel is in.
var bandColors = []color.RGBA{{255, 0, 0, 255}, {0, 160, 0, 255}, {0, 0, 255, 255}, {255, 255, 0, 255}, {255, 0, 255, 255}, {0, 255, 255, 255}, {0, 0, 0, 255}, {255, 255, 255, 255}}

// banded is an image of width by height painted in bands of bandColors, alike
// in height, from top to bottom.
func banded(width, height int) *image.RGBA {
	img := image.NewRGBA(image.Rect(0, 0, width, height))
	for y := range height {
		band := bandColors[y*len(bandColors)/height]
		for x := range width {
			img.SetRGBA(x, y, band)
		}
	}
	return img
}

func pngOf(img image.Image) []byte {
	var b bytes.Buffer
	png.Encode(&b, img)
	return b.Bytes()
}

// stitched is the image parts of one image were cut from, each part read
// past the TileOverlap rows it shares with the part above it. It is empty
// unless the parts are alike in width.
func stitched(t *testing.T, parts [][]byte) *image.RGBA {
	t.Helper()
	decoded := []image.Image{}
	height := convert.TileOverlap
	for _, data := range parts {
		img, _, err := image.Decode(bytes.NewReader(data))
		if err != nil {
			t.Fatal(err)
		}
		if len(decoded) > 0 && img.Bounds().Dx() != decoded[0].Bounds().Dx() {
			return &image.RGBA{}
		}
		decoded, height = append(decoded, img), height+img.Bounds().Dy()-convert.TileOverlap
	}
	if len(decoded) == 0 {
		return &image.RGBA{}
	}
	whole := image.NewRGBA(image.Rect(0, 0, decoded[0].Bounds().Dx(), height))
	y := 0
	for i, img := range decoded {
		from := img.Bounds().Min
		if i > 0 {
			from.Y += convert.TileOverlap
		}
		draw.Draw(whole, image.Rect(0, y, whole.Bounds().Dx(), height), img, from, draw.Src)
		y += img.Bounds().Max.Y - from.Y
	}
	return whole
}

// bandsDown are the bands an image shows down its middle, from the top; a
// pixel a JPEG blurred between bands is passed over.
func bandsDown(img image.Image) []int {
	const blurred = 3 * 48 * 48
	seen := []int{}
	for y := img.Bounds().Min.Y; y < img.Bounds().Max.Y; y += 4 {
		r, g, b, _ := img.At(img.Bounds().Min.X+img.Bounds().Dx()/2, y).RGBA()
		nearest, distance := 0, math.MaxInt
		for i, c := range bandColors {
			dr, dg, db := int(r>>8)-int(c.R), int(g>>8)-int(c.G), int(b>>8)-int(c.B)
			if d := dr*dr + dg*dg + db*db; d < distance {
				nearest, distance = i, d
			}
		}
		if distance < blurred && (len(seen) == 0 || seen[len(seen)-1] != nearest) {
			seen = append(seen, nearest)
		}
	}
	return seen
}

// promptParts are the parts of a message a model was sent: its shape, a T for
// each text part and an I for each image, what each text part says, and the
// JPEG each image is.
func promptParts(t *testing.T, content []any) (shape string, texts []string, images [][]byte) {
	t.Helper()
	for _, part := range content {
		p := api.Obj(part)
		switch p["type"] {
		case "text":
			shape, texts = shape+"T", append(texts, api.Str(p["text"]))
		case "image_url":
			encoded, ok := strings.CutPrefix(api.Str(api.Obj(p["image_url"])["url"]), "data:image/jpeg;base64,")
			if !ok {
				t.Fatalf("an image sent as %.40s", api.Str(api.Obj(p["image_url"])["url"]))
			}
			shape, images = shape+"I", append(images, base64Bytes(t, encoded))
		}
	}
	return shape, texts, images
}

// withinOneImage reports whether every image is no longer on either side
// than a model reads one image.
func withinOneImage(images [][]byte) bool {
	for _, data := range images {
		if cfg, _, err := image.DecodeConfig(bytes.NewReader(data)); err != nil || max(cfg.Width, cfg.Height) > convert.ModelImageSide {
			return false
		}
	}
	return true
}

// A vision model reads a long image's copy in parts no longer on either side
// than one image it reads, from the top of the image down, after a note that
// they are one image, and the longest such image in at most MaxImageTiles. A
// photo, a phone's screenshot, and the copy an older app made of a long
// image are each read whole, as they always have been.
func TestAVisionModelReadsALongImageInParts(t *testing.T) {
	var mu sync.Mutex
	var question []any
	h, _, key := testChatHarness(t, func(w http.ResponseWriter, r *http.Request) {
		prompt := lastRequest(r)
		mu.Lock()
		question = api.Arr(api.Obj(prompt[len(prompt)-2])["content"])
		mu.Unlock()
		io.WriteString(w, "data: {\"choices\":[{\"delta\":{\"content\":\"hello\"}}]}\n\ndata: [DONE]\n\n")
	})
	definition := h.models.Catalog.Get().Models[0]
	definition["multimodal"], definition["budgetWindow"] = true, 65536
	upload := func(name string, img image.Image) api.Object {
		t.Helper()
		w := uploadRoute(h, "/v1/attachments/upload", name, pngOf(img), nil, "alice")
		var body struct {
			Attachment api.Object `json:"attachment"`
		}
		if w.Code != 200 || json.Unmarshal(w.Body.Bytes(), &body) != nil {
			t.Fatalf("upload %s: HTTP %d %s", name, w.Code, w.Body)
		}
		return body.Attachment
	}
	var older bytes.Buffer
	jpeg.Encode(&older, banded(192, convert.ModelImageSide), nil)
	photo, screenshot := upload("photo.png", banded(2000, 1500)), upload("screenshot.png", banded(1179, 2556))
	in := sendInput(key)
	in["attachments"] = []any{upload("scrolling.png", banded(1000, 8000)), photo, screenshot, upload("receipt.png", banded(400, 40000)),
		api.Object{"id": "att_older", "kind": "image", "fileName": "older.jpg", "mimeType": "image/jpeg", "base64": base64.StdEncoding.EncodeToString(older.Bytes())}}
	finishedRun(t, h, "/v1/threads/turn", in)
	mu.Lock()
	defer mu.Unlock()
	// The question's own text, then each image in turn.
	shape, notes, images := promptParts(t, question)
	if want := "TT" + strings.Repeat("I", 6) + "II" + "T" + strings.Repeat("I", convert.MaxImageTiles) + "I"; shape != want {
		t.Fatalf("the model was sent parts shaped %s, not %s", shape, want)
	}
	for i, long := range []struct {
		name  string
		parts [][]byte
		strip image.Point
	}{{"scrolling.png", images[:6], image.Pt(1000, 8000)}, {"receipt.png", images[8:16], image.Pt(116, convert.ModelStripSide)}} {
		if note := notes[i+1]; !strings.Contains(note, long.name) || !strings.Contains(note, fmt.Sprintf("%d parts", len(long.parts))) {
			t.Errorf("%s was introduced as %q", long.name, note)
		}
		whole := stitched(t, long.parts)
		if bands := bandsDown(whole); !withinOneImage(long.parts) || whole.Bounds().Size() != long.strip || !slices.Equal(bands, []int{0, 1, 2, 3, 4, 5, 6, 7}) {
			t.Errorf("%s was read in parts that make up a %v image showing bands %v", long.name, whole.Bounds().Size(), bands)
		}
	}
	// What a model read of an image before long ones were read in parts: its
	// copy, converted again.
	for _, whole := range []struct {
		name       string
		sent, read []byte
	}{
		{"photo.png", base64Bytes(t, api.Str(photo["base64"])), images[6]},
		{"screenshot.png", base64Bytes(t, api.Str(screenshot["base64"])), images[7]},
		{"older.jpg", older.Bytes(), images[16]},
	} {
		if before, _, err := attach.ResizeImage(context.Background(), whole.sent); err != nil || !bytes.Equal(whole.read, before) {
			t.Errorf("%s was read as a %d-byte image, not the %d bytes it was read as: %v", whole.name, len(whole.read), len(before), err)
		}
	}
}

// A model that reads no images reads a long image through a description a
// vision model writes of all its parts, in order, with room for each part's
// text, as a long image a project keeps is described.
func TestALongImageIsDescribedFromAllItsParts(t *testing.T) {
	var mu sync.Mutex
	var described []api.Object
	h, rows, key := testChatHarness(t, func(w http.ResponseWriter, r *http.Request) {
		var body api.Object
		json.NewDecoder(r.Body).Decode(&body)
		if body["stream"] == false {
			mu.Lock()
			described = append(described, body)
			mu.Unlock()
			json.NewEncoder(w).Encode(api.Object{"choices": []api.Object{{"message": api.Object{"content": "A long page."}}}})
			return
		}
		io.WriteString(w, "data: {\"choices\":[{\"delta\":{\"content\":\"hello\"}}]}\n\ndata: [DONE]\n\n")
	})
	h.models.Offer.Get()[0].Vision = true
	long := pngOf(banded(1000, 8000))
	attachments := []any{}
	for _, file := range []struct {
		name string
		data []byte
	}{{"scrolling.png", long}, {"photo.png", pngOf(banded(2000, 1500))}} {
		var body struct {
			Attachment api.Object `json:"attachment"`
		}
		if w := uploadRoute(h, "/v1/attachments/upload", file.name, file.data, nil, "alice"); w.Code != 200 || json.Unmarshal(w.Body.Bytes(), &body) != nil {
			t.Fatalf("upload %s: HTTP %d %s", file.name, w.Code, w.Body)
		}
		attachments = append(attachments, body.Attachment)
	}
	in := sendInput(key)
	in["attachments"] = attachments
	finishedRun(t, h, "/v1/threads/turn", in)
	rows.rows["user:alice/project/plan"] = domain.StoredRow{ID: "plan", ETag: "1", Data: api.Raw(domain.Project{ID: "plan", Name: "Homework"})}
	if w := uploadRoute(h, "/v1/projects/documents/upload", "scrolling.png", long, map[string]string{"key": keyBase64(key), "projectId": "plan"}, "alice"); w.Code != 200 {
		t.Fatalf("project upload: HTTP %d %s", w.Code, w.Body)
	}
	mu.Lock()
	defer mu.Unlock()
	// The turn's long image and photo, in order, then the project's image.
	if len(described) != 3 {
		t.Fatalf("%d descriptions were asked for", len(described))
	}
	photoTokens := api.Int(described[1]["max_tokens"])
	for _, asked := range []api.Object{described[0], described[2]} {
		shape, texts, images := promptParts(t, api.Arr(api.Obj(api.Arr(asked["messages"])[0])["content"]))
		whole := stitched(t, images)
		bands := bandsDown(whole)
		if shape != "T"+strings.Repeat("I", 6) || !strings.Contains(texts[0], "6 parts") || !withinOneImage(images) || whole.Bounds().Size() != image.Pt(1000, 8000) || !slices.Equal(bands, []int{0, 1, 2, 3, 4, 5, 6, 7}) || api.Int(asked["max_tokens"]) != 6*photoTokens {
			t.Errorf("a description was asked of parts shaped %s that make up a %v image showing bands %v, in %d tokens, beside %d for a photo: %q", shape, whole.Bounds().Size(), bands, api.Int(asked["max_tokens"]), photoTokens, texts)
		}
	}
}

// photoAsSeen is how an image made from testdata/rotated-photo.heic shows:
// its format, its size, and which quarters are dark. That photo is 64x32 and
// mostly transparent, with an opaque dark top-left quarter, an Exif item, and
// an irot that turns it a quarter anticlockwise, so upright it is 32x64 and
// dark only at the bottom left.
func photoAsSeen(data []byte) string {
	img, format, err := image.Decode(bytes.NewReader(data))
	if err != nil {
		return err.Error()
	}
	b, dark := img.Bounds(), []string{}
	for _, q := range []struct {
		name string
		x, y int
	}{{"top-left", 1, 1}, {"top-right", 3, 1}, {"bottom-left", 1, 3}, {"bottom-right", 3, 3}} {
		if r, _, _, _ := img.At(b.Min.X+b.Dx()*q.x/4, b.Min.Y+b.Dy()*q.y/4).RGBA(); r>>8 < 128 {
			dark = append(dark, q.name)
		}
	}
	return fmt.Sprintf("%s %dx%d dark %v", format, b.Dx(), b.Dy(), dark)
}

const uprightPhoto = "jpeg 32x64 dark [bottom-left]"

// An iPhone's HEIC photo is converted to an upright JPEG, on white as other
// images are, without its metadata, and nothing of the HEIC is kept: an
// attachment and a project document keep the JPEG, and a HEIC original sent
// beside a client's own JPEG is dropped for that JPEG.
func TestAHEICPhotoIsKeptOnlyAsAnUprightJPEG(t *testing.T) {
	h, rows, key := testChatHarness(t, func(w http.ResponseWriter, r *http.Request) {
		json.NewEncoder(w).Encode(api.Object{"choices": []api.Object{{"message": api.Object{"content": "A dark corner."}}}})
	})
	h.models.Offer.Get()[0].Vision = true
	photo := fixture(t, "rotated-photo.heic")
	keyed := map[string]string{"key": keyBase64(key)}
	upload := func(name string, data []byte, originals ...originalPart) domain.Attachment {
		t.Helper()
		w := uploadRoute(h, "/v1/attachments/upload", name, data, keyed, "alice", originals...)
		var body struct{ Attachment domain.Attachment }
		if w.Code != 200 || json.Unmarshal(w.Body.Bytes(), &body) != nil || body.Attachment.Original == nil {
			t.Fatalf("upload %s: HTTP %d %s", name, w.Code, w.Body)
		}
		return body.Attachment
	}
	keptOf := func(a domain.Attachment) []byte {
		return attachmentBytes(t, rows, domain.Attachment{ID: a.Original.ID, EncryptionKey: a.Original.EncryptionKey})
	}
	converted := upload("IMG_2173.HEIC", photo)
	modelCopy, thumbnail, kept := base64Bytes(t, converted.Base64), base64Bytes(t, converted.Thumbnail), keptOf(converted)
	if seen := []string{photoAsSeen(modelCopy), photoAsSeen(thumbnail), photoAsSeen(kept)}; !slices.Equal(seen, []string{uprightPhoto, uprightPhoto, uprightPhoto}) {
		t.Fatalf("the model copy, thumbnail and kept file show as %q", seen)
	}
	if converted.Kind != "image" || converted.FileName != "IMG_2173.jpg" || converted.MimeType != "image/jpeg" || converted.Original.FileName != "" || bytes.Contains(kept, []byte("EXIF-MARKER")) {
		t.Fatalf("the photo was kept as %+v, %+v", converted, converted.Original)
	}
	// The same photo, its file type box sized in 64 bits rather than 32.
	longBox := append(append([]byte{0, 0, 0, 1}, "ftyp"...), binary.BigEndian.AppendUint64(nil, uint64(binary.BigEndian.Uint32(photo))+8)...)
	for _, original := range [][]byte{photo, append(longBox, photo[8:]...)} {
		if transcoded := upload("IMG_2173.jpg", modelCopy, originalPart{"IMG_2173.HEIC", original}); !bytes.Equal(keptOf(transcoded), modelCopy) || transcoded.Original.FileName != "" {
			t.Fatalf("a HEIC original opening % x was kept as %+v", original[:16], transcoded.Original)
		}
	}
	rows.rows["user:alice/project/trip"] = domain.StoredRow{ID: "trip", ETag: "1", Data: api.Raw(domain.Project{ID: "trip", Name: "Trip"})}
	var document domain.ProjectDocument
	if w := uploadRoute(h, "/v1/projects/documents/upload", "IMG_2173.HEIC", photo, map[string]string{"key": keyBase64(key), "projectId": "trip"}, "alice"); w.Code != 200 || json.Unmarshal(w.Body.Bytes(), &document) != nil {
		t.Fatalf("project photo: HTTP %d %s", w.Code, w.Body)
	}
	download := postRoute(h, "/v1/projects/documents/download", api.Object{"key": keyBase64(key), "projectId": "trip", "documentId": document.ID}, "alice")
	if document.Filename != "IMG_2173.jpg" || document.ContentType != "image/jpeg" || photoAsSeen(download.Body.Bytes()) != uprightPhoto {
		t.Fatalf("the project keeps %s (%s) as %s", document.Filename, document.ContentType, photoAsSeen(download.Body.Bytes()))
	}
	stored := [][]byte{}
	for _, token := range rows.bk.Tokens() {
		item, _ := rows.bk.Item(token)
		stored = append(stored, item.Value)
	}
	// The photo's last bytes are its coded image, in either form.
	coded := photo[len(photo)-32:]
	if len(stored) != 4 || slices.ContainsFunc(stored, func(b []byte) bool { return bytes.Contains(b, coded) }) {
		t.Fatalf("%d files stored, a HEIC among them", len(stored))
	}
}

// A HEIC the harness will not convert is refused as a bad image is, keeps
// nothing, and the uploads after it are served.
func TestAHEICTheHarnessCannotConvertIsRefused(t *testing.T) {
	h, rows, key := testChatHarness(t, nil)
	photo := fixture(t, "rotated-photo.heic")
	at := func(box string) int { return bytes.Index(photo, []byte(box)) - 4 }
	oversized := bytes.Clone(photo)
	binary.BigEndian.PutUint32(oversized[at("ispe")+12:], 8064)
	binary.BigEndian.PutUint32(oversized[at("ispe")+16:], 6048)
	sequence := append(bytes.Clone(photo), "\x00\x00\x00\x08moov"...)
	// The photo's data box is cut to its first bytes, so every item runs past it.
	cut := bytes.Clone(photo[:at("mdat")+16])
	binary.BigEndian.PutUint32(cut[at("mdat"):], 16)
	upload := func(data []byte) api.Error {
		w := uploadRoute(h, "/v1/attachments/upload", "IMG_2173.HEIC", data, map[string]string{"key": keyBase64(key)}, "alice")
		var body struct{ Error api.Error }
		json.Unmarshal(w.Body.Bytes(), &body)
		return body.Error
	}
	for _, tc := range []struct {
		name, code, message string
		data                []byte
		maxBytes            int
	}{
		{"larger than an image may be", "ATTACHMENT_TOO_LARGE", "The file exceeds the size limit for its type", photo, len(photo) - 1},
		{"declaring a 48 MP photo", "ATTACHMENT_UNSUPPORTED", "The image cannot be decoded within the pixel limit", oversized, attach.ImageUploads.MaxBytes},
		{"holding an image sequence", "ATTACHMENT_UNSUPPORTED", "The image cannot be decoded within the pixel limit", sequence, attach.ImageUploads.MaxBytes},
		{"cut short", "ATTACHMENT_UNSUPPORTED", "The image cannot be decoded within the pixel limit", cut, attach.ImageUploads.MaxBytes},
	} {
		saved := attach.ImageUploads.MaxBytes
		attach.ImageUploads.MaxBytes = tc.maxBytes
		refused := upload(tc.data)
		attach.ImageUploads.MaxBytes = saved
		if refused.Code != tc.code || refused.Message != tc.message {
			t.Errorf("a HEIC %s: %+v", tc.name, refused)
		}
	}
	if attachmentsStored(rows) != 0 || upload(photo).Code != "" {
		t.Fatalf("%d files kept for refused photos, or a good one refused after them", attachmentsStored(rows))
	}
	// Only an upload converts a HEIC, so a turn's image is never one.
	in := sendInput(key)
	in["attachments"] = []any{api.Object{"id": "att_heic", "kind": "image", "fileName": "IMG_2173.heic", "base64": base64.StdEncoding.EncodeToString(photo)}}
	var refused struct{ Error api.Error }
	if w := postRoute(h, "/v1/threads/turn", in, "alice"); json.Unmarshal(w.Body.Bytes(), &refused) != nil || refused.Error.Code != "ATTACHMENT_UNSUPPORTED" {
		t.Fatalf("a turn sending a HEIC: HTTP %d %.300s", w.Code, w.Body)
	}
}

// The harness decodes no image's pixels itself: the converter decodes each
// in a process of its own, so an image that drives it into exhausting memory
// leaves the harness's memory as it was, and a converter that hangs or writes
// without end is killed. Each such image is refused as a bad image is, as is
// one whose copies are not the JPEGs asked for.
func TestAnImageTheConverterFailsOnIsRefused(t *testing.T) {
	h, _, _ := testChatHarness(t, nil)
	refusal := func(name string, data []byte) (api.Error, time.Duration) {
		t.Helper()
		began := time.Now()
		w := uploadRoute(h, "/v1/attachments/upload", name, data, nil, "alice")
		var body struct{ Error api.Error }
		json.Unmarshal(w.Body.Bytes(), &body)
		return body.Error, time.Since(began)
	}
	const unconvertible = "The image cannot be decoded within the pixel limit"
	// 578 bytes that ask the decoder for about 320 MiB, all of it in the
	// converter's process.
	const harnessAllocation = 32 << 20
	var before, after runtime.MemStats
	runtime.ReadMemStats(&before)
	refused, took := refusal("IMG_2173.HEIC", converttest.ExtentsBomb(64))
	runtime.ReadMemStats(&after)
	if refused.Message != unconvertible || after.TotalAlloc-before.TotalAlloc > harnessAllocation || took > convert.Deadline {
		t.Fatalf("a HEIC that exhausts its decoder: %+v after %v, the harness allocating %d MiB", refused, took, (after.TotalAlloc-before.TotalAlloc)>>20)
	}
	photo := pngFixture(t, 16, 8, 110)
	converttest.Fake(t, "exec /usr/bin/yes")
	if refused, took := refusal("photo.png", photo); refused.Message != unconvertible || took > convert.Deadline {
		t.Fatalf("a converter that writes without end: %+v after %v", refused, took)
	}
	deadline := convert.Deadline
	convert.Deadline = time.Second
	t.Cleanup(func() { convert.Deadline = deadline })
	converttest.Fake(t, "exec /bin/sleep 60")
	if refused, took := refusal("photo.png", photo); refused.Message != unconvertible || took < convert.Deadline || took > 2*convert.Deadline {
		t.Fatalf("a converter that hangs: %+v after %v", refused, took)
	}
	// A model copy and a thumbnail of four bytes each, and no converted photo,
	// framed as copies are.
	converttest.Fake(t, `printf '\0\0\0\4abcd\0\0\0\4abcd\0\0\0\0'`)
	if refused, _ := refusal("photo.png", photo); refused.Message != unconvertible {
		t.Fatalf("copies that are not JPEGs: %+v", refused)
	}
}

// An upload whose body stops arriving is ended once it has sent nothing for
// a while, freeing its slot, so uploads stalled on every slot do not refuse
// the uploads after them, which wait for a slot to free; one whose body keeps
// arriving, however slowly, is served.
func TestStalledUploadsFreeTheirSlots(t *testing.T) {
	idle := attach.UploadIdle
	attach.UploadIdle = 500 * time.Millisecond
	t.Cleanup(func() { attach.UploadIdle = idle })
	h, _, _ := testChatHarness(t, nil)
	server := httptest.NewServer(h.routes())
	t.Cleanup(server.Close)

	var form bytes.Buffer
	writer := multipart.NewWriter(&form)
	file, _ := writer.CreateFormFile("file", "notes.txt")
	file.Write([]byte("remember the blue door"))
	writer.Close()

	stalled := make([]net.Conn, cap(uploadSlots))
	for i := range stalled {
		stalled[i] = postRaw(t, server, "/v1/attachments/upload", "multipart/form-data; boundary=stall", 64<<10)
		fmt.Fprintf(stalled[i], "--stall\r\nContent-Disposition: form-data; name=\"file\"; filename=\"notes.txt\"\r\n\r\n%s", strings.Repeat("x", 4<<10))
	}
	for start := time.Now(); len(uploadSlots) < cap(uploadSlots); time.Sleep(time.Millisecond) {
		if time.Since(start) > 10*time.Second {
			t.Fatalf("stalled uploads hold %d of %d slots", len(uploadSlots), cap(uploadSlots))
		}
	}
	waiting := postRaw(t, server, "/v1/attachments/upload", writer.FormDataContentType(), form.Len())
	waiting.Write(form.Bytes())
	for _, conn := range stalled {
		if r, body := rawResponse(t, conn); r.StatusCode != http.StatusRequestTimeout || !strings.Contains(body, "REQUEST_TIMEOUT") {
			t.Fatalf("a stalled upload: HTTP %d %s", r.StatusCode, body)
		}
	}
	if r, body := rawResponse(t, waiting); r.StatusCode != 200 || !strings.Contains(body, "remember the blue door") {
		t.Fatalf("an upload sent while uploads stalled on every slot: HTTP %d %s", r.StatusCode, body)
	}

	slow := postRaw(t, server, "/v1/attachments/upload", writer.FormDataContentType(), form.Len())
	body := form.Bytes()
	for piece := (len(body) + 7) / 8; len(body) > 0; body = body[min(piece, len(body)):] {
		slow.Write(body[:min(piece, len(body))])
		time.Sleep(attach.UploadIdle / 5)
	}
	if r, body := rawResponse(t, slow); r.StatusCode != 200 || !strings.Contains(body, "remember the blue door") {
		t.Fatalf("an upload whose body kept arriving: HTTP %d %s", r.StatusCode, body)
	}
}

// Stalled requests without valid credentials are refused before taking an
// upload slot, so they cannot starve authenticated uploads.
func TestUnauthenticatedUploadsTakeNoSlot(t *testing.T) {
	h, _, _ := testChatHarness(t, nil)
	server := httptest.NewServer(h.routes())
	t.Cleanup(server.Close)

	conns := make([]net.Conn, cap(uploadSlots)+2)
	for i := range conns {
		conn, err := net.Dial("tcp", server.Listener.Addr().String())
		if err != nil {
			t.Fatal(err)
		}
		t.Cleanup(func() { conn.Close() })
		fmt.Fprintf(conn, "POST /v1/attachments/upload HTTP/1.1\r\nHost: harness\r\nAuthorization: Bearer invalid-session\r\nContent-Type: multipart/form-data; boundary=stall\r\nContent-Length: 65536\r\n\r\n--stall\r\n")
		conns[i] = conn
	}
	var form bytes.Buffer
	writer := multipart.NewWriter(&form)
	file, _ := writer.CreateFormFile("file", "notes.txt")
	file.Write([]byte("still available"))
	writer.Close()
	valid := postRaw(t, server, "/v1/attachments/upload", writer.FormDataContentType(), form.Len())
	valid.Write(form.Bytes())
	if r, body := rawResponse(t, valid); r.StatusCode != http.StatusOK || !strings.Contains(body, "still available") {
		t.Fatalf("authenticated upload while unauthenticated ones stalled: HTTP %d %s", r.StatusCode, body)
	}
	for _, conn := range conns {
		if r, _ := rawResponse(t, conn); r.StatusCode != http.StatusUnauthorized {
			t.Fatalf("unauthenticated upload: HTTP %d", r.StatusCode)
		}
	}
	if len(uploadSlots) != 0 {
		t.Fatalf("unauthenticated uploads left %d slots held", len(uploadSlots))
	}
}
