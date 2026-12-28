package server

import (
	"bytes"
	"context"
	"encoding/base64"
	"encoding/json"
	"io"
	"net"
	"net/http"
	"net/http/httptest"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/tinfoilsh/confidential-tinfoil-harness/internal/api"
	"github.com/tinfoilsh/confidential-tinfoil-harness/internal/attach"
	"github.com/tinfoilsh/confidential-tinfoil-harness/internal/remoteimage"
)

type imageFetch func(context.Context, string, bool) (*remoteimage.Image, error)

func (fetch imageFetch) Fetch(ctx context.Context, url string, animated bool) (*remoteimage.Image, error) {
	return fetch(ctx, url, animated)
}

// A caller's images hold their slots until each answer is written, but no
// more than the caller's share of them, so another caller's image is served
// while the first caller's wait on a slow host.
func TestOneCallersImagesLeaveRoomForAnothers(t *testing.T) {
	h, _, _ := testChatHarness(t, nil)
	const slow = "https://slow.example/photo.png"
	var fetching atomic.Int32
	release := make(chan struct{})
	h.attachments.Images = imageFetch(func(ctx context.Context, url string, _ bool) (*remoteimage.Image, error) {
		if url == slow {
			fetching.Add(1)
			select {
			case <-release:
			case <-ctx.Done():
			}
		}
		return &remoteimage.Image{Bytes: []byte{1, 2, 3}, ContentType: "image/png"}, nil
	})
	var alice sync.WaitGroup
	for range 32 {
		alice.Go(func() { postRoute(h, "/v1/metadata/image", api.Object{"url": slow}, "alice") })
	}
	t.Cleanup(func() { close(release); alice.Wait() })
	for start := time.Now(); fetching.Load() < 16; time.Sleep(time.Millisecond) {
		if time.Since(start) > 5*time.Second {
			t.Fatalf("alice's images took %d slots", fetching.Load())
		}
	}
	var payload remoteimage.Image
	if w := postRoute(h, "/v1/metadata/image", api.Object{"url": "https://fast.example/photo.png"}, ""); w.Code != http.StatusOK || json.Unmarshal(w.Body.Bytes(), &payload) != nil || !bytes.Equal(payload.Bytes, []byte{1, 2, 3}) {
		t.Fatalf("another caller's image beside alice's: HTTP %d %s", w.Code, w.Body.String())
	}
}

// stalledBody is a request body that stops arriving once its handler starts
// reading it, and says so on reading.
type stalledBody struct {
	reading chan<- struct{}
	release <-chan struct{}
}

func (b stalledBody) Read([]byte) (int, error) {
	b.reading <- struct{}{}
	<-b.release
	return 0, io.ErrUnexpectedEOF
}

// An image's request takes no slot while it arrives, so a caller whose
// requests stop arriving keeps its share for those that do.
func TestImageRequestsTakeNoSlotWhileTheyArrive(t *testing.T) {
	h, _, _ := testChatHarness(t, nil)
	h.attachments.Images = imageFetch(func(context.Context, string, bool) (*remoteimage.Image, error) {
		return &remoteimage.Image{Bytes: []byte{1, 2, 3}, ContentType: "image/png"}, nil
	})
	const stalled = 32
	reading, release := make(chan struct{}, stalled), make(chan struct{})
	var alice sync.WaitGroup
	for range stalled {
		alice.Go(func() {
			r := httptest.NewRequest(http.MethodPost, "/v1/metadata/image", stalledBody{reading, release})
			signIn(r, "alice")
			h.routes().ServeHTTP(httptest.NewRecorder(), r)
		})
	}
	t.Cleanup(func() { close(release); alice.Wait() })
	for i := range stalled {
		select {
		case <-reading:
		case <-time.After(5 * time.Second):
			t.Fatalf("%d of alice's %d requests reached their body", i, stalled)
		}
	}
	if w := postRoute(h, "/v1/metadata/image", api.Object{"url": "https://images.example/photo.png"}, "alice"); w.Code != http.StatusOK {
		t.Fatalf("an image beside alice's stalled requests: HTTP %d %s", w.Code, w.Body.String())
	}
}

// An image's request whose body stops arriving is ended at the read
// deadline, which does not cut short the fetch of one that arrived; an
// answer its client does not read is ended at the write deadline, so it
// gives back its slot.
func TestImageRequestsAndAnswersHaveDeadlines(t *testing.T) {
	read, write := attach.ImageRequestRead, attach.ImageResponseWrite
	attach.ImageRequestRead, attach.ImageResponseWrite = 200*time.Millisecond, 200*time.Millisecond
	t.Cleanup(func() { attach.ImageRequestRead, attach.ImageResponseWrite = read, write })
	h, _, _ := testChatHarness(t, nil)
	const slow, large = "https://slow.example/photo.png", "https://large.example/photo.png"
	// Far more than the connection buffers, so its answer's writes block.
	const largeBytes = 16 << 20
	h.attachments.Images = imageFetch(func(ctx context.Context, url string, _ bool) (*remoteimage.Image, error) {
		switch url {
		case slow:
			select {
			case <-time.After(2 * attach.ImageRequestRead):
			case <-ctx.Done():
				return nil, ctx.Err()
			}
		case large:
			return &remoteimage.Image{Bytes: make([]byte, largeBytes), ContentType: "image/png"}, nil
		}
		return &remoteimage.Image{Bytes: []byte{1, 2, 3}, ContentType: "image/png"}, nil
	})
	routes := h.routes()
	var finished atomic.Int32
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		routes.ServeHTTP(w, r)
		finished.Add(1)
	}))
	t.Cleanup(server.Close)
	request := func(url string) net.Conn {
		body := api.Raw(api.Object{"url": url})
		conn := postRawAs(t, server, "alice", "/v1/metadata/image", "application/json", len(body))
		conn.Write(body)
		return conn
	}

	stalled := postRawAs(t, server, "alice", "/v1/metadata/image", "application/json", 64)
	if r, body := rawResponse(t, stalled); r.StatusCode != http.StatusRequestTimeout {
		t.Fatalf("a request whose body stopped: HTTP %d %s", r.StatusCode, body)
	}
	if r, body := rawResponse(t, request(slow)); r.StatusCode != http.StatusOK {
		t.Fatalf("an image fetched for longer than its request may take to arrive: HTTP %d %s", r.StatusCode, body)
	}
	unread := request(large)
	for start := time.Now(); finished.Load() < 3; time.Sleep(time.Millisecond) {
		if time.Since(start) > 5*time.Second {
			t.Fatal("an answer its client does not read is still being written")
		}
	}
	unread.SetReadDeadline(time.Now().Add(10 * time.Second))
	if written, _ := io.ReadAll(unread); len(written) >= largeBytes {
		t.Fatalf("an answer its client did not read was written whole: %d bytes", len(written))
	}
}

func TestRemoteImagesRequireChatAccessAndReturnImagePayload(t *testing.T) {
	h, _, _ := testChatHarness(t, nil)
	const imageURL = "https://images.example.test/private.png"
	imageBytes := []byte("image bytes from the validated fetcher")
	calls := 0
	h.attachments.Images = imageFetch(func(_ context.Context, url string, animated bool) (*remoteimage.Image, error) {
		calls++
		if url != imageURL {
			t.Fatalf("wrong image URL")
		}
		if animated {
			return &remoteimage.Image{Bytes: imageBytes, ContentType: "image/gif"}, nil
		}
		return &remoteimage.Image{Bytes: imageBytes, ContentType: "image/png"}, nil
	})
	req := httptest.NewRequest(http.MethodPost, "/v1/metadata/image", bytes.NewReader(api.Raw(api.Object{"url": imageURL})))
	req.Header.Set("Authorization", "Bearer clerk-alice")
	req.Header.Set("Content-Type", "application/json")
	refused := httptest.NewRecorder()
	h.routes().ServeHTTP(refused, req)
	if refused.Code != http.StatusUnauthorized || calls != 0 {
		t.Fatalf("caller without chat access fetched an image: status=%d calls=%d", refused.Code, calls)
	}
	for _, user := range []string{"alice", ""} {
		answer := postRoute(h, "/v1/metadata/image", api.Object{"url": imageURL}, user)
		var payload map[string]string
		if err := json.Unmarshal(answer.Body.Bytes(), &payload); err != nil {
			t.Fatal(err)
		}
		if answer.Code != http.StatusOK || payload["image_bytes"] != base64.StdEncoding.EncodeToString(imageBytes) || payload["image_content_type"] != "image/png" || len(payload) != 2 {
			t.Fatalf("incorrect image payload: HTTP %d", answer.Code)
		}
	}
	answer := postRoute(h, "/v1/metadata/image", api.Object{"url": imageURL, "animated": true}, "alice")
	var animated remoteimage.Image
	if json.Unmarshal(answer.Body.Bytes(), &animated) != nil || animated.ContentType != "image/gif" || !bytes.Equal(animated.Bytes, imageBytes) || calls != 3 {
		t.Fatalf("animation request: %s, %d fetches", answer.Body, calls)
	}
}
