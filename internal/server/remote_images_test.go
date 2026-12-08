package server

import (
	"bytes"
	"context"
	"encoding/base64"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/tinfoilsh/confidential-tinfoil-harness/internal/api"
	"github.com/tinfoilsh/confidential-tinfoil-harness/internal/remoteimage"
)

type imageFetch func(context.Context, string) (*remoteimage.Image, error)

func (fetch imageFetch) Fetch(ctx context.Context, url string) (*remoteimage.Image, error) {
	return fetch(ctx, url)
}

// A caller's images hold their slots until each answer is written, but no
// more than the caller's share of them, so another caller's image is served
// while the first caller's wait on a slow host.
func TestOneCallersImagesLeaveRoomForAnothers(t *testing.T) {
	h, _, _ := testChatHarness(t, nil)
	const slow = "https://slow.example/photo.png"
	var fetching atomic.Int32
	release := make(chan struct{})
	h.attachments.Images = imageFetch(func(ctx context.Context, url string) (*remoteimage.Image, error) {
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

func TestRemoteImagesRequireChatAccessAndReturnImagePayload(t *testing.T) {
	h, _, _ := testChatHarness(t, nil)
	const imageURL = "https://images.example.test/private.png"
	imageBytes := []byte("image bytes from the validated fetcher")
	calls := 0
	h.attachments.Images = imageFetch(func(_ context.Context, url string) (*remoteimage.Image, error) {
		calls++
		if url != imageURL {
			t.Fatalf("wrong image URL")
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
	if calls != 2 {
		t.Fatalf("expected two authenticated fetches, got %d", calls)
	}
}
