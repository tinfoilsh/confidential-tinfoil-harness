package engine

import (
	"context"
	"encoding/json"
	"net/http"
	"testing"
	"testing/synctest"
	"time"

	"github.com/tinfoilsh/confidential-tinfoil-harness/internal/api"
	"github.com/tinfoilsh/confidential-tinfoil-harness/internal/auth"
	"github.com/tinfoilsh/confidential-tinfoil-harness/internal/controlplane"
)

type replyTransport func(*http.Request) (*http.Response, error)

func (f replyTransport) RoundTrip(req *http.Request) (*http.Response, error) { return f(req) }

func TestReplyStopsWhenItCannotKeepItsLease(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		statuses := []int{503, 204, 503, 200}
		var renewed, released int
		transport := replyTransport(func(req *http.Request) (*http.Response, error) {
			defer req.Body.Close()
			var body struct {
				Action string `json:"action"`
				ID     string `json:"reply_id"`
			}
			if err := json.NewDecoder(req.Body).Decode(&body); err != nil || body.ID != "reply" ||
				req.Header.Get("X-Clerk-User-Id") != "alice" || req.Header.Get("X-Clerk-Org-Id") != "org" ||
				req.Header.Get("X-Chat-Token") != "held" || req.Header.Get("Authorization") != "" {
				t.Error("renewal lost its reply or workspace identity")
			}
			status := http.StatusNoContent
			switch body.Action {
			case "renew":
				status = statuses[renewed]
				renewed++
			case "release":
				released++
			default:
				t.Errorf("unexpected action %q", body.Action)
			}
			return &http.Response{StatusCode: status, Body: http.NoBody}, nil
		})
		lease := &replyLease{
			client: controlplane.NewClient("https://example.invalid", &http.Client{Transport: transport}),
			caller: controlplane.Caller{UserID: "alice", OrgID: "org", JWT: "expired"},
			access: auth.NewAccess(auth.Credential{Key: "held"}, nil), id: "reply",
		}
		ctx := lease.keep(t.Context())
		synctest.Wait()
		for i := range statuses {
			<-time.After(time.Minute)
			synctest.Wait()
			if (ctx.Err() != nil) != (i+1 == len(statuses)) {
				t.Fatalf("renewal %d: cause=%v", i+1, context.Cause(ctx))
			}
		}
		lease.release()
		if renewed != len(statuses) || released != 1 || api.AsError(context.Cause(ctx)).Code != "SERVICE_BUSY" {
			t.Fatalf("lost lease: renewals=%d releases=%d cause=%v", renewed, released, context.Cause(ctx))
		}
	})
}
