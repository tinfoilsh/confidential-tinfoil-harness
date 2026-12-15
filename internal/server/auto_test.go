package server

import (
	"context"
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"sync"
	"testing"

	"github.com/tinfoilsh/confidential-tinfoil-harness/internal/api"
	"github.com/tinfoilsh/confidential-tinfoil-harness/internal/auth"
	"github.com/tinfoilsh/confidential-tinfoil-harness/internal/domain"
	"github.com/tinfoilsh/confidential-tinfoil-harness/internal/inference"
)

// An Auto turn leaves the harness under the model chosen for the level it
// asks for, with that model's reasoning parameters and without Auto's own
// options, and its reply is kept as that model's.
func TestAnAutoTurnRunsOnTheModelChosenForItsLevel(t *testing.T) {
	h, rows, key := testChatHarness(t, nil)
	var mu sync.Mutex
	var asked []api.Object
	gateway := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		switch r.URL.Path {
		case "/v1/models":
			io.WriteString(w, `{"data":[
				{"id":"kimi-k3","type":"chat","intelligence":{"low":20,"high":50},"reasoning_params":{"params":{"/v1/chat/completions":{"enable":{"reasoning_effort":"$EFFORT"}}}}},
				{"id":"small","type":"chat","intelligence":{"off":5}}]}`)
		case "/v1/chat/completions":
			var body api.Object
			json.NewDecoder(r.Body).Decode(&body)
			mu.Lock()
			asked = append(asked, body)
			mu.Unlock()
			fmt.Fprintf(w, "data: {\"model\":%q,\"choices\":[{\"delta\":{\"content\":\"answer\"}}]}\n\ndata: [DONE]\n\n", body["model"])
		default:
			http.NotFound(w, r)
		}
	}))
	defer gateway.Close()
	service := &inference.Service{URL: gateway.URL, Client: &http.Client{Transport: &auth.CallerTransport{Inner: gateway.Client().Transport, UsageSecret: "test-usage-secret"}}}
	h.models.Services["gateway"] = service
	h.models.ChooseAuto(service)
	if err := h.models.RefreshAuto(context.Background()); err != nil {
		t.Fatal(err)
	}
	for _, tc := range []struct {
		level, model string
		effort       any
	}{{"max", "kimi-k3", "high"}, {"instant", "small", nil}} {
		input := sendInput(key)
		api.Obj(input["options"])["model"], api.Obj(input["options"])["autoIntelligence"] = "auto", tc.level
		events := eventsIn(t, postRoute(h, "/v1/threads/turn", input, "alice"))
		if last := events[len(events)-1]; last.Type != "RUN_FINISHED" {
			t.Fatalf("level %s: the run ended with %s %s", tc.level, last.Type, last.Message)
		}
		mu.Lock()
		sent := asked[len(asked)-1]
		mu.Unlock()
		if _, options := sent["auto_model_options"]; sent["model"] != tc.model || sent["reasoning_effort"] != tc.effort || options {
			t.Fatalf("level %s: the gateway took model %v effort %v options %v", tc.level, sent["model"], sent["reasoning_effort"], sent["auto_model_options"])
		}
		row, err := rows.Load(context.Background(), &auth.Principal{ID: "alice"}, key, "chat", events[0].ThreadID)
		if err != nil {
			t.Fatal(err)
		}
		if reply := mustRead(domain.ReadThreadRow(row)).Messages[1]; reply.Model != tc.model {
			t.Fatalf("level %s: the reply is kept as %q's", tc.level, reply.Model)
		}
	}
}
