package store

import (
	"context"
	"fmt"
	"net/http"
	"slices"
	"sync"
	"testing"
	"time"

	"github.com/tinfoilsh/confidential-tinfoil-harness/internal/api"
	"github.com/tinfoilsh/confidential-tinfoil-harness/internal/controlplane/cpstub"
	"github.com/tinfoilsh/confidential-tinfoil-harness/internal/seal"
)

// probeTestDeadline is how long a test lets a check run before its
// deadline, far shorter than the check's own budget.
const probeTestDeadline = 100 * time.Millisecond

// probeLog keeps each check of a key against the rows from before the
// registry as "outcome scope rows".
type probeLog struct {
	mu   sync.Mutex
	seen []string
}

func (l *probeLog) ObserveLegacyKeyProbe(outcome, scope string, rows int) {
	l.mu.Lock()
	defer l.mu.Unlock()
	l.seen = append(l.seen, fmt.Sprintf("%s %s %d", outcome, scope, rows))
}

func (l *probeLog) checks() []string {
	l.mu.Lock()
	defer l.mu.Unlock()
	return slices.Clone(l.seen)
}

func (h *rowsHarness) probed() *probeLog {
	log := &probeLog{}
	h.store.LegacyProbes = log
	return log
}

func (h *rowsHarness) noKeyRegistered(t *testing.T) {
	t.Helper()
	current, err := h.store.CurrentKey(context.Background(), h.p)
	if err != nil || current.KeyID != nil || !current.HasData {
		t.Fatalf("current = %+v (%v), want no key over the rows from before the registry", current, err)
	}
}

// A key that opens none of the rows from before the registry, in any
// scope, is refused without naming a key, however it was made, unless it
// starts fresh; the key that sealed them is registered.
func TestAKeyThatOpensNoLegacyRowIsRefused(t *testing.T) {
	h := newRowsHarness(t)
	ctx := context.Background()
	probes := h.probed()
	old := randomKey()
	h.cp.SetBlob("profile", "profile", cpstub.Blob{ETag: 1, Body: sealLegacyV1(t, old, []byte(`{}`))})
	h.cp.SetBlob("chat", "c1", cpstub.Blob{ETag: 1, Body: sealLegacyV0(t, old, []byte(`{"id":"c1"}`))})
	h.cp.SetBlob("chat", "c2", cpstub.Blob{ETag: 1, Body: sealLegacyV0(t, old, []byte(`{"id":"c2"}`))})
	h.cp.SetBlob("project_document", "p1/d1", cpstub.Blob{ETag: 1, Body: sealLegacyV1(t, old, []byte(`{}`))})
	h.cp.SetBlob("connector", "a1", cpstub.Blob{ETag: 1, Body: sealLegacyV0(t, old, []byte(`{}`))})

	for _, via := range []string{"recovery", "manual", "passkey"} {
		_, err := h.store.RegisterKey(ctx, h.p, h.key, "*", via, "reg-"+via, nil)
		if e := api.AsError(err); e.Code != "KEY_MISMATCH" || e.KeyID != "" || e.Message != "The key opens none of the account's stored data" {
			t.Fatalf("a %s key that opens no row: %+v, want KEY_MISMATCH naming no key", via, e)
		}
		h.noKeyRegistered(t)
	}
	want := slices.Repeat([]string{"opens_none connector 5"}, 3)
	if checks := probes.checks(); !slices.Equal(checks, want) {
		t.Fatalf("checks = %q, want %q", checks, want)
	}
	if _, err := h.store.RegisterKey(ctx, h.p, old, "*", "recovery", "reg-old", nil); err != nil {
		t.Fatalf("the key that sealed the rows: %v", err)
	}
	if checks := probes.checks(); checks[len(checks)-1] != "opened profile 1" {
		t.Fatalf("checks = %q, want the last to open the profile", checks)
	}
}

// The key may open only a row in a later scope: it is registered, and the
// check writes no row.
func TestAKeyThatOpensOnlyALaterRowIsRegistered(t *testing.T) {
	h := newRowsHarness(t)
	probes := h.probed()
	old := randomKey()
	const chats = 10
	for i := range chats {
		h.cp.SetBlob("chat", fmt.Sprintf("c%03d", i), cpstub.Blob{ETag: 1, Body: sealLegacyV0(t, old, []byte(`{}`))})
	}
	h.cp.SetBlob("connector", "a1", cpstub.Blob{ETag: 1, Body: sealLegacyV0(t, h.key, []byte(`{}`))})

	if _, err := h.store.RegisterKey(context.Background(), h.p, h.key, "*", "recovery", "reg-1", nil); err != nil {
		t.Fatalf("a key that opens a later row: %v", err)
	}
	if checks := probes.checks(); !slices.Equal(checks, []string{fmt.Sprintf("opened connector %d", chats+1)}) {
		t.Fatalf("checks = %q", checks)
	}
	if stored := h.stored("connector", "a1"); stored.ETag != 1 || seal.Detect(stored.Body) != seal.VersionV0 {
		t.Fatalf("the row the key opens = %+v, want it as it was", stored)
	}
}

// A check that cannot try every row lets the key through: one over more
// rows than a listing names, over a row in its cooldown, which no listing
// names, over a row that could not be read, and over a row in no format a
// key opens. A refused credential ends it at once.
func TestAKeyCheckThatCannotTryEveryRowLetsTheKeyThrough(t *testing.T) {
	for name, tc := range map[string]struct {
		rows  int
		setUp func(h *rowsHarness)
		want  string
	}{
		"past a listing": {rows: resealPage + 1, want: fmt.Sprintf("incomplete chat %d", resealPage)},
		"in a cooldown": {rows: 2, want: "incomplete chat 1", setUp: func(h *rowsHarness) {
			h.cp.Mu.Lock()
			h.cp.MigrationFailures["chat/c0001"] = 1
			h.cp.Mu.Unlock()
		}},
		"refused": {rows: 2, want: "incomplete chat 1", setUp: func(h *rowsHarness) {
			h.cp.Mu.Lock()
			h.cp.GetBlobFailures["chat/c0000"] = []int{http.StatusUnauthorized}
			h.cp.Mu.Unlock()
		}},
		"unread": {rows: 2, want: "incomplete chat 2", setUp: func(h *rowsHarness) {
			h.cp.Mu.Lock()
			h.cp.GetBlobFailures["chat/c0001"] = []int{http.StatusInternalServerError}
			h.cp.Mu.Unlock()
		}},
		"no format": {rows: 2, want: "incomplete chat 3", setUp: func(h *rowsHarness) {
			h.cp.SetBlob("chat", "c9999", cpstub.Blob{ETag: 1, Body: []byte("x")})
		}},
	} {
		t.Run(name, func(t *testing.T) {
			h := newRowsHarness(t)
			probes := h.probed()
			old := randomKey()
			for i := range tc.rows {
				h.cp.SetBlob("chat", fmt.Sprintf("c%04d", i), cpstub.Blob{ETag: 1, Body: sealLegacyV0(t, old, []byte(`{}`))})
			}
			if tc.setUp != nil {
				tc.setUp(h)
			}
			if _, err := h.store.RegisterKey(context.Background(), h.p, h.key, "*", "recovery", "reg-1", nil); err != nil {
				t.Fatalf("register: %v", err)
			}
			if checks := probes.checks(); !slices.Equal(checks, []string{tc.want}) {
				t.Fatalf("checks = %q, want %q", checks, tc.want)
			}
		})
	}
}

// A check that runs out of time ends there, so its key is let through.
func TestAKeyCheckEndsWhenItsTimeRunsOut(t *testing.T) {
	h := newRowsHarness(t)
	h.cp.SetBlob("chat", "c1", cpstub.Blob{ETag: 1, Body: sealLegacyV0(t, randomKey(), []byte(`{}`))})
	stalled := make(chan struct{})
	t.Cleanup(func() { close(stalled) })
	h.cp.Mu.Lock()
	h.cp.CaptureHeaders = func(r *http.Request) {
		if r.URL.Path != "/api/sync/needs-migration" {
			<-stalled
		}
	}
	h.cp.Mu.Unlock()
	ctx, cancel := context.WithTimeout(context.Background(), probeTestDeadline)
	defer cancel()

	outcome, scope, tried := h.store.probeLegacyRows(ctx, h.p, seal.Key{Bytes: h.key[:], KeyIDHex: h.kid})
	if outcome != probeTimeLimit || scope != seal.ScopeChat || tried != 1 {
		t.Fatalf("check = %s in %s after %d rows, want time_limit in chat after 1", outcome, scope, tried)
	}
}
