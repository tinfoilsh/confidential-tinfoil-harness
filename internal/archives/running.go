package archives

import (
	"sync"

	"github.com/tinfoilsh/confidential-tinfoil-harness/internal/api"
	"github.com/tinfoilsh/confidential-tinfoil-harness/internal/auth"
)

// Archives of one kind run one per caller at a time, and a few at once. A
// signed-out caller's exports hold only the chats its browser tab keeps,
// which last as long as the tab: each is smaller than a signed-in caller's,
// so together they hold a small share of the scratch space signed-in callers
// need. An import's request holds a chat of its archive at a time while it
// reads it: at most maxChatContent of its attachments, and as much again as
// it writes the chat, so maxImports of them hold about 8 GiB of the
// enclave's 64. The job that then stores a cloud import runs past the
// request, one an account at a time, and is not counted among them.

const (
	maxAnonymousExportBody = 32 << 20
	maxAnonymousExports    = 4
	maxImports             = 8
)

var errArchiveRunning = api.Err(429, "RATE_LIMITED", "Another archive of yours is running; retry once it ends")

// TakeImportSlot reserves one of the enclave's concurrent import slots for p.
func (ar *Service) TakeImportSlot(p *auth.Principal) (func(), error) {
	return ar.imports.start(p, maxImports)
}

// TakeAnonymousExportSlot reserves one of the enclave's concurrent signed-out
// export slots for p.
func (ar *Service) TakeAnonymousExportSlot(p *auth.Principal) (func(), error) {
	return ar.anonymousExports.start(p, maxAnonymousExports)
}

// runningArchives are the callers with an archive of one kind running.
type runningArchives struct {
	mu      sync.Mutex
	running map[string]bool
}

// start takes a place for a caller's archive, of at most most running at
// once, which end gives back.
func (a *runningArchives) start(p *auth.Principal, most int) (end func(), err error) {
	a.mu.Lock()
	defer a.mu.Unlock()
	caller := p.Scope()
	switch {
	case a.running[caller]:
		return nil, errArchiveRunning
	case len(a.running) >= most:
		return nil, errScratchBusy
	}
	if a.running == nil {
		a.running = map[string]bool{}
	}
	a.running[caller] = true
	return func() {
		a.mu.Lock()
		defer a.mu.Unlock()
		delete(a.running, caller)
	}, nil
}
