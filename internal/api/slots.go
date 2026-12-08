package api

import (
	"context"
	"sync"
	"time"
)

// Slots bound how many requests of a kind run at once: All in all, and
// PerCaller for any one caller, so no caller holds every slot.
type Slots struct {
	All, PerCaller int

	mu    sync.Mutex
	taken int
	held  map[string]int
	// freed is closed, and replaced, each time a slot is given back.
	freed chan struct{}
}

// atCapacitySeconds is when a request that found no room is worth sending
// again.
const atCapacitySeconds = 5

// AtCapacity refuses a request that found no room to run, and tells its
// client when to retry.
func AtCapacity() *Error {
	e := Err(503, "UPSTREAM_REFUSED", "The service is at capacity; retry shortly")
	e.RetryAfter = atCapacitySeconds
	return e
}

// Take takes a slot for caller, waiting up to wait for one to free, and
// returns what gives it back. A request that finds none in time is told when
// to retry; one whose client leaves first is told why.
func (s *Slots) Take(ctx context.Context, caller string, wait time.Duration) (release func(), err error) {
	timer := time.NewTimer(wait)
	defer timer.Stop()
	for {
		s.mu.Lock()
		if s.held == nil {
			s.held, s.freed = map[string]int{}, make(chan struct{})
		}
		if s.taken < s.All && s.held[caller] < s.PerCaller {
			s.taken++
			s.held[caller]++
			s.mu.Unlock()
			return sync.OnceFunc(func() { s.giveBack(caller) }), nil
		}
		freed := s.freed
		s.mu.Unlock()
		select {
		case <-freed:
		case <-ctx.Done():
			return nil, ctx.Err()
		case <-timer.C:
			return nil, AtCapacity()
		}
	}
}

func (s *Slots) giveBack(caller string) {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.taken--
	if s.held[caller]--; s.held[caller] == 0 {
		delete(s.held, caller)
	}
	close(s.freed)
	s.freed = make(chan struct{})
}
