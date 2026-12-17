package store

import (
	"context"
	"errors"
	"time"

	"github.com/tinfoilsh/confidential-tinfoil-harness/internal/api"
	"github.com/tinfoilsh/confidential-tinfoil-harness/internal/auth"
	"github.com/tinfoilsh/confidential-tinfoil-harness/internal/seal"
)

// A key registered over rows from before the registry, as the key a user
// recovers them with, must open one of them: one that opens none would
// leave those rows under one key and every new row under another. The
// check tries the key on the rows until one opens, and refuses the key
// only once it has tried every row. A check that cannot finish lets the
// key be registered, since refusing a key that may be right would leave
// its holder only a start fresh, which deletes the rows.

// legacyProbeBudget bounds the check of a key against the rows from
// before the registry, which tries at most one listing's rows a scope.
const legacyProbeBudget = 20 * time.Second

// legacyProbeOutcome is how a check of a key against the rows from before
// the registry ended.
type legacyProbeOutcome string

const (
	probeOpened     legacyProbeOutcome = "opened"
	probeOpensNone  legacyProbeOutcome = "opens_none"
	probeTimeLimit  legacyProbeOutcome = "time_limit"
	probeIncomplete legacyProbeOutcome = "incomplete"
)

// LegacyProbeObserver counts the checks of a key against the rows from
// before the registry: how each ended, the scope it ended in, and how many
// rows it tried.
type LegacyProbeObserver interface {
	ObserveLegacyKeyProbe(outcome, scope string, rows int)
}

// checkKeyOpensLegacyRows refuses key, about to be registered, when the
// account has no key and rows from before the registry, and key opens
// none of them.
func (s *Store) checkKeyOpensLegacyRows(ctx context.Context, p *auth.Principal, key seal.Key) error {
	current, err := s.Controlplane.GetCurrentKey(ctx, CallerOf(p))
	if err != nil {
		return FromControlplane(err)
	}
	if current == nil || current.KeyID != "" || !current.HasData {
		return nil
	}
	outcome, scope, tried := s.probeLegacyRows(ctx, p, key)
	if s.LegacyProbes != nil {
		s.LegacyProbes.ObserveLegacyKeyProbe(string(outcome), string(scope), tried)
	}
	if outcome == probeOpensNone {
		return api.Err(409, "KEY_MISMATCH", "The key opens none of the account's stored data")
	}
	return nil
}

// probeLegacyRows tries key on the rows from before the registry that the
// control plane lists, one listing a scope, until one opens, and reports
// the scope it ended in and the rows it tried. The key opens none only
// when, in every scope, the rows it could not open are as many as the
// control plane counts: rows the listing leaves out, as those in their
// cooldown after a failed reseal or past its length, and rows that could
// not be read or are in no format a key opens, leave the check incomplete.
func (s *Store) probeLegacyRows(ctx context.Context, p *auth.Principal, key seal.Key) (legacyProbeOutcome, seal.Scope, int) {
	ctx, cancel := context.WithTimeout(ctx, legacyProbeBudget)
	defer cancel()
	stopped := func() legacyProbeOutcome {
		if errors.Is(ctx.Err(), context.DeadlineExceeded) {
			return probeTimeLimit
		}
		return probeIncomplete
	}
	keys := []seal.Key{key}
	tried := 0
	for _, scope := range resealScopes {
		list, err := s.Controlplane.ListNeedsMigration(ctx, string(scope), resealPage, CallerOf(p))
		if err != nil {
			return stopped(), scope, tried
		}
		unopened := 0
		for _, id := range list.IDs {
			tried++
			blob, err := s.Controlplane.GetBlob(ctx, string(scope), id, CallerOf(p))
			if err != nil {
				// A refused credential would be refused for every other row.
				if ctx.Err() != nil || credentialRefused(err) {
					return stopped(), scope, tried
				}
				continue
			}
			if seal.Detect(blob.Ciphertext) == seal.VersionUnknown {
				continue
			}
			if plaintext, ok := openRow(blob.Ciphertext, keys, scope, id, p.Account()); ok {
				seal.Zero(plaintext)
				return probeOpened, scope, tried
			}
			unopened++
		}
		if unopened < list.RetryableRemaining+list.BlockedUnmigrated {
			return probeIncomplete, scope, tried
		}
	}
	return probeOpensNone, resealScopes[len(resealScopes)-1], tried
}
