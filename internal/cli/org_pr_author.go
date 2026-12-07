package cli

import (
	"context"
	"errors"
	"fmt"
	"time"

	"github.com/openclaw/gitcrawl/internal/store"
)

// The existing organization watcher owns the SQLite writer and its lifecycle.
// A bounded optional transfer can yield to collection and resume after handoff.
func (a *App) publishPRAuthorWitnesses(ctx context.Context, s *store.Store, w *orgWatch) {
	pageSize := 16
	for ctx.Err() == nil {
		step, cancel := context.WithTimeout(ctx, 3*time.Second)
		gen := w.actorGeneration()
		var more bool
		var err error
		advance := func(bound context.Context) error {
			more, err = s.AdvancePRAuthorWitnesses(bound, w.org, w.orgID, gen, pageSize)
			return err
		}
		if gen == "" {
			// A negative pass must not erase a newly re-admitted positive grant.
			w.mu.RLock()
			if w.actorGenerationLocked() == "" {
				err = advance(step)
			}
			w.mu.RUnlock()
		} else {
			err = w.actorCommit(step, gen, advance)
		}
		timedOut := step.Err() == context.DeadlineExceeded
		cancel()
		delay := 15 * time.Second
		if timedOut && pageSize > 1 {
			pageSize = max(1, pageSize/2)
			delay = 500 * time.Millisecond
		} else if err == nil && more {
			delay = 150 * time.Millisecond
		} else if err != nil && ctx.Err() == nil {
			if errors.Is(err, store.ErrPRAuthorUnsupported) {
				return
			}
			fmt.Fprintln(a.Stderr, `{"event":"native_pr_author_witness_deferred"}`)
		}
		select {
		case <-ctx.Done():
			return
		case <-time.After(delay):
		}
	}
}
