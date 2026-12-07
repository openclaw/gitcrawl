package cli

import (
	"context"
	"fmt"
	"time"

	"github.com/openclaw/gitcrawl/internal/store"
)

// The existing organization watcher owns the SQLite writer and its lifecycle.
// A bounded optional transfer can yield to collection and resume after handoff.
func (a *App) publishPRAuthorWitnesses(ctx context.Context, s *store.Store, org string, orgID int64) {
	for ctx.Err() == nil {
		step, cancel := context.WithTimeout(ctx, 3*time.Second)
		more, err := s.AdvancePRAuthorWitnesses(step, org, orgID)
		cancel()
		delay := 15 * time.Second
		if err == nil && more {
			delay = 150 * time.Millisecond
		} else if err != nil && ctx.Err() == nil {
			fmt.Fprintln(a.Stderr, `{"event":"native_pr_author_witness_deferred"}`)
		}
		select {
		case <-ctx.Done():
			return
		case <-time.After(delay):
		}
	}
}
