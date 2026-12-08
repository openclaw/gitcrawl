package cli

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"time"

	"github.com/openclaw/gitcrawl/internal/store"
)

// Hold the live grant generation through local persistence. Negative cleanup
// rechecks the same lock so it cannot erase a concurrently re-admitted member.
func (w *orgWatch) readerWitnessCommit(ctx context.Context, save func(context.Context, string) error) error {
	generation := w.actorGeneration()
	if generation != "" {
		return w.actorCommit(ctx, generation, func(bound context.Context) error { return save(bound, generation) })
	}
	w.mu.RLock()
	defer w.mu.RUnlock()
	if w.actorGenerationLocked() != "" {
		return nil
	}
	return save(ctx, "")
}

// Both bounded source transfers run under the existing organization watcher.
func (a *App) publishReaderWitnesses(ctx context.Context, s *store.Store, w *orgWatch) {
	pageSize := 16
	var nextCoverage, nextAuthor time.Time
	var coverageAfter string
	coveragePage := 16
	for ctx.Err() == nil {
		if !time.Now().Before(nextCoverage) {
			step, cancel := context.WithTimeout(ctx, 3*time.Second)
			var more bool
			err := w.readerWitnessCommit(step, func(bound context.Context, gen string) error {
				live := ""
				if gen != "" {
					raw, err := json.Marshal(w.current)
					if err != nil {
						return err
					}
					live = string(raw)
				}
				var err error
				coverageAfter, more, err = s.AdvanceOrgCoverageWitnesses(bound, w.org, w.orgID, live, coverageAfter, coveragePage)
				return err
			})
			timeout := step.Err() == context.DeadlineExceeded
			cancel()
			nextCoverage = time.Now().Add(15 * time.Second)
			if timeout && coveragePage > 1 {
				coveragePage = max(1, coveragePage/2)
				nextCoverage = time.Now().Add(500 * time.Millisecond)
			} else if err == nil && more {
				nextCoverage = time.Now().Add(150 * time.Millisecond)
			} else if err != nil && ctx.Err() == nil {
				fmt.Fprintln(a.Stderr, `{"event":"native_repo_coverage_witness_deferred"}`)
			}
		}
		if !time.Now().Before(nextAuthor) {
			step, cancel := context.WithTimeout(ctx, 3*time.Second)
			var more bool
			err := w.readerWitnessCommit(step, func(bound context.Context, gen string) error {
				var err error
				more, err = s.AdvancePRAuthorWitnesses(bound, w.org, w.orgID, gen, pageSize)
				return err
			})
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
			nextAuthor = time.Now().Add(delay)
		}
		select {
		case <-ctx.Done():
			return
		case <-time.After(min(time.Until(nextAuthor), time.Until(nextCoverage))):
		}
	}
}
