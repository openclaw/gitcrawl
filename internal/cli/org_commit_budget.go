package cli

import (
	"context"
	"errors"
	"time"

	"github.com/openclaw/gitcrawl/internal/store"
)

type orgCommitBudgetKey struct{}
type orgCommitBudget struct {
	start, last, span time.Duration
	clock             func() (time.Duration, error)
}

// Publication is synchronous and single-owner. This function runs within each
// SQLite transaction attempt, independent of whether Go's timer counted sleep.
func (b *orgCommitBudget) check(ctx context.Context) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	if d, ok := ctx.Deadline(); ok && !time.Now().Round(0).Before(d.Round(0)) {
		return context.DeadlineExceeded
	}
	if b == nil || b.clock == nil {
		return errors.New("missing organization commit deadline")
	}
	n, e := b.clock()
	if e != nil {
		return e
	}
	if n < b.last || n < b.start {
		return errors.New("organization commit clock regressed")
	}
	b.last = n
	if n-b.start >= b.span {
		return context.DeadlineExceeded
	}
	return nil
}
func withOrgCommitBudget(ctx context.Context, start, span time.Duration, clock func() (time.Duration, error)) context.Context {
	return context.WithValue(ctx, orgCommitBudgetKey{}, &orgCommitBudget{start: start, last: start, span: span, clock: clock})
}
func withOrgAuthorityTx(ctx context.Context, s *store.Store, fn func(*store.Store) error) error {
	b, _ := ctx.Value(orgCommitBudgetKey{}).(*orgCommitBudget)
	return s.WithTx(ctx, func(tx *store.Store) error {
		if e := b.check(ctx); e != nil {
			return e
		}
		if e := fn(tx); e != nil {
			return e
		}
		return b.check(ctx) /* last operation admitted before Store commits */
	})
}
