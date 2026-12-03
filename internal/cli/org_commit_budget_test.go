package cli

import (
	"context"
	"errors"
	"github.com/openclaw/gitcrawl/internal/store"
	"path/filepath"
	"testing"
	"time"
)

func TestOrgCommitAfterSuspendRollsBack(t *testing.T) {
	ctx := t.Context()
	s, e := store.Open(ctx, filepath.Join(t.TempDir(), "archive.db"))
	if e != nil {
		t.Fatal(e)
	}
	defer s.Close()
	n := time.Second
	span := 5 * time.Second
	bound := withOrgCommitBudget(ctx, n, span, func() (time.Duration, error) { return n, nil })
	e = withOrgAuthorityTx(bound, s, func(tx *store.Store) error {
		if err := tx.SetAnalyticsState(ctx, "grant-fixture", "positive"); err != nil {
			return err
		}
		n += span + time.Second
		return nil
	})
	if !errors.Is(e, context.DeadlineExceeded) || ctx.Err() != nil {
		t.Fatal("suspend-time deadline not enforced", e)
	}
	v, e := s.AnalyticsState(ctx, "grant-fixture")
	if v != "" || e != nil {
		t.Fatal("expired transaction committed", v, e)
	}
}
