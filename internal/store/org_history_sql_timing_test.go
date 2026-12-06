package store

import (
	"context"
	"errors"
	"testing"
	"time"
)

func TestOrgHistorySQLTimingIncludesRealCheckoutCommitAndRollback(t *testing.T) {
	ctx, stop := context.WithTimeout(t.Context(), 5*time.Second)
	defer stop()
	s := openTestStore(t, ctx)
	defer s.Close()
	s.DB().SetMaxOpenConns(1)
	starts, ends := map[string]int{}, map[string]int{}
	ctx = WithOrgHistorySQLClock(ctx, func(s string, n int) {
		if n > 0 {
			starts[s]++
		} else {
			ends[s]++
		}
	})
	if e := s.WithTx(ctx, func(tx *Store) error { return tx.SetAnalyticsState(ctx, "fixture_timing", "accepted") }); e != nil {
		t.Fatal(e)
	}
	bad := errors.New("rejected")
	if e := s.WithTx(ctx, func(tx *Store) error {
		if e := tx.SetAnalyticsState(ctx, "fixture_timing", "duplicate"); e != nil {
			return e
		}
		return bad
	}); !errors.Is(e, bad) {
		t.Fatal(e)
	}
	raw, e := s.AnalyticsState(ctx, "fixture_timing")
	if e != nil || raw != "accepted" {
		t.Fatal(raw, e)
	}
	for k, v := range map[string]int{"sqlite_connection_checkout": 2, "sqlite_begin": 2, "sqlite_transaction_callback": 2, "sqlite_commit": 1, "sqlite_rollback": 1} {
		if starts[k] != v || ends[k] != v {
			t.Fatal(k, starts, ends)
		}
	}
}
