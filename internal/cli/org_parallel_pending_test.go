package cli

import (
	"context"
	gh "github.com/openclaw/gitcrawl/internal/github"
	"testing"
	"time"
)

func TestOrgPendingPairSharesHeavyAndFairSelection(t *testing.T) {
	var rows []pairDebt
	for id := 1; id <= 12; id++ {
		rows = append(rows, pairDebt{gh.OrgRepository{ID: int64(id)}, id * 100})
	}
	cur := pairPendingCursor{}
	seen := map[int64]bool{}
	heavy := map[int64]bool{}
	for i := 0; i < 24; i++ {
		r, n, ok := pairSelection(rows, cur)
		if !ok || r[0].ID < 10 || r[0].ID == r[1].ID {
			t.Fatal(r)
		}
		cur = n
		seen[r[1].ID] = true
		heavy[r[0].ID] = true
	}
	if len(seen) < 11 || len(heavy) != 3 {
		t.Fatal("lost heavy or fair cohort", seen, heavy)
	}
}
func TestNativePairedHistoryWriterWaitsForVerifiedCommit(t *testing.T) {
	g := make(chan struct{}, 1)
	a, b := &orgPairCommit{gate: g}, &orgPairCommit{gate: g}
	if e := a.enter(t.Context()); e != nil {
		t.Fatal(e)
	}
	x, stop := context.WithTimeout(t.Context(), 20*time.Millisecond)
	defer stop()
	if b.enter(x) == nil {
		t.Fatal("another repo entered the active write interval")
	}
	a.release()
	if e := b.enter(t.Context()); e != nil {
		t.Fatal(e)
	}
	b.release()
}
