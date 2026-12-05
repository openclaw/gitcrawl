package cli

import (
	"encoding/json"
	gh "github.com/openclaw/gitcrawl/internal/github"
	"path/filepath"
	"testing"
	"time"
)

func TestOrgLaterHistoryWaveKeepsCumulativeProviderAllowance(t *testing.T) {
	now := time.Now()
	for _, tt := range []struct {
		points, within int
		allowed        bool
	}{{1, 0, false}, {31, 0, false}, {32, 0, true}, {32, 1, false}, {64, 1, true}, {64, 2, false}} {
		p := orgPace{start: now, due: now.Add(time.Minute), priorTurns: 16, headroom: func(time.Time) (int, int, bool, gh.OrgHeadroomDecision) {
			return tt.points, tt.points, true, gh.OrgHeadroomDecision{ValidUntil: now.Add(time.Minute)}
		}}
		_, stop, _ := p.next(now, tt.within, false)
		if (stop == "") != tt.allowed {
			t.Fatal(tt, stop)
		}
	}
}

func TestOrgBetweenPollOnlyVisitsKnownPendingNumbers(t *testing.T) {
	s := sliceArchive(t, filepath.Join(t.TempDir(), "source.db"))
	defer s.Close()
	ctx := t.Context()
	one := gh.OrgRepository{ID: 1, NodeID: "R1", FullName: "fixture/one"}
	two := gh.OrgRepository{ID: 2, NodeID: "R2", FullName: "fixture/two"}
	put := func(r gh.OrgRepository, n []int) {
		p := orgNewSlice(r, time.Now().UTC().Format(time.RFC3339Nano))
		p.Lanes[0].Pending = n
		b, _ := json.Marshal(p)
		if e := s.SetAnalyticsState(ctx, orgSliceKey(r), string(b)); e != nil {
			t.Fatal(e)
		}
	}
	put(one, nil)
	put(two, []int{4, 7})
	result, e := orgKnownPendingParents(ctx, s, []gh.OrgRepository{one, two})
	if e != nil || len(result) != 1 || result[0] != two {
		t.Fatal("idle eligible for a repeated scan", result, e)
	}
	put(two, nil)
	result, e = orgKnownPendingParents(ctx, s, []gh.OrgRepository{one, two})
	if e != nil || len(result) != 0 {
		t.Fatal("completed rotation repeated", result, e)
	}
}
