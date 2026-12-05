package cli

import (
	"encoding/json"
	"fmt"
	gh "github.com/openclaw/gitcrawl/internal/github"
	"github.com/openclaw/gitcrawl/internal/store"
	"path/filepath"
	"testing"
	"time"
)

func TestOrgFirstIncrementalRequiresPositivePriorGeneration(t *testing.T) {
	ctx := t.Context()
	s := sliceArchive(t, filepath.Join(t.TempDir(), "archive.db"))
	defer s.Close()
	r := gh.OrgRepository{ID: 17, NodeID: "R_17", FullName: "example/project"}
	gen := "2026-08-01T12:00:00Z"
	p := orgNewSlice(r, gen)
	advance := func() {
		t.Helper()
		p.Lanes = [2]orgSliceLane{{Done: true, End: true}, {Done: true, End: true}}
		if e := s.WithTx(ctx, func(tx *store.Store) error { return p.advance(ctx, tx, 0) }); e != nil {
			t.Fatal(e)
		}
	}
	key := fmt.Sprintf("org_first_verified_incremental_v1:%d:%s", r.ID, gen)
	advance()
	if old, _ := s.AnalyticsState(ctx, key); old != "" {
		t.Fatal("first baseline called an incremental")
	}
	p.Started = "2026-08-01T13:00:00Z"
	if e := s.SetAnalyticsState(ctx, "core_baseline_verified:"+r.FullName, "0"); e != nil {
		t.Fatal(e)
	}
	advance()
	if old, _ := s.AnalyticsState(ctx, key); old != "" {
		t.Fatal("unverified predecessor became an incremental")
	}
	from := p.Through
	p.Started = "2026-08-01T14:00:00Z"
	advance()
	original, e := s.AnalyticsState(ctx, key)
	var v map[string]any
	if e != nil || json.Unmarshal([]byte(original), &v) != nil || v["prior_verified_through"] != from || v["through"] != p.Through || v["baseline_generation"] != gen {
		t.Fatal(v, e)
	}
	p.Started = "2026-08-01T15:00:00Z"
	advance()
	latest, _ := s.AnalyticsState(ctx, key)
	if latest != original {
		t.Fatal("first receipt was overwritten")
	}
}
func TestOrgFirstNonemptyIncrementalPreservesBaselineAcrossReservation(t *testing.T) {
	ctx := t.Context()
	s := sliceArchive(t, filepath.Join(t.TempDir(), "nonempty.db"))
	defer s.Close()
	r := gh.OrgRepository{ID: 17, NodeID: "R_17", FullName: "example/project"}
	gen := "2026-08-01T11:00:00Z"
	p := orgNewSlice(r, gen)
	p.Through = "2026-08-01T12:00:00Z"
	p.Started = "2026-08-01T13:00:00Z"
	if e := s.SaveAnalyticsCoverage(ctx, r.FullName, p.Through, 0, 0); e != nil {
		t.Fatal(e)
	}
	if e := s.SetAnalyticsState(ctx, "core_baseline_verified:"+r.FullName, "1"); e != nil {
		t.Fatal(e)
	}
	p.Lanes[0] = orgSliceLane{Pending: []int{3}, Total: 1, End: true}
	p.Lanes[1] = orgSliceLane{Total: 0, End: true, Done: true}
	reserved, selected, e := p.reserve(ctx, s, 0, 0, 0, time.Now())
	if e != nil || len(selected) != 1 || reserved.PriorVerified == nil {
		t.Fatal("reservation lost prior baseline", e)
	}
	if ok, e := s.ConfirmedOrgHistoryThrough(ctx, r.FullName, p.Through); e != nil || ok {
		t.Fatal("in-flight debt expected to unverify", ok, e)
	}
	raw, e := s.AnalyticsState(ctx, orgSliceKey(r))
	if e != nil || json.Unmarshal([]byte(raw), &reserved) != nil || reserved.PriorVerified == nil {
		t.Fatal("persisted prior", e)
	}
	if e = reserved.applied(ctx, s, 0, selected); e != nil {
		t.Fatal(e)
	}
	key := fmt.Sprintf("org_first_verified_incremental_v1:%d:%s", r.ID, gen)
	v, _ := s.AnalyticsState(ctx, key)
	if v == "" {
		t.Fatal("nonempty ordinary settlement lost first incremental")
	}
	need, err := s.NeedsFirstOrgIncremental(ctx, r.FullName, r.ID, r.NodeID, gen, p.Started)
	if err != nil || need {
		t.Fatal("scheduler rejected producer receipt", need, err)
	}
}
func TestOrgFirstIncrementalPriorityKeepsOrdinaryMaintenance(t *testing.T) {
	ctx := t.Context()
	s := sliceArchive(t, filepath.Join(t.TempDir(), "archive.db"))
	defer s.Close()
	gen := "2026-08-01T12:00:00Z"
	const key = "first_inc_mix"
	var rows []gh.OrgRepository
	for i := 1; i <= 23; i++ {
		r := gh.OrgRepository{ID: int64(i), NodeID: fmt.Sprint("Node", i), FullName: fmt.Sprintf("fixture/r%d", i)}
		rows = append(rows, r)
		p := orgNewSlice(r, gen)
		if i > 13 {
			p.Through = "2026-08-01T14:00:00Z"
			p.Started = ""
			if e := s.SaveAnalyticsCoverage(ctx, r.FullName, p.Through, 0, 0); e != nil {
				t.Fatal(e)
			}
			if e := s.SetAnalyticsState(ctx, "core_baseline_verified:"+r.FullName, "1"); e != nil {
				t.Fatal(e)
			}
			if i != 22 {
				if e := s.SetAnalyticsState(ctx, fmt.Sprintf("org_first_verified_incremental_v1:%d:%s", i, gen), func() string {
					b, _ := json.Marshal(store.OrgFirstIncrementalReceipt{Repo: store.OrgIncrementalIdentity{ID: r.ID, Node: r.NodeID, Name: r.FullName}, Generation: gen, Prior: gen, Through: p.Through})
					return string(b)
				}()); e != nil {
					t.Fatal(e)
				}
			}
		}
		if e := p.save(ctx, s); e != nil {
			t.Fatal(e)
		}
	}
	m, e := planOrgHistoryMix(ctx, s, key, rows, 0)
	if e != nil || m == nil || m.promoted != 22 {
		t.Fatal(m, e)
	}
	if e = m.mark(ctx, s, key, 22); e != nil {
		t.Fatal(e)
	}
	m, e = planOrgHistoryMix(ctx, s, key, rows, 22)
	if e != nil || m == nil || m.promoted != 0 || m.cursor.MaintainedID != 0 {
		t.Fatal("priority displaced ordinary rotation", m, e)
	}
	// An already hydrated small fleet still gives its first genuine
	// incremental an opportunity, while normal maintenance gets the next.
	fresh, e := planOrgHistoryMix(ctx, s, key+"-small", rows[13:], 0)
	if e != nil || fresh == nil || fresh.promoted != 22 {
		t.Fatal("small all-maintained cohort", fresh, e)
	}

}
