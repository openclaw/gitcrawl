package cli

import (
	"encoding/json"
	gh "github.com/openclaw/gitcrawl/internal/github"
	"path/filepath"
	"strings"
	"testing"
)

func TestFiniteClaimObservationRequiresActualHeldFrontierAndDistinctPending(t *testing.T) {
	r := gh.OrgRepository{ID: 19, NodeID: "repo19", FullName: "org/repo"}
	f := &finiteHistory{largestID: r.ID}
	p := orgNewSlice(r, sliceOld)
	p.Lanes[1] = orgSliceLane{Pending: []int{10, 11, 11, 12, 13, 0}}
	blob, _ := json.Marshal(p)
	pick := finitePick{repo: r, lane: 1, remaining: 100, checkpoint: string(blob)}
	active := map[int64]bool{r.ID: true, 20: true}
	check := func(v finitePick, want bool) {
		t.Helper()
		frontier, ok := f.heldPendingFrontier([]finitePick{v}, active)
		if ok != want || ok && (frontier.pick.repo != r || frontier.lease.lane != 1 || len(frontier.lease.numbers) != 2 || len(frontier.pending) != 3) {
			t.Fatalf("observation=%+v ok=%v", frontier, ok)
		}
	}
	check(pick, false)
	owner := &finiteLease{lane: 1, numbers: []int{9, 10}, state: p, checkpoint: string(blob)}
	f.busy.Store(r.ID, owner)
	check(pick, true)
	// An in-flight PR also claims this repository's independent issue lane.
	p.Lanes[0] = orgSliceLane{Pending: []int{15, 16, 17}}
	cross := pick
	cross.lane = 0
	data, _ := json.Marshal(p)
	cross.checkpoint = string(data)
	check(cross, false)
	owner.state = p
	owner.checkpoint = string(data)
	check(cross, true)
	owner.checkpoint = string(blob)

	for _, mutate := range []func(*finitePick){func(v *finitePick) { v.retry = 9 }, func(v *finitePick) { v.page = true }, func(v *finitePick) { v.lane = 2 }, func(v *finitePick) { v.checkpoint = "invalid" }, func(v *finitePick) { v.remaining = 0 }} {
		v := pick
		mutate(&v)
		check(v, false)
	}
	active[21], active[22] = true, true
	check(pick, false)
	delete(active, 21)
	delete(active, 22)
	f.busy.Store(r.ID, &finiteLease{lane: 1})
	check(pick, false)
}

func TestFiniteClaimObservationExcludesOlderDebtAndChecksSourceRows(t *testing.T) {
	s := sliceArchive(t, filepath.Join(t.TempDir(), "source.db"))
	defer s.Close()
	ctx := t.Context()
	r := sliceRepo
	r.FullName = "example/Project"
	p := orgNewSlice(r, sliceOld)
	if e := s.SetAnalyticsState(ctx, orgSliceKey(r), "current"); e != nil {
		t.Fatal(e)
	}
	if e := s.SetAnalyticsState(ctx, p.debtPrefix(1)+"11", "due"); e != nil {
		t.Fatal(e)
	}
	if e := s.SetAnalyticsState(ctx, orgMemberKey(r, 1, 13), p.Generation); e != nil {
		t.Fatal(e)
	}
	if _, e := s.DB().Exec(`insert into thread_exclusions(repository,number,kind,original_thread_id,github_id,excluded_at,reason,plan_id) values(?,12,'pull_request',0,'N','now','owner_requested','held')`, strings.ToLower(r.FullName)); e != nil {
		t.Fatal(e)
	}
	v := finiteHeldFrontier{pick: finitePick{repo: r, lane: 1}, lease: &finiteLease{state: p, checkpoint: "current"}, pending: []int{10, 11, 12, 13}}
	check := func(eligible, fresh int) {
		t.Helper()
		a, b, e := v.pendingCounts(ctx, s)
		if e != nil || a != eligible || b != fresh {
			t.Fatal(a, b, e)
		}
	}
	check(2, 1)
	if e := s.SetAnalyticsState(ctx, orgFixedShadowKey(r.ID), "changed"); e != nil {
		t.Fatal(e)
	}
	check(0, 0)
	v.lease.shadow = "changed"
	v.lease.checkpoint = "older"
	check(0, 0)
}
