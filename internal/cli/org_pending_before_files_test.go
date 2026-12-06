package cli

import (
	"bytes"
	gh "github.com/openclaw/gitcrawl/internal/github"
	"github.com/openclaw/gitcrawl/internal/store"
	"path/filepath"
	"testing"
	"time"
)

func TestSourceLocalCohortNeverInitiatesRemotePage(t *testing.T) {
	s, _, _ := closedSlotFixture(t, []gh.OrgRepository{sliceRepo})
	ctx := gh.WithOrgID(gh.WithOrgRepository(t.Context(), sliceRepo), 42)
	app := New()
	f := &fixedHistoryFixture{witnessFixture: witnessFixture{&sliceFixture{t: t}}, issueIDs: []int{1, 2}}
	c := f.client()
	if used, e := app.tryLocalCohortStep(ctx, s, c, sliceRepo); e != nil || used || f.fullPages != 0 {
		t.Fatal("remote phase ran through local-only acquisition", used, e)
	}
	p, _ := fixedCheck(t, s)
	p.Fixed.Phase = "digest"
	if e := s.WithTx(ctx, func(tx *store.Store) error { return p.save(ctx, tx) }); e != nil {
		t.Fatal(e)
	}
	used, e := app.tryLocalCohortStep(ctx, s, c, sliceRepo)
	if e != nil || !used || f.fullPages != 0 || len(f.history) > 0 {
		t.Fatal("local proof initiated a provider read", used, e, f.fullPages, f.history)
	}
	p, _ = fixedCheck(t, s)
	if p.Fixed.Phase != "hydrate" {
		t.Fatal("local work not persisted", p.Fixed)
	}
	p.Fixed.Phase = "audit"
	p.Fixed.Audit.Return = "first"
	if e := s.WithTx(ctx, func(tx *store.Store) error { return p.save(ctx, tx) }); e != nil {
		t.Fatal(e)
	}
	if _, e := app.tryLocalCohortStep(ctx, s, c, sliceRepo); e == nil || f.fullPages != 0 {
		t.Fatal("invalid audit continuation reached provider", e, f.fullPages)
	}
}
func TestPendingHistoryBeforeOptionalFilesUsesOneExistingSmallTurn(t *testing.T) {
	s := sliceArchive(t, filepath.Join(t.TempDir(), "native.db"))
	defer s.Close()
	ctx := gh.WithOrgID(t.Context(), 42)
	now := time.Now().UTC()
	p := orgNewSlice(sliceRepo, sliceOld)
	p.Lanes[0] = orgSliceLane{Total: 6, Pending: []int{1, 2, 3, 4, 5, 6}, End: true}
	if e := s.WithTx(ctx, func(tx *store.Store) error { return p.save(ctx, tx) }); e != nil {
		t.Fatal(e)
	}
	f := &fixedHistoryFixture{witnessFixture: witnessFixture{&sliceFixture{t: t}}, issueIDs: []int{1, 2, 3, 4, 5, 6}}
	w := &orgWatch{org: "example", orgID: 42, expansion: f.client().OrgExpansionClient()}
	w.current = orgPublicSnapshot{Complete: true, Generation: "1", Observed: now.Format(time.RFC3339Nano), Expires: now.Add(time.Minute).Format(time.RFC3339Nano), Repositories: []orgGrant{{binding(sliceRepo), "public", "public_org"}}}
	app := New()
	var out bytes.Buffer
	app.Stderr = &out
	stat, e := app.pendingBeforeOptionalFiles(ctx, s, w, []gh.OrgRepository{sliceRepo}, now.Add(time.Minute*2), now.Add(time.Minute), orgSlicesPerPoll-1)
	if e != nil || stat.turns != 1 || stat.applied != orgHistoryBatch || !bytes.Contains(out.Bytes(), []byte("native_pending_before_optional_files")) {
		t.Fatal(stat, e, out.String())
	}
	for _, v := range []struct {
		due, file time.Time
		used      int
	}{{now.Add(orgPrimaryMargin + time.Second), now.Add(time.Minute), 0}, {now.Add(2 * time.Minute), now.Add(time.Second), 0}, {now.Add(2 * time.Minute), now.Add(time.Minute), orgSlicesPerPoll}} {
		st, e := app.pendingBeforeOptionalFiles(ctx, s, w, []gh.OrgRepository{sliceRepo}, v.due, v.file, v.used)
		if e != nil || st.turns != 0 {
			t.Fatal("exceeded primary/file/poll reservation", st, e)
		}
	}
}
