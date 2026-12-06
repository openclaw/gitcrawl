package cli

import (
	"bytes"
	"context"
	"encoding/json"
	gh "github.com/openclaw/gitcrawl/internal/github"
	"github.com/openclaw/gitcrawl/internal/store"
	"net/http"
	"path/filepath"
	"testing"
	"time"
)

func TestRecentIncrementalUsesRealBothLaneReads(t *testing.T) {
	s := sliceArchive(t, filepath.Join(t.TempDir(), "source.db"))
	defer s.Close()
	now := time.Now().UTC()
	through := now.Add(-2 * time.Hour).Format(time.RFC3339Nano)
	p := orgNewSlice(sliceRepo, now.Add(-24*time.Hour).Format(time.RFC3339Nano))
	p.Through = through
	p.Started = ""
	p.Lanes = [2]orgSliceLane{{Members: 6, Total: 6}, {Members: 1, Total: 1}}
	ctx := t.Context()
	if e := s.WithTx(ctx, func(tx *store.Store) error {
		if e := tx.SaveAnalyticsCoverage(ctx, sliceRepo.FullName, through, 6, 1); e != nil {
			return e
		}
		if e := tx.SetAnalyticsCoverageComplete(ctx, sliceRepo.FullName, true); e != nil {
			return e
		}
		if e := tx.SetAnalyticsState(ctx, "core_baseline_verified:"+sliceRepo.FullName, "1"); e != nil {
			return e
		}
		return p.save(ctx, tx)
	}); e != nil {
		t.Fatal(e)
	}
	f := witnessFixture{&sliceFixture{t: t}}
	c := gh.New(gh.Options{TokenProvider: func(context.Context) (string, error) { return "ghs_fixture", nil }, HTTPClient: &http.Client{Transport: f}}).OrgExpansionClient()
	w := &orgWatch{org: "example", orgID: 42, expansion: c}
	bound, stop := context.WithTimeout(gh.WithOrgID(gh.WithOrgRepository(ctx, sliceRepo), 42), 20*time.Second)
	defer stop()
	app := New()
	var out bytes.Buffer
	app.Stderr = &out
	if e := app.finishRecentOrgIncremental(bound, s, w, sliceRepo, &orgHistoryAttempt{}); e != nil {
		t.Fatal(e)
	}
	raw, e := orgSchedulerState(ctx, s, sliceRepo)
	var got orgSliceState
	json.Unmarshal([]byte(raw), &got)
	recent, e := s.RecentOrgThrough(ctx, sliceRepo.FullName, got.Through)
	if e != nil || !recent || got.Through == through || f.confirmations < 4 || !bytes.Contains(out.Bytes(), []byte("native_recent_incremental")) {
		t.Fatal("no newly verified interval", got.Through, f.confirmations, recent, e, out.String())
	}
	before := f.confirmations
	if e := app.finishRecentOrgIncremental(bound, s, w, sliceRepo, &orgHistoryAttempt{}); e != nil || f.confirmations != before {
		t.Fatal("repeated current provider work", e, f.confirmations)
	}
}
