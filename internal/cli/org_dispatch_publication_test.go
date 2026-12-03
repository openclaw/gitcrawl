//go:build darwin || linux

package cli

import (
	"context"
	"encoding/json"
	"os"
	"path/filepath"
	"testing"
	"time"

	gh "github.com/openclaw/gitcrawl/internal/github"
	"github.com/openclaw/gitcrawl/internal/store"
	"golang.org/x/sys/unix"
)

// Verify SQLite ordering, not just flock behavior: neither a new binding nor
// a removed repository is published while the last reader may dispatch, and
// waiting on that reader never occupies a SQLite write transaction.
func TestOrgFencedPublicationIsAtomicWithBindings(t *testing.T) {
	ctx := t.Context()
	s, e := store.Open(ctx, filepath.Join(t.TempDir(), "archive.db"))
	if e != nil {
		t.Fatal(e)
	}
	defer s.Close()
	w := orgWatch{org: "org", orgID: 44, primary: "org/not-archived"}
	prepareTestGrantFence(t, &w, s)
	a := gh.OrgRepository{ID: 17, NodeID: "R1", FullName: "org/one"}
	b := gh.OrgRepository{ID: 18, NodeID: "R2", FullName: "org/two"}
	if _, e = w.reconcile(ctx, s, []gh.OrgRepository{a}, time.Now()); e != nil {
		t.Fatal(e)
	}
	prev, e := s.AnalyticsState(ctx, "org_watch_public_v1:org")
	if e != nil {
		t.Fatal(e)
	}
	bindings, _ := s.AnalyticsState(ctx, "org_watch_bindings_v1:org")
	pinraw, _ := s.AnalyticsState(ctx, orgDispatchPinKey)
	var pin orgFencePin
	if json.Unmarshal([]byte(pinraw), &pin) != nil || pin != w.fence.Pin() {
		t.Fatal("missing committed pin")
	}
	f, e := os.Open(s.Path() + orgFenceSuffix)
	if e != nil {
		t.Fatal(e)
	}
	defer f.Close()
	if e = unix.Flock(int(f.Fd()), unix.LOCK_SH|unix.LOCK_NB); e != nil {
		t.Fatal(e)
	}
	started := make(chan struct{})
	done := make(chan error, 1)
	go func() { close(started); _, e := w.reconcile(ctx, s, []gh.OrgRepository{b}, time.Now()); done <- e }()
	<-started
	assertOld := func() {
		t.Helper()
		r, e := s.AnalyticsState(ctx, "org_watch_public_v1:org")
		h, he := s.AnalyticsState(ctx, "org_watch_bindings_v1:org")
		if e != nil || he != nil || r != prev || h != bindings {
			t.Fatal("partial/early authority publication", e, he)
		}
	}
	time.Sleep(80 * time.Millisecond)
	assertOld()
	quick, cancel := context.WithTimeout(ctx, 500*time.Millisecond)
	defer cancel()
	if e = s.SetAnalyticsState(quick, "disposable_unrelated_write", "ok"); e != nil {
		t.Fatal("writer lock held across reader wait", e)
	}
	if e = unix.Flock(int(f.Fd()), unix.LOCK_UN); e != nil {
		t.Fatal(e)
	}
	time.Sleep(100 * time.Millisecond)
	assertOld()
	if e = <-done; e != nil {
		t.Fatal(e)
	}
	var v orgPublicSnapshot
	raw, _ := s.AnalyticsState(ctx, "org_watch_public_v1:org")
	if json.Unmarshal([]byte(raw), &v) != nil || v.Generation != "2" || len(v.Repositories) != 1 || v.Repositories[0].ID != "18" {
		t.Fatal("incorrect committed withdrawal")
	}
	if w.allowActor(a.NodeID, a.FullName) {
		t.Fatal("withdrawal not visible")
	}
	// Preserve the committed inode across restart; absence is not bootstrap.
	if e = os.Remove(s.Path() + orgFenceSuffix); e != nil {
		t.Fatal(e)
	}
	fresh := orgWatch{org: "org", orgID: 44}
	if e = fresh.prepareReleaseFence(ctx, s); e == nil {
		fresh.fence.Close()
		t.Fatal("recreated lost enrolled fence")
	}
	if _, e = os.Stat(s.Path() + orgFenceSuffix); !os.IsNotExist(e) {
		t.Fatal("missing fence not preserved")
	}
}
