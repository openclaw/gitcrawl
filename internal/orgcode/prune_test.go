package orgcode

import (
	"context"
	"errors"
	"fmt"
	"reflect"
	"strings"
	"testing"
)

func count(t *testing.T, e *Engine, q string, args ...any) int {
	t.Helper()
	var n int
	if err := e.db.QueryRow(q, args...).Scan(&n); err != nil {
		t.Fatal(err)
	}
	return n
}
func drain(t *testing.T, e *Engine, n int) {
	t.Helper()
	for range 1000 {
		done, err := e.PruneAccepted(t.Context(), n)
		if err != nil {
			t.Fatal(err)
		}
		if done {
			return
		}
	}
	t.Fatal("sweep did not converge")
}

func TestSweepPinnedGraphRestartAndRename(t *testing.T) {
	p := t.TempDir()
	f := fixtureDB()
	dir := f.tree("shared", f.blob("bin", "\x00"), f.blob("a", "reuse"))
	oldOnly := f.tree("removed", f.blob("old", "unique"))
	first := openTest(t, p, head(f.tree("", dir, oldOnly)), Limits{})
	run(t, first, f, Budget{})
	pendingOnly := f.tree("in-flight", f.blob("z", "pending content"))
	pending := openTest(t, p, head(f.tree("", dir, pendingOnly)), Limits{})
	if _, err := pending.Step(t.Context(), f, Budget{MaxWork: 1}); err != nil {
		t.Fatal(err)
	}
	if _, err := pending.PruneAccepted(t.Context(), 1); !errors.Is(err, ErrIncomplete) {
		t.Fatal(err)
	}
	dir.Name = "renamed"
	h := head(f.tree("", dir))
	e := openTest(t, p, h, Limits{})
	b := f.calls
	run(t, e, f, Budget{})
	if f.calls-b != 1 {
		t.Fatal("shared subtree was not reused")
	}
	before := readAll(t, e)
	newer := openTest(t, p, head(f.tree("", f.blob("new", "ready candidate"))), Limits{})
	run(t, newer, f, Budget{})
	if done, err := e.PruneAccepted(t.Context(), 1); err != nil || done {
		t.Fatal(done, err)
	}
	if count(t, e, "SELECT count(*) FROM members WHERE g=?", first.gen) != 1 {
		t.Fatal("one work unit removed more than one member")
	}
	if err := first.Iterate(t.Context(), func(Member) error { panic("partial row exposed") }); !errors.Is(err, ErrIncomplete) {
		t.Fatal(err)
	}
	ctx, cancel := context.WithCancel(t.Context())
	cancel()
	if _, err := e.PruneAccepted(ctx, 1); err == nil {
		t.Fatal("ignored cancellation")
	}
	e.Close()
	e = openTest(t, p, h, Limits{})
	drain(t, e, 1)
	if !reflect.DeepEqual(readAll(t, e), before) || len(readAll(t, newer)) != 1 {
		t.Fatal("retained manifests changed")
	}
	if count(t, e, "SELECT count(*) FROM gen") != 3 || count(t, e, "SELECT count(*) FROM trees WHERE oid IN (?,?)", oldOnly.SHA, first.head.Tree) != 0 || count(t, e, "SELECT count(*) FROM blobs WHERE body='unique'") != 0 {
		t.Fatal("unreachable data survived")
	}
	if count(t, e, "SELECT count(*) FROM blobs WHERE oid=?", f.trees[oldOnly.SHA][0].SHA) != 0 || count(t, e, "SELECT count(*) FROM blobs WHERE sum='' ") != 1 {
		t.Fatal("deleted blob or retained binary cache wrong")
	}
	if run(t, pending, f, Budget{}).FilesIndexed != 2 {
		t.Fatal("pending head lost")
	}
	dir.Name = "again"
	future := openTest(t, p, head(f.tree("", dir)), Limits{})
	b = f.calls
	run(t, future, f, Budget{})
	if f.calls-b != 1 {
		t.Fatal("renamed subtree or binary blob refetched")
	}
}

func TestRevivePartiallyDeletedTreeAndManifest(t *testing.T) {
	p := t.TempDir()
	f := fixtureDB()
	old := head(f.tree("", f.blob("a", "a"), f.blob("b", "b"), f.blob("c", "c")))
	a := openTest(t, p, old, Limits{})
	want := run(t, a, f, Budget{})
	next := openTest(t, p, head(f.tree("")), Limits{})
	run(t, next, f, Budget{})
	if _, err := next.PruneAccepted(t.Context(), 1); err != nil {
		t.Fatal(err)
	}
	a = openTest(t, p, old, Limits{})
	if got := run(t, a, f, Budget{MaxWork: 1}); got != want {
		t.Fatal("revived manifest mismatches", got, want)
	}
	for range 32 {
		if _, err := next.PruneAccepted(t.Context(), 1); err != nil {
			t.Fatal(err)
		}
		if count(t, next, "SELECT count(*) FROM entries WHERE tree=?", old.Tree) == 2 {
			break
		}
	}
	if count(t, next, "SELECT count(*) FROM entries WHERE tree=?", old.Tree) != 2 || count(t, next, "SELECT count(*) FROM trees WHERE oid=?", old.Tree) != 0 {
		t.Fatal("tree not partially invalidated")
	}
	a = openTest(t, p, old, Limits{})
	drain(t, next, 1)
	if got := run(t, a, f, Budget{}); got != want || len(readAll(t, a)) != 3 {
		t.Fatal(got, want)
	}
}

func TestChurnAtFixedCapacityAndGrantIsolation(t *testing.T) {
	p := t.TempDir()
	f := fixtureDB()
	const cap = 256 << 10
	l := Limits{MaxCacheBytes: cap}
	var last Head
	highWater := 0
	for i := range 24 {
		last = head(f.tree("", f.blob("file", fmt.Sprintf("%03d%s", i, strings.Repeat("x", 48000)))))
		e, err := OpenForGrant(p, "grant-A", last, l)
		if err != nil {
			t.Fatal(err)
		}
		run(t, e, f, Budget{})
		drain(t, e, 8)
		highWater = max(highWater, count(t, e, "PRAGMA page_count")*count(t, e, "PRAGMA page_size"))
		if count(t, e, "SELECT count(*) FROM gen") != 1 || count(t, e, "SELECT count(*) FROM blobs") != 1 || count(t, e, "SELECT count(*) FROM entries") != 1 || highWater > cap {
			t.Fatal("unbounded growth", i)
		}
		e.Close()
	}
	t.Logf("24 distinct heads; main file high-water %d bytes, hard cap %d bytes", highWater, cap)
	e, err := OpenForGrant(p, "grant-B", last, l)
	if err != nil {
		t.Fatal(err)
	}
	defer e.Close()
	if _, err = e.Step(t.Context(), fixtureDB(), Budget{}); err == nil {
		t.Fatal("another grant supplied content")
	}
}

func TestAbandonPendingUnderEarlierAcceptedHead(t *testing.T) {
	p := t.TempDir()
	f := fixtureDB()
	accepted := openTest(t, p, head(f.tree("")), Limits{})
	run(t, accepted, f, Budget{})
	if err := accepted.AbandonPending(t.Context()); err == nil {
		t.Fatal("abandoned complete head")
	}
	pending := openTest(t, p, head(f.tree("", f.blob("a", "a"), f.blob("b", "b"))), Limits{})
	if _, err := pending.Step(t.Context(), f, Budget{MaxWork: 2}); err != nil {
		t.Fatal(err)
	}
	drain(t, accepted, 1)
	if count(t, accepted, "SELECT count(*) FROM members WHERE g=?", pending.gen) != 1 {
		t.Fatal("pending frame/member lost")
	}
	if err := pending.AbandonPending(t.Context()); err != nil {
		t.Fatal(err)
	}
	drain(t, accepted, 1)
	if count(t, accepted, "SELECT count(*) FROM gen") != 1 || count(t, accepted, "SELECT count(*) FROM frames") != 0 || count(t, accepted, "SELECT count(*) FROM blobs") != 0 {
		t.Fatal("abandoned staged objects survived")
	}
}
