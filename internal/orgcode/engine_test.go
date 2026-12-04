package orgcode

import (
	"bytes"
	"context"
	"crypto/sha1"
	"crypto/sha256"
	"encoding/hex"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"reflect"
	"sort"
	"strings"
	"testing"
)

type fixture struct {
	trees       map[string][]Entry
	blobs       map[string][]byte
	calls       int
	transferred int64
}

func fixtureDB() *fixture { return &fixture{trees: map[string][]Entry{}, blobs: map[string][]byte{}} }
func (f *fixture) FetchTree(ctx context.Context, id string) ([]Entry, error) {
	f.calls++
	a, ok := f.trees[id]
	if !ok {
		return nil, errors.New("tree inaccessible")
	}
	return append([]Entry{}, a...), ctx.Err()
}
func (f *fixture) FetchBlob(ctx context.Context, id string, n int64) ([]byte, error) {
	f.calls++
	a, ok := f.blobs[id]
	if !ok {
		return nil, errors.New("blob inaccessible")
	}
	f.transferred += int64(len(a))
	return a, ctx.Err()
}
func testOID(kind string, b []byte) string {
	return fmt.Sprintf("%x", sha1.Sum(append([]byte(fmt.Sprintf("%s %d\x00", kind, len(b))), b...)))
}
func (f *fixture) blob(name, text string) Entry {
	id := testOID("blob", []byte(text))
	f.blobs[id] = []byte(text)
	return Entry{name, "100644", "blob", id, int64(len(text))}
}
func (f *fixture) tree(name string, a ...Entry) Entry {
	key := func(e Entry) string {
		if e.Mode == "040000" {
			return e.Name + "/"
		}
		return e.Name
	}
	sort.Slice(a, func(i, j int) bool { return key(a[i]) < key(a[j]) })
	var b bytes.Buffer
	for _, e := range a {
		fmt.Fprintf(&b, "%s %s\x00", strings.TrimPrefix(e.Mode, "0"), e.Name)
		v, _ := hex.DecodeString(e.SHA)
		b.Write(v)
	}
	id := testOID("tree", b.Bytes())
	f.trees[id] = a
	return Entry{name, "040000", "tree", id, 0}
}
func head(a Entry) Head {
	return Head{"109", "R_01", "openclaw/example", "main", strings.Repeat("a", 40), a.SHA}
}
func openTest(t *testing.T, p string, h Head, l Limits) *Engine {
	t.Helper()
	e, err := Open(p, h, l)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { e.Close() })
	return e
}
func run(t *testing.T, e *Engine, f *fixture, b Budget) Receipt {
	t.Helper()
	for range 512 {
		before := f.calls
		beforeBytes := f.transferred
		r, err := e.Step(t.Context(), f, b)
		if err != nil {
			t.Fatal(err)
		}
		if b.MaxRequests > 0 && f.calls-before > b.MaxRequests || b.MaxBlobBytes > 0 && f.transferred-beforeBytes > b.MaxBlobBytes {
			t.Fatal("turn budget exceeded")
		}
		if r.Complete {
			return r
		}
	}
	t.Fatal("did not complete")
	return Receipt{}
}
func readAll(t *testing.T, e *Engine) []Member {
	t.Helper()
	var out []Member
	if err := e.Iterate(t.Context(), func(m Member) error { out = append(out, m); return nil }); err != nil {
		t.Fatal(err)
	}
	return out
}
func TestPinnedReuseAndRestart(t *testing.T) {
	p := t.TempDir()
	f := fixtureDB()
	dir := f.tree("a", f.blob("a.go", "package a"), f.blob("new\nline", ""))
	sib := f.blob("a-xx", "deleted")
	old := head(f.tree("", dir, sib))
	e := openTest(t, p, old, Limits{})
	budget := Budget{MaxRequests: 1, MaxWork: 2}
	r, err := e.Step(t.Context(), f, budget)
	if err != nil || r.Complete {
		t.Fatalf("initial turn %v %v", r, err)
	}
	if err = e.Iterate(t.Context(), func(Member) error { panic("partial member") }); !errors.Is(err, ErrIncomplete) {
		t.Fatal(err)
	}
	e.Close()
	e = openTest(t, p, old, Limits{})
	one := run(t, e, f, budget)
	if one.FilesIndexed != 3 || one.BytesIndexed != 16 || one.Digest == "" {
		t.Fatal(one)
	}
	members := readAll(t, e)
	if members[0].Path != "a-xx" || members[1].Path != "a/a.go" || members[1].Language != "go" || members[1].SHA256 != fmt.Sprintf("%x", sha256.Sum256([]byte("package a"))) || members[2].Path != "a/new\nline" {
		t.Fatal(members)
	}
	moved := dir
	moved.Name = "moved"
	h := head(f.tree("", moved))
	h.Commit = strings.Repeat("b", 40)
	h.Branch = "next"
	h.FullName = "openclaw/renamed"
	next := openTest(t, p, h, Limits{})
	before := f.calls
	two := run(t, next, f, budget)
	if f.calls-before != 1 || two.Digest == one.Digest || two.FilesIndexed != 2 || readAll(t, next)[0].Path != "moved/a.go" {
		t.Fatalf("reuse/new head: %d %+v", f.calls-before, two)
	}
	if !reflect.DeepEqual(readAll(t, e), members) {
		t.Fatal("old pinned generation changed")
	}
	h.Branch = "other"
	other := openTest(t, p, h, Limits{})
	before = f.calls
	if run(t, other, f, budget).Digest != two.Digest || before != f.calls {
		t.Fatal("branch reused wrong receipt/content")
	}
	r, err = e.Step(t.Context(), nil, Budget{})
	if err != nil || r != one {
		t.Fatal("completed scan required source")
	}
}
func TestPolicyEmptyAndFailures(t *testing.T) {
	p := t.TempDir()
	f := fixtureDB()
	link := f.blob("symlink", "outside")
	link.Mode = "120000"
	large := f.blob("too-big", "abcdef")
	sub := Entry{"module", "160000", "commit", strings.Repeat("e", 40), -1}
	h := head(f.tree("", link, sub, large, f.blob("bin", "\x00"), f.blob("badutf8", "\xff")))
	e := openTest(t, p, h, Limits{MaxFileBytes: 3})
	r := run(t, e, f, Budget{})
	if r.FilesIndexed != 0 || r.SkippedBinary != 2 || r.SkippedLarge != 1 || r.SkippedNonRegular != 2 || len(readAll(t, e)) != 0 || f.calls != 3 {
		t.Fatal(r, f.calls)
	}
	empty := openTest(t, p, head(f.tree("")), Limits{})
	if r = run(t, empty, f, Budget{}); !r.Complete || r.FilesIndexed != 0 {
		t.Fatal(r)
	}
	b := f.blob("one", "x")
	h = head(f.tree("", b, f.blob("two", "z")))
	for _, l := range []Limits{{MaxFiles: 1}, {MaxTotalBytes: 1}} {
		e = openTest(t, p, h, l)
		r, err := e.Step(t.Context(), f, Budget{})
		if !errors.Is(err, ErrLimit) || r.Complete || r.Digest != "" {
			t.Fatal(r, err)
		}
		if _, err = e.Step(t.Context(), f, Budget{}); !errors.Is(err, ErrLimit) {
			t.Fatal("limit not durable")
		}
		if err = e.Iterate(t.Context(), func(Member) error { panic("partial") }); !errors.Is(err, ErrLimit) {
			t.Fatal(err)
		}
	}
}
func TestBoundedBytesAndCorruptObjects(t *testing.T) {
	p := t.TempDir()
	f := fixtureDB()
	a, b, c := f.blob("a", "123"), f.blob("b", "456"), f.blob("c", "789")
	h := head(f.tree("", a, b, c))
	e := openTest(t, p, h, Limits{MaxFileBytes: 3})
	f.blobs[a.SHA] = []byte("bad")
	if r, err := e.Step(t.Context(), f, Budget{}); err == nil || r.Complete {
		t.Fatal(r, err)
	}
	delete(f.blobs, a.SHA)
	if _, err := e.Step(t.Context(), f, Budget{}); err == nil {
		t.Fatal("missing object treated as deletion")
	}
	f.blobs[a.SHA] = []byte("123")
	ctx, cancel := context.WithCancel(t.Context())
	cancel()
	if _, err := e.Step(ctx, f, Budget{}); err == nil {
		t.Fatal("cancellation ignored")
	}
	r := run(t, e, f, Budget{MaxBlobBytes: 3, MaxRequests: 2})
	if r.FilesIndexed != 3 {
		t.Fatal(r)
	}
	different := head(f.tree("", a))
	f.trees[different.Tree] = []Entry{b}
	e = openTest(t, p, different, Limits{})
	if r, err := e.Step(t.Context(), f, Budget{}); err == nil || r.Complete {
		t.Fatal("substituted tree", err)
	}
	for _, name := range []string{"..", "a/b", "\x00", ".", "\xff"} {
		bad := a
		bad.Name = name
		e = openTest(t, p, head(f.tree("", bad)), Limits{})
		if r, err := e.Step(t.Context(), f, Budget{}); err == nil || r.Complete {
			t.Fatal(name, err)
		}
	}
}
func TestCachePressureAndRepositoryBoundary(t *testing.T) {
	p := t.TempDir()
	f := fixtureDB()
	h := head(f.tree("", f.blob("big", strings.Repeat("a", 100000))))
	e := openTest(t, p, h, Limits{MaxCacheBytes: 65536})
	r, err := e.Step(t.Context(), f, Budget{})
	if !errors.Is(err, ErrPressure) || r.Complete {
		t.Fatal(r, err)
	}
	if err = e.Iterate(t.Context(), func(Member) error { panic("partial") }); !errors.Is(err, ErrIncomplete) {
		t.Fatal(err)
	}
	if st, err := os.Stat(filepath.Join(p, "109.sqlite")); err != nil || st.Size() > 65536 {
		t.Fatal(st, err)
	}
	h.NodeID = "different"
	if x, err := Open(p, h, Limits{}); err == nil {
		x.Close()
		t.Fatal("node mismatch")
	}
	h.RepoID = "../../bad"
	if x, err := Open(p, h, Limits{}); err == nil {
		x.Close()
		t.Fatal("unsafe repository ID")
	}
}

func TestPagedReadAndPressureRecovery(t *testing.T) {
	p := t.TempDir()
	f := fixtureDB()
	h := head(f.tree("", f.blob("a", "a"), f.blob("b\t'", "b"), f.blob("z", strings.Repeat("a", 100000))))
	e := openTest(t, p, h, Limits{MaxCacheBytes: 65536})
	if _, err := e.Step(t.Context(), f, Budget{}); !errors.Is(err, ErrPressure) {
		t.Fatal(err)
	}
	e.Close()
	e = openTest(t, p, h, Limits{})
	r := run(t, e, f, Budget{})
	last, sum := "", DigestSeed()
	for range 3 {
		n := 0
		if err := e.IterateAfter(t.Context(), last, 1, func(m Member) error { last = m.Path; sum = DigestNext(sum, m); n++; return nil }); err != nil || n != 1 {
			t.Fatal(err, n)
		}
	}
	if last != "z" || sum != r.Digest {
		t.Fatal(last, sum, r)
	}
	if err := e.IterateAfter(t.Context(), last, 1, func(Member) error { panic("unexpected member") }); err != nil {
		t.Fatal(err)
	}
}
