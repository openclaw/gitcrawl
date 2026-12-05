package orgcode

import (
	"context"
	"database/sql"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"
)

func TestPreparedIndexIsReadOnlyAndHeadBound(t *testing.T) {
	ctx := context.Background()
	root := filepath.Join(t.TempDir(), "cache")
	scope := "fixture/grant"
	emptyTree := "4b825dc642cb6eb9a060e54bf8d69288fbee4904"
	head := Head{RepoID: "17", NodeID: "fixture", FullName: "a/b", Branch: "main", Commit: strings.Repeat("1", 40), Tree: emptyTree}
	e, err := OpenCompletePrepared(ctx, root, scope, head)
	if err != nil || e != nil {
		t.Fatal("absent cache selected", err)
	}
	if _, err = os.Stat(root); !os.IsNotExist(err) {
		t.Fatal("read path provisioned")
	}
	w, err := OpenForGrant(root, scope, head, PreparedLimits())
	if err != nil {
		t.Fatal(err)
	}
	if e, err = OpenCompletePrepared(ctx, root, scope, head); err != nil || e != nil {
		t.Fatal("partial selected", err)
	}
	r, err := w.StepLocalObjects(ctx, preparedEmpty{}, Budget{})
	if err != nil || !r.Complete {
		t.Fatal(r, err)
	}
	w.Close()
	e, err = OpenCompletePrepared(ctx, root, scope, head)
	if err != nil || e == nil {
		t.Fatal("not readable", err)
	}
	if _, err = e.db.Exec("update gen set n=1"); err == nil {
		t.Fatal("prepared archive opened writable")
	}
	e.Close()
	changed := head
	changed.Commit = strings.Repeat("2", 40)
	if e, err = OpenCompletePrepared(ctx, root, scope, changed); err != nil || e != nil {
		t.Fatal("wrong commit accepted", err)
	}
	if e, err = OpenCompletePrepared(ctx, root, "other", head); err != nil || e != nil {
		t.Fatal("other grant accepted", err)
	}
}

type preparedEmpty struct{}

func (preparedEmpty) FetchTree(context.Context, string) ([]Entry, error)       { return nil, nil }
func (preparedEmpty) FetchBlob(context.Context, string, int64) ([]byte, error) { panic("unused") }

func (preparedEmpty) LocalGitObjects() {}

type preparedFixture struct {
	*fixture
	second func() error
	seen   int
}

func (*preparedFixture) LocalGitObjects() {}
func (f *preparedFixture) FetchBlob(ctx context.Context, id string, n int64) ([]byte, error) {
	f.seen++
	if f.seen == 2 && f.second != nil {
		if err := f.second(); err != nil {
			return nil, err
		}
	}
	return f.fixture.FetchBlob(ctx, id, n)
}
func TestColdLocalObjectsBatchWithoutProviderCheckpoints(t *testing.T) {
	ctx := t.Context()
	root := filepath.Join(t.TempDir(), "cache")
	f := fixtureDB()
	tree := f.tree("", f.blob("a", "alpha"), f.blob("b", "beta"))
	h := Head{RepoID: "19", NodeID: "node", FullName: "fixture/local", Branch: "main", Commit: strings.Repeat("2", 40), Tree: tree.SHA}
	scope := "fixture/scope"
	e, err := OpenForGrant(root, scope, h, PreparedLimits())
	if err != nil {
		t.Fatal(err)
	}
	defer e.Close()
	path := filepath.Join(root, "grant-v2-"+hashJSON(scope), "19.sqlite")
	reader, err := sql.Open("sqlite", "file:"+path+"?mode=ro")
	if err != nil {
		t.Fatal(err)
	}
	defer reader.Close()
	interrupted := errors.New("test interruption")
	source := &preparedFixture{fixture: f, second: func() error {
		var n int
		if err := reader.QueryRow("select count(*) from blobs").Scan(&n); err != nil {
			t.Fatal(err)
		}
		if n != 0 {
			t.Fatal("local source forced a synchronous commit per object", n)
		}
		return interrupted
	}}
	if _, err := e.StepLocalObjects(ctx, source, Budget{}); !errors.Is(err, interrupted) {
		t.Fatal("expected rolled-back local turn", err)
	}
	r, err := e.Status(ctx)
	if err != nil || r.FilesIndexed != 0 || r.Complete {
		t.Fatal("partial local transaction visible", r, err)
	}
	r, err = e.StepLocalObjects(ctx, &preparedFixture{fixture: f}, Budget{})
	if err != nil || !r.Complete || r.FilesIndexed != 2 {
		t.Fatal("resume failed", r, err)
	}
}

type slowLocal struct{ *fixture }

func (*slowLocal) LocalGitObjects() {}
func (f *slowLocal) FetchBlob(ctx context.Context, id string, n int64) ([]byte, error) {
	select {
	case <-ctx.Done():
		return nil, ctx.Err()
	case <-time.After(12 * time.Millisecond):
	}
	return f.fixture.FetchBlob(ctx, id, n)
}
func TestLocalStageProgressesAcrossShortSlowTurns(t *testing.T) {
	f := fixtureDB()
	var files []Entry
	for i := 0; i < 24; i++ {
		files = append(files, f.blob(fmt.Sprintf("%02d", i), fmt.Sprintf("text-%d", i)))
	}
	tree := f.tree("", files...)
	h := Head{RepoID: "20", NodeID: "node", FullName: "fixture/slow", Branch: "main", Commit: strings.Repeat("2", 40), Tree: tree.SHA}
	e, err := OpenForGrant(filepath.Join(t.TempDir(), "stage"), "scope", h, PreparedLimits())
	if err != nil {
		t.Fatal(err)
	}
	defer e.Close()
	source := &slowLocal{f}
	last := 0
	for i := 0; i < 12; i++ {
		r, err := e.StepLocalObjects(t.Context(), source, Budget{MaxDuration: 140 * time.Millisecond, MaxRequests: 128, MaxWork: 256})
		if err != nil {
			t.Fatal(err)
		}
		if r.Complete {
			return
		}
		if r.FilesIndexed <= last {
			t.Fatal("short turn repeatedly lost progress", r, last)
		}
		last = r.FilesIndexed
	}
	t.Fatal("slow local generation did not converge")
}
