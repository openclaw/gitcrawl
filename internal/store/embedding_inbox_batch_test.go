package store

import (
	"context"
	"fmt"
	"testing"
)

func TestInboxBatchChunkMatchStaleAndReplay(t *testing.T) {
	ctx := t.Context()
	s, p, _ := reviewInboxFixture(t, "title_original")
	for i := 1; i <= 20; i++ {
		id, e := s.UpsertThread(ctx, Thread{RepoID: p.RepoID, GitHubID: fmt.Sprint(800 + i), Number: i, Kind: "issue", State: "open", Title: fmt.Sprintf("fixture %d", i), RawJSON: "{}", LabelsJSON: "[]", AssigneesJSON: "[]"})
		if e != nil {
			t.Fatal(e)
		}
		if _, e = s.UpsertDocument(ctx, Document{ThreadID: id, Title: fmt.Sprintf("fixture %d", i), RawText: fmt.Sprint("fixture ", i), DedupeText: "d"}); e != nil {
			t.Fatal(e)
		}
	}
	calls := 0
	stale := int64(0)
	inside := false
	var sizes []int
	tr := InboxTransport{Authorize: func(context.Context, *Store, InboxPolicy) error { return nil }, Fence: func(c context.Context, fn func(context.Context) error) error {
		if inside {
			t.Fatal("nested dispatch")
		}
		inside = true
		defer func() { inside = false }()
		return fn(c)
	},
		EmbedBatch: func(c context.Context, policy InboxPolicy, jobs []InboxJob) ([][]float64, error) {
			calls++
			sizes = append(sizes, len(jobs))
			if !inside || policy != p {
				t.Fatal("incorrect scope")
			}
			v := make([][]float64, len(jobs))
			for i, j := range jobs {
				v[i] = []float64{float64(j.ThreadID), 1}
			}
			if calls == 1 {
				stale = jobs[len(jobs)-1].ThreadID
				_, e := s.DB().ExecContext(c, "update documents set raw_text=raw_text||' changed' where thread_id=?", stale)
				if e != nil {
					t.Fatal(e)
				}
			}
			return v, nil
		}}
	n, e := s.DrainEmbeddingInboxWindow(ctx, p.RepoID, 128, 128, tr)
	if e != nil || n != 19 || fmt.Sprint(sizes) != "[8 8 4]" {
		t.Fatal(n, sizes, e)
	}
	var bad int
	if e = s.DB().QueryRow("select count(*) from thread_vectors where json_extract(vector_json,'$[0]')!=thread_id or thread_id=?", stale).Scan(&bad); e != nil || bad != 0 {
		t.Fatal(bad, e)
	}
	n, e = s.DrainEmbeddingInboxWindow(ctx, p.RepoID, 128, 128, tr)
	if e != nil || n != 1 || calls != 4 {
		t.Fatal(n, calls, e)
	}
	n, e = s.DrainEmbeddingInboxWindow(ctx, p.RepoID, 128, 128, tr)
	if e != nil || n != 0 || calls != 4 {
		t.Fatal("replay dispatched", n, calls, e)
	}
}
