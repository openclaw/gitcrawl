package store

import (
	"context"
	"fmt"
	"testing"
)

func TestInboxWindowStopsAfterReadyAndLeavesCandidates(t *testing.T) {
	ctx := t.Context()
	s, p, _ := reviewInboxFixture(t, "title_original")
	for i := 1; i <= 12; i++ {
		id, e := s.UpsertThread(ctx, Thread{RepoID: p.RepoID, GitHubID: fmt.Sprint(900 + i), Number: i, Kind: "issue", State: "open", Title: "fixture", RawJSON: "{}", LabelsJSON: "[]", AssigneesJSON: "[]"})
		if e != nil {
			t.Fatal(e)
		}
		if i > 3 {
			if _, e = s.UpsertDocument(ctx, Document{ThreadID: id, Title: "fixture", RawText: fmt.Sprintf("fixture %d", i), DedupeText: "d"}); e != nil {
				t.Fatal(e)
			}
		}
	}
	calls := 0
	auth := func(context.Context, *Store, InboxPolicy) error { calls++; return nil }
	ready, e := s.nextEmbeddingInboxWindow(ctx, p.RepoID, 128, 2, auth)
	if e != nil || len(ready) != 2 {
		t.Fatal("sparse", e, len(ready))
	}
	if calls >= 12 {
		t.Fatal("entire dense queue revalidated", calls)
	}
	for _, j := range ready {
		if e = s.SettleEmbeddingInbox(ctx, j, []float64{1, 0}, auth); e != nil {
			t.Fatal(e)
		}
	}
	calls = 0
	again, e := s.nextEmbeddingInboxWindow(ctx, p.RepoID, 128, 2, auth)
	if e != nil || len(again) != 2 || again[0].ThreadID == ready[0].ThreadID || calls > 4 {
		t.Fatal("dense selection or remaining refs", len(again), calls, e)
	}
}
