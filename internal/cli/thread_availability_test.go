package cli

import (
	"bytes"
	"path/filepath"
	"strings"
	"testing"

	"github.com/openclaw/gitcrawl/internal/store"
)

func TestAvailabilityActiveViews(t *testing.T) {
	ctx := t.Context()
	dir := t.TempDir()
	cfg, db := filepath.Join(dir, "config.toml"), filepath.Join(dir, "fixture.db")
	const repo = "openclaw/openclaw"
	app := New()
	var out bytes.Buffer
	app.Stdout = &out
	run := func(args ...string) string {
		t.Helper()
		out.Reset()
		if err := app.Run(ctx, append([]string{"--config", cfg}, args...)); err != nil {
			t.Fatalf("%v: %v", args, err)
		}
		return out.String()
	}
	run("init", "--db", db)
	st, err := store.Open(ctx, db)
	if err != nil {
		t.Fatal(err)
	}
	defer st.Close()
	const now = "2026-04-27T01:00:00Z"
	repoID, err := st.UpsertRepository(ctx, store.Repository{Owner: "openclaw", Name: "openclaw", FullName: repo, RawJSON: "{}", UpdatedAt: now})
	if err != nil {
		t.Fatal(err)
	}
	first, second, err := seedTUIClusterPair(ctx, st, repoID, 50, 11, 12)
	if err != nil {
		t.Fatal(err)
	}
	for _, id := range []int64{first, second} {
		if _, err := st.UpsertDocument(ctx, store.Document{ThreadID: id, Title: "member", RawText: "orchard", DedupeText: "orchard", UpdatedAt: now}); err != nil {
			t.Fatal(err)
		}
		if err := st.UpsertThreadVector(ctx, store.ThreadVector{ThreadID: id, Basis: "title", Dimensions: 2, Model: "fixture", Vector: []float64{1, 0}, ContentHash: "fixture", UpdatedAt: now}); err != nil {
			t.Fatal(err)
		}
	}
	initial, err := st.ListDisplayClusterSummaries(ctx, store.ClusterSummaryOptions{RepoID: repoID})
	if err != nil || len(initial) != 1 {
		t.Fatalf("initial: %v %v", initial, err)
	}
	model := newClusterBrowserModel(ctx, st, repoID, clusterBrowserPayload{Repository: repo, Sort: "recent", Clusters: initial})
	mark := func(id int64, number int, reason, stamp string) {
		t.Helper()
		if _, err := st.RecordSyncAttemptFailure(ctx, store.SyncAttemptFailure{RepoID: repoID, ThreadID: id, Number: number, Operation: "availability", ErrorClass: reason, ErrorMessage: "https://example.invalid/transfer", LastSeenAt: stamp}); err != nil {
			t.Fatal(err)
		}
	}
	mark(second, 12, "deleted", now)
	audit := newClusterBrowserModel(ctx, st.WithUnavailable(), repoID, clusterBrowserPayload{Repository: repo, Sort: "recent", Clusters: initial})
	if rows := audit.memberTableRows(); !strings.Contains(rows[audit.lastSelectableMemberIndex()][3], "[deleted]") {
		t.Fatal(rows)
	}
	if _, err := st.ResolveSyncAttemptFailures(ctx, repoID, 12, now, "availability"); err != nil {
		t.Fatal(err)
	}
	audit.allClusters = append(audit.allClusters, store.ClusterSummary{ID: 51, Source: store.ClusterSourceDurable, Status: "active", MemberCount: 1})
	audit.autoRefreshFromStore()
	if len(audit.allClusters) != 1 {
		t.Fatal("restoration retained a stale fallback cluster")
	}
	if rows := audit.memberTableRows(); strings.Contains(rows[audit.lastSelectableMemberIndex()][3], "[deleted]") {
		t.Fatal("restoration before first tick retained stale reason")
	}
	mark(first, 11, "transferred", "2026-04-27T01:00:00.1Z")
	mark(first, 11, "unreadable", now)
	model.autoRefreshFromStore()
	if model.selectableMemberCount() != 1 || model.memberRows[model.firstSelectableMemberIndex()].thread().Number != 12 {
		t.Fatalf("refreshed members: %v", model.memberRows)
	}
	if counts := model.openCounts(); counts.issues != 1 || counts.pulls != 0 {
		t.Fatalf("hidden representative dropped visible cluster count: %+v", counts)
	}
	history := newClusterBrowserModel(ctx, st.WithUnavailable(), repoID, clusterBrowserPayload{Repository: repo, Sort: "recent", Clusters: initial})
	if rows := history.memberTableRows(); history.selectableMemberCount() != 2 || !strings.Contains(rows[history.firstSelectableMemberIndex()][3], "[transferred]") {
		t.Fatalf("audit members: %v", rows)
	}
	for _, args := range [][]string{
		{"threads", repo, "--json"},
		{"search", "issues", "member", "-R", repo, "--state", "open", "--json", "number,title,availability"},
		{"search", repo, "--query", "orchard", "--json"},
		{"search", repo, "--query", "member", "--json"},
		{"cluster-detail", repo, "--id", "50", "--json"},
		{"clusters-report", repo, "--min-size", "1", "--json"},
	} {
		active := run(args...)
		if strings.Contains(active, "member 11") || !strings.Contains(active, "member 12") {
			t.Fatalf("%v active: %s", args, active)
		}
		all := run(append(args, "--include-unavailable")...)
		if !strings.Contains(all, "member 11") || !strings.Contains(all, "transferred") {
			t.Fatalf("%v audit: %s", args, all)
		}
	}
	for _, name := range []string{"clusters", "durable-clusters", "tui"} {
		args := []string{name, repo, "--min-size", "1", "--json"}
		active := run(args...)
		if strings.Contains(active, "member 11") || !strings.Contains(active, `"member_count": 1`) {
			t.Fatalf("%v: %s", args, active)
		}
		all := run(append(args, "--include-unavailable")...)
		if !strings.Contains(all, "transferred") || !strings.Contains(all, `"member_count": 2`) {
			t.Fatalf("%v: %s", args, all)
		}
	}
	if text := run("threads", repo, "--limit", "1", "--json"); !strings.Contains(text, "member 12") {
		t.Fatal(text)
	}
	if text := run("threads", repo, "--numbers", "11", "--include-closed", "--json"); strings.Contains(text, "member 11") {
		t.Fatal(text)
	}
	if text := run("clusters", repo, "--min-size", "2", "--json"); strings.Contains(text, "member_count") {
		t.Fatal(text)
	}
	vectors, err := semanticSearchVectors(ctx, st, store.ThreadVectorQuery{RepoID: repoID, IncludeClosed: true, ActiveView: true})
	if err != nil || len(vectors) != 1 || vectors[0].ThreadID != second {
		t.Fatalf("semantic vectors: %v %v", vectors, err)
	}
	neighbors, err := findThreadNeighbors(ctx, st, store.ThreadVectorQuery{RepoID: repoID}, vectors[0], "exact", 10, 0.2, nil)
	if err != nil || len(neighbors) != 1 || neighbors[0].Thread.ID != first {
		t.Fatalf("archived neighbor: %v %v", neighbors, err)
	}
	_, _, current, err := loadThreadNeighbors(ctx, st, repoID, clusterBrowserPayload{EmbedModel: "fixture", EmbeddingBasis: "title"}, nil, 12, 10, 0.2)
	if err != nil || len(current) != 0 {
		t.Fatalf("current neighbors: %v %v", current, err)
	}
	status, err := st.Status(ctx)
	if err != nil || status.ThreadCount != 1 || status.OpenThreadCount != 1 || status.ClusterCount != 1 {
		t.Fatalf("status: %v %v", status, err)
	}
	mark(second, 12, "deleted", now)
	if text := run("search", "issues", "-R", repo, "--state", "open", "--json", "number"); strings.TrimSpace(text) != "[]" {
		t.Fatal(text)
	}
	model.autoRefreshFromStore()
	if len(model.payload.Clusters) != 0 || len(model.memberRows) != 0 {
		t.Fatal("stale TUI after all members disappeared")
	}
	status, err = st.Status(ctx)
	if err != nil || status.ClusterCount != 0 || status.ThreadCount != 0 {
		t.Fatalf("all hidden: %v %v", status, err)
	}
	if _, err := st.ResolveSyncAttemptFailures(ctx, repoID, 11, "2026-04-27T02:00:00Z", "availability"); err != nil {
		t.Fatal(err)
	}
	model.autoRefreshFromStore()
	if model.selectableMemberCount() != 1 || model.memberRows[model.firstSelectableMemberIndex()].thread().Number != 11 {
		t.Fatalf("restored members: %v", model.memberRows)
	}
	if _, err := st.DB().ExecContext(ctx, `update cluster_groups set status='closed' where id=50;
		update cluster_memberships set state=case when thread_id=? then 'removed_by_user' else 'inactive' end where cluster_id=50`, first); err != nil {
		t.Fatal(err)
	}
	if counts, err := st.Status(ctx); err != nil || counts.ClusterCount != 0 {
		t.Fatalf("hidden historical cluster: %v %v", counts, err)
	}
	if _, err := st.PrunePortablePayloads(ctx, store.PortablePruneOptions{BodyChars: 64}); err != nil {
		t.Fatal(err)
	}
	rows, err := st.ListThreads(ctx, repoID, true)
	if err != nil || len(rows) != 1 || rows[0].Number != 11 {
		t.Fatalf("portable: %v %v", rows, err)
	}
	rows, err = st.WithUnavailable().ListThreads(ctx, repoID, true)
	if err != nil || len(rows) != 2 || rows[1].Availability != "deleted" {
		t.Fatalf("portable history: %v %v", rows, err)
	}
}

func TestAvailabilityRefreshKeepsNeighborsOfFilteredView(t *testing.T) {
	ctx := t.Context()
	st, err := store.Open(ctx, filepath.Join(t.TempDir(), "archive.db"))
	if err != nil {
		t.Fatal(err)
	}
	defer st.Close()
	id, err := st.UpsertRepository(ctx, store.Repository{Owner: "example", Name: "widgets", FullName: "example/widgets", RawJSON: "{}", UpdatedAt: "2026-04-27T00:00:00Z"})
	if err != nil {
		t.Fatal(err)
	}
	first, _, err := seedTUIClusterPair(ctx, st, id, 1, 1, 2)
	if err != nil {
		t.Fatal(err)
	}
	if err := seedTUICluster(ctx, st, id, 2, 3, "single"); err != nil {
		t.Fatal(err)
	}
	model := newClusterBrowserModel(ctx, st, id, clusterBrowserPayload{Repository: "example/widgets", Sort: "recent", MinSize: 2})
	model.refreshFromStore()
	model.neighborCache[first] = []threadNeighbor{{Score: 1}}
	model.status = "reading"
	model.autoRefreshFromStore()
	if model.status != "reading" || len(model.neighborCache[first]) != 1 || len(model.payload.Clusters) != 1 {
		t.Fatalf("unchanged working set lost state: %s", model.status)
	}
}
