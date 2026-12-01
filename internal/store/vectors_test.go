package store

import (
	"context"
	"database/sql"
	"encoding/binary"
	"errors"
	"math"
	"path/filepath"
	"slices"
	"testing"
)

func TestWalkRetainedClusterVectorsScope(t *testing.T) {
	ctx := t.Context()
	st := openTestStore(t, ctx)
	defer st.Close()
	for _, repo := range []Repository{
		{FullName: "fixture/public", GitHubRepoID: "456", RawJSON: `{"private":false}`},
		{FullName: "fixture/private", GitHubRepoID: "789", RawJSON: `{"private":true}`},
	} {
		id, err := st.UpsertRepository(ctx, repo)
		if err != nil {
			t.Fatal(err)
		}
		threadID, err := st.UpsertThread(ctx, Thread{RepoID: id, Number: 17, Kind: "issue", State: "open", LabelsJSON: "[]", AssigneesJSON: "[]"})
		if err != nil {
			t.Fatal(err)
		}
		if err := st.UpsertThreadVector(ctx, ThreadVector{ThreadID: threadID, Basis: "title_original", Model: "fixture", Dimensions: 2, Backend: "openai", ContentHash: "wanted", Vector: []float64{1, 0}}); err != nil {
			t.Fatal(err)
		}
	}
	ref := RetainedClusterVectorRef{Number: 17, Kind: "issue", Hash: "wanted"}
	for _, tc := range []struct {
		name, repository, githubID, basis, provider, model string
		dimensions                                         int
		ref                                                RetainedClusterVectorRef
		wantRows                                           int
		wantErr                                            bool
	}{
		{"exact", "fixture/public", "456", "title_original", "openai", "fixture", 2, ref, 1, false},
		{"private", "fixture/private", "789", "title_original", "openai", "fixture", 2, ref, 0, true},
		{"wrong slug", "fixture/other", "456", "title_original", "openai", "fixture", 2, ref, 0, true},
		{"wrong GitHub ID", "fixture/public", "789", "title_original", "openai", "fixture", 2, ref, 0, true},
		{"wrong basis", "fixture/public", "456", "dedupe_text", "openai", "fixture", 2, ref, 0, false},
		{"wrong backend", "fixture/public", "456", "title_original", "exact", "fixture", 2, ref, 0, false},
		{"wrong model", "fixture/public", "456", "title_original", "openai", "other", 2, ref, 0, false},
		{"wrong dimensions", "fixture/public", "456", "title_original", "openai", "fixture", 1, ref, 0, false},
		{"wrong number", "fixture/public", "456", "title_original", "openai", "fixture", 2, RetainedClusterVectorRef{18, "issue", "wanted"}, 0, false},
		{"wrong kind", "fixture/public", "456", "title_original", "openai", "fixture", 2, RetainedClusterVectorRef{17, "pull_request", "wanted"}, 0, false},
		{"wrong hash", "fixture/public", "456", "title_original", "openai", "fixture", 2, RetainedClusterVectorRef{17, "issue", "stale"}, 0, false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			rows := 0
			err := WalkRetainedClusterVectors(t.Context(), st.path, tc.repository, tc.githubID, tc.basis, tc.provider, tc.model, tc.dimensions, []RetainedClusterVectorRef{tc.ref}, func(hash string, values []float64) error {
				if hash != ref.Hash || !slices.Equal(values, []float64{1, 0}) {
					t.Fatalf("wrong retained vector: %s %v", hash, values)
				}
				rows++
				return nil
			})
			if (err != nil) != tc.wantErr || rows != tc.wantRows {
				t.Fatalf("retained rows = %d, want %d, err = %v", rows, tc.wantRows, err)
			}
		})
	}
}

func TestUpsertAndListThreadVectors(t *testing.T) {
	ctx := context.Background()
	st := openTestStore(t, ctx)
	defer st.Close()

	repoID, err := st.UpsertRepository(ctx, Repository{Owner: "openclaw", Name: "gitcrawl", FullName: "openclaw/gitcrawl", RawJSON: "{}", UpdatedAt: "2026-04-26T00:00:00Z"})
	if err != nil {
		t.Fatalf("repo: %v", err)
	}
	threadID, err := st.UpsertThread(ctx, Thread{
		RepoID: repoID, GitHubID: "1", Number: 1, Kind: "issue", State: "open",
		Title: "download stalls", HTMLURL: "https://github.com/openclaw/gitcrawl/issues/1",
		LabelsJSON: "[]", AssigneesJSON: "[]", RawJSON: "{}", ContentHash: "hash", UpdatedAt: "2026-04-26T00:00:00Z",
	})
	if err != nil {
		t.Fatalf("thread: %v", err)
	}
	if err := st.UpsertThreadVector(ctx, ThreadVector{
		ThreadID: threadID, Basis: "title_original", Model: "test", Dimensions: 3,
		ContentHash: "hash", Vector: []float64{1, 0, 0}, CreatedAt: "2026-04-26T00:00:00Z", UpdatedAt: "2026-04-26T00:00:00Z",
	}); err != nil {
		t.Fatalf("vector: %v", err)
	}
	if err := st.UpsertThreadVector(ctx, ThreadVector{
		ThreadID: threadID, Basis: "llm_key_summary", Model: "test", Dimensions: 3,
		ContentHash: "summary-hash", Vector: []float64{0, 1, 0}, CreatedAt: "2026-04-26T00:00:00Z", UpdatedAt: "2026-04-26T00:00:00Z",
	}); err != nil {
		t.Fatalf("summary vector: %v", err)
	}

	for _, tc := range []struct {
		name  string
		query ThreadVectorQuery
		want  int
	}{
		{"all bases", ThreadVectorQuery{RepoID: repoID}, 2},
		{"matching model", ThreadVectorQuery{RepoID: repoID, Model: "test"}, 2},
		{"other model", ThreadVectorQuery{RepoID: repoID, Model: "other"}, 0},
		{"title basis", ThreadVectorQuery{RepoID: repoID, Basis: "title_original"}, 1},
		{"summary basis", ThreadVectorQuery{RepoID: repoID, Basis: "llm_key_summary"}, 1},
		{"matching dimensions", ThreadVectorQuery{RepoID: repoID, Dimensions: 3}, 2},
		{"other dimensions", ThreadVectorQuery{RepoID: repoID, Dimensions: 2}, 0},
		{"other repository", ThreadVectorQuery{RepoID: repoID + 1}, 0},
	} {
		t.Run(tc.name, func(t *testing.T) {
			vectors, err := st.ListThreadVectorsFiltered(ctx, tc.query)
			if err != nil || len(vectors) != tc.want {
				t.Fatalf("list vectors = %+v, err=%v, want %d rows", vectors, err, tc.want)
			}
			for _, vector := range vectors {
				if vector.ThreadID != threadID || (tc.query.Basis != "" && vector.Basis != tc.query.Basis) {
					t.Fatalf("unexpected vector for query %+v: %+v", tc.query, vector)
				}
			}
		})
	}

	thread, vector, err := st.ThreadVectorByNumber(ctx, ThreadVectorQuery{RepoID: repoID, Model: "test", Basis: "title_original"}, 1)
	if err != nil {
		t.Fatalf("thread vector by number: %v", err)
	}
	if thread.ID != threadID || vector.ThreadID != threadID {
		t.Fatalf("unexpected thread/vector: %#v %#v", thread, vector)
	}
	if len(vector.Vector) != 3 || vector.Vector[0] != 1 {
		t.Fatalf("title vector was overwritten: %#v", vector)
	}
	_, vector, err = st.ThreadVectorByNumber(ctx, ThreadVectorQuery{RepoID: repoID, Model: "test", Basis: "llm_key_summary"}, 1)
	if err != nil {
		t.Fatalf("summary thread vector by number: %v", err)
	}
	if len(vector.Vector) != 3 || vector.Vector[1] != 1 {
		t.Fatalf("summary vector missing: %#v", vector)
	}
	if count, err := st.CountThreadVectorScope(ctx, ThreadVectorQuery{RepoID: repoID}); err != nil || count != 1 {
		t.Fatalf("open vector scope = %d, err=%v, want 1", count, err)
	}
	if err := st.CloseThreadLocally(ctx, repoID, 1, "test"); err != nil {
		t.Fatalf("close thread: %v", err)
	}
	for _, tc := range []struct {
		name  string
		query ThreadVectorQuery
		want  int
	}{
		{"open only", ThreadVectorQuery{RepoID: repoID}, 0},
		{"include closed", ThreadVectorQuery{RepoID: repoID, IncludeClosed: true}, 1},
		{"other repository", ThreadVectorQuery{RepoID: repoID + 1, IncludeClosed: true}, 0},
	} {
		t.Run(tc.name, func(t *testing.T) {
			if count, err := st.CountThreadVectorScope(ctx, tc.query); err != nil || count != tc.want {
				t.Fatalf("vector scope = %d, err=%v, want %d", count, err, tc.want)
			}
			vectors, err := st.ListThreadVectorsFiltered(ctx, tc.query)
			if err != nil || len(vectors) != 2*tc.want {
				t.Fatalf("closed-thread vectors = %+v, err=%v, want %d rows", vectors, err, 2*tc.want)
			}
		})
	}
	canceled, cancel := context.WithCancel(ctx)
	cancel()
	if _, err := st.CountThreadVectorScope(canceled, ThreadVectorQuery{RepoID: repoID}); !errors.Is(err, context.Canceled) {
		t.Fatalf("canceled vector scope error = %v", err)
	}
}

func TestOpenMigratesThreadVectorsToCompositeKey(t *testing.T) {
	ctx := context.Background()
	dbPath := filepath.Join(t.TempDir(), "gitcrawl.db")
	st, err := Open(ctx, dbPath)
	if err != nil {
		t.Fatalf("open store: %v", err)
	}
	repoID, err := st.UpsertRepository(ctx, Repository{Owner: "openclaw", Name: "gitcrawl", FullName: "openclaw/gitcrawl", RawJSON: "{}", UpdatedAt: "2026-04-26T00:00:00Z"})
	if err != nil {
		t.Fatalf("repo: %v", err)
	}
	threadID, err := st.UpsertThread(ctx, Thread{
		RepoID: repoID, GitHubID: "1", Number: 1, Kind: "issue", State: "open",
		Title: "download stalls", HTMLURL: "https://github.com/openclaw/gitcrawl/issues/1",
		LabelsJSON: "[]", AssigneesJSON: "[]", RawJSON: "{}", ContentHash: "hash", UpdatedAt: "2026-04-26T00:00:00Z",
	})
	if err != nil {
		t.Fatalf("thread: %v", err)
	}
	if err := st.Close(); err != nil {
		t.Fatalf("close store: %v", err)
	}

	db, err := sql.Open("sqlite", dbPath)
	if err != nil {
		t.Fatalf("open raw db: %v", err)
	}
	_, err = db.ExecContext(ctx, `
		drop index if exists idx_thread_vectors_basis_model;
		drop table thread_vectors;
		create table thread_vectors (
			thread_id integer primary key references threads(id) on delete cascade,
			basis text not null,
			model text not null,
			dimensions integer not null,
			content_hash text not null,
			vector_json text not null,
			vector_backend text not null,
			created_at text not null,
			updated_at text not null
		);
		insert into thread_vectors(thread_id, basis, model, dimensions, content_hash, vector_json, vector_backend, created_at, updated_at)
		values(?, 'title_original', 'test', 3, 'hash', '[1,0,0]', 'exact', '2026-04-26T00:00:00Z', '2026-04-26T00:00:00Z');
	`, threadID)
	if err != nil {
		t.Fatalf("seed legacy vector table: %v", err)
	}
	if err := db.Close(); err != nil {
		t.Fatalf("close raw db: %v", err)
	}

	st, err = Open(ctx, dbPath)
	if err != nil {
		t.Fatalf("open migrated store: %v", err)
	}
	defer st.Close()
	if !st.threadVectorsHaveCompositeKey(ctx) {
		t.Fatal("thread_vectors primary key was not migrated")
	}
	var version int
	if err := st.DB().QueryRowContext(ctx, `pragma user_version`).Scan(&version); err != nil {
		t.Fatalf("read user_version: %v", err)
	}
	if version != schemaVersion {
		t.Fatalf("user_version = %d, want %d", version, schemaVersion)
	}
	if err := st.UpsertThreadVector(ctx, ThreadVector{
		ThreadID: threadID, Basis: "llm_key_summary", Model: "test", Dimensions: 3,
		ContentHash: "summary-hash", Vector: []float64{0, 1, 0}, CreatedAt: "2026-04-26T00:00:00Z", UpdatedAt: "2026-04-26T00:00:00Z",
	}); err != nil {
		t.Fatalf("summary vector: %v", err)
	}
	vectors, err := st.ListThreadVectorsFiltered(ctx, ThreadVectorQuery{RepoID: repoID})
	if err != nil {
		t.Fatalf("list vectors: %v", err)
	}
	if len(vectors) != 2 {
		t.Fatalf("migrated vector table still overwrites rows: %#v", vectors)
	}
}

func TestListThreadVectorsDecodesBinaryPayloads(t *testing.T) {
	ctx := context.Background()
	st := openTestStore(t, ctx)
	defer st.Close()

	repoID, err := st.UpsertRepository(ctx, Repository{Owner: "openclaw", Name: "gitcrawl", FullName: "openclaw/gitcrawl", RawJSON: "{}", UpdatedAt: "2026-04-26T00:00:00Z"})
	if err != nil {
		t.Fatalf("repo: %v", err)
	}
	threadID, err := st.UpsertThread(ctx, Thread{
		RepoID: repoID, GitHubID: "1", Number: 1, Kind: "issue", State: "open",
		Title: "download stalls", HTMLURL: "https://github.com/openclaw/gitcrawl/issues/1",
		LabelsJSON: "[]", AssigneesJSON: "[]", RawJSON: "{}", ContentHash: "hash", UpdatedAt: "2026-04-26T00:00:00Z",
	})
	if err != nil {
		t.Fatalf("thread: %v", err)
	}
	payload := make([]byte, 8)
	binary.LittleEndian.PutUint32(payload[0:4], math.Float32bits(0.25))
	binary.LittleEndian.PutUint32(payload[4:8], math.Float32bits(-0.5))
	_, err = st.DB().ExecContext(ctx, `
		insert into thread_vectors(thread_id, basis, model, dimensions, content_hash, vector_json, vector_backend, created_at, updated_at)
		values(?, 'llm_key_summary', 'text-embedding-3-large', 2, 'hash', ?, 'vectorlite', '2026-04-26T00:00:00Z', '2026-04-26T00:00:00Z')
	`, threadID, payload)
	if err != nil {
		t.Fatalf("seed vector: %v", err)
	}

	_, vector, err := st.ThreadVectorByNumber(ctx, ThreadVectorQuery{RepoID: repoID}, 1)
	if err != nil {
		t.Fatalf("thread vector by number: %v", err)
	}
	if len(vector.Vector) != 2 || vector.Vector[0] != 0.25 || vector.Vector[1] != -0.5 {
		t.Fatalf("unexpected vector: %#v", vector.Vector)
	}
}
