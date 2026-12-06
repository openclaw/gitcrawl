package store

import (
	"context"
	"strings"
	"sync"
	"testing"
)

func TestRepositoryIdentityRejectsAliases(t *testing.T) {
	ctx := context.Background()
	for _, name := range []string{"OpenClaw/GitCrawl", "openclaw/renamed"} {
		t.Run(name, func(t *testing.T) {
			st := openTestStore(t, ctx)
			defer st.Close()
			first, err := st.UpsertRepository(ctx, Repository{FullName: "openclaw/gitcrawl", GitHubRepoID: "42", RawJSON: "{}"})
			if err != nil {
				t.Fatal(err)
			}
			_, err = st.UpsertRepository(ctx, Repository{FullName: name, GitHubRepoID: "42", RawJSON: "{}"})
			if err == nil || !strings.Contains(err.Error(), "existing archive openclaw/gitcrawl") {
				t.Fatalf("missing actionable conflict: %v", err)
			}
			rows, err := st.ListRepositories(ctx)
			if err != nil || len(rows) != 1 || rows[0].ID != first {
				t.Fatalf("original identity changed: %#v, %v", rows, err)
			}
		})
	}
}

func TestRepositoryIdentityRejectsConcurrentAliases(t *testing.T) {
	ctx := context.Background()
	st := openTestStore(t, ctx)
	defer st.Close()
	var wg sync.WaitGroup
	results := make(chan error, 2)
	for _, name := range []string{"openclaw/gitcrawl", "OpenClaw/GitCrawl"} {
		wg.Go(func() {
			_, err := st.UpsertRepository(ctx, Repository{FullName: name, GitHubRepoID: "42", RawJSON: "{}"})
			results <- err
		})
	}
	wg.Wait()
	close(results)
	successes := 0
	for err := range results {
		if err == nil {
			successes++
		}
	}
	if successes != 1 {
		t.Fatalf("got %d successful identities, want one", successes)
	}
	rows, err := st.ListRepositories(ctx)
	if err != nil || len(rows) != 1 {
		t.Fatalf("identities: %#v, %v", rows, err)
	}
}

func TestRepositoryIdentityRejectsCaseVariantWithoutProviderID(t *testing.T) {
	ctx := context.Background()
	st := openTestStore(t, ctx)
	defer st.Close()
	if _, err := st.UpsertRepository(ctx, Repository{FullName: "fixture/repo", RawJSON: "{}"}); err != nil {
		t.Fatal(err)
	}
	if _, err := st.UpsertRepository(ctx, Repository{FullName: "Fixture/Repo", RawJSON: "{}"}); err == nil {
		t.Fatal("accepted ambiguous case variant without a provider ID")
	}
	if _, err := st.UpsertRepository(ctx, Repository{FullName: "fixture/other", RawJSON: "{}"}); err != nil {
		t.Fatalf("unrelated missing ID was rejected: %v", err)
	}
}

func TestRepositoryIdentityPreservesExistingDuplicates(t *testing.T) {
	ctx := context.Background()
	st := openTestStore(t, ctx)
	defer st.Close()
	if _, err := st.DB().ExecContext(ctx, `insert into repositories(owner,name,full_name,github_repo_id,raw_json,updated_at) values('fixture','repo','fixture/repo','42','{}','old'),('Fixture','Repo','Fixture/Repo','42','{}','old')`); err != nil {
		t.Fatal(err)
	}
	if _, err := st.UpsertRepository(ctx, Repository{FullName: "fixture/repo", GitHubRepoID: "42", RawJSON: "{}", UpdatedAt: "new"}); err != nil {
		t.Fatalf("existing exact name must remain usable: %v", err)
	}
	rows, err := st.ListRepositories(ctx)
	if err != nil || len(rows) != 2 {
		t.Fatalf("changed existing duplicates: %#v, %v", rows, err)
	}
	for _, row := range rows {
		want := "old"
		if row.FullName == "fixture/repo" {
			want = "new"
		}
		if row.UpdatedAt != want {
			t.Fatalf("modified wrong archive: %+v", row)
		}
	}
}
