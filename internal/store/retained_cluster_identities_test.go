package store

import (
	"errors"
	"reflect"
	"strings"
	"testing"
)

func TestRetainedClusterIdentityBudgetIncludesCuration(t *testing.T) {
	for _, curation := range []string{"override", "closure", "alias"} {
		t.Run(curation, func(t *testing.T) {
			ctx := t.Context()
			st := openTestStore(t, ctx)
			defer st.Close()
			repo, err := st.UpsertRepository(ctx, Repository{FullName: "fixture/repo", GitHubRepoID: "1234", RawJSON: `{"private":false}`})
			if err != nil {
				t.Fatal(err)
			}
			thread, err := st.UpsertThread(ctx, Thread{RepoID: repo, GitHubID: "42", Number: 42, Kind: "issue", State: "open", LabelsJSON: "[]", AssigneesJSON: "[]"})
			if err != nil {
				t.Fatal(err)
			}
			if _, err := st.SaveCompleteDurableClusters(ctx, repo, []DurableClusterInput{{StableKey: "fixture-key", StableSlug: "fixture-slug", ClusterType: "singleton_orphan",
				RepresentativeThreadID: thread, Members: []DurableClusterMemberInput{{ThreadID: thread, Role: "canonical"}}}}); err != nil {
				t.Fatal(err)
			}
			const repository, githubID = "fixture/repo", "1234"
			limits := NativeReportLimits{MaxRows: 3, MaxBytes: 10000}
			initial, err := ReadRetainedClusterIdentities(ctx, st.path, repository, githubID, limits)
			if err != nil || len(initial.Groups) != 1 {
				t.Fatalf("exact baseline budget: %+v %v", initial, err)
			}
			id := initial.Groups[0].ID
			var table string
			switch curation {
			case "override":
				table = "cluster_overrides"
				_, err = st.SetClusterCanonicalLocally(ctx, repo, id, 42, "fixture curation")
			case "closure":
				table = "cluster_closures"
				err = st.CloseClusterLocally(ctx, repo, id, "fixture curation")
			case "alias":
				table = "cluster_aliases"
				_, err = st.q().ExecContext(ctx, `INSERT INTO cluster_aliases(cluster_id,alias_slug,reason,created_at) VALUES(?,'fixture-old-slug','fixture curation','')`, id)
			}
			if err != nil {
				t.Fatal(err)
			}
			if _, err := ReadRetainedClusterIdentities(ctx, st.path, repository, githubID, limits); !errors.Is(err, ErrNativeReportLimit) {
				t.Fatal("curation bypassed the existing row budget", err)
			}
			limits.MaxRows++
			captured, err := ReadRetainedClusterIdentities(ctx, st.path, repository, githubID, limits)
			if err != nil || len(captured.Groups) != 1 || !captured.Groups[0].Protected || captured.SHA256 == initial.SHA256 {
				t.Fatalf("qualified curation was not protected: %+v %v", captured, err)
			}

			result, err := st.q().ExecContext(ctx, `UPDATE `+table+` SET reason=? WHERE cluster_id=? AND reason='fixture curation'`, strings.Repeat("x", int(limits.MaxBytes)+1), id)
			if err != nil {
				t.Fatal(err)
			}
			if rows, err := result.RowsAffected(); err != nil || rows != 1 {
				t.Fatalf("changed curation reasons: %d, %v", rows, err)
			}
			after, err := ReadRetainedClusterIdentities(ctx, st.path, repository, githubID, limits)
			if err != nil || !reflect.DeepEqual(captured, after) {
				t.Fatalf("private reason changed retained identities: %+v, %v", after, err)
			}
		})
	}
}
