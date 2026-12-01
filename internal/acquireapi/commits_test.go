package acquireapi

import (
	"context"
	"encoding/json"
	"fmt"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/openclaw/gitcrawl/internal/github"
)

func TestCommitsHTTPResumeAndExactACK(t *testing.T) {
	t.Run("scheduled", func(t *testing.T) { testCommitsHTTPResumeAndExactACK(t, false) })
	t.Run("historical", func(t *testing.T) { testCommitsHTTPResumeAndExactACK(t, true) })
}

func testCommitsHTTPResumeAndExactACK(t *testing.T, historical bool) {
	horizon := time.Date(2026, 1, 4, 0, 0, 0, 0, time.UTC)
	f := &fixtureAPI{t: t, state: State{Revision: 1, Sequence: 20, CompletedThrough: &horizon, Checkpoint: json.RawMessage(`{}`)}, pages: map[string][]byte{}, receipts: map[string]Receipt{}, drop: 2}
	upper := horizon
	if historical {
		upper = horizon.AddDate(0, 0, -1)
		f.state.CompletedRun = &RunRequest{ID: "incremental", Horizon: horizon, Scope: json.RawMessage(`{"version":1,"repository":"fixture/repo","mode":"incremental","since":"2026-01-03T00:00:00Z"}`)}
	}
	var fixtureState sync.Mutex
	api := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		fixtureState.Lock()
		defer fixtureState.Unlock()
		old, previous := f.state.ActiveRun, f.state.CompletedRun
		f.serve(w, r)
		if old != nil && f.state.ActiveRun == nil {
			if historical {
				f.state.CompletedCommitBackfill = old
				f.state.CompletedRun = previous
				f.state.Checkpoint = json.RawMessage(`{}`)
			} else {
				f.state.CompletedRun = old
			}
		}
	}))
	defer api.Close()
	c, err := NewClient(api.URL, "fixture", "publisher", "reader", nil)
	if err != nil {
		t.Fatal(err)
	}
	oid := strings.Repeat("a", 40)
	cursors := []string{}
	broken := false
	headReads := 0
	changedIdentity := false
	provider := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		fixtureState.Lock()
		defer fixtureState.Unlock()
		var req struct {
			GraphQL struct {
				Query     string
				Variables map[string]any
			}
		}
		_ = json.NewDecoder(r.Body).Decode(&req)
		var data string
		switch {
		case strings.Contains(req.GraphQL.Query, "defaultBranchRef"):
			headReads++
			if headReads == 1 {
				data = `{"repository":{"id":"R1","nameWithOwner":"fixture/repo","defaultBranchRef":{"name":"main","target":{"oid":"` + oid + `"}}}}`
			} else {
				data = `{"repository":{"id":"R1","nameWithOwner":"fixture/repo","defaultBranchRef":null}}`
			}
		case strings.Contains(req.GraphQL.Query, "history(first:1"):
			if req.GraphQL.Variables["until"] != upper.Format(time.RFC3339Nano) {
				t.Error("history query lost its upper bound")
			}
			if req.GraphQL.Variables["oid"] != oid {
				t.Error("history query lost the saved commit head")
			}
			cursor, _ := req.GraphQL.Variables["cursor"].(string)
			cursors = append(cursors, cursor)
			terminal, next := "true", `"next"`
			commitOID := oid
			id := "C1"
			if cursor != "" {
				terminal, next, id = "false", "null", "C2"
				commitOID = strings.Repeat("b", 40)
			}
			data = fmt.Sprintf(`{"repository":{"id":"R1","nameWithOwner":"fixture/repo","object":{"__typename":"Commit","oid":%q,"history":{"nodes":[{ "id":%q,"oid":%q,"committedDate":"2026-01-02T00:00:00Z","message":"body λ\u0000","repository":{"id":"R1","nameWithOwner":"fixture/repo"},"author":null,"url":"https://example.invalid/c"}],"pageInfo":{"hasNextPage":%s,"endCursor":%s}}}}}`, oid, id, commitOID, terminal, next)
			if changedIdentity {
				data = strings.ReplaceAll(data, `"id":"R1"`, `"id":"foreign"`)
			}
		default:
			commitOID, _ := req.GraphQL.Variables["oid"].(string)
			id := map[string]string{oid: "C1", strings.Repeat("b", 40): "C2"}[commitOID]
			if id == "" || req.GraphQL.Variables["owner"] != "fixture" || req.GraphQL.Variables["name"] != "repo" {
				t.Error("invalid repository-scoped attribution selection")
			}
			if broken {
				data = `{"repository":{"nameWithOwner":"fixture/repo","object":null}}`
			} else {
				data = fmt.Sprintf(`{"repository":{"nameWithOwner":"fixture/repo","object":{"id":%q,"oid":%q,"associatedPullRequests":{"nodes":[],"pageInfo":{"hasNextPage":false,"endCursor":null}}}}}`, id, commitOID)
			}
		}
		fmt.Fprint(w, `{"status":200,"body_encoding":"json","relay":{"route_kind":"graphql_read","cache":"miss"},"identity":{"kind":"github_app"},"body":{"data":`+data+`}}`)
	}))
	defer provider.Close()
	p, _ := github.NewOctopoolConversations(provider.URL, "fixture", "relay", "fixture/repo")
	ctx, cancel := runContext()
	defer cancel()
	// Hold the fixture lock while observing or changing its state between runs.
	fixtureState.Lock()
	defer fixtureState.Unlock()
	run := func(o CommitOptions) (Result, error) {
		fixtureState.Unlock()
		defer fixtureState.Lock()
		return RunCommits(ctx, c, p, o)
	}
	o := CommitOptions{Repository: "fixture/repo", Since: time.Date(2026, 1, 1, 0, 0, 0, 0, time.UTC), MaxPages: 10}
	if historical {
		o.Until = upper
	}
	if _, err = run(o); err == nil {
		t.Fatal("lost ACK must surface")
	}
	if len(f.pages) != 1 {
		t.Fatal("did not preserve first page")
	}
	if historical {
		active := f.state.ActiveRun
		var scope CommitScope
		if active == nil || active.Mode != historicalCommitsMode || json.Unmarshal(active.Scope, &scope) != nil ||
			scope.Until == nil || !scope.Until.Equal(upper) || !active.Horizon.Equal(horizon) {
			t.Fatal("historical scope was not pinned", active)
		}
		changed := o
		changed.Until = upper.Add(time.Minute)
		if _, err = run(changed); err == nil {
			t.Fatal("resume accepted a different upper bound")
		}
		if _, _, err := nextCycleMode(f.state, Options{Repository: o.Repository}); err == nil {
			t.Fatal("scheduled cycle accepted active historical writer")
		}
	}
	changedIdentity = true
	if _, err = run(o); err == nil || !strings.Contains(err.Error(), "commit head identity changed") || len(f.pages) != 1 {
		t.Fatal("resume failed to validate the saved repository at its pinned head", err, len(f.pages))
	}
	changedIdentity = false
	broken = true
	if _, err = run(o); err == nil || len(f.pages) != 1 {
		t.Fatal("partial attribution advanced", err, len(f.pages), cursors)
	}
	broken = false
	f.drop = 2 // Lose both acknowledgements for the final committed page.
	o.Since = time.Time{}
	got, err := run(o)
	if err == nil || f.state.ActiveRun != nil || f.state.CompletedRun == nil {
		t.Fatal("final ACK loss was not retained", got, err)
	}
	got, err = run(o)
	if err != nil || !got.Complete || f.begins != 1 || !f.state.CompletedThrough.Equal(horizon) || len(f.changes) != 0 {
		t.Fatal(got, err)
	}
	var first PageRequest
	_ = json.Unmarshal(f.pages["commits-1"], &first)
	if first.Commits == nil || first.Commits.Attributions[0].RawJSON == "" || !strings.Contains(first.Commits.RawJSON, `\u0000`) {
		t.Fatal("raw proof lost")
	}
	if strings.Join(cursors, ",") != ",next,next,next" || headReads != 1 {
		t.Fatal("did not resume exact page", cursors)
	}
	o.Since = time.Time{}
	got, err = run(o)
	if err != nil || !got.Complete || f.begins != 1 {
		t.Fatal("completed replay", got, err)
	}
	if historical {
		mode, since, err := nextCycleMode(f.state, Options{Repository: o.Repository})
		if err != nil || mode != "commits" || !since.Equal(upper) {
			t.Fatal("historical backfill changed scheduled continuation", mode, since, err)
		}
	}
}

type emptyCommitProvider struct{ calls int }

func (p *emptyCommitProvider) ReadCommitHead(context.Context, github.Reporter) (github.CommitHead, error) {
	p.calls++
	return github.CommitHead{Repository: "example/project", NodeID: "R1", Branch: "main", OID: strings.Repeat("a", 40)}, nil
}
func (p *emptyCommitProvider) ReadCommit(context.Context, github.CommitQuery, github.Reporter) (github.CommitRead, error) {
	p.calls++
	return github.CommitRead{Terminal: true}, nil
}
func (*emptyCommitProvider) ReadCommitAttribution(context.Context, string, string, string, github.Reporter) (github.CommitAttributionRead, error) {
	panic("empty history has no attribution")
}

func TestCommitsPreserveHistoricalProgressAcrossModes(t *testing.T) {
	for _, mode := range []string{"parents", "historical", "incremental"} {
		t.Run(mode, func(t *testing.T) {
			f, c, _, close := parentFixture(t)
			defer close()
			o := parentOptions(3)
			sha, err := parentSelectionHash(o.Selection, o.Selection.Repository)
			if err != nil {
				t.Fatal(err)
			}
			if mode != "parents" {
				sha, err = selectionHash([]int{7, 8})
				if err != nil {
					t.Fatal(err)
				}
			}
			prior := checkpoint{Version: 1, RunID: "previous", Phase: "done", History: history{SHA: sha, Offset: 1}}
			f.state.Checkpoint, _ = json.Marshal(prior)
			ctx, cancel := runContext()
			defer cancel()
			provider := &emptyCommitProvider{}
			result, err := RunCommits(ctx, c, provider, CommitOptions{Repository: "example/project", Since: time.Date(2026, 1, 1, 0, 0, 0, 0, time.UTC), MaxPages: 1})
			if err != nil || !result.Complete {
				t.Fatal(result, err)
			}
			if mode == "parents" {
				p := &parentProvider{body: "full"}
				o.MaxParents = 2
				next, e := RunParents(ctx, c, p, o)
				if e != nil || !next.Complete || len(p.batches) != 1 || fmt.Sprint(p.batches[0]) != "[2 3]" {
					t.Fatal("parent offset lost", next, e, p.batches)
				}
			} else {
				o := options()
				p := &fixtureProvider{body: "full", empty: mode == "incremental"}
				if mode == "historical" {
					o.Numbers = []int{7, 8}
				}
				next, e := Run(ctx, c, p, o)
				if e != nil || !next.Complete {
					t.Fatal("parent mode rejected commit checkpoint", next, e)
				}
				if mode == "historical" && fmt.Sprint(p.requested) != "[8]" {
					t.Fatal("historical offset restarted", p.requested)
				}
				var cp checkpoint
				_ = json.Unmarshal(f.state.Checkpoint, &cp)
				if cp.History.SHA != sha || cp.History.Offset < 1 {
					t.Fatal("historical progress discarded", cp)
				}
			}
		})
	}
}

func TestLifecycleCommitsModeCycleRetainsParentProgress(t *testing.T) {
	f := newLifecycleFixture(t)
	prior := append(json.RawMessage(nil), f.api.state.Checkpoint...)
	ctx, cancel := runContext()
	defer cancel()
	life := LifecycleOptions{Repository: "example/project", Numbers: []int{7}, Since: time.Date(2026, 1, 1, 0, 0, 0, 0, time.UTC), MaxPages: 10}
	for i := 0; i < 2; i++ {
		result, err := RunLifecycle(ctx, f.client, f.provider, life)
		if err != nil || !result.Complete {
			t.Fatal("lifecycle mode failed", result, err)
		}
		provider := &emptyCommitProvider{}
		result, err = RunCommits(ctx, f.client, provider, CommitOptions{Repository: life.Repository, Since: life.Since, MaxPages: 1})
		if err != nil || !result.Complete {
			t.Fatal("commit mode failed", result, err)
		}
		restored, err := parentProgressCheckpoint(f.api.state, life.Repository)
		if err != nil || string(restored) != string(prior) {
			t.Fatal("mode cycle lost parent progress", string(restored), err)
		}
	}
	// An old completed lifecycle without the saved parent state is not evidence
	// that there was no historical progress. Do not invent an empty checkpoint.
	if _, err := RunLifecycle(ctx, f.client, f.provider, life); err != nil {
		t.Fatal(err)
	}
	var scope map[string]json.RawMessage
	if err := json.Unmarshal(f.api.state.CompletedRun.Scope, &scope); err != nil {
		t.Fatal(err)
	}
	delete(scope, "parentCheckpoint")
	f.api.state.CompletedRun.Scope, _ = json.Marshal(scope)
	provider := &emptyCommitProvider{}
	if _, err := RunCommits(ctx, f.client, provider, CommitOptions{Repository: life.Repository, Since: life.Since, MaxPages: 1}); err == nil || provider.calls != 0 {
		t.Fatal("legacy progress fabricated", err, provider.calls)
	}
}

// The server accepts Begin without changing the last durable page checkpoint.
// A provider failure before page one must resume that same run and prior progress.
func TestSupplementalCheckpointBeforeFirstParentPage(t *testing.T) {
	for _, previous := range []string{"commits", "lifecycle"} {
		for _, mode := range []string{"parents", "historical", "incremental"} {
			t.Run(previous+"/"+mode, func(t *testing.T) {
				f, c, _, close := parentFixture(t)
				defer close()
				optionsParents := parentOptions(3)
				digest, _ := parentSelectionHash(optionsParents.Selection, optionsParents.Selection.Repository)
				if mode != "parents" {
					digest, _ = selectionHash([]int{7, 8})
				}
				prior, _ := json.Marshal(checkpoint{Version: 1, Phase: "done", History: history{SHA: digest, Offset: 1}})
				f.state.Checkpoint = prior
				ctx, cancel := runContext()
				defer cancel()
				if _, err := RunCommits(ctx, c, &emptyCommitProvider{}, CommitOptions{Repository: "example/project", Since: time.Date(2026, 1, 1, 0, 0, 0, 0, time.UTC), MaxPages: 1}); err != nil {
					t.Fatal(err)
				}
				if previous == "lifecycle" {
					raw, _ := json.Marshal(LifecycleScope{Schema: "github-lifecycle-scope/v1", Threads: []LifecycleThread{{ID: "107"}}, ParentCheckpoint: prior})
					f.state.CompletedRun = &RunRequest{ID: "previous-lifecycle", Mode: "lifecycle", ExpectedRevision: f.state.Revision - 1, Horizon: *f.state.CompletedThrough, Scope: raw}
					f.state.Checkpoint, _ = json.Marshal(lifecycleCheckpoint{Schema: "github-lifecycle-checkpoint/v1", ThreadIndex: 1})
				}
				revision, begins := f.state.Revision, f.begins
				var retry func() (Result, error)
				if mode == "parents" {
					p := &parentProvider{failAbove: 1}
					optionsParents.MaxParents = 2
					if _, err := RunParents(ctx, c, p, optionsParents); err == nil {
						t.Fatal("expected first provider page failure")
					}
					p.failAbove = 0
					retry = func() (Result, error) { return RunParents(ctx, c, p, optionsParents) }
				} else {
					p := &transitionFailureProvider{fixtureProvider: &fixtureProvider{body: "full", empty: mode == "incremental"}, fail: true}
					o := options()
					if mode == "historical" {
						o.Numbers = []int{7, 8}
					}
					if _, err := Run(ctx, c, p, o); err == nil {
						t.Fatal("expected first provider page failure")
					}
					retry = func() (Result, error) { return Run(ctx, c, p, o) }
				}
				if f.state.ActiveRun == nil || f.state.Revision != revision || f.begins != begins+1 {
					t.Fatal("failure did not retain page-zero run", f.state)
				}
				id := f.state.ActiveRun.ID
				// Match the actual server: only the frozen parent checkpoint is
				// returned during this page-zero transition, not CompletedRun.
				f.state.ParentCheckpoint = prior
				f.state.CompletedRun = nil
				result, err := retry()
				if err != nil || !result.Complete || result.RunID != id || f.begins != begins+1 {
					t.Fatal("page-zero resume failed", result, err)
				}
				var cp checkpoint
				_ = json.Unmarshal(f.state.Checkpoint, &cp)
				if cp.History.SHA != digest || cp.History.Offset < 1 {
					t.Fatal("prior history discarded", cp)
				}
			})
		}
	}
}

type transitionFailureProvider struct {
	*fixtureProvider
	fail bool
}

func (p *transitionFailureProvider) GetIssue(ctx context.Context, owner, repo string, n int, r github.Reporter) (map[string]any, error) {
	if p.fail {
		p.fail = false
		return nil, fmt.Errorf("fixture first page unavailable")
	}
	return p.fixtureProvider.GetIssue(ctx, owner, repo, n, r)
}
func (p *transitionFailureProvider) ReadRESTPage(ctx context.Context, q github.RESTPageRequest, r github.Reporter) (github.RESTPage, error) {
	if p.fail {
		p.fail = false
		return github.RESTPage{}, fmt.Errorf("fixture first page unavailable")
	}
	return p.fixtureProvider.ReadRESTPage(ctx, q, r)
}
