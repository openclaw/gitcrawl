package cli

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"net/http"
	"slices"
	"strconv"
	"strings"
	"time"

	gh "github.com/openclaw/gitcrawl/internal/github"
	"github.com/openclaw/gitcrawl/internal/store"
	"github.com/openclaw/gitcrawl/internal/syncer"
)

// A page is checkpointed before hydration. A native write is checkpointed only
// AFTER it succeeds; termination between the two repeats an idempotent batch.
// Both kinds must reconcile distinct admitted parents against provider counts.
// Do not use status.json, a missing cursor or pre-existing archive rows as proof.
const orgHistoryBatch = 4

var orgKinds = [2]string{"issues", "pullRequests"}

type orgSliceLane struct {
	Cursor  string `json:"cursor,omitempty"`
	Pending []int  `json:"pending,omitempty"`
	End     bool   `json:"end,omitempty"`
	Done    bool   `json:"done,omitempty"`
	Total   int    `json:"total"`
	Members int    `json:"members"`
}
type orgSliceState struct {
	Repo       gh.OrgRepository `json:"repository"`
	Generation string           `json:"generation"`
	Started    string           `json:"started"`
	Through    string           `json:"through,omitempty"`
	Next       int              `json:"next"`
	Lanes      [2]orgSliceLane  `json:"lanes"`
}

func orgSliceKey(r gh.OrgRepository) string {
	return "org_watch_slice_v1:" + strconv.FormatInt(r.ID, 10)
}
func (p *orgSliceState) save(ctx context.Context, s *store.Store) error {
	raw, e := json.Marshal(p)
	if e != nil {
		return e
	}
	return s.SetAnalyticsState(ctx, orgSliceKey(p.Repo), string(raw))
}
func orgNewSlice(r gh.OrgRepository, at string) orgSliceState {
	return orgSliceState{Repo: r, Started: at, Generation: at}
}

func (a *App) orgSlice(ctx context.Context, s *store.Store, c *gh.Client, r gh.OrgRepository) error {
	ctx, cancel := context.WithTimeout(ctx, orgSliceBudget)
	defer cancel()
	owner, repo, e := parseOwnerRepo(r.FullName)
	if e != nil {
		return e
	}
	if r.ID <= 0 || r.NodeID == "" {
		return errors.New("missing organization repository identity")
	}
	ctx = gh.WithOrgRepository(ctx, r)
	// Confirm before releasing any cached checkpoint into the provider path. The
	// GraphQL discovery, content and continuation envelopes ALSO carry this scope.
	if e = c.ConfirmOrgRepository(ctx, r); e != nil {
		return e
	}
	raw, e := s.AnalyticsState(ctx, orgSliceKey(r))
	if e != nil {
		return e
	}
	now := time.Now().UTC().Format(time.RFC3339Nano)
	p := orgNewSlice(r, now)
	if raw != "" {
		p = orgSliceState{}
		if e = json.Unmarshal([]byte(raw), &p); e != nil {
			return e
		}
		if p.Repo != r || p.Next < 0 || p.Next > 1 || p.Generation == "" {
			return errors.New("invalid organization slice checkpoint")
		}
		if _, e = time.Parse(time.RFC3339Nano, p.Generation); e != nil {
			return e
		}
		if p.Started == "" {
			if p.Through == "" {
				return errors.New("missing organization watermark")
			}
			p.Started = now
		}
		if _, e = time.Parse(time.RFC3339Nano, p.Started); e != nil {
			return e
		}
	}
	var since time.Time
	if p.Through != "" {
		since, e = time.Parse(time.RFC3339Nano, p.Through)
		if e != nil {
			return e
		}
		since = since.Add(-time.Minute)
	}
	i := p.Next
	if p.Lanes[i].Done {
		i = 1 - i
	}
	l := &p.Lanes[i]
	p.Next = 1 - i
	if len(l.Pending) == 0 {
		page, e := c.UpdatedNumbers(ctx, owner, repo, orgKinds[i], l.Cursor, since)
		if e != nil {
			return e
		}
		if len(page.Numbers) > 100 || len(page.Cursor) > 4096 {
			return errors.New("organization discovery page exceeds bounds")
		}
		l.Pending, l.Cursor, l.Total = page.Numbers, page.Cursor, page.Total
		l.End = !page.More || !since.IsZero() && page.Oldest.Before(since)
		if e = c.ConfirmOrgRepository(ctx, r); e != nil {
			return e
		}
	} else {
		count := min(len(l.Pending), orgHistoryBatch)
		numbers := l.Pending[:count]
		// Never accrue a success receipt or write even repository metadata until
		// the entire network batch, including backing issue IDs, is validated.
		if e = orgHydrate(ctx, s, c, r, owner, repo, i, numbers); e != nil {
			return e
		}
		return s.WithTx(ctx, func(tx *store.Store) error {
			trial := p // WithTx can replay a busy transaction.
			work := &trial.Lanes[i]
			for _, n := range numbers {
				key := fmt.Sprintf("%s:%s:%d", orgSliceKey(r), orgKinds[i], n)
				old, e := tx.AnalyticsState(ctx, key)
				if e != nil {
					return e
				}
				if old != p.Generation {
					if e = tx.SetAnalyticsState(ctx, key, p.Generation); e != nil {
						return e
					}
					work.Members++
				}
			}
			work.Pending = work.Pending[count:]
			return trial.advance(ctx, tx, i)
		})
	}
	return s.WithTx(ctx, func(tx *store.Store) error { trial := p; return trial.advance(ctx, tx, i) })
}

func (p *orgSliceState) advance(ctx context.Context, tx *store.Store, i int) error {
	l := &p.Lanes[i]
	if len(l.Pending) == 0 && l.End {
		if l.Members != l.Total {
			// A mutable page moved, a parent disappeared, or membership changed while
			// paginating. Re-enumerate rather than turn count drift into a baseline.
			fresh := orgNewSlice(p.Repo, time.Now().UTC().Format(time.RFC3339Nano))
			if e := tx.SetAnalyticsCoverageComplete(ctx, p.Repo.FullName, false); e != nil {
				return e
			}
			if e := tx.SetAnalyticsState(ctx, "core_baseline_verified:"+p.Repo.FullName, "0"); e != nil {
				return e
			}
			return fresh.save(ctx, tx)
		}
		l.Done = true
	}
	if p.Lanes[0].Done && p.Lanes[1].Done {
		remaining, e := tx.AnalyticsCoreOutstanding(ctx, p.Repo.FullName)
		if e != nil {
			return e
		}
		if remaining != 0 {
			return errors.New("organization history has unresolved native attempts")
		}
		if e = tx.SaveAnalyticsCoverage(ctx, p.Repo.FullName, p.Started, p.Lanes[0].Total, p.Lanes[1].Total); e != nil {
			return e
		}
		excluded, e := tx.OwnerExcludedCount(ctx, p.Repo.FullName, false)
		if e != nil {
			return e
		}
		marker := "1"
		if excluded != 0 {
			marker = "0"
			if e = tx.SetAnalyticsCoverageComplete(ctx, p.Repo.FullName, false); e != nil {
				return e
			}
		}
		if e = tx.SetAnalyticsState(ctx, "core_baseline_verified:"+p.Repo.FullName, marker); e != nil {
			return e
		}
		p.Through, p.Started = p.Started, ""
		for j, l := range p.Lanes {
			p.Lanes[j] = orgSliceLane{Members: l.Members, Total: l.Total}
		}
		// Empty repositories have no exact-number transaction to create their row.
		if p.Lanes[0].Members+p.Lanes[1].Members == 0 {
			owner, name, _ := strings.Cut(p.Repo.FullName, "/")
			raw, _ := json.Marshal(map[string]any{"id": p.Repo.ID, "node_id": p.Repo.NodeID, "full_name": p.Repo.FullName, "private": false, "visibility": "public"})
			if _, e = tx.UpsertRepository(ctx, store.Repository{Owner: owner, Name: name, FullName: p.Repo.FullName, GitHubRepoID: strconv.FormatInt(p.Repo.ID, 10), RawJSON: string(raw), UpdatedAt: p.Through}); e != nil {
				return e
			}
		}
	}
	return p.save(ctx, tx)
}

// The native projector can only replay already validated provider values. It
// has no transport or token and cannot re-fetch a different repository after
// the final visibility confirmation. Only these two reads are used by exact
// GraphQL history, on both main and the deployed record-efficient lineage.
type orgReplayDeny struct{}

func (orgReplayDeny) RoundTrip(*http.Request) (*http.Response, error) {
	return nil, errors.New("unexpected network read during validated organization replay")
}

var orgOffline = gh.New(gh.Options{HTTPClient: &http.Client{Transport: orgReplayDeny{}}})

type orgFrozenHistory struct {
	*gh.Client
	repo    string
	numbers []int
	batch   gh.HistoryBatch
	backing map[int]map[string]any
}

func (f orgFrozenHistory) FetchGraphQLHistory(_ context.Context, owner, repo string, numbers []int, _ gh.Reporter) (gh.HistoryBatch, error) {
	if owner+"/"+repo != f.repo || !slices.Equal(numbers, f.numbers) {
		return gh.HistoryBatch{}, errors.New("frozen history selection changed")
	}
	return f.batch, nil
}
func (f orgFrozenHistory) GetIssue(_ context.Context, owner, repo string, n int, _ gh.Reporter) (map[string]any, error) {
	b := f.backing[n]
	if b == nil || owner+"/"+repo != f.repo {
		return nil, errors.New("missing frozen backing issue")
	}
	return b, nil
}
func orgHydrate(ctx context.Context, s *store.Store, c *gh.Client, r gh.OrgRepository, owner, repo string, i int, numbers []int) error {
	allowed, e := s.FilterExcludedNumbers(ctx, r.FullName, numbers)
	if e != nil {
		return e
	}
	// Owner-excluded members count as policy-accounted, never ingested.
	if len(allowed) == 0 {
		return c.ConfirmOrgRepository(ctx, r)
	}
	batch, e := c.FetchGraphQLHistory(ctx, owner, repo, allowed, nil)
	if e != nil {
		return e
	}
	if len(batch.Items) != len(allowed) || batch.Repository["private"] != false || batch.Repository["visibility"] != "public" || batch.Repository["full_name"] != r.FullName || batch.Repository["node_id"] != r.NodeID || fmt.Sprint(batch.Repository["id"]) != strconv.FormatInt(r.ID, 10) {
		return errors.New("unbound organization history response")
	}
	frozen := orgFrozenHistory{Client: orgOffline, repo: r.FullName, numbers: allowed, batch: batch, backing: map[int]map[string]any{}}
	wantComments, wantReviewThreads := 0, 0
	for j, item := range batch.Items {
		wantComments += len(item.Comments) + len(item.Reviews) + len(item.ReviewComments)
		wantReviewThreads += len(item.ReviewThreads)
		n := allowed[j]
		if fmt.Sprint(item.Thread["number"]) != strconv.Itoa(n) || (item.Pull != nil) != (i == 1) {
			return errors.New("unexpected organization history member")
		}
		if i == 1 {
			issue, e := c.GetIssue(ctx, owner, repo, n, nil)
			if e != nil {
				return e
			}
			api := "https://api.github.com/repos/" + r.FullName
			pull, ok := issue["pull_request"].(map[string]any)
			id, e := strconv.ParseInt(fmt.Sprint(issue["id"]), 10, 64)
			if !ok || e != nil || id <= 0 || fmt.Sprint(issue["number"]) != strconv.Itoa(n) || issue["repository_url"] != api || pull["url"] != fmt.Sprintf("%s/pulls/%d", api, n) || issue["node_id"] != item.Thread["node_id"] {
				return errors.New("unbound organization backing issue")
			}
			// The installed syncer preserves any existing stored ID. For a new
			// PR use its validated backing Issue ID; retain GraphQL content.
			item.Thread["id"] = issue["id"]
			// No REST body or unrelated link is needed by the backing ID resolver.
			frozen.backing[n] = map[string]any{"id": issue["id"], "number": n, "pull_request": map[string]any{}}
		}
	}
	if e = c.ConfirmOrgRepository(ctx, r); e != nil {
		return e
	}
	stats, e := syncer.New(frozen, s).Sync(ctx, syncer.Options{Owner: owner, Repo: repo, Numbers: allowed, State: "all", GraphQLHistory: true, IncludeComments: true, IncludePRMetadata: true})
	if e != nil {
		return e
	}
	if stats.ThreadsSynced != len(allowed) || stats.ThreadsSkippedStale != 0 || stats.CommentsSynced != wantComments || stats.ReviewThreadsSynced != wantReviewThreads || i == 1 && stats.PRDetailsSynced != len(allowed) {
		return errors.New("organization history not fully applied")
	}
	return nil
}
