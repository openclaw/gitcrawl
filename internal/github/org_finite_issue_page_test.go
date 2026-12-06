package github

import (
	"bytes"
	"context"
	"crypto/sha256"
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"strings"
	"testing"
	"time"
)

func TestFiniteIssuePageLifetimeWithdrawalAndRejectedCandidates(t *testing.T) {
	ctx, owner := WithOrgFiniteProvider(WithOrgID(WithOrgRepository(t.Context(), orgGuardWant), 99), nil)
	ctx, cancel := context.WithTimeout(ctx, 20*time.Second)
	defer cancel()
	per := &finitePermit{scope: sha256.Sum256([]byte("fake")), from: time.Now().Add(-time.Second), until: time.Now().Add(time.Minute), core: 1000, graph: 1000, allowed: func() bool { return true }}
	ctx = context.WithValue(ctx, finitePermitKey{}, per)
	c := New(Options{}).OrgExpansionClient()
	nums := []int{1, 2, 3, 4, 5, 6}
	planAt := func(epoch uint64) *orgIssuePagePlan {
		bound := c.WithFiniteBackingPageCandidates(c.WithFiniteBackingPrefetch(ctx, nums), epoch, nums, []int{7, 8})
		p, _ := bound.Value(orgIssuePagePlanKey{}).(*orgIssuePagePlan)
		return p
	}
	p := planAt(4)
	if p == nil || p.number != 1 {
		t.Fatal("missing funded first page")
	}
	row := func(n int) map[string]any {
		return map[string]any{"number": n, "id": json.Number(fmt.Sprint(20 + n)), "node_id": fmt.Sprint("PR_", n), "updated_at": "2024-01-01T00:00:00Z"}
	}
	page := &orgBackingIssuePage{scope: p.scope, until: time.Now().Add(time.Minute), number: 1, low: 1, rows: map[int]map[string]any{1: row(1), 2: row(2), 3: row(3), 7: row(7)}}
	received := OrgBackingPrefetch{pendingPage: page, pagePlan: p, pageOrigins: []*orgBackingIssuePage{page, page, page}}
	received.RejectIssueListRow(1, 2)
	// 7 was excluded during acquisition; the writer only allows 1 and 3.
	received.AcceptIssuePage(ctx, []int{1, 2, 3})
	if len(owner.pages[orgGuardWant.ID]) != 1 || len(owner.pages[orgGuardWant.ID][0].rows) != 2 {
		t.Fatal("rejected or excluded row retained")
	}
	cached := planAt(4)
	if len(cached.cached) != 2 {
		t.Fatal("wrong scoped cache", cached.cached)
	}
	origin := cached.cached[1].page
	seen := OrgBackingPrefetch{pagePlan: cached, pageOrigins: []*orgBackingIssuePage{origin, origin}, pageSources: []uint8{2, 2}}
	if !seen.IssueListRowCurrent(ctx, 0) {
		t.Fatal("fresh cached row unavailable")
	}
	seen.RejectIssueListRow(0, 1)
	seen.RejectIssueListRow(1, 3)
	if len(owner.pages[orgGuardWant.ID][0].rows) != 0 {
		t.Fatal("second cached mismatch was not removed")
	}
	received.AcceptIssuePage(ctx, []int{1, 3})
	origin = owner.pages[orgGuardWant.ID][0]
	saved := OrgBackingPrefetch{pagePlan: p, pageOrigins: []*orgBackingIssuePage{origin}}
	// Simulate the older page expiring while the fresh acquisition waits
	// for the native public grant check to complete.
	origin.until = time.Now().Add(time.Minute)
	per.allowed = func() bool { origin.until = time.Now().Add(-time.Second); return true }
	if saved.IssueListRowCurrent(ctx, 0) {
		t.Fatal("old page survived expiry at the join")
	}
	owner.PruneExpiredBackingPages(time.Now())
	if len(owner.pages) != 0 {
		t.Fatal("expired page survived normal maintenance")
	}
	// Invalidation between a caller's check and cache publication cannot
	// reinsert the older epoch. A new credential cannot observe its rows.
	per.allowed = func() bool { owner.ForgetBackingPages(orgGuardWant.ID, 5); return true }
	received.AcceptIssuePage(ctx, []int{1, 3})
	if len(owner.pages) != 0 || planAt(4) != nil {
		t.Fatal("withdrawn epoch reinserted candidate")
	}
	per.allowed = func() bool { return true }
	next := planAt(5)
	if next == nil || len(next.cached) > 0 {
		t.Fatal("new epoch reused old rows")
	}
}

func TestFiniteIssuePageRejectsAmbiguousRowsAndLimitsRetentionToSelectedScope(t *testing.T) {
	for _, mode := range []string{"valid", "duplicate", "ambiguous"} {
		t.Run(mode, func(t *testing.T) {
			ctx := WithOrgID(WithOrgRepository(t.Context(), orgGuardWant), 99)
			valid := func(n int) map[string]any {
				return map[string]any{"id": 990 + n, "number": n, "node_id": fmt.Sprint("PR_", n), "updated_at": "2024-02-03T04:05:06Z", "repository_url": "https://api.github.com/repos/fixture/repo", "pull_request": map[string]string{"url": fmt.Sprintf("https://api.github.com/repos/fixture/repo/pulls/%d", n)}}
			}
			wrong := valid(3)
			wrong["repository_url"] = "https://api.github.com/repos/fixture/foreign"
			unstamped := valid(4)
			delete(unstamped, "updated_at")
			ordinary := valid(5)
			delete(ordinary, "pull_request")
			rows := []map[string]any{valid(1), valid(2), wrong, unstamped, ordinary, valid(77)}
			if mode == "duplicate" {
				rows = append(rows, valid(1))
			}
			body, _ := json.Marshal(rows)
			if mode == "ambiguous" {
				body = []byte(`[{"number":1,"number":2}]`)
			}
			c := New(Options{HTTPClient: &http.Client{Transport: publicOrgTransport(func(req *http.Request) (*http.Response, error) {
				if req.Method != "GET" || req.URL.Path != "/repos/fixture/repo/issues" || req.URL.Query().Get("per_page") != "100" || req.URL.Query().Get("page") != "1" {
					return nil, fmt.Errorf("wrong native list request")
				}
				return &http.Response{StatusCode: 200, Request: req, Header: http.Header{}, Body: io.NopCloser(bytes.NewReader(body))}, nil
			})}})
			p := &orgIssuePagePlan{scope: orgBackingPageScope{repo: orgGuardWant, org: 99}, number: 1, known: map[int]bool{1: true, 2: true, 3: true, 4: true, 5: true}}
			got, err := c.readOrgBackingPage(ctx, p)
			if err != nil {
				t.Fatal(err)
			}
			if mode == "ambiguous" {
				if got != nil {
					t.Fatal("ambiguous JSON admitted")
				}
				return
			}
			want := 2
			if mode == "duplicate" {
				want = 1
			}
			if got == nil || len(got.rows) != want || got.rows[2] == nil || got.rows[77] != nil || !strings.Contains(got.rows[2]["repository_url"].(string), "fixture/repo") {
				t.Fatal("wrong retained scope", got)
			}
		})
	}
}
