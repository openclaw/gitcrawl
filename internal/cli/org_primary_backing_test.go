package cli

import (
	"context"
	"encoding/json"
	gh "github.com/openclaw/gitcrawl/internal/github"
	"io"
	"net/http"
	"strings"
	"testing"
)

func TestOrgPrimaryBackingMatchesGraphQLNode(t *testing.T) {
	ctx := gh.WithOrgRepository(t.Context(), sliceRepo)
	for _, tc := range []struct {
		node  string
		allow bool
	}{{"PR_8", true}, {"PR_OTHER", false}, {"", false}} {
		denied := false
		fenced := gh.WithOrgDenialHandler(ctx, func(error) { denied = true })
		calls := 0
		client := gh.New(gh.Options{HTTPClient: &http.Client{Transport: orgCredentialTransport(func(req *http.Request) (*http.Response, error) {
			calls++
			return &http.Response{StatusCode: 200, Request: req, Header: http.Header{}, Body: io.NopCloser(strings.NewReader(`{"id":888,"number":8,"node_id":"PR_8","repository_url":"https://api.github.com/repos/example/project","pull_request":{"url":"https://api.github.com/repos/example/project/pulls/8"}}`))}, nil
		})}})
		c := orgPrimaryHistory{Client: client, expected: map[int]string{8: tc.node}}
		v, e := c.GetIssue(context.WithValue(fenced, orgCredentialKey{}, analyticsProvider(nil)), "example", "project", 8, nil)
		if tc.allow == denied || tc.allow != (e == nil) || tc.allow != (v != nil) || (!tc.allow && !gh.IsOrgIdentityError(e)) || tc.node == "" && calls != 0 {
			t.Fatal(tc, e, v, calls)
		}
	}
}

func TestOrgPrimaryBackingSelectionUsesLatestHistoryBatch(t *testing.T) {
	fixture := &sliceFixture{t: t}
	history := &orgPrimaryHistory{Client: fixture.client()}
	ctx := gh.WithOrgRepository(t.Context(), sliceRepo)

	if _, err := history.FetchGraphQLHistory(ctx, "example", "project", []int{8}, nil); err != nil {
		t.Fatal(err)
	}
	row, err := history.GetIssue(ctx, "example", "project", 8, nil)
	if err != nil || row["id"] != json.Number("888") || row["node_id"] != "PR_8" {
		t.Fatalf("pull request #8 backing issue = %v, error = %v", row, err)
	}

	batch, err := history.FetchGraphQLHistory(ctx, "example", "project", []int{1}, nil)
	if err != nil || len(batch.Items) != 1 || batch.Items[0].Thread["node_id"] != "I_1" {
		t.Fatalf("issue #1 history batch = %v, error = %v", batch, err)
	}
	if row, err := history.GetIssue(ctx, "example", "project", 8, nil); row != nil || !gh.IsOrgIdentityError(err) {
		t.Fatalf("prior batch's backing issue = %v, error = %v", row, err)
	}
}
