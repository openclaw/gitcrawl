package cli

import (
	"context"
	"fmt"
	gh "github.com/openclaw/gitcrawl/internal/github"
	"strconv"
)

// A primary sync owns this client for one exact history batch. If its native
// projector asks for a PR backing Issue ID, require the same PR node verified
// in that GraphQL batch, not just a matching issue number.
type orgPrimaryHistory struct {
	*gh.Client
	expected map[int]string
}

func (c *orgPrimaryHistory) FetchGraphQLHistory(ctx context.Context, owner, repo string, numbers []int, reporter gh.Reporter) (gh.HistoryBatch, error) {
	b, e := c.Client.FetchGraphQLHistory(ctx, owner, repo, numbers, reporter)
	if e != nil {
		return gh.HistoryBatch{}, e
	}
	c.expected = map[int]string{}
	for _, item := range b.Items {
		if item.Pull != nil {
			n, e := strconv.Atoi(fmt.Sprint(item.Thread["number"]))
			id, ok := item.Thread["node_id"].(string)
			if e != nil || n < 1 || !ok || id == "" {
				return gh.HistoryBatch{}, orgSliceIdentity("missing primary PR identity")
			}
			c.expected[n] = id
		}
	}
	return b, nil
}
func (c *orgPrimaryHistory) GetIssue(ctx context.Context, owner, repo string, n int, reporter gh.Reporter) (row map[string]any, err error) {
	defer func() { gh.ReportOrgDenial(ctx, err) }()
	if c.expected[n] == "" {
		return nil, orgSliceIdentity("missing primary backing selection")
	}
	issue, e := c.Client.GetOrgBackingIssue(ctx, owner, repo, n, reporter)
	if e != nil {
		return nil, e
	}
	if issue["node_id"] != c.expected[n] {
		return nil, orgSliceIdentity("primary backing issue identity changed")
	}
	return issue, nil
}
