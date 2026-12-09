package github

import (
	"context"
	"net/http"
)

// ProbeIssue preserves a transfer's original status and Location. It shares the
// normal quota guard, credential selection and transport but never follows redirects.
func (c *Client) ProbeIssue(ctx context.Context, owner, repo string, number int, reporter Reporter) (map[string]any, error) {
	client := *c
	transport := *c.httpClient
	transport.CheckRedirect = func(*http.Request, []*http.Request) error { return http.ErrUseLastResponse }
	client.httpClient = &transport
	return client.GetIssue(ctx, owner, repo, number, reporter)
}
