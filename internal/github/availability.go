package github

import (
	"context"
	"fmt"
	"net/http"
)

// ProbeIssue preserves a transfer's original status and Location. It shares the
// normal quota guard, credential selection and transport but never follows redirects.
func (c *Client) ProbeIssue(ctx context.Context, owner, repo string, number int, reporter Reporter) (map[string]any, error) {
	client := *c
	transport := *c.httpClient
	transport.CheckRedirect = func(*http.Request, []*http.Request) error { return http.ErrUseLastResponse }
	client.httpClient = &transport
	if c.tokenProvider != nil {
		var selected string
		client.tokenProvider = func(ctx context.Context) (string, error) {
			token, err := c.requestToken(ctx)
			if err != nil {
				return "", err
			}
			if selected != "" && selected != token {
				return "", fmt.Errorf("credential changed during availability probe")
			}
			selected = token
			return token, nil
		}
	}
	row, err := client.GetIssue(ctx, owner, repo, number, reporter)
	if response, ok := err.(*RequestError); ok && response.Status == http.StatusNotFound {
		client.pageCacheDir = ""
		path := fmt.Sprintf("/repos/%s/%s/issues?state=all&per_page=1", pathEscape(owner), pathEscape(repo))
		var issues []map[string]any
		if checkErr := client.doJSON(ctx, http.MethodGet, path, nil, reporter, &issues); checkErr != nil {
			return nil, fmt.Errorf("confirm repository access to issues after 404: %w", checkErr)
		}
		if issues == nil {
			return nil, fmt.Errorf("invalid repository issues response after 404")
		}
	}
	return row, err
}
