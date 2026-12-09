package github

import (
	"context"
	"encoding/hex"
	"fmt"
	"net/http"
	"net/url"
)

// ComparePullRevision acquires immutable file and commit evidence. GitHub's
// compare endpoint exposes at most 300 files; incomplete evidence is rejected.
func (c *Client) ComparePullRevision(ctx context.Context, owner, repo string, number int, base, head string, expectedFiles int, reporter Reporter) ([]map[string]any, []map[string]any, error) {
	for _, sha := range []string{base, head} {
		if decoded, err := hex.DecodeString(sha); err != nil || len(decoded) != 20 {
			return nil, nil, fmt.Errorf("incomplete PR evidence for #%d: full base and head SHAs required", number)
		}
	}
	if expectedFiles < 0 || expectedFiles > 300 {
		return nil, nil, fmt.Errorf("incomplete PR evidence for #%d: %d changed files exceeds immutable comparison coverage (300)", number, expectedFiles)
	}
	path := fmt.Sprintf("/repos/%s/%s/compare/%s...%s", pathEscape(owner), pathEscape(repo), base, head)
	query := url.Values{"per_page": {"100"}}
	next := path + "?" + query.Encode() + "&page=1"
	var files, commits []map[string]any
	total := -1
	seen := map[string]bool{}
	visited := map[string]bool{}
	for next != "" {
		if visited[next] {
			return nil, nil, fmt.Errorf("incomplete PR evidence: repeated comparison page")
		}
		visited[next] = true
		resp, err := c.do(ctx, http.MethodGet, next, nil, reporter)
		if err != nil {
			return nil, nil, err
		}
		var page struct {
			Files   []map[string]any `json:"files"`
			Commits []map[string]any `json:"commits"`
			Total   *int             `json:"total_commits"`
		}
		err = decodeJSON(resp.Body, &page)
		_ = resp.Body.Close()
		if err != nil {
			return nil, nil, err
		}
		if page.Total == nil || *page.Total < 0 || *page.Total > 10000 || (total >= 0 && total != *page.Total) {
			return nil, nil, fmt.Errorf("incomplete PR evidence: invalid comparison commit coverage")
		}
		if total == -1 {
			total = *page.Total
			files = page.Files
			if len(files) != expectedFiles {
				return nil, nil, fmt.Errorf("incomplete PR evidence: comparison returned %d of %d files", len(files), expectedFiles)
			}
			for _, file := range files {
				name, _ := file["filename"].(string)
				if name == "" {
					return nil, nil, fmt.Errorf("incomplete PR evidence: missing comparison filename")
				}
			}
		}
		for _, commit := range page.Commits {
			sha, _ := commit["sha"].(string)
			if sha == "" || seen[sha] {
				return nil, nil, fmt.Errorf("incomplete PR evidence: missing or duplicate comparison commit")
			}
			seen[sha] = true
		}
		commits = append(commits, page.Commits...)
		next, err = c.restPageNext(resp.Header.Get("Link"), path, query)
		if err != nil {
			return nil, nil, err
		}
		if len(commits) > total || (next != "" && (len(page.Commits) == 0 || len(commits) >= total)) {
			return nil, nil, fmt.Errorf("incomplete PR evidence: inconsistent comparison pagination")
		}
	}
	if len(commits) != total || (total > 0 && !seen[head]) {
		return nil, nil, fmt.Errorf("incomplete PR evidence: comparison commit list does not cover head")
	}
	return files, commits, nil
}
