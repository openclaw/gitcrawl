package github

import (
	"context"
	"encoding/hex"
	"encoding/json"
	"fmt"
	"net/http"
	"net/url"
	"sort"
	"strings"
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
			if requestErr, ok := err.(*RequestError); ok && (requestErr.Status == http.StatusNotFound ||
				(requestErr.Status == http.StatusForbidden && strings.Contains(strings.ToLower(requestErr.Body), "resource not accessible"))) {
				return nil, nil, fmt.Errorf("immutable PR comparison for #%d unavailable; private repository credentials require Contents: read permission and access to both commit SHAs: %w", number, err)
			}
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
		if page.Total == nil || *page.Total < 0 || *page.Total > 250 || (total >= 0 && total != *page.Total) {
			return nil, nil, fmt.Errorf("incomplete PR evidence: invalid comparison commit coverage (maximum 250 verifiable PR commits)")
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
	if err := c.verifyPullRevision(ctx, owner, repo, number, files, commits, reporter); err != nil {
		return nil, nil, err
	}
	return files, commits, nil
}

// A PR can retain a different diff base from a current branch comparison.
// Mutable endpoints only verify membership; persisted evidence stays pinned.
func (c *Client) verifyPullRevision(ctx context.Context, owner, repo string, number int, files, commits []map[string]any, reporter Reporter) error {
	path := fmt.Sprintf("/repos/%s/%s/pulls/%d", pathEscape(owner), pathEscape(repo), number)
	prFiles, err := c.paginate(ctx, path+"/files?per_page=100", len(files)+1, len(files), reporter)
	if err != nil {
		return err
	}
	if len(prFiles) != len(files) || !equalPullFiles(prFiles, files) {
		return fmt.Errorf("incomplete PR evidence: numbered PR file evidence differs from pinned comparison")
	}
	prCommits, err := c.paginate(ctx, path+"/commits?per_page=100", len(commits)+1, len(commits), reporter)
	if err != nil {
		return err
	}
	if len(prCommits) != len(commits) {
		return fmt.Errorf("incomplete PR evidence: numbered PR commit coverage differs from pinned comparison")
	}
	for i := range commits {
		if prCommits[i]["sha"] != commits[i]["sha"] {
			return fmt.Errorf("incomplete PR evidence: numbered PR commits differ from pinned comparison")
		}
	}
	return nil
}

func equalPullFiles(a, b []map[string]any) bool {
	canonical := func(rows []map[string]any) []string {
		out := make([]string, 0, len(rows))
		for _, row := range rows {
			fields := map[string]any{}
			for _, key := range []string{"filename", "previous_filename", "sha", "status", "additions", "deletions", "changes", "patch"} {
				fields[key] = row[key]
			}
			data, _ := json.Marshal(fields)
			out = append(out, string(data))
		}
		sort.Strings(out)
		return out
	}
	aa, bb := canonical(a), canonical(b)
	for i := range aa {
		if aa[i] != bb[i] {
			return false
		}
	}
	return true
}
