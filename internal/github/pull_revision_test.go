package github

import (
	"fmt"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
)

func TestComparePullRevisionCoverage(t *testing.T) {
	base, head := strings.Repeat("a", 40), strings.Repeat("b", 40)
	for _, scenario := range []string{"complete", "truncated", "excess_files", "missing_head", "duplicate", "changed_total", "wrong_link", "missing_sha", "over_cap"} {
		t.Run(scenario, func(t *testing.T) {
			calls := 0
			server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				calls++
				if !strings.Contains(r.URL.Path, base+"..."+head) {
					t.Errorf("unpinned path: %s", r.URL.Path)
				}
				if r.URL.Query().Get("page") == "1" {
					if scenario != "truncated" {
						w.Header().Set("Link", fmt.Sprintf(`</repos/o/r/compare/%s...%s?per_page=100&page=2>; rel="next"`, base, head))
					}
					if scenario == "wrong_link" {
						w.Header().Set("Link", `</repos/o/r/pulls/1/commits?per_page=100&page=2>; rel="next"`)
					}
					fmt.Fprint(w, `{"total_commits":2,"files":[{"filename":"one.go"}],"commits":[{"sha":"first"}]}`)
				} else {
					total, sha := 2, head
					if scenario == "missing_head" {
						sha = "other"
					}
					if scenario == "duplicate" {
						sha = "first"
					}
					if scenario == "changed_total" {
						total = 3
					}
					fmt.Fprintf(w, `{"total_commits":%d,"commits":[{"sha":%q}]}`, total, sha)
				}
			}))
			defer server.Close()
			expected, pinnedHead := 1, head
			if scenario == "excess_files" {
				expected = 2
			}
			if scenario == "over_cap" {
				expected = 301
			}
			if scenario == "missing_sha" {
				pinnedHead = "branch"
			}
			files, commits, err := New(Options{BaseURL: server.URL}).ComparePullRevision(t.Context(), "o", "r", 1, base, pinnedHead, expected, nil)
			if scenario == "complete" {
				if err != nil || len(files) != 1 || len(commits) != 2 || calls != 2 {
					t.Fatalf("files=%v commits=%v calls=%d err=%v", files, commits, calls, err)
				}
			} else if err == nil {
				t.Fatalf("accepted incomplete %s", scenario)
			}
		})
	}
}
