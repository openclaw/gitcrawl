package github

import (
	"errors"
	"fmt"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
)

func TestComparePullRevisionPermissionHint(t *testing.T) {
	for _, tc := range []struct {
		name     string
		status   int
		body     string
		wantHint bool
	}{
		{"permission", http.StatusForbidden, `{"message":"Resource not accessible by integration"}`, true},
		{"hidden_private_repository", http.StatusNotFound, `{"message":"Not Found"}`, true},
		{"rate_limit", http.StatusForbidden, `{"message":"API rate limit exceeded"}`, false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				w.WriteHeader(tc.status)
				fmt.Fprint(w, tc.body)
			}))
			defer server.Close()
			_, _, err := New(Options{BaseURL: server.URL}).ComparePullRevision(t.Context(), "o", "r", 1, strings.Repeat("a", 40), strings.Repeat("b", 40), 1, nil)
			var requestErr *RequestError
			if !errors.As(err, &requestErr) || requestErr.Status != tc.status {
				t.Fatalf("lost request error: %v", err)
			}
			if got := strings.Contains(err.Error(), "Contents: read"); got != tc.wantHint {
				t.Fatalf("permission hint = %v, want %v: %v", got, tc.wantHint, err)
			}
		})
	}
}

func TestComparePullRevisionCoverage(t *testing.T) {
	base, head := strings.Repeat("a", 40), strings.Repeat("b", 40)
	for _, scenario := range []string{"complete", "truncated", "excess_files", "missing_head", "duplicate", "changed_total", "wrong_link", "missing_sha", "over_cap"} {
		t.Run(scenario, func(t *testing.T) {
			calls := 0
			server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				calls++
				if strings.HasSuffix(r.URL.Path, "/files") {
					fmt.Fprint(w, `[{"filename":"one.go"}]`)
					return
				}
				if strings.HasSuffix(r.URL.Path, "/commits") {
					fmt.Fprintf(w, `[{"sha":"first"},{"sha":%q}]`, head)
					return
				}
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
				if err != nil || len(files) != 1 || len(commits) != 2 || calls != 4 {
					t.Fatalf("files=%v commits=%v calls=%d err=%v", files, commits, calls, err)
				}
			} else if err == nil {
				t.Fatalf("accepted incomplete %s", scenario)
			}
		})
	}
}

func TestComparePullRevisionVerifiesNumberedPR(t *testing.T) {
	base, head := strings.Repeat("a", 40), strings.Repeat("b", 40)
	blobURL := "https://github.com/o/r/blob/" + head + "/one.go"
	for _, scenario := range []string{"matching", "different_patch", "different_commit", "mixed_pages"} {
		t.Run(scenario, func(t *testing.T) {
			server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				switch {
				case strings.Contains(r.URL.Path, "/compare/"):
					fmt.Fprintf(w, `{"total_commits":1,"files":[{"filename":"one.go","patch":"original","blob_url":%q},{"filename":"two.go","patch":"stable"}],"commits":[{"sha":%q,"pinned":true}]}`, blobURL, head)
				case strings.HasSuffix(r.URL.Path, "/files"):
					if r.URL.Query().Get("page") == "2" {
						patch := "stable"
						if scenario == "mixed_pages" {
							patch = "moved head"
						}
						fmt.Fprintf(w, `[{"filename":"two.go","patch":%q}]`, patch)
						return
					}
					w.Header().Set("Link", `</repos/o/r/pulls/1/files?per_page=100&page=2>; rel="next"`)
					patch := "original"
					if scenario == "different_patch" {
						patch = "different PR merge base"
					}
					fmt.Fprintf(w, `[{"filename":"one.go","patch":%q}]`, patch)
				case strings.HasSuffix(r.URL.Path, "/commits"):
					sha := head
					if scenario == "different_commit" {
						sha = strings.Repeat("c", 40)
					}
					fmt.Fprintf(w, `[{"sha":%q,"pinned":false}]`, sha)
				default:
					t.Errorf("unexpected path %s", r.URL.Path)
				}
			}))
			defer server.Close()
			files, commits, err := New(Options{BaseURL: server.URL}).ComparePullRevision(t.Context(), "o", "r", 1, base, head, 2, nil)
			if scenario == "matching" {
				if err != nil || len(files) != 2 || files[0]["blob_url"] != blobURL || len(commits) != 1 || commits[0]["pinned"] != true {
					t.Fatalf("pinned files=%v commits=%v err=%v", files, commits, err)
				}
			} else if err == nil || !strings.Contains(err.Error(), "numbered PR") || len(files) != 0 || len(commits) != 0 {
				t.Fatalf("%s: files=%v commits=%v err=%v", scenario, files, commits, err)
			}
		})
	}
}
