package syncer

import (
	"fmt"
	"net/http"
	"net/http/httptest"
	"path/filepath"
	"strings"
	"testing"

	gh "github.com/openclaw/gitcrawl/internal/github"
	"github.com/openclaw/gitcrawl/internal/store"
)

func TestPullDetailsUseImmutableComparison(t *testing.T) {
	base, head := strings.Repeat("a", 40), strings.Repeat("b", 40)
	verified := false
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		switch {
		case r.URL.Path == "/repos/o/r/pulls/9":
			fmt.Fprintf(w, `{"number":9,"changed_files":1,"base":{"sha":%q},"head":{"sha":%q}}`, base, head)
		case strings.Contains(r.URL.Path, "/compare/"):
			fmt.Fprintf(w, `{"total_commits":1,"files":[{"filename":"pinned.go"}],"commits":[{"sha":%q}]}`, head)
		case strings.HasSuffix(r.URL.Path, "/files"):
			verified = true
			fmt.Fprint(w, `[{"filename":"pinned.go"}]`)
		case strings.HasSuffix(r.URL.Path, "/commits"):
			fmt.Fprintf(w, `[{"sha":%q}]`, head)
		case strings.HasSuffix(r.URL.Path, "/check-runs"):
			fmt.Fprint(w, `{"check_runs":[]}`)
		case strings.HasSuffix(r.URL.Path, "/actions/runs"):
			fmt.Fprint(w, `{"workflow_runs":[]}`)
		default:
			http.NotFound(w, r)
		}
	}))
	defer server.Close()
	st, err := store.Open(t.Context(), filepath.Join(t.TempDir(), "archive.db"))
	if err != nil {
		t.Fatal(err)
	}
	defer st.Close()
	details, err := New(gh.New(gh.Options{BaseURL: server.URL}), st).fetchPullRequestDetails(t.Context(), Options{Owner: "o", Repo: "r"}, 9)
	if err != nil {
		t.Fatal(err)
	}
	if !verified || len(details.filesRaw) != 1 || details.filesRaw[0]["filename"] != "pinned.go" {
		t.Fatalf("PR verification=%v files=%v", verified, details.filesRaw)
	}
}

func TestPullDetailsRejectsPRCommitCapBeforeTruncatedVerification(t *testing.T) {
	requests := 0
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		requests++
		if r.URL.Path != "/repos/o/r/pulls/9" {
			t.Errorf("attempted truncated verification: %s", r.URL.Path)
		}
		fmt.Fprintf(w, `{"commits":251,"changed_files":1,"base":{"sha":%q},"head":{"sha":%q}}`, strings.Repeat("a", 40), strings.Repeat("b", 40))
	}))
	defer server.Close()
	_, err := New(gh.New(gh.Options{BaseURL: server.URL}), nil).fetchPullRequestDetails(t.Context(), Options{Owner: "o", Repo: "r"}, 9)
	if err == nil || !strings.Contains(err.Error(), "250 verifiable commits") || requests != 1 {
		t.Fatalf("requests=%d error=%v", requests, err)
	}
}
