package syncer

import (
	"context"
	"errors"
	"fmt"
	"net/http"
	"net/http/httptest"
	"path/filepath"
	"testing"

	gh "github.com/openclaw/gitcrawl/internal/github"
	"github.com/openclaw/gitcrawl/internal/store"
)

func TestSyncRecordsMissingIssueAvailabilityAndRestoration(t *testing.T) {
	for _, code := range []int{301, 404, 410} {
		t.Run(fmt.Sprint(code), func(t *testing.T) {
			listed := true
			probes := 0
			var server *httptest.Server
			row := `{"id":9007199254740993,"number":5,"state":"open","title":"original","body":"body","updated_at":"2026-01-01T00:00:00Z","html_url":"https://github.com/o/r/issues/5"}`
			server = httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				switch r.URL.Path {
				case "/repos/o/r":
					fmt.Fprint(w, `{"id":1,"full_name":"o/r"}`)
				case "/repos/o/r/issues":
					if listed && r.URL.Query().Get("state") == "open" {
						fmt.Fprint(w, "["+row+"]")
					} else {
						fmt.Fprint(w, `[]`)
					}
				case "/repos/o/r/issues/5":
					probes++
					if code == 301 {
						w.Header().Set("Location", server.URL+"/repos/o/other/issues/7")
					}
					w.WriteHeader(code)
				default:
					t.Errorf("unexpected request %s", r.URL)
					http.NotFound(w, r)
				}
			}))
			defer server.Close()
			st, err := store.Open(t.Context(), filepath.Join(t.TempDir(), "archive.db"))
			if err != nil {
				t.Fatal(err)
			}
			defer st.Close()
			s := New(gh.New(gh.Options{BaseURL: server.URL}), st)
			if _, err = s.Sync(t.Context(), Options{Owner: "o", Repo: "r"}); err != nil {
				t.Fatal(err)
			}
			listed = false
			for _, options := range []Options{{Owner: "o", Repo: "r", Since: "2026-01-01T00:00:00Z"}, {Owner: "o", Repo: "r", Limit: 1}} {
				if _, err = s.Sync(t.Context(), options); err != nil {
					t.Fatal(err)
				}
			}
			if probes != 0 {
				t.Fatal("partial listing probed missing threads")
			}
			if _, err = s.Sync(t.Context(), Options{Owner: "o", Repo: "r"}); err != nil {
				t.Fatal(err)
			}
			failures, err := st.ListSyncAttemptFailures(t.Context(), store.SyncAttemptFailureListOptions{RepoID: 1})
			if err != nil || probes != 1 || len(failures) != 1 {
				t.Fatalf("probes=%d failures=%v err=%v", probes, failures, err)
			}
			classes := map[int]string{301: "transferred", 404: "unreadable", 410: "deleted"}
			if failures[0].Operation != "availability" || failures[0].ErrorClass != classes[code] {
				t.Fatal(failures)
			}
			listed = true
			if _, err = s.Sync(t.Context(), Options{Owner: "o", Repo: "r"}); err != nil {
				t.Fatal(err)
			}
			failures, err = st.ListSyncAttemptFailures(t.Context(), store.SyncAttemptFailureListOptions{RepoID: 1})
			if err != nil || len(failures) != 0 {
				t.Fatalf("restoration: %v %v", failures, err)
			}
			threads, err := st.ListThreads(t.Context(), 1, true)
			if err != nil || len(threads) != 1 || threads[0].GitHubID != "9007199254740993" || threads[0].State != "open" {
				t.Fatalf("identity changed: %v %v", threads, err)
			}
		})
	}
}

type availabilityFixture struct {
	fakeGitHub
	probe func() (map[string]any, error)
}

func (f availabilityFixture) ProbeIssue(context.Context, string, string, int, gh.Reporter) (map[string]any, error) {
	return f.probe()
}

func TestMissingIssueProbeRejectsUnprovenAvailability(t *testing.T) {
	for _, cause := range []error{
		errors.New("transport failed"),
		fmt.Errorf("quota preflight: %w", &gh.RequestError{Status: 404}),
		&gh.RequestError{Status: 401},
		&gh.RequestError{Status: 301, Headers: http.Header{"Location": []string{"https://user:secret@example.invalid/issue"}}},
	} {
		st, err := store.Open(t.Context(), filepath.Join(t.TempDir(), "archive.db"))
		if err != nil {
			t.Fatal(err)
		}
		fixture := availabilityFixture{probe: func() (map[string]any, error) { return nil, cause }}
		s := New(fixture, st)
		if _, err = s.Sync(t.Context(), Options{Owner: "openclaw", Repo: "gitcrawl", Numbers: []int{7}}); err != nil {
			t.Fatal(err)
		}
		_, err = s.probeMissingIssues(t.Context(), Options{Owner: "openclaw", Repo: "gitcrawl"}, 1, nil, nil)
		if err == nil {
			t.Fatalf("accepted %v", cause)
		}
		failures, err := st.ListSyncAttemptFailures(t.Context(), store.SyncAttemptFailureListOptions{RepoID: 1})
		if err != nil || len(failures) != 0 {
			t.Fatalf("fabricated availability: %v %v", failures, err)
		}
		st.Close()
	}
}

func TestMissingIssueProbeRejectsChangedIdentity(t *testing.T) {
	st, err := store.Open(t.Context(), filepath.Join(t.TempDir(), "archive.db"))
	if err != nil {
		t.Fatal(err)
	}
	defer st.Close()
	fixture := availabilityFixture{probe: func() (map[string]any, error) {
		row, err := fakeGitHub{}.GetIssue(t.Context(), "openclaw", "gitcrawl", 7, nil)
		row["id"] = "other"
		return row, err
	}}
	s := New(fixture, st)
	if _, err = s.Sync(t.Context(), Options{Owner: "openclaw", Repo: "gitcrawl", Numbers: []int{7}}); err != nil {
		t.Fatal(err)
	}
	repo, _ := fixture.GetRepo(t.Context(), "openclaw", "gitcrawl", nil)
	if _, err = s.probeMissingIssues(t.Context(), Options{Owner: "openclaw", Repo: "gitcrawl"}, 1, repo, nil); err == nil {
		t.Fatal("accepted replaced canonical identity")
	}
}

func TestAvailabilityResolvedWhenRestoredParentHasChildFailure(t *testing.T) {
	st, err := store.Open(t.Context(), filepath.Join(t.TempDir(), "archive.db"))
	if err != nil {
		t.Fatal(err)
	}
	defer st.Close()
	s := New(fakeGitHub{}, st)
	options := Options{Owner: "openclaw", Repo: "gitcrawl", Numbers: []int{7}}
	if _, err = s.Sync(t.Context(), options); err != nil {
		t.Fatal(err)
	}
	_, err = st.RecordSyncAttemptFailure(t.Context(), store.SyncAttemptFailure{RepoID: 1, Number: 7, Operation: "availability", ErrorClass: "unreadable", FirstSeenAt: "2026-01-01T00:00:00Z"})
	if err != nil {
		t.Fatal(err)
	}
	repo, _ := fakeGitHub{}.GetRepo(t.Context(), options.Owner, options.Repo, nil)
	row, _ := fakeGitHub{}.GetIssue(t.Context(), options.Owner, options.Repo, 7, nil)
	if err = s.recordSyncFailure(t.Context(), options, repo, row, 7, errors.New("child unavailable"), "issue_comments"); err != nil {
		t.Fatal(err)
	}
	failures, err := st.ListSyncAttemptFailures(t.Context(), store.SyncAttemptFailureListOptions{RepoID: 1})
	if err != nil || len(failures) != 1 || failures[0].Operation != "issue_comments" {
		t.Fatalf("stale availability: %v %v", failures, err)
	}
}
