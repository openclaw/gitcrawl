package syncer

import (
	"context"
	"errors"
	"fmt"
	"net/http"
	"net/http/httptest"
	"path/filepath"
	"strings"
	"testing"
	"time"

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
			active, err := st.ListThreads(t.Context(), 1, false)
			if err != nil || len(active) != 0 {
				t.Fatalf("unavailable thread still active: %v %v", active, err)
			}
			history, err := st.WithUnavailable().ListThreads(t.Context(), 1, true)
			if err != nil || len(history) != 1 || history[0].Availability != classes[code] || history[0].State != "open" {
				t.Fatalf("history: %v %v", history, err)
			}
			if code == 301 && failures[0].ErrorMessage != server.URL+"/repos/o/other/issues/7" {
				t.Fatal("transfer destination lost")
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
	probe       func() (map[string]any, error)
	probeNumber func(int) (map[string]any, error)
	listed      []map[string]any
}

func (f availabilityFixture) ListRepositoryIssues(ctx context.Context, owner, repo string, options gh.ListIssuesOptions, reporter gh.Reporter) ([]map[string]any, error) {
	if f.listed != nil {
		if options.State == "closed" {
			return nil, nil
		}
		return f.listed, nil
	}
	return f.fakeGitHub.ListRepositoryIssues(ctx, owner, repo, options, reporter)
}

func (f availabilityFixture) ProbeIssue(_ context.Context, _, _ string, number int, _ gh.Reporter) (map[string]any, error) {
	if f.probeNumber != nil {
		return f.probeNumber(number)
	}
	return f.probe()
}

func TestAvailabilityPrioritizesNewAndBacksOffRecordedAbsences(t *testing.T) {
	st, err := store.Open(t.Context(), filepath.Join(t.TempDir(), "archive.db"))
	if err != nil {
		t.Fatal(err)
	}
	defer st.Close()
	s := New(fakeGitHub{}, st)
	if _, err := s.Sync(t.Context(), Options{Owner: "openclaw", Repo: "gitcrawl", Numbers: []int{7, 8}}); err != nil {
		t.Fatal(err)
	}
	now := time.Now().UTC()
	observed := now.Add(-time.Hour).Format(time.RFC3339Nano)
	if _, err := st.RecordSyncAttemptFailure(t.Context(), store.SyncAttemptFailure{RepoID: 1, Number: 7, Operation: "availability", ErrorClass: "deleted", FirstSeenAt: observed, LastSeenAt: observed}); err != nil {
		t.Fatal(err)
	}
	var calls []int
	quota := false
	fixture := availabilityFixture{probeNumber: func(n int) (map[string]any, error) {
		calls = append(calls, n)
		if quota && len(calls) > 1 {
			return nil, &gh.RateLimitReserveError{Reserve: 10}
		}
		return nil, &gh.RequestError{Status: 404}
	}}
	s = New(fixture, st)
	s.now = func() time.Time { return now }
	options := Options{Owner: "openclaw", Repo: "gitcrawl"}
	if err := s.probeMissingIssues(t.Context(), options, 1, nil, nil); err != nil || len(calls) != 1 || calls[0] != 8 {
		t.Fatalf("new priority: %v %v", calls, err)
	}
	now = now.Add(25 * time.Hour)
	calls = nil
	quota = true
	if err := s.probeMissingIssues(t.Context(), options, 1, nil, nil); err == nil || len(calls) != 2 || calls[0] != 7 {
		t.Fatalf("oldest retry: %v %v", calls, err)
	}
	now = now.Add(time.Minute)
	calls = nil
	quota = false
	if err := s.probeMissingIssues(t.Context(), options, 1, nil, nil); err != nil || len(calls) != 1 || calls[0] != 8 {
		t.Fatalf("retry progress: %v %v", calls, err)
	}
}

func TestAvailabilityProbeRestoresParentWithoutReplacingChildren(t *testing.T) {
	st, err := store.Open(t.Context(), filepath.Join(t.TempDir(), "archive.db"))
	if err != nil {
		t.Fatal(err)
	}
	defer st.Close()
	s := New(fakeGitHub{}, st)
	options := Options{Owner: "openclaw", Repo: "gitcrawl", Numbers: []int{7}, IncludeComments: true}
	if _, err := s.Sync(t.Context(), options); err != nil {
		t.Fatal(err)
	}
	var before int
	if err := st.DB().QueryRow("SELECT count(*) FROM comments").Scan(&before); err != nil {
		t.Fatal(err)
	}
	row, _ := fakeGitHub{}.GetIssue(t.Context(), "openclaw", "gitcrawl", 7, nil)
	row["state"] = "closed"
	row["title"] = "restored parent title"
	row["body"] = "restored parent body"
	row["updated_at"] = "2026-12-01T00:00:00Z"
	fixture := availabilityFixture{probe: func() (map[string]any, error) { return row, nil }}
	s = New(fixture, st)
	repo, _ := fixture.GetRepo(t.Context(), options.Owner, options.Repo, nil)
	if err := s.probeMissingIssues(t.Context(), options, 1, repo, nil); err != nil {
		t.Fatal(err)
	}
	threads, err := st.ListThreads(t.Context(), 1, true)
	var after int
	if scanErr := st.DB().QueryRow("SELECT count(*) FROM comments").Scan(&after); scanErr != nil {
		t.Fatal(scanErr)
	}
	if err != nil || len(threads) != 1 || threads[0].State != "closed" || before != after || before == 0 {
		t.Fatalf("parent=%v comments=%d/%d err=%v", threads, before, after, err)
	}
	var document string
	if err := st.DB().QueryRow("SELECT raw_text FROM documents WHERE thread_id = ?", threads[0].ID).Scan(&document); err != nil {
		t.Fatal(err)
	}
	if !strings.Contains(document, "restored parent title") || !strings.Contains(document, "restored parent body") {
		t.Fatalf("stale document: %s", document)
	}
}

func TestAvailabilityProbeUsesCanonicalRepositoryName(t *testing.T) {
	st, err := store.Open(t.Context(), filepath.Join(t.TempDir(), "archive.db"))
	if err != nil {
		t.Fatal(err)
	}
	defer st.Close()
	if _, err := New(fakeGitHub{}, st).Sync(t.Context(), Options{Owner: "openclaw", Repo: "gitcrawl", Numbers: []int{7}}); err != nil {
		t.Fatal(err)
	}
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path != "/repos/renamed/canonical/issues/7" {
			t.Errorf("noncanonical probe: %s", r.URL.Path)
			w.Header().Set("Location", "/repos/renamed/canonical/issues/7")
			w.WriteHeader(301)
			return
		}
		w.WriteHeader(410)
	}))
	defer server.Close()
	s := New(gh.New(gh.Options{BaseURL: server.URL}), st)
	if err := s.probeMissingIssues(t.Context(), Options{Owner: "openclaw", Repo: "gitcrawl"}, 1, map[string]any{"id": 123, "full_name": "renamed/canonical"}, nil); err != nil {
		t.Fatal(err)
	}
	failures, err := st.ListSyncAttemptFailures(t.Context(), store.SyncAttemptFailureListOptions{RepoID: 1})
	if err != nil || len(failures) != 1 || failures[0].ErrorClass != "deleted" {
		t.Fatalf("false transfer: %v %v", failures, err)
	}
}

func TestAvailabilityFailurePreservesListedThreads(t *testing.T) {
	for _, cause := range []error{errors.New("probe transport failed"), &gh.RateLimitReserveError{Reserve: 10}} {
		st, err := store.Open(t.Context(), filepath.Join(t.TempDir(), "archive.db"))
		if err != nil {
			t.Fatal(err)
		}
		seed := New(fakeGitHub{}, st)
		if _, err = seed.Sync(t.Context(), Options{Owner: "openclaw", Repo: "gitcrawl", Numbers: []int{7}}); err != nil {
			t.Fatal(err)
		}
		row, _ := fakeGitHub{}.GetIssue(t.Context(), "openclaw", "gitcrawl", 8, nil)
		fixture := availabilityFixture{listed: []map[string]any{row}, probe: func() (map[string]any, error) { return nil, cause }}
		stats, err := New(fixture, st).Sync(t.Context(), Options{Owner: "openclaw", Repo: "gitcrawl", IncludeComments: true})
		if !errors.Is(err, cause) || stats.ThreadsSynced != 1 {
			t.Fatalf("committed stats=%+v error=%v", stats, err)
		}
		threads, err := st.ListThreads(t.Context(), 1, true)
		if err != nil || len(threads) != 2 {
			t.Fatalf("listed thread lost: %v %v", threads, err)
		}
		failures, err := st.ListSyncAttemptFailures(t.Context(), store.SyncAttemptFailureListOptions{RepoID: 1})
		if err != nil || len(failures) != 0 {
			t.Fatalf("unverified thread marked: %v %v", failures, err)
		}
		st.Close()
	}
}

func TestMissingIssueProbeRejectsUnprovenAvailability(t *testing.T) {
	for _, cause := range []error{
		errors.New("transport failed"),
		fmt.Errorf("quota preflight: %w", &gh.RequestError{Status: 404}),
		&gh.RequestError{Status: 401},
		&gh.RequestError{Status: 403},
		&gh.RequestError{Status: 429},
		&gh.RequestError{Status: 503},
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
		err = s.probeMissingIssues(t.Context(), Options{Owner: "openclaw", Repo: "gitcrawl"}, 1, nil, nil)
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
	if err = s.probeMissingIssues(t.Context(), Options{Owner: "openclaw", Repo: "gitcrawl"}, 1, repo, nil); err == nil {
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

func TestAvailabilityRepoAccessLostAfterListing(t *testing.T) {
	ctx := t.Context()
	st, err := store.Open(ctx, filepath.Join(t.TempDir(), "archive.db"))
	if err != nil {
		t.Fatal(err)
	}
	defer st.Close()
	opts := Options{Owner: "openclaw", Repo: "gitcrawl", Numbers: []int{7, 8}}
	if _, err := New(fakeGitHub{}, st).Sync(ctx, opts); err != nil {
		t.Fatal(err)
	}
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		http.NotFound(w, r)
	}))
	defer server.Close()
	s := New(gh.New(gh.Options{BaseURL: server.URL}), st)
	if err := s.probeMissingIssues(ctx, opts, 1, map[string]any{"id": 123, "full_name": "openclaw/gitcrawl"}, nil); err == nil || !strings.Contains(err.Error(), "confirm repository access") {
		t.Fatalf("access error = %v", err)
	}
	threads, err := st.ListThreads(ctx, 1, false)
	if err != nil || len(threads) != 2 {
		t.Fatalf("repository access hid threads: %v %v", threads, err)
	}
}
