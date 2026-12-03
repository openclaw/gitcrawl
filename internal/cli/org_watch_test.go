package cli

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"path/filepath"
	"reflect"
	"runtime"
	"strings"
	"testing"
	"time"

	gh "github.com/openclaw/gitcrawl/internal/github"
	"github.com/openclaw/gitcrawl/internal/store"
)

func TestOrgTurnsRestartSkipsPoisonAndSharesTurns(t *testing.T) {
	ctx := context.Background()
	path := filepath.Join(t.TempDir(), "archive.db")
	rows := []gh.OrgRepository{}
	for i := 1; i <= orgSlicesPerPoll+5; i++ {
		rows = append(rows, gh.OrgRepository{ID: int64(i)})
	}
	visits := []int64{}
	for turn := 0; turn < 3; turn++ {
		s, err := store.Open(ctx, path)
		if err != nil {
			t.Fatal(err)
		}
		e := orgTurns(ctx, s, "turn", rows, func(_ context.Context, r gh.OrgRepository) error {
			visits = append(visits, r.ID)
			if r.ID == 1 {
				return errors.New("single-repo failure")
			}
			return nil
		})
		if turn == 0 && e == nil {
			t.Fatal("lost failure")
		}
		if err = s.Close(); err != nil {
			t.Fatal(err)
		}
	}
	for i, v := range visits {
		if v != int64(i%len(rows)+1) {
			t.Fatalf("unfair restart %v", visits)
		}
	}
	if len(visits) != 3*orgSlicesPerPoll {
		t.Fatal(visits)
	}
}
func TestOrgTurnsGlobalReserveEndsWaveButRotates(t *testing.T) {
	ctx := context.Background()
	s, e := store.Open(ctx, filepath.Join(t.TempDir(), "archive.db"))
	if e != nil {
		t.Fatal(e)
	}
	defer s.Close()
	rows := []gh.OrgRepository{{ID: 12}, {ID: 45}}
	var visits []int64
	for range 3 {
		_ = orgTurns(ctx, s, "turn", rows, func(_ context.Context, r gh.OrgRepository) error {
			visits = append(visits, r.ID)
			return &gh.RateLimitReserveError{}
		})
	}
	if !reflect.DeepEqual(visits, []int64{12, 45, 12}) {
		t.Fatal(visits)
	}
}
func prepareTestGrantFence(t *testing.T, w *orgWatch, s *store.Store) {
	t.Helper()
	if runtime.GOOS != "darwin" && runtime.GOOS != "linux" {
		t.Skip("native release flock unsupported on this OS")
	}
	if err := w.prepareReleaseFence(t.Context(), s); err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { w.fence.Close() })
}
func TestOrgBindingsRejectReplacementRenameAndUnverifiedPrimary(t *testing.T) {
	ctx := context.Background()
	s, e := store.Open(ctx, filepath.Join(t.TempDir(), "archive.db"))
	if e != nil {
		t.Fatal(e)
	}
	defer s.Close()
	w := orgWatch{org: "org", primary: "org/core"}
	prepareTestGrantFence(t, &w, s)
	primary := gh.OrgRepository{ID: 10, NodeID: "R10", FullName: "org/core"}
	other := gh.OrgRepository{ID: 20, NodeID: "R20", FullName: "org/other"}
	at := time.Now()
	must := func(rows, want []gh.OrgRepository) {
		t.Helper()
		r, e := w.reconcile(ctx, s, rows, at)
		if e != nil || !reflect.DeepEqual(r, want) {
			t.Fatalf("got %v, %v; want %v", r, e, want)
		}
	}
	must([]gh.OrgRepository{primary, other}, []gh.OrgRepository{other})
	_, e = s.UpsertRepository(ctx, store.Repository{Owner: "org", Name: "core", FullName: primary.FullName, GitHubRepoID: "10", RawJSON: `{"id":10,"node_id":"R10","full_name":"org/core","private":false}`})
	if e != nil {
		t.Fatal(e)
	}
	must([]gh.OrgRepository{other, primary}, []gh.OrgRepository{primary, other})
	for _, replacement := range []gh.OrgRepository{{ID: 21, NodeID: "R21", FullName: "org/other"}, {ID: 20, NodeID: "R20", FullName: "org/renamed"}, {ID: 20, NodeID: "R21", FullName: "org/other"}} {
		must([]gh.OrgRepository{primary, replacement}, []gh.OrgRepository{primary})
	}
	if w.allowActor("R20", "org/other") {
		t.Fatal("revoked repository still admitted")
	}
	if !w.allowActor("R10", "org/core") {
		t.Fatal("confirmed primary not admitted")
	}
	w.set(orgPublicSnapshot{Complete: true, Observed: at.Add(-orgFreshness - time.Second).Format(time.RFC3339Nano), Repositories: []orgGrant{{binding(primary), "public", "public_org"}}})
	if w.allowActor("R10", "org/core") {
		t.Fatal("stale visibility admitted")
	}
	if e = w.revoke(ctx, s, primary); e == nil || w.current.Complete {
		t.Fatal("expired grant must fail closed")
	}
	if w.allowActor("R10", "org/core") {
		t.Fatal("revocation ignored")
	}
}
func TestOrgWatchRequiresExplicitManagedCredentialBeforeArchiveOpen(t *testing.T) {
	a := New()
	e := a.Run(context.Background(), []string{"--config", filepath.Join(t.TempDir(), "absent"), "analytics", "org/core", "--once", "--org-watch"})
	if e == nil || !strings.Contains(fmt.Sprint(e), "requires --github-token-command") {
		t.Fatalf("unexpected error %v", e)
	}
}

func TestOrgVisibilityGenerationRevocationAndRestart(t *testing.T) {
	ctx := context.Background()
	path := filepath.Join(t.TempDir(), "archive.db")
	s, e := store.Open(ctx, path)
	if e != nil {
		t.Fatal(e)
	}
	w := orgWatch{org: "fixture", orgID: 123, primary: "fixture/core", installed: map[int64]bool{3: true}}
	prepareTestGrantFence(t, &w, s)
	at := time.Now().UTC()
	r := gh.OrgRepository{ID: 3, NodeID: "R3", FullName: "fixture/demo"}
	_, e = w.reconcile(ctx, s, []gh.OrgRepository{r}, at)
	if e != nil {
		t.Fatal(e)
	}
	first := w.current
	if first.Schema != "gitcrawl.org-public-grants.v1" || first.OrgID != "123" || first.Generation != "1" || !first.Complete || len(first.Repositories) != 1 || first.Repositories[0].Membership != "installation" || first.Repositories[0].Visibility != "public" {
		t.Fatalf("incorrect grant: %+v", first)
	}
	if e = w.revoke(ctx, s, r); e != nil {
		t.Fatal(e)
	}
	if w.current.Generation != "2" || w.current.Expires != first.Expires || w.current.Observed != first.Observed || len(w.current.Repositories) != 0 {
		t.Fatal("revocation renewed or retained a grant")
	}
	s.Close()
	s, e = store.Open(ctx, path)
	if e != nil {
		t.Fatal(e)
	}
	defer s.Close()
	w2 := orgWatch{org: "fixture", orgID: 123}
	prepareTestGrantFence(t, &w2, s)
	if e = w2.storeSnapshot(ctx, s, orgPublicSnapshot{Complete: false, Observed: first.Observed, Expires: first.Observed, Repositories: []orgGrant{}}); e != nil || w2.current.Generation != "3" || w2.allowActor("R3", "fixture/demo") {
		t.Fatal("incomplete restart refreshed scope", e)
	}
	wrong := orgWatch{org: "fixture", orgID: 124}
	prepareTestGrantFence(t, &wrong, s)
	if wrong.storeSnapshot(ctx, s, orgPublicSnapshot{}) == nil {
		t.Fatal("changed organization rebound existing archive")
	}
}

type deniedOrgTransport int

func (code deniedOrgTransport) RoundTrip(r *http.Request) (*http.Response, error) {
	body := `{"message":"redacted"}`
	status := int(code)
	if r.URL.Path == "/rate_limit" {
		body = fmt.Sprintf(`{"resources":{"core":{"limit":5000,"remaining":4900,"reset":%d}}}`, time.Now().Add(time.Hour).Unix())
		status = 200
	}
	return &http.Response{StatusCode: status, Header: http.Header{}, Body: io.NopCloser(strings.NewReader(body)), Request: r}, nil
}
func TestOrgFailedConfirmationRevokesStoredGrantBeforeNextSlice(t *testing.T) {
	for _, status := range []int{301, 403, 404} {
		t.Run(fmt.Sprint(status), func(t *testing.T) {
			ctx := t.Context()
			s, e := store.Open(ctx, filepath.Join(t.TempDir(), "archive.db"))
			if e != nil {
				t.Fatal(e)
			}
			defer s.Close()
			w := orgWatch{org: "test", orgID: 42}
			prepareTestGrantFence(t, &w, s)
			r := gh.OrgRepository{ID: 1, NodeID: "R1", FullName: "test/repo"}
			if _, e = w.reconcile(ctx, s, []gh.OrgRepository{r}, time.Now()); e != nil {
				t.Fatal(e)
			}
			c := gh.New(gh.Options{TokenProvider: func(context.Context) (string, error) { return "ghs_fixture", nil }, HTTPClient: &http.Client{Transport: deniedOrgTransport(status)}})
			e = w.runSelected(ctx, ctx, s, r, func(bound context.Context) error { return c.ConfirmOrgRepository(bound, r) })
			if !gh.IsOrgIdentityError(e) {
				t.Fatalf("unexpected confirmation result %v", e)
			}
			raw, e := s.AnalyticsState(ctx, "org_watch_public_v1:test")
			var snap orgPublicSnapshot
			if e != nil || json.Unmarshal([]byte(raw), &snap) != nil || snap.Generation != "2" || len(snap.Repositories) != 0 {
				t.Fatal("stale grant after denied confirmation", raw, e)
			}
		})
	}
}

func TestOrgTurnsUsesOneWindowAndStopsOnCancellation(t *testing.T) {
	ctx, cancel := context.WithCancel(t.Context())
	defer cancel()
	s := sliceArchive(t, filepath.Join(t.TempDir(), "archive.db"))
	defer s.Close()
	rows := make([]gh.OrgRepository, orgSlicesPerPoll+1)
	for i := range rows {
		rows[i].ID = int64(i + 1)
	}
	start := time.Now()
	var deadline time.Time
	visits := 0
	err := orgTurns(ctx, s, "turn", rows, func(step context.Context, r gh.OrgRepository) error {
		d, ok := step.Deadline()
		if !ok || d.Before(start.Add(25*time.Second)) || d.After(time.Now().Add(25*time.Second)) || (!deadline.IsZero() && d != deadline) {
			t.Fatalf("not one shared 25-second deadline: %s, prior %s", d, deadline)
		}
		deadline = d
		visits++
		if r.ID == 9 {
			cancel()
			return step.Err()
		}
		return nil
	})
	last, e := s.AnalyticsState(t.Context(), "turn")
	if !errors.Is(err, context.Canceled) || e != nil || visits != 9 || last != "9" {
		t.Fatalf("cancelled turn: err=%v visits=%d last=%s read=%v", err, visits, last, e)
	}
}
