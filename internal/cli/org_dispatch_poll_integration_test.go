//go:build darwin || linux

package cli

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"testing"
	"time"

	gh "github.com/openclaw/gitcrawl/internal/github"
	"github.com/openclaw/gitcrawl/internal/store"
	"golang.org/x/sys/unix"
)

var pollPeer = gh.OrgRepository{ID: 22, NodeID: "R_22", FullName: "example/peer"}

type dispatchPollFixture struct {
	t            *testing.T
	s            *store.Store
	w            *orgWatch
	c            *gh.Client
	log          bytes.Buffer
	denyPrimary  bool
	census       int
	peerRequests []string
}

func newDispatchPoll(t *testing.T, age time.Duration) *dispatchPollFixture {
	t.Helper()
	s := sliceArchive(t, filepath.Join(t.TempDir(), "archive.db"))
	t.Cleanup(func() { s.Close() })
	f := &dispatchPollFixture{t: t, s: s, w: &orgWatch{org: "example", orgID: 42, primary: sliceRepo.FullName}}
	ctx := t.Context()
	if _, err := s.UpsertRepository(ctx, store.Repository{Owner: "example", Name: "project", FullName: sliceRepo.FullName, GitHubRepoID: "17", RawJSON: `{"id":17,"node_id":"R_17","full_name":"example/project","private":false,"visibility":"public"}`}); err != nil {
		t.Fatal(err)
	}
	if err := s.SaveAnalyticsCoverage(ctx, sliceRepo.FullName, sliceOld, 0, 0); err != nil {
		t.Fatal(err)
	}
	prepareTestGrantFence(t, f.w, s)
	if _, err := f.w.reconcile(ctx, s, []gh.OrgRepository{pollPeer, sliceRepo}, time.Now().Add(-age)); err != nil {
		t.Fatal(err)
	}
	f.c = gh.New(gh.Options{RateLimitReserve: analyticsCoreReserve, TokenProvider: func(context.Context) (string, error) { return "ghs_fixture", nil }, HTTPClient: &http.Client{Transport: f}})
	return f
}

// The managed-token code requires the hosted URL. Terminate every request in
// this transport; only quota probes, direct confirmations and discovery exist.
func (f *dispatchPollFixture) RoundTrip(req *http.Request) (*http.Response, error) {
	if req.URL.Host != "api.github.com" {
		return nil, fmt.Errorf("unexpected host %q", req.URL.Host)
	}
	status := 200
	headers := http.Header{}
	var body any
	switch req.URL.Path {
	case "/rate_limit":
		return (&sliceFixture{t: f.t}).RoundTrip(req)
	case "/installation/repositories":
		f.census++
		status = 429
		headers.Set("Retry-After", "600")
		body = map[string]string{"message": "fixture throttle"}
	case "/repos/" + sliceRepo.FullName, "/repos/" + pollPeer.FullName:
		r := sliceRepo
		visibility := "public"
		if req.URL.Path == "/repos/"+pollPeer.FullName {
			r = pollPeer
			f.peerRequests = append(f.peerRequests, "confirm")
		} else if f.denyPrimary {
			visibility = "private"
		}
		body = map[string]any{"id": r.ID, "node_id": r.NodeID, "full_name": r.FullName, "private": visibility == "private", "visibility": visibility, "owner": map[string]any{"id": 42, "login": "example", "type": "Organization"}}
	case "/graphql":
		var q struct {
			Query     string
			Variables map[string]any
		}
		if e := json.NewDecoder(req.Body).Decode(&q); e != nil {
			return nil, e
		}
		data := map[string]any{"rateLimit": map[string]any{"cost": 1, "remaining": 19000, "limit": 20000, "resetAt": "2099-01-01T00:00:00Z"}}
		if strings.Contains(q.Query, "repository(") {
			if !strings.Contains(q.Query, "orderBy:") || q.Variables["owner"] != "example" {
				return nil, fmt.Errorf("unexpected content query %s", q.Query)
			}
			r := sliceRepo
			switch q.Variables["repo"] {
			case "project":
			case "peer":
				r = pollPeer
				f.peerRequests = append(f.peerRequests, "discover")
			default:
				return nil, fmt.Errorf("unexpected repo %v", q.Variables["repo"])
			}
			kind := "issues"
			if strings.Contains(q.Query, "pullRequests(first:") {
				kind = "pullRequests"
			}
			data["repository"] = map[string]any{"databaseId": r.ID, "id": r.NodeID, "nameWithOwner": r.FullName, "isPrivate": false, "visibility": "PUBLIC", kind: sliceConnection([]any{})}
		}
		body = map[string]any{"data": data}
	default:
		return nil, fmt.Errorf("unexpected path %q", req.URL.Path)
	}
	raw, err := json.Marshal(body)
	return &http.Response{Request: req, StatusCode: status, Header: headers, Body: io.NopCloser(bytes.NewReader(raw))}, err
}

func (f *dispatchPollFixture) poll() error {
	a := New()
	f.log.Reset()
	a.Stderr = &f.log
	return a.orgPoll(f.t.Context(), f.s, f.c, f.w, "example", "project")
}
func (f *dispatchPollFixture) state(key string) string {
	f.t.Helper()
	v, e := f.s.AnalyticsState(f.t.Context(), key)
	if e != nil {
		f.t.Fatal(e)
	}
	return v
}
func (f *dispatchPollFixture) holdReader() {
	f.t.Helper()
	file, e := os.Open(f.s.Path() + orgFenceSuffix)
	if e != nil {
		f.t.Fatal(e)
	}
	f.t.Cleanup(func() { file.Close() })
	if e = unix.Flock(int(file.Fd()), unix.LOCK_SH|unix.LOCK_NB); e != nil {
		f.t.Fatal(e)
	}
}
func (f *dispatchPollFixture) noExpansion() {
	f.t.Helper()
	if len(f.peerRequests) != 0 || f.state(orgSliceKey(pollPeer)) != "" || f.state("org_watch_last_id_v1:example") != "" {
		f.t.Fatal("ungranted expansion dispatched or checkpointed")
	}
}

func TestOrgDispatchPollCached(t *testing.T) {
	for _, denied := range []bool{false, true} {
		t.Run(fmt.Sprintf("primaryDenied=%t", denied), func(t *testing.T) {
			t.Parallel()
			f := newDispatchPoll(t, 0)
			f.denyPrimary = denied
			const key = "org_watch_public_v1:example"
			before := f.state(key)
			if !denied {
				// Any exclusive publication would now time out.
				f.holdReader()
			}
			err := f.poll()
			var snap orgPublicSnapshot
			after := f.state(key)
			if e := json.Unmarshal([]byte(after), &snap); e != nil {
				t.Fatal(e)
			}
			if denied {
				if !gh.IsOrgIdentityError(err) || snap.Generation != "2" || len(snap.Repositories) != 1 || snap.Repositories[0].orgBinding != binding(pollPeer) || !strings.Contains(f.log.String(), `"github_update_failed"`) || strings.Contains(f.log.String(), `"github_update_complete"`) {
					t.Fatalf("failed primary not isolated: %v %s %s", err, after, &f.log)
				}
			} else if err != nil || after != before || !strings.Contains(f.log.String(), `"github_update_complete"`) {
				t.Fatalf("unchanged grant or primary receipt: %v %s", err, &f.log)
			}
			primaryPages := sliceCount(t, f.s, `select count(*) from analytics_fetch_attempts where repository='example/project' and status='success' and operation in ('discover_issues','discover_pullRequests')`)
			if denied && primaryPages != 0 || !denied && primaryPages != 2 {
				t.Fatalf("primary discovery receipts: %d", primaryPages)
			}
			// A denied primary cannot consume the peer's turn. A peer must obtain its
			// own pre/post confirmations before its first discovery lane is committed.
			var p orgSliceState
			if e := json.Unmarshal([]byte(f.state(orgSliceKey(pollPeer))), &p); e != nil {
				t.Fatal(e)
			}
			if f.census != 0 || !slices.Equal(f.peerRequests, []string{"confirm", "discover", "confirm"}) || f.state("org_watch_last_id_v1:example") != "22" || p.Repo != pollPeer || !p.Lanes[0].Done || p.Lanes[1].Done {
				t.Fatalf("incorrect peer turn: %+v, requests=%v, census=%d", p, f.peerRequests, f.census)
			}
		})
	}
}

func TestOrgDispatchPollCooldown(t *testing.T) {
	t.Run("fresh grants but expansion paused", func(t *testing.T) {
		t.Parallel()
		f := newDispatchPoll(t, 0)
		until := time.Now().Add(time.Hour).UTC().Format(time.RFC3339Nano)
		if e := f.s.SetAnalyticsState(t.Context(), "org_watch_expansion_not_before_v1:example", until); e != nil {
			t.Fatal(e)
		}
		f.holdReader()
		if e := f.poll(); !errors.Is(e, errOrgCooldown) || !strings.Contains(f.log.String(), `"github_update_complete"`) {
			t.Fatalf("primary stalled during cooldown: %v %s", e, &f.log)
		}
		f.noExpansion()
	})
	t.Run("stale census then persisted wait", func(t *testing.T) {
		t.Parallel()
		f := newDispatchPoll(t, 4*time.Minute)
		const key = "org_watch_public_v1:example"
		fallback := func() {
			t.Helper()
			e := f.poll()
			if e == nil || f.census != 1 || !strings.Contains(f.log.String(), `"org_watch_discovery_deferred"`) || !strings.Contains(f.log.String(), `"github_update_complete"`) {
				t.Fatalf("fallback: %v census=%d %s", e, f.census, &f.log)
			}
			f.noExpansion()
		}
		fallback()
		denied := f.state(key)
		var v orgPublicSnapshot
		if err := json.Unmarshal([]byte(denied), &v); err != nil || v.Complete || v.Generation != "2" || len(v.Repositories) != 0 {
			t.Fatalf("grants not withdrawn: %v %s", err, denied)
		}
		until, err := orgNotBefore(t.Context(), f.s, "org_watch_census_not_before_v1:example")
		if err != nil || !until.After(time.Now()) {
			t.Fatalf("no persisted census cooldown: %v %s", err, until)
		}
		f.holdReader()
		fallback()
		if f.state(key) != denied {
			t.Fatal("changed incomplete authority during persisted wait")
		}
	})
	t.Run("lost enrolled lock on stale census", func(t *testing.T) {
		t.Parallel()
		f := newDispatchPoll(t, 4*time.Minute)
		key := "org_watch_public_v1:example"
		old := f.state(key)
		if e := os.Remove(f.s.Path() + orgFenceSuffix); e != nil {
			t.Fatal(e)
		}
		if e := f.poll(); e == nil || !f.w.publicationFailed || f.state(key) != old || f.w.allowActor(pollPeer.NodeID, pollPeer.FullName) {
			t.Fatalf("failed publication reused old authority: %v", e)
		}
		f.noExpansion()
	})
}
