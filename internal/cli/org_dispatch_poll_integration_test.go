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

	"github.com/openclaw/gitcrawl/internal/config"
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
	return newDispatchPollPrimary(t, age, sliceRepo)
}

func newDispatchPollPrimary(t *testing.T, age time.Duration, primary gh.OrgRepository) *dispatchPollFixture {
	t.Helper()
	s := sliceArchive(t, filepath.Join(t.TempDir(), "archive.db"))
	t.Cleanup(func() { s.Close() })
	f := &dispatchPollFixture{t: t, s: s, w: &orgWatch{org: "example", orgID: 42, primary: primary.FullName}}
	ctx := t.Context()
	raw := fmt.Sprintf(`{"id":%d,"node_id":%q,"full_name":%q,"private":false,"visibility":"public"}`, primary.ID, primary.NodeID, primary.FullName)
	if _, err := s.UpsertRepository(ctx, store.Repository{Owner: "example", Name: strings.TrimPrefix(primary.FullName, "example/"), FullName: primary.FullName, GitHubRepoID: fmt.Sprint(primary.ID), RawJSON: raw}); err != nil {
		t.Fatal(err)
	}
	if err := s.SaveAnalyticsCoverage(ctx, primary.FullName, sliceOld, 0, 0); err != nil {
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
		res, err := (&sliceFixture{t: f.t}).RoundTrip(req)
		if err == nil {
			res.Header.Set("Date", time.Now().UTC().Format(http.TimeFormat))
			res.Header.Set("X-GitHub-Request-Id", fmt.Sprintf("A:B:C:D:%X", time.Now().UnixNano()))
		}
		return res, err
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

// Start with an exact-number page already checkpointed for the non-primary
// repository. Exercise the ordinary poll, including its actual client derivation
// and native history writer, never the catalog or a real provider.
func TestOrgPollManagedExpansionHistory(t *testing.T) {
	t.Setenv("GITHUB_BASE_URL", "")
	t.Setenv("GITCRAWL_GITHUB_BASE_URL", "")
	for _, remaining := range []int{19000, 10000} {
		t.Run(fmt.Sprint(remaining), func(t *testing.T) {
			f := newDispatchPollPrimary(t, 0, pollPeer)
			a := New()
			dir := t.TempDir()
			a.configPath = writeDoctorTestConfig(t, dir, f.s.Path())
			a.Stderr = &f.log
			helper := filepath.Join(dir, "helper")
			if err := os.WriteFile(helper, []byte("#!/bin/sh\nprintf x >> \"$0.calls\"\nprintf ghs_fake_owner\n"), 0700); err != nil {
				t.Fatal(err)
			}
			a.githubTokenCommand = &helper
			ctx, err := a.orgCredentialContext(t.Context())
			if err != nil {
				t.Fatal(err)
			}
			p := orgNewSlice(sliceRepo, sliceOld)
			p.Lanes[0] = orgSliceLane{Pending: []int{1, 2, 3, 4, 5}, Total: 5, End: true}
			if err := p.save(ctx, f.s); err != nil {
				t.Fatal(err)
			}
			history := &sliceFixture{t: t}
			probes := 0
			opts := a.analyticsOptions(ctx, config.Config{})
			opts.HTTPClient = &http.Client{Transport: orgCredentialTransport(func(r *http.Request) (*http.Response, error) {
				if r.URL.Host != "api.github.com" || r.Header.Get("Authorization") != "Bearer ghs_fake_owner" {
					return nil, errors.New("request did not use the managed helper")
				}
				if r.URL.Path != "/graphql" || !strings.Contains(f.log.String(), `"github_update_complete"`) {
					return f.RoundTrip(r)
				}
				body, e := io.ReadAll(r.Body)
				if e != nil {
					return nil, e
				}
				r.Body = io.NopCloser(bytes.NewReader(body))
				var payload struct {
					Query     string
					Variables map[string]any
				}
				if e := json.Unmarshal(body, &payload); e != nil {
					return nil, e
				}
				if strings.Contains(payload.Query, "issueOrPullRequest(number:") {
					if probes == 0 || payload.Variables["repo"] != "project" || payload.Variables["owner"] != "example" {
						return nil, errors.New("unprobed or misdirected history")
					}
					return history.RoundTrip(r)
				}
				if !strings.HasPrefix(strings.TrimSpace(payload.Query), "query { rateLimit {") {
					return nil, errors.New("unexpected expansion query")
				}
				probes++
				quota := fmt.Sprintf(`{"data":{"rateLimit":{"cost":1,"limit":20000,"remaining":%d,"resetAt":"2099-01-01T00:00:00Z"}}}`, remaining)
				return &http.Response{Request: r, StatusCode: 200, Header: http.Header{}, Body: io.NopCloser(strings.NewReader(quota))}, nil
			})}
			err = a.orgPoll(ctx, f.s, gh.New(opts), f.w, "example", "peer")
			calls, e := os.ReadFile(helper + ".calls")
			if e != nil || string(calls) != "x" || probes == 0 || strings.Count(f.log.String(), `"github_update_complete"`) != 1 || f.state(orgSliceKey(pollPeer)) != "" {
				t.Fatalf("wrong helper, quota probe, or primary receipt: calls=%q probes=%d log=%s err=%v", calls, probes, &f.log, err)
			}
			parents := sliceCount(t, f.s, `select count(*) from threads`)
			if remaining == 10000 {
				var reserve *gh.RateLimitReserveError
				if !errors.As(err, &reserve) || reserve.Reserve != 10000 || reserve.RateLimit.Resource != "graphql" || len(history.history) != 0 || parents != 0 {
					t.Fatalf("GraphQL floor did not stop peer history: %v %v parents=%d", err, history.history, parents)
				}
			} else if err != nil || !slices.Equal(history.history, []int{1, 2, 3, 4}) || parents != 4 {
				t.Fatalf("nonprimary history: err=%v requested=%v parents=%d", err, history.history, parents)
			}
		})
	}
}

func TestOrgInterruptedConfirmationPreservesGrant(t *testing.T) {
	for _, cause := range []error{context.Canceled, context.DeadlineExceeded, os.ErrDeadlineExceeded} {
		for _, repo := range []gh.OrgRepository{sliceRepo, pollPeer} {
			t.Run(repo.FullName+"/"+cause.Error(), func(t *testing.T) {
				t.Parallel()
				f := newDispatchPoll(t, 0)
				ctx := t.Context()
				before := f.state("org_watch_public_v1:example")
				f.c = gh.New(gh.Options{RateLimitReserve: analyticsCoreReserve, TokenProvider: func(context.Context) (string, error) { return "ghs_fixture", nil }, HTTPClient: &http.Client{Transport: orgCredentialTransport(func(req *http.Request) (*http.Response, error) {
					if req.URL.Path == "/repos/"+repo.FullName {
						return nil, fmt.Errorf("fixture confirmation interrupted: %w", cause)
					}
					return f.RoundTrip(req)
				})}})
				var err error
				if repo == sliceRepo {
					err = f.poll()
				} else {
					err = f.w.runSelected(ctx, ctx, f.s, repo, func(step context.Context) error {
						return f.c.ConfirmOrgRepository(step, repo)
					})
				}
				expected := cause
				if cause == os.ErrDeadlineExceeded {
					expected = context.DeadlineExceeded
				}
				if !errors.Is(err, expected) || gh.IsOrgIdentityError(err) || f.state("org_watch_public_v1:example") != before || !f.w.allowActor(repo.NodeID, repo.FullName) {
					t.Fatalf("interrupted confirmation changed grant or lost retry cause: err=%v generation=%s", err, f.w.current.Generation)
				}
				if strings.Contains(f.log.String(), `"github_update_complete"`) || f.state(orgSliceKey(repo)) != "" {
					t.Fatal("unconfirmed content or checkpoint was accepted")
				}
			})
		}
	}
}
