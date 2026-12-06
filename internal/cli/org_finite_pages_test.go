package cli

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"path/filepath"
	"regexp"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	gh "github.com/openclaw/gitcrawl/internal/github"
	"github.com/openclaw/gitcrawl/internal/store"
)

func TestFiniteTurnSizesRealReservationAndRefillsSavedPage(t *testing.T) {
	for _, mode := range []string{"wide-issues", "wide-prs", "wide-prs-applied", "wide-prs-frontier", "wide-prs-frontier-narrow", "short-grant", "page", "page-pending-price", "page-pending-replaced", "refill-with-due-debt", "zero-prior-total", "changed-checkpoint", "changed-shadow", "denied"} {
		t.Run(mode, func(t *testing.T) {
			s := sliceArchive(t, filepath.Join(t.TempDir(), "archive.db"))
			defer s.Close()
			ctx, provider := gh.WithOrgFiniteProvider(t.Context(), nil)
			ctx = gh.WithOrgID(ctx, 42)
			p := orgNewSlice(sliceRepo, sliceOld)
			refill := !strings.HasPrefix(mode, "wide") && mode != "short-grant"
			i := 0
			if strings.HasPrefix(mode, "wide-prs") {
				i = 1
			}
			p.Next = i
			p.Lanes[i] = orgSliceLane{Total: 36, Members: 5, Cursor: "saved"}
			if mode == "refill-with-due-debt" {
				p.Lanes[i].Owed = 1
				due := fmt.Sprintf("%020d:1", time.Now().Add(-time.Minute).Unix())
				if e := s.SetAnalyticsState(ctx, p.debtPrefix(i)+"99", due); e != nil {
					t.Fatal(e)
				}
			}
			if mode == "zero-prior-total" {
				p.Scanned = sliceOld
				p.Lanes[i] = orgSliceLane{}
			}
			if !refill {
				for n := 1; n <= 30; n++ {
					p.Lanes[i].Pending = append(p.Lanes[i].Pending, n)
				}
			}
			if e := s.WithTx(ctx, func(tx *store.Store) error { return p.save(ctx, tx) }); e != nil {
				t.Fatal(e)
			}
			fixture := witnessFixture{&sliceFixture{t: t}}
			if mode == "denied" {
				fixture.reject = "post-discovery"
			}
			var requestID atomic.Int32
			firstBacking := make(chan struct{})
			var first sync.Once
			reply := func(req *http.Request, data any) (*http.Response, error) {
				b, e := json.Marshal(data)
				head := http.Header{}
				head.Set("Date", time.Now().UTC().Format(http.TimeFormat))
				head.Set("X-GitHub-Request-Id", fmt.Sprintf("AAAA:B:0:0:%X", requestID.Add(1)))
				return &http.Response{StatusCode: 200, Header: head, Request: req, Body: io.NopCloser(bytes.NewReader(b))}, e
			}
			sawPage := false
			pageReads := 0
			var startLateGraph func() error
			stopHistory := errors.New("fixture stops after durable reservation")
			wire := orgCredentialTransport(func(req *http.Request) (*http.Response, error) {
				if startLateGraph != nil && sawPage && fixture.confirmations == 1 && req.URL.Path == "/repos/example/project" {
					if err := startLateGraph(); err != nil {
						return nil, err
					}
				}
				if i == 1 && req.URL.Path == "/repos/example/project/issues" {
					if req.URL.Query().Get("page") != "1" || req.URL.Query().Get("per_page") != "100" || req.URL.Query().Get("state") != "all" {
						return nil, errors.New("wrong native page")
					}
					first.Do(func() { close(firstBacking) })
					rows := make([]map[string]any, 0, 31)
					for n := 1; n <= 31; n++ {
						node, stamp := fmt.Sprint("PR_", n), sliceOld
						if n == 7 {
							node = "PR_stale"
						}
						if n == 8 && mode != "wide-prs-frontier" || n == 23 && mode == "wide-prs-frontier" {
							stamp = "2019-01-01T00:00:00Z"
						}
						rows = append(rows, map[string]any{"id": 1000 + n, "number": n, "node_id": node, "repository_url": "https://api.github.com/repos/example/project", "pull_request": map[string]any{"url": fmt.Sprintf("https://api.github.com/repos/example/project/pulls/%d", n)}, "updated_at": stamp})
					}
					return reply(req, rows)
				}
				if i == 1 && strings.HasPrefix(req.URL.Path, "/repos/example/project/issues/") {
					n, e := strconv.Atoi(strings.TrimPrefix(req.URL.Path, "/repos/example/project/issues/"))
					if e != nil || n < 1 || n > 24 {
						return nil, errors.New("backing source number outside finite selection")
					}
					first.Do(func() { close(firstBacking) })
					return reply(req, map[string]any{"id": 1000 + n, "number": n, "node_id": fmt.Sprint("PR_", n), "repository_url": "https://api.github.com/repos/example/project", "pull_request": map[string]any{"url": fmt.Sprintf("https://api.github.com/repos/example/project/pulls/%d", n)}, "updated_at": sliceOld})
				}
				if req.URL.Path == "/graphql" {
					b, e := io.ReadAll(req.Body)
					if e != nil {
						return nil, e
					}
					req.Body = io.NopCloser(bytes.NewReader(b))
					var request struct {
						Query     string
						Variables map[string]any
					}
					if err := json.Unmarshal(b, &request); err != nil {
						return nil, err
					}
					if strings.Contains(request.Query, "orderBy:") {
						if mode == "zero-prior-total" && request.Variables["after"] != nil || mode != "zero-prior-total" && request.Variables["after"] != "saved" {
							t.Fatal("restarted an existing discovery", request.Variables)
						}
						sawPage = true
						pageReads++
						switch mode {
						case "changed-checkpoint":
							other := p
							other.Lanes[i].Cursor = "newer"
							if err := s.WithTx(ctx, func(tx *store.Store) error { return other.save(ctx, tx) }); err != nil {
								t.Fatal(err)
							}
						case "changed-shadow":
							if err := s.SetAnalyticsState(ctx, orgFixedShadowKey(sliceRepo.ID), `{"Mode":"closed"}`); err != nil {
								t.Fatal(err)
							}
						}
					}
					if (mode == "wide-prs-applied" || mode == "wide-prs-frontier") && strings.Contains(request.Query, "issueOrPullRequest(number:") {
						select {
						case <-firstBacking:
						case <-req.Context().Done():
							return nil, req.Context().Err()
						}
						root := sliceRepoGraph()
						root["owner"] = map[string]any{"__typename": "Organization", "login": "example", "databaseId": 42}
						aliases := regexp.MustCompile(`(n[0-9]+): *issueOrPullRequest\(number:([0-9]+)\)`).FindAllStringSubmatch(request.Query, -1)
						for _, a := range aliases {
							n, _ := strconv.Atoi(a[2])
							node := map[string]any{"id": fmt.Sprint("PR_", n), "number": n, "__typename": "PullRequest", "fullDatabaseId": 100 + n, "title": "parent", "body": "body", "state": "OPEN", "createdAt": sliceOld, "updatedAt": sliceOld, "repository": sliceRepoGraph(), "baseRepository": sliceRepoGraph(), "headRepository": sliceRepoGraph(), "baseRefOid": "base", "headRefOid": "head"}
							for _, field := range []string{"labels", "assignees", "comments", "reviews", "reviewThreads"} {
								node[field] = sliceConnection([]any{})
							}
							root[a[1]] = node
						}
						return reply(req, map[string]any{"data": map[string]any{"repository": root, "rateLimit": map[string]any{"cost": 1, "limit": 20000, "remaining": 19000, "resetAt": "2099-01-01T00:00:00Z"}}})
					}
					if strings.Contains(request.Query, "issueOrPullRequest(number:") {
						return nil, stopHistory
					}
				}
				resp, err := fixture.RoundTrip(req)
				if err == nil && mode == "wide-prs-frontier-narrow" && req.URL.Path == "/repos/example/project" && fixture.confirmations == 1 {
					// The initial provider quota funded both widths. This actual
					// source header leaves 24 core units: enough for 16+4, below 24+4.
					resp.Header.Set("X-RateLimit-Resource", "core")
					resp.Header.Set("X-RateLimit-Limit", "20000")
					resp.Header.Set("X-RateLimit-Remaining", "10024")
					resp.Header.Set("X-RateLimit-Reset", fmt.Sprint(time.Now().Add(time.Hour).Unix()))
				}
				if err == nil {
					resp.Header.Set("Date", time.Now().UTC().Format(http.TimeFormat))
					resp.Header.Set("X-GitHub-Request-Id", fmt.Sprintf("AAAA:B:0:0:%X", requestID.Add(1)))
				}
				return resp, err
			})
			activity := gh.NewOrgHistoryActivity()
			ctx = gh.WithOrgHistoryActivity(ctx, activity)
			opts := gh.Options{TokenProvider: func(context.Context) (string, error) { return "ghs_fixture", nil }, HTTPClient: &http.Client{Transport: wire}}
			w := &orgWatch{org: "example", orgID: 42, finite: &finiteHistory{provider: provider, desc: finiteDescriptor{Repositories: []gh.OrgRepository{sliceRepo}}}, expansion: gh.New(opts).OrgExpansionClient()}
			now := time.Now().UTC()
			expiry := now.Add(4 * time.Minute)
			if mode == "short-grant" {
				expiry = now.Add(10 * time.Second)
			}
			w.set(orgPublicSnapshot{OrgLogin: "example", OrgID: "42", Generation: "1", Complete: true, Observed: now.Format(time.RFC3339Nano), Expires: expiry.Format(time.RFC3339Nano), Repositories: []orgGrant{{binding(sliceRepo), "public", "public_org"}}})
			picks, _, err := w.finite.candidates(ctx, s, w)
			if err != nil || len(picks) != 1 || picks[0].page != refill || picks[0].lane != i {
				t.Fatal("selection", picks, err)
			}
			ctx, cancel := context.WithTimeout(ctx, 28*time.Second)
			defer cancel()
			if strings.HasPrefix(mode, "wide-prs-frontier") {
				picks[0].widerPullRequests = picks[0].canWidenPullRequests(true, 1, 2)
			}
			phase := &finitePhase{}
			ctx = context.WithValue(ctx, finitePhaseKey{}, phase)
			if strings.HasPrefix(mode, "page-pending-") {
				entered, release := make(chan struct{}), make(chan struct{})
				completed := make(chan error, 1)
				worker, stop := context.WithCancel(ctx)
				defer stop()
				var once sync.Once
				unblock := func() { once.Do(func() { close(release) }) }
				var started bool
				defer func() {
					unblock()
					if started {
						if err := <-completed; err != nil {
							t.Error("sibling", err)
						}
					}
				}()
				siblingFixture := witnessFixture{&sliceFixture{t: t}}
				startLateGraph = func() error {
					if started {
						return nil
					}
					started = true
					opts := opts
					opts.HTTPClient = &http.Client{Transport: orgCredentialTransport(func(req *http.Request) (*http.Response, error) {
						if req.URL.Path == "/graphql" {
							body, err := io.ReadAll(req.Body)
							if err != nil {
								return nil, err
							}
							req.Body = io.NopCloser(bytes.NewReader(body))
							if bytes.Contains(body, []byte("orderBy:")) {
								close(entered)
								select {
								case <-release:
								case <-worker.Done():
									return nil, worker.Err()
								}
							}
						}
						resp, err := siblingFixture.RoundTrip(req)
						if err == nil {
							resp.Header.Set("Date", time.Now().UTC().Format(http.TimeFormat))
							resp.Header.Set("X-GitHub-Request-Id", fmt.Sprintf("DDDD:B:0:0:%X", requestID.Add(1)))
						}
						return resp, err
					})}
					go func() {
						_, err := gh.New(opts).UpdatedNumbers(worker, "example", "project", "issues", "saved", time.Time{})
						completed <- err
					}()
					select {
					case <-entered:
					case <-worker.Done():
						return worker.Err()
					}
					go func() {
						tick := time.NewTicker(3 * time.Millisecond)
						defer tick.Stop()
						for provider.Metrics()["awaited_inflight_graph_price"] == 0 {
							select {
							case <-worker.Done():
								return
							case <-release:
								return
							case <-tick.C:
							}
						}
						if mode == "page-pending-replaced" {
							other := p
							other.Lanes[i].Cursor = "newer"
							if err := s.WithTx(worker, func(tx *store.Store) error { return other.save(worker, tx) }); err != nil {
								t.Error(err)
							}
						}
						unblock()
					}()
					return nil
				}
			}
			count, err := New().finiteTurn(ctx, s, w, gh.New(opts).OrgExpansionClient(), picks[0])
			raw, e := orgSchedulerState(ctx, s, sliceRepo)
			var after orgSliceState
			if e != nil || json.Unmarshal([]byte(raw), &after) != nil || (mode != "wide-prs-applied" && mode != "wide-prs-frontier" && count != 0) {
				t.Fatal(count, e, err)
			}
			l := after.Lanes[i]
			switch mode {
			case "wide-prs-frontier-narrow":
				if !picks[0].widerPullRequests || err == nil || phase.Reserved != 16 || l.Owed != 16 || len(l.Pending) != 14 || l.Pending[0] != 17 || sawPage {
					t.Fatal("lower actual budget did not roll back the wide group and reserve its ordinary prefix", err, phase, l)
				}
			case "wide-prs-frontier":
				if err != nil || count != 24 || phase.Reserved != 24 || phase.BackingPages != 1 || phase.BackingDetails != 2 || phase.ListAdopted != 22 || l.Owed != 0 || len(l.Pending) != 6 || sliceCount(t, s, "select count(*) from threads") != 24 {
					t.Fatal("single funded claim did not apply the larger native PR batch", err, count, *phase, l)
				}
			case "wide-prs-applied":
				if err != nil || count != 16 || phase.Reserved != 16 || phase.BackingPages != 1 || phase.BackingDetails != 2 || phase.ListAdopted != 14 || phase.CachedAdopted != 0 || phase.ListCandidates != 30 || l.Owed != 0 || len(l.Pending) != 14 || sliceCount(t, s, "select count(*)from threads") != 16 {
					t.Fatal("one list and two exact fallbacks", err, count, *phase, l)
				}
				next, _, e := w.finite.candidates(ctx, s, w)
				if e != nil || len(next) != 1 || next[0].page {
					t.Fatal("missing next durable reservation", next, e)
				}
				fresh := &finitePhase{}
				again := context.WithValue(ctx, finitePhaseKey{}, fresh)
				count, e = New().finiteTurn(again, s, w, gh.New(opts).OrgExpansionClient(), next[0])
				if e != nil || count != 14 || fresh.ListAdopted != 14 || fresh.CachedAdopted != 14 || fresh.BackingPages != 0 || fresh.BackingDetails != 0 || sliceCount(t, s, "select count(*)from threads") != 30 {
					t.Fatal("cached rows did not require fresh graph versions/commit", e, count, *fresh)
				}
			case "wide-issues", "wide-prs", "short-grant":
				want := 24
				if mode == "wide-prs" {
					want = 16
				}
				if mode == "short-grant" {
					want = 4
				}
				if err == nil || phase.Reserved != want || l.Owed != want || len(l.Pending) != 30-want || sawPage {
					t.Fatal("reservation", want, l, phase, err)
				}
			case "zero-prior-total":
				if err != nil || !sawPage || !phase.PageStaged || phase.Queued != 5 || len(l.Pending) != 5 || l.Pending[0] != 1 || l.Members != 0 || l.Total != 6 || fixture.confirmations != 2 {
					t.Fatal("resumed previously empty lane", l, phase, err)
				}
			case "refill-with-due-debt":
				if err != nil || !sawPage || !phase.PageStaged || phase.Queued != 1 || len(l.Pending) != 1 || l.Pending[0] != 6 || l.Owed != 1 || !l.RetryTurn || picks[0].owedAtSelection != 1 {
					t.Fatal("live discovery blocked by unrelated debt", l, phase, err)
				}
				debt, err := s.AnalyticsState(ctx, p.debtPrefix(i)+"99")
				if err != nil || debt == "" {
					t.Fatal("existing due obligation disappeared", debt, err)
				}
				next, _, err := w.finite.candidates(ctx, s, w)
				if err != nil || len(next) != 1 || next[0].retry != 99 || next[0].page {
					t.Fatal("ordinary next repair turn was not preserved", next, err)
				}
			case "page-pending-price", "page-pending-replaced":
				if pageReads != 1 || phase.PriceWaits != 1 || fixture.confirmations != 3 {
					t.Fatal("paid page did not wait and reconfirm", pageReads, phase.PriceWaits, fixture.confirmations, err)
				}
				if mode == "page-pending-replaced" {
					if !errors.Is(err, errFiniteReservationChanged) || phase.PageStaged || len(l.Pending) != 0 || l.Cursor != "newer" {
						t.Fatal("stale paid page replaced source", err, l)
					}
				} else if err != nil || !phase.PageStaged || phase.Queued != 1 || len(l.Pending) != 1 || l.Pending[0] != 6 || l.Members != 5 {
					t.Fatal("paid page lost while a sibling was priced", err, l, phase)
				}
			case "page":
				counts := activity.Report()["counts"].(map[string]int64)
				if counts["provider_requests"] < 3 || counts["content_requests"] < 1 || counts["fully_applied_parents"] != 0 {
					t.Fatal("misattributed finite page", counts)
				}
				if err != nil || !sawPage || !phase.PageStaged || phase.Queued != 1 || len(l.Pending) != 1 || l.Pending[0] != 6 || l.Owed != 0 || l.Members != 5 || !l.End || l.Done || fixture.confirmations != 2 {
					t.Fatal("saved page", l, phase, err, fixture.confirmations)
				}
				next, _, err := w.finite.candidates(ctx, s, w)
				if err != nil || len(next) != 1 || next[0].page || next[0].lane != i {
					t.Fatal("persisted page did not resume as hydration", next, err)
				}
			default:
				if err == nil || !sawPage || phase.PageStaged || phase.Queued != 0 || len(l.Pending) > 0 || l.Owed > 0 || l.Members != 5 {
					t.Fatal("unexpected page write", l, phase, err)
				}
				if mode != "denied" && !errors.Is(err, errFiniteReservationChanged) {
					t.Fatal("checkpoint mismatch not reported", err)
				}
				if mode == "denied" && !gh.IsOrgIdentityError(err) {
					t.Fatal("withdrawal unavailable", err)
				}
			}
		})
	}
}

func TestFiniteConcurrentProviderStopsTakePrecedenceOverLocalPreemption(t *testing.T) {
	now := time.Now()
	throttle := &gh.RequestError{Status: 429, Headers: http.Header{"Retry-After": []string{"22"}}}
	if got := finiteOutcome(errors.Join(throttle, gh.ErrFiniteProviderYield), now); got != "provider_cooldown" {
		t.Fatal(got)
	}
	if got := finiteOutcome(errors.Join(orgSliceIdentity("fixture"), gh.ErrFiniteProviderYield), now); got != "source_identity_denied" {
		t.Fatal(got)
	}
	if got := finiteOutcome(gh.ErrFiniteProviderYield, now); got != "source_preempted" {
		t.Fatal(got)
	}
}

func TestFinitePageClaimQueuesBaseAndYieldsOptional(t *testing.T) {
	for _, mode := range []string{"funded", "optional", "expired"} {
		t.Run(mode, func(t *testing.T) {
			s := sliceArchive(t, filepath.Join(t.TempDir(), "source.db"))
			defer s.Close()
			w := &orgWatch{org: "example", finite: &finiteHistory{}}
			held, release := make(chan struct{}), make(chan struct{})
			closed := make(chan error, 1)
			go func() {
				closed <- w.withExpansionSlot(t.Context(), func() error { close(held); <-release; return nil })
			}()
			<-held
			var unlock sync.Once
			defer func() { unlock.Do(func() { close(release) }); <-closed }()
			phase := &finitePhase{Extra: mode == "optional"}
			// A changed checkpoint prevents all remote work. On funded admission
			// its distinct result proves the worker actually reached the guarded read.
			pick := finitePick{repo: sliceRepo, lane: 1, page: true, checkpoint: "superseded"}
			end := time.Now().Add(5 * time.Second)
			if mode == "expired" {
				end = time.Now().Add(120 * time.Millisecond)
			}
			done := make(chan error, 1)
			go func() { done <- w.refillFinitePage(t.Context(), s, nil, pick, 1, phase, end) }()
			switch mode {
			case "optional":
				select {
				case err := <-done:
					if !errors.Is(err, errFiniteSlotBusy) {
						t.Fatal("optional page did not yield", err)
					}
				case <-time.After(2 * time.Second):
					unlock.Do(func() { close(release) })
					<-done
					t.Fatal("optional page waited behind an owner")
				}
			case "expired":
				if err := <-done; !errors.Is(err, context.DeadlineExceeded) {
					t.Fatal("funded page lost its original deadline", err)
				}
			case "funded":
				select {
				case err := <-done:
					t.Fatal("funded page discarded an already-confirmed selection", err)
				case <-time.After(100 * time.Millisecond):
				}
				unlock.Do(func() { close(release) })
				if err := <-done; !errors.Is(err, errFiniteReservationChanged) {
					t.Fatal("queued page skipped checkpoint comparison", err)
				}
			}
			if phase.PageStaged || phase.Queued != 0 || w.finite.hasReservation(sliceRepo.ID) {
				t.Fatal("refused page retained source work", phase)
			}
		})
	}
}

func TestFiniteWiderPullRequestSelectionRequiresUnusedDistinctSeat(t *testing.T) {
	original := finitePick{repo: sliceRepo, lane: 1, remaining: 100}
	// Size checks before and after native writes are purely temporal. The
	// real 24-parent provider decision, rather than the short-window error,
	// sees funded, pending or unaffordable prices in the source transaction.
	ctx, stop := context.WithTimeout(t.Context(), 30*time.Second)
	defer stop()
	ctx = context.WithValue(ctx, orgHistoryBatchKey{}, &orgHistoryAttempt{wide: true, quanta: 8, widerPullRequests: true})
	if orgFundedReservationLimit(ctx, 0, 1) != 24 || gh.FiniteReservationDecision(ctx, 24, true) == nil {
		t.Fatal("time allowance and actual source funding were conflated")
	}
	if !original.canWidenPullRequests(true, 1, 2) || original.canWidenPullRequests(true, 2, 2) || original.canWidenPullRequests(false, 1, 2) || original.canWidenPullRequests(true, 0, 2) {
		t.Fatal("unexpected finite seat qualification")
	}
	for _, change := range []func(*finitePick){func(v *finitePick) { v.lane = 0 }, func(v *finitePick) { v.page = true }, func(v *finitePick) { v.retry = 1 }, func(v *finitePick) { v.remaining = 16 }} {
		v := original
		change(&v)
		if v.canWidenPullRequests(true, 1, 2) {
			t.Fatal("non-fresh largest PR work widened", v)
		}
	}
}
