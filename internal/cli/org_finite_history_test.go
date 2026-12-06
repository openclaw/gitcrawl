package cli

import (
	"bytes"
	"context"
	"database/sql/driver"
	"encoding/json"
	"errors"
	"fmt"
	gh "github.com/openclaw/gitcrawl/internal/github"
	"github.com/openclaw/gitcrawl/internal/store"
	"io"
	"modernc.org/sqlite"
	"net/http"
	"path/filepath"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"
)

func TestFiniteSourceReservesAppliesAndKeepsChangedParentAsDebt(t *testing.T) {
	for _, mode := range []string{"ordinary", "changed", "fixed-catchup", "mixed-exclusion", "preempt-version", "preempt-final", "preempt-then-change", "repeated-final", "mixed-final", "ready-after-window", "trim-deferred", "sibling-cost", "sibling-final-check", "sibling-shadow-change"} {
		change := mode == "changed" || mode == "preempt-then-change"
		var w *orgWatch
		var acquireUntil time.Time
		var occupy sync.Once
		preempted := false
		versions := 0
		var triggerAction func()
		triggerName := ""
		if mode == "sibling-final-check" {
			triggerName = fmt.Sprintf("fixture_pending_cost_%d", time.Now().UnixNano())
			if err := sqlite.RegisterScalarFunction(triggerName, 0, func(*sqlite.FunctionContext, []driver.Value) (driver.Value, error) {
				triggerAction()
				return int64(1), nil
			}); err != nil {
				t.Fatal(err)
			}
		}
		s := sliceArchive(t, filepath.Join(t.TempDir(), "source.db"))
		defer s.Close()
		ctx, coord := gh.WithOrgFiniteProvider(t.Context(), nil)
		ctx = gh.WithOrgID(ctx, 42)
		if _, e := s.EnableRecordEfficiency(ctx, sliceOld); e != nil {
			t.Fatal(e)
		}
		if mode == "trim-deferred" {
			if _, err := s.DB().Exec(`create trigger defer_fixture_empty_debt before delete on analytics_collection_state when old.name glob 'org_watch_debt_v1:*' and old.value='' begin select raise(fail,'fixture trim deferred');end`); err != nil {
				t.Fatal(err)
			}
		}
		repo := sliceRepo
		now := time.Now().UTC()
		f := witnessFixture{&sliceFixture{t: t}}
		var requestID atomic.Int32
		var sibling *gh.Client
		type graphPriceFixture struct{}
		var inject sync.Once
		entered := make(chan struct{})
		priceDone := make(chan error, 1)

		startSibling := func(bound context.Context) {
			inject.Do(func() {
				go func() {
					holder, stop := context.WithTimeout(gh.WithPrimaryHTTPActivity(context.WithValue(ctx, graphPriceFixture{}, true), gh.NewOrgHistoryActivity()), 4*time.Second)
					defer stop()
					_, _, e := sibling.AnalyticsRateLimit(holder)
					priceDone <- e
				}()
				select {
				case <-entered:
				case <-bound.Done():
				}
			})
		}
		triggerAction = func() { startSibling(ctx) }
		wire := orgCredentialTransport(func(req *http.Request) (*http.Response, error) {
			if (mode == "sibling-cost" || mode == "sibling-shadow-change") && req.URL.Path == "/repos/example/project" {
				startSibling(req.Context())
			}
			if strings.HasPrefix(mode, "sibling-") && req.URL.Path == "/graphql" && req.Context().Value(graphPriceFixture{}) == true {
				close(entered)
				for coord.Metrics()["awaited_inflight_graph_price"] == 0 {
					select {
					case <-req.Context().Done():
						return nil, req.Context().Err()
					case <-time.After(time.Millisecond):
					}
				}
				if mode == "sibling-shadow-change" {
					if err := s.SetAnalyticsState(ctx, orgFixedShadowKey(repo.ID), `{"Mode":"closed"}`); err != nil {
						return nil, err
					}
				}
			}
			if (mode == "repeated-final" || mode == "mixed-final") && req.URL.Path == "/repos/example/project" && len(f.history) > 0 {
				preempted = true
				cause := errors.Join(context.Canceled, gh.ErrFiniteProviderYield)
				if mode == "mixed-final" {
					cause = errors.Join(cause, errors.New("independent provider failure"))
				}
				return nil, cause
			}
			if (mode == "preempt-final" || mode == "preempt-then-change") && req.URL.Path == "/repos/example/project" && len(f.history) > 0 && !preempted {
				preempted = true
				return nil, errors.Join(context.Canceled, gh.ErrFiniteProviderYield)
			}
			if req.URL.Path == "/graphql" {
				b, e := io.ReadAll(req.Body)
				if e != nil {
					return nil, e
				}
				req.Body = io.NopCloser(bytes.NewReader(b))
				var x struct{ Query string }
				json.Unmarshal(b, &x)
				if mode == "ready-after-window" && strings.Contains(x.Query, "n0: issueOrPullRequest(number:") {
					occupy.Do(func() {
						w.finite.primary.Lock()
						time.AfterFunc(time.Until(acquireUntil)+200*time.Millisecond, w.finite.primary.Unlock)
					})
				}
				if strings.Contains(x.Query, "n0:issueOrPullRequest(number:") {
					versions++
					if mode == "preempt-version" && !preempted {
						preempted = true
						return nil, errors.Join(context.Canceled, gh.ErrFiniteProviderYield)
					}

					root := sliceRepoGraph()
					root["owner"] = map[string]any{"__typename": "Organization", "login": "example", "databaseId": 42}
					updated := sliceOld
					if change && (mode != "preempt-then-change" || preempted) {
						updated = now.Format(time.RFC3339Nano)
					}
					root["n0"] = map[string]any{"id": "I_1", "number": 1, "__typename": "Issue", "updatedAt": updated, "repository": sliceRepoGraph()}
					raw, _ := json.Marshal(map[string]any{"data": map[string]any{"repository": root, "rateLimit": map[string]any{"cost": 1, "remaining": 19000, "limit": 20000, "resetAt": "2099-01-01T00:00:00Z"}}})
					return &http.Response{Request: req, StatusCode: 200, Header: http.Header{}, Body: io.NopCloser(bytes.NewReader(raw))}, nil
				}
			}
			response, e := f.RoundTrip(req)
			if e == nil {
				response.Header.Set("Date", time.Now().UTC().Format(http.TimeFormat))
				response.Header.Set("X-GitHub-Request-Id", fmt.Sprintf("AAAA:B:0:0:%X", requestID.Add(1)))
			}
			return response, e
		})
		opts := gh.Options{TokenProvider: func(context.Context) (string, error) { return "ghs_fixture", nil }, HTTPClient: &http.Client{Transport: wire}}
		sibling = gh.New(opts)
		dedicated := gh.New(opts).OrgExpansionClient()
		w = &orgWatch{org: "example", orgID: 42, finite: &finiteHistory{provider: coord}, expansion: gh.New(opts).OrgExpansionClient()}
		w.set(orgPublicSnapshot{OrgLogin: "example", OrgID: "42", Generation: "1", Complete: true, Observed: now.Format(time.RFC3339Nano), Expires: now.Add(4 * time.Minute).Format(time.RFC3339Nano), Repositories: []orgGrant{{binding(repo), "public", "public_org"}}})
		p := orgNewSlice(repo, sliceOld)
		p.Lanes[0] = orgSliceLane{Pending: []int{1}, Total: 1, End: true}
		if mode == "mixed-exclusion" {
			p.Lanes[0].Pending = []int{1, 2}
			p.Lanes[0].Total = 2
			if _, err := s.DB().Exec("insert into thread_exclusions values(?,2,'issue',0,'x','now','owner_requested','fixture')", repo.FullName); err != nil {
				t.Fatal(err)
			}
		}
		if mode == "fixed-catchup" {
			p.Through = sliceOld
			p.Scanned = sliceOld
			if err := s.WithTx(ctx, func(tx *store.Store) error { return p.openFixed(ctx, tx, now, "provider_count_mismatch") }); err != nil {
				t.Fatal(err)
			}
			p, _ = fixedCheck(t, s)
			p.Fixed.Phase = "catchup"
			p.Fixed.ReplayFrom = sliceOld
			p.Lanes[0] = orgSliceLane{Pending: []int{1}, Total: 1, End: true}
			p.Through = sliceOld
			p.Scanned = sliceOld
		}

		if e := s.WithTx(ctx, func(tx *store.Store) error { return p.save(ctx, tx) }); e != nil {
			t.Fatal(e)
		}
		if mode == "sibling-final-check" {
			query := fmt.Sprintf("create trigger fixture_mid_reservation_cost after update of value on analytics_collection_state when new.name='%s' begin select %s();end", orgSliceKey(repo), triggerName)
			if _, err := s.DB().Exec(query); err != nil {
				t.Fatal(err)
			}
		}
		before, _ := orgSchedulerState(ctx, s, repo)
		bounded, stop := context.WithTimeout(ctx, 23*time.Second)
		pick := finitePick{repo: repo, checkpoint: before, lane: 0, remaining: 1}
		phase := &finitePhase{}
		bounded = context.WithValue(bounded, finitePhaseKey{}, phase)
		var applied int
		var e error
		if mode == "ready-after-window" {
			acquireUntil = time.Now().Add(5 * time.Second)
			applied, e = New().finiteTurnBefore(bounded, s, w, dedicated, pick, acquireUntil)
			if e != nil || !phase.SettledAfterAcquisition || phase.SettlementMS < 4000 || phase.Confirmations < 1 {
				t.Fatal("genuine prepared result lost across local acquisition cutoff", applied, *phase, e)
			}
		} else {
			applied, e = New().finiteTurn(bounded, s, w, dedicated, pick)
		}
		stop()
		if mode == "sibling-shadow-change" {
			if priceErr := <-priceDone; priceErr != nil || !errors.Is(e, errFiniteReservationChanged) || applied != 0 || phase.PriceWaits < 1 || f.confirmations != 1 || sliceCount(t, s, "select count(*)from threads") != 0 {
				t.Fatal("changed shadow was adopted after price wait", priceErr, e, applied, *phase, f.confirmations)
			}
			original, _ := orgSchedulerState(ctx, s, repo)
			if original != before {
				t.Fatal("failed price-wait reservation detached a source parent")
			}
			continue
		}
		if mode == "sibling-cost" || mode == "sibling-final-check" {
			if priceErr := <-priceDone; priceErr != nil || e != nil || applied != 1 || phase.PriceWaits < 1 || f.confirmations != 2 {
				t.Fatal("same initial confirmation did not resume funded source work", priceErr, e, applied, *phase, f.confirmations)
			}
		}
		if mode == "repeated-final" || mode == "mixed-final" {
			want := 3
			if mode == "mixed-final" {
				want = 1
			}
			if !preempted || versions != want || e == nil || applied != 0 || sliceCount(t, s, "select count(*)from threads") != 0 || w.finite.hasReservation(repo.ID) {
				t.Fatal("bounded foreground retry or independent failure", mode, versions, applied, e)
			}
			continue
		}
		if mode == "preempt-version" {
			if !preempted || versions != 1 || e == nil || applied != 0 || sliceCount(t, s, "select count(*)from threads") != 0 || w.finite.hasReservation(repo.ID) {
				t.Fatal("unmeasured GraphQL dispatch reused an old permit", preempted, versions, applied, e)
			}
			continue
		}
		if strings.HasPrefix(mode, "preempt") && (!preempted || versions != 2 || len(f.history) != 1) {
			t.Fatal("final confirmation retry must preserve fetched content and reacquire versions", mode, preempted, versions, f.history, e)
		}
		if change {
			if e == nil || applied != 0 || sliceCount(t, s, "select count(*) from threads") != 0 {
				t.Fatal("version change applied a stale payload", applied, e)
			}
		} else if e != nil || applied != 1 || sliceCount(t, s, "select count(*) from threads") != 1 {
			t.Fatal("ordinary finite source path failed", applied, e)
		}
		if mode == "trim-deferred" && sliceCount(t, s, "select count(*)from analytics_collection_state where name glob 'org_watch_debt_v1:*' and value=''") != 1 {
			t.Fatal("optional trim fixture did not retain its inert marker")
		}
		after, _ := orgSchedulerState(ctx, s, repo)
		var saved orgSliceState
		json.Unmarshal([]byte(after), &saved)
		if mode == "fixed-catchup" {
			raw, e := fixedShadowState(ctx, s, repo)
			if e != nil || raw == "" {
				t.Fatal("operative source checkpoint disappeared", e)
			}
			var operative orgSliceState
			json.Unmarshal([]byte(raw), &operative)
			if saved.Through != "" || operative.Through != sliceOld || operative.Scanned != sliceOld {
				t.Fatal("used scheduling view as the operative checkpoint", saved.Through, operative.Through, operative.Scanned)
			}
		}
		if change && saved.Lanes[0].Owed != 1 || !change && saved.Lanes[0].Owed != 0 || w.finite.hasReservation(repo.ID) {
			t.Fatal("source debt or busy ownership wrong", saved.Lanes, w.finite.hasReservation(repo.ID))
		}
	}
}

func TestFiniteSourceWriterYieldsToDuePrimary(t *testing.T) {
	f := &finiteHistory{}
	called := false
	op := func(context.Context) error { called = true; return nil }
	f.nextPrimary.Store(time.Now().Add(time.Second).UnixNano())
	if e := f.writer(t.Context(), op); e != errFiniteSlotBusy || called {
		t.Fatal("reservation could delay due primary", e)
	}
	f.nextPrimary.Store(time.Now().Add(time.Minute).UnixNano())
	f.primary.Lock()
	if e := f.writer(t.Context(), op); e != errFiniteSlotBusy || called {
		t.Fatal("finite writer passed primary", e)
	}
	f.primary.Unlock()
	if e := f.writer(t.Context(), func(ctx context.Context) error {
		at, ok := ctx.Deadline()
		if !ok || time.Until(at) > 4*time.Second {
			t.Fatal("uncapped source writer", at)
		}
		return nil
	}); e != nil {
		t.Fatal(e)
	}
}
func TestFiniteSourceRejectsChangedCheckpointWithinReservation(t *testing.T) {
	s := sliceArchive(t, filepath.Join(t.TempDir(), "source.db"))
	defer s.Close()
	ctx := t.Context()
	p := orgNewSlice(sliceRepo, sliceOld)
	p.Lanes[0] = orgSliceLane{Pending: []int{1}, Total: 1}
	if e := s.WithTx(ctx, func(tx *store.Store) error { return p.save(ctx, tx) }); e != nil {
		t.Fatal(e)
	}
	ctx, stop := context.WithTimeout(ctx, 20*time.Second)
	defer stop()
	ctx = context.WithValue(ctx, finiteCheckpointKey{}, finiteExpectedCheckpoint{compat: "superseded"})
	if _, _, e := p.reserve(ctx, s, 0, 0, 0, time.Now()); e != errFiniteReservationChanged {
		t.Fatal("superseded reservation accepted", e)
	}
	raw, e := orgSchedulerState(ctx, s, sliceRepo)
	var got orgSliceState
	json.Unmarshal([]byte(raw), &got)
	if e != nil || got.Lanes[0].Owed != 0 || len(got.Lanes[0].Pending) != 1 {
		t.Fatal("failed reservation mutated source", e, got.Lanes[0])
	}
}
func TestFiniteGrantContinuityAllowsPositiveRenewalAndRejectsWithdrawalAndGaps(t *testing.T) {
	repo := sliceRepo
	other := gh.OrgRepository{ID: 88, NodeID: "R88", FullName: "example/other"}
	w := &orgWatch{org: "example", orgID: 42, finite: &finiteHistory{desc: finiteDescriptor{Repositories: []gh.OrgRepository{repo, other}}}}
	now := time.Now().UTC()
	snapshot := func(g string, rs ...gh.OrgRepository) orgPublicSnapshot {
		s := orgPublicSnapshot{Generation: g, OrgID: "42", OrgLogin: "example", Complete: true, Observed: now.Add(-time.Second).Format(time.RFC3339Nano), Expires: now.Add(time.Minute).Format(time.RFC3339Nano)}
		for _, r := range rs {
			s.Repositories = append(s.Repositories, orgGrant{binding(r), "public", "public_org"})
		}
		return s
	}
	w.set(snapshot("1", repo, other))
	first, ok := w.finiteEpoch(repo)
	if !ok {
		t.Fatal("missing positive grant")
	}
	otherFirst, _ := w.finiteEpoch(other)
	w.set(snapshot("2", repo))
	next, ok := w.finiteEpoch(repo)
	if !ok || next != first {
		t.Fatal("unrelated withdrawal invalidated target")
	}
	w.set(snapshot("3", repo, other))
	if n, ok := w.finiteEpoch(other); !ok || n == otherFirst {
		t.Fatal("withdrawal and regrant reused earlier data")
	}
	called := false
	if e := w.commitFiniteEpoch(t.Context(), repo, first, func(context.Context) error { called = true; return nil }); e != nil || !called {
		t.Fatal("verified continuous grant not allowed", e)
	}
	w.mu.Lock()
	w.current.Expires = now.Add(-time.Second).Format(time.RFC3339Nano)
	w.mu.Unlock()
	w.set(snapshot("4", repo, other))
	if e := w.commitFiniteEpoch(t.Context(), repo, first, func(context.Context) error { return nil }); e != errFiniteReservationChanged {
		t.Fatal("expired authority gap reused prior data", e)
	}
	preJump, _ := w.finiteEpoch(repo)
	w.set(snapshot("6", repo, other))
	if got, _ := w.finiteEpoch(repo); got == preJump {
		t.Fatal("unseen intermediary scope was admitted")
	}
	denied := context.WithValue(t.Context(), finiteWithdrawalKey{}, finiteWithdrawal{repo, preJump})
	if e := w.revoke(denied, nil, repo, errors.New("old denial")); e != nil || !finiteMember(w.current, repo) {
		t.Fatal("old worker re-withdrew a new epoch", e)
	}
	replacement := snapshot("7", repo)
	replacement.OrgID = "99"
	w.set(replacement)
	if _, ok = w.finiteEpoch(repo); ok {
		t.Fatal("replacement org allowed")
	}
}
func TestFiniteFailurePersistsActualProviderDeadlineAfterStop(t *testing.T) {
	s := sliceArchive(t, filepath.Join(t.TempDir(), "source.db"))
	defer s.Close()
	ctx, stop := context.WithCancel(t.Context())
	stop()
	w := &orgWatch{org: "fixture", finite: &finiteHistory{}}
	e := &gh.RequestError{Status: 429, Headers: http.Header{"Retry-After": []string{"31"}}}
	now := time.Now()
	if err := w.finishFiniteFailure(ctx, s, finiteResult{err: e, pick: finitePick{repo: sliceRepo}}); err != nil {
		t.Fatal(err)
	}
	until, err := orgNotBefore(t.Context(), s, "org_watch_expansion_not_before_v1:fixture")
	if err != nil || until.Before(now.Add(30*time.Second)) {
		t.Fatal("interrupted worker lost actual provider cooldown", until, err)
	}
}
