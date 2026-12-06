package cli

import (
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	gh "github.com/openclaw/gitcrawl/internal/github"
	"github.com/openclaw/gitcrawl/internal/store"
	"net/http"
	"path/filepath"
	"testing"
	"time"
)

func TestOrgHistoryMaintainedDebtUsesOrdinaryRetryAndPreservesFutureDebt(t *testing.T) {
	for _, mode := range []string{"due", "paced", "future", "changed", "cleared", "shadow", "pending-peer", "unverified", "unproved-through", "mismatched-prior", "moved-in-reservation", "paired", "malformed-lanes"} {
		t.Run(mode, func(t *testing.T) {
			s := sliceArchive(t, filepath.Join(t.TempDir(), "source.db"))
			defer s.Close()
			r := sliceRepo
			now := time.Now().UTC()
			ctx := gh.WithOrgID(context.WithValue(t.Context(), orgRecentMaintenanceKey{}, true), 42)
			if mode == "paired" {
				ctx = context.WithValue(ctx, orgOnlyPendingLane{}, true)
			}
			must := func(e error) {
				t.Helper()
				if e != nil {
					t.Fatal(e)
				}
			}
			p := orgNewSlice(r, now.Add(-24*time.Hour).Format(time.RFC3339Nano))
			p.Through = now.Add(-8 * time.Hour).Format(time.RFC3339Nano)
			p.Started = now.Add(-time.Hour).Format(time.RFC3339Nano)
			p.Scanned = now.Add(-2 * time.Hour).Format(time.RFC3339Nano)
			p.PriorVerified = &orgVerifiedHistoryPredecessor{p.Generation, p.Through}
			p.Next = 0
			p.Lanes = [2]orgSliceLane{{Total: 6, Members: 6, Done: true, End: true}, {Total: 1, Owed: 1}}
			if mode == "unproved-through" {
				p.PriorVerified = nil
			}
			if mode == "mismatched-prior" {
				p.PriorVerified = &orgVerifiedHistoryPredecessor{Generation: p.Generation, Through: now.Format(time.RFC3339Nano)}
			}
			if mode == "unverified" {
				p.Through = ""
				p.PriorVerified = nil
			}
			if mode == "pending-peer" {
				p.Lanes[1].Pending = []int{9}
			}
			must(s.WithTx(ctx, func(tx *store.Store) error { return p.save(ctx, tx) }))
			key := p.debtPrefix(1) + "8"
			due := now.Add(-6 * time.Hour)
			if mode == "future" {
				due = now.Add(time.Hour)
			}
			value := fmt.Sprintf("%020d:1", due.Unix())
			must(s.SetAnalyticsState(ctx, key, value))
			if mode == "malformed-lanes" {
				b, _ := json.Marshal(p)
				var broken map[string]json.RawMessage
				_ = json.Unmarshal(b, &broken)
				broken["lanes"] = json.RawMessage(`[null,{"total":1,"members":0,"owed":1}]`)
				b, _ = json.Marshal(broken)
				must(s.SetAnalyticsState(ctx, orgSliceKey(r), string(b)))
			}
			mix, e := planOrgHistoryMix(ctx, s, "ordinary-rotation", []gh.OrgRepository{r}, 0)
			must(e)
			if mode == "future" || mode == "pending-peer" || mode == "unverified" || mode == "unproved-through" || mode == "mismatched-prior" || mode == "paired" || mode == "malformed-lanes" {
				if mix != nil && mix.dueRepairs[r.ID] != nil {
					t.Fatal("ineligible debt promoted", mode)
				}
				return
			}
			if mix == nil || mix.shortRefresh != r.ID || mix.dueRepairs[r.ID] == nil || mix.dueRepairs[r.ID].number != 8 {
				t.Fatal("ordinary maintenance never selected the drained due obligation")
			}
			hint := &orgHistoryAttempt{maintenanceDebt: mix.dueRepairs[r.ID], shortRefresh: true}
			if mode == "changed" {
				must(s.SetAnalyticsState(ctx, key, fmt.Sprintf("%020d:2", now.Add(time.Hour).Unix())))
			}
			if mode == "cleared" {
				must(s.SetAnalyticsState(ctx, key, ""))
			}
			if mode == "shadow" {
				must(s.SetAnalyticsState(ctx, orgFixedShadowKey(r.ID), `{"mode":"retired"}`))
			}
			fixture := witnessFixture{&sliceFixture{t: t}}
			wire := orgCredentialTransport(func(req *http.Request) (*http.Response, error) {
				if mode == "moved-in-reservation" && req.URL.Path == "/repos/example/project" && fixture.confirmations == 0 {
					must(s.SetAnalyticsState(ctx, key, fmt.Sprintf("%020d:2", now.Add(time.Hour).Unix())))
				}
				return fixture.RoundTrip(req)
			})
			c := gh.New(gh.Options{HTTPClient: &http.Client{Transport: wire}, TokenProvider: func(context.Context) (string, error) { return "ghs_fixture", nil }}).OrgExpansionClient()
			ctx = context.WithValue(ctx, orgHistoryBatchKey{}, hint)
			bound, stop := context.WithTimeout(ctx, 18*time.Second)
			defer stop()
			watch := &orgWatch{org: "example", orgID: 42, expansion: c}
			watch.set(orgPublicSnapshot{OrgLogin: "example", OrgID: "42", Generation: "1", Complete: true, Observed: now.Format(time.RFC3339Nano), Expires: now.Add(time.Minute).Format(time.RFC3339Nano), Repositories: []orgGrant{{binding(r), "public", "public_org"}}})
			if mode == "shadow" || mode == "changed" || mode == "cleared" || mode == "moved-in-reservation" {
				must(New().orgSelectedTurn(bound, bound, s, watch, r))
				raw, err := s.AnalyticsState(ctx, key)
				must(err)
				if len(fixture.history) != 0 || (mode != "moved-in-reservation" && fixture.confirmations != 0) || (mode == "moved-in-reservation" && fixture.confirmations != 1) || (mode != "shadow" && raw == value) {
					t.Fatal("stale priority work performed a source operation or overwrote a moved reservation", mode, raw, fixture.confirmations, fixture.history)
				}
				if mode == "shadow" {
					v, err := s.AnalyticsState(ctx, orgFixedShadowKey(r.ID))
					must(err)
					if v != `{"mode":"retired"}` {
						t.Fatal("stale turn reconciled an unrelated shadow", v)
					}
				}
				return
			}
			if mode == "paced" {
				other := gh.OrgRepository{ID: r.ID + 1, NodeID: "R_other", FullName: "example/other"}
				peer := orgNewSlice(other, p.Generation)
				peer.Through = p.Through
				peer.Started = ""
				must(s.WithTx(ctx, func(tx *store.Store) error { return peer.save(ctx, tx) }))
				const rotation = "fixture-existing-rotation"
				must(s.SetAnalyticsState(ctx, rotation, fmt.Sprint(r.ID)))
				w := &orgWatch{org: "example", orgID: 42, expansion: c}
				w.set(orgPublicSnapshot{OrgLogin: "example", OrgID: "42", Generation: "1", Complete: true, Observed: now.Format(time.RFC3339Nano), Expires: now.Add(time.Minute).Format(time.RFC3339Nano), Repositories: []orgGrant{{binding(r), "public", "public_org"}, {binding(other), "public", "public_org"}}})
				app := New()
				app.Stderr = &bytes.Buffer{}
				pace := orgPace{start: time.Now(), due: time.Now().Add(time.Minute), remainingTurns: 1, headroom: func(t time.Time) (int, int, bool, gh.OrgHeadroomDecision) {
					return 500, 500, true, gh.OrgHeadroomDecision{ValidUntil: t.Add(time.Minute)}
				}}
				stats, err := pace.turns(bound, s, rotation, []gh.OrgRepository{r, other}, func(step context.Context, candidate gh.OrgRepository) error {
					if candidate != r {
						t.Fatal("ordinary rotation ignored dated retry", candidate)
					}
					return app.orgSelectedTurn(bound, step, s, w, candidate)
				})
				must(err)
				if !bytes.Contains(app.Stderr.(*bytes.Buffer).Bytes(), []byte("native_due_history_retry")) {
					t.Fatal("missing native acknowledgement trace")
				}
				if stats.turns != 1 || stats.applied != 1 {
					t.Fatal("unexpected ordinary scheduling", stats)
				}
			} else {
				must(New().orgSliceAt(bound, s, c, r, now))
			}
			raw, e := s.AnalyticsState(ctx, key)
			must(e)
			if raw != "" || len(fixture.history) != 1 || fixture.history[0] != 8 || sliceCount(t, s, "select count(*) from threads where kind='pull_request' and number=8") != 1 {
				t.Fatal("normal native full retry/acknowledgment failed", raw, fixture.history)
			}
			var after orgSliceState
			saved, e := s.AnalyticsState(ctx, orgSliceKey(r))
			must(e)
			must(json.Unmarshal([]byte(saved), &after))
			if after.Lanes[1].Owed != 0 || after.Lanes[1].Members != 1 {
				t.Fatal(after)
			}
			witness, e := s.AnalyticsState(ctx, fmt.Sprintf("org_history_payload_witness_v1:%d:pull_request:8", r.ID))
			must(e)
			if witness == "" {
				t.Fatal("native full payload witness missing")
			}
		})
	}
}

func TestOrgHistoryMaintainedDebtLeavesOrdinaryRotationAndBadNeighborsAlone(t *testing.T) {
	s := sliceArchive(t, filepath.Join(t.TempDir(), "rotation.db"))
	defer s.Close()
	ctx := gh.WithOrgID(context.WithValue(t.Context(), orgRecentMaintenanceKey{}, true), 42)
	now := time.Now().UTC()
	must := func(e error) {
		t.Helper()
		if e != nil {
			t.Fatal(e)
		}
	}
	repos := []gh.OrgRepository{sliceRepo, {ID: sliceRepo.ID + 1, NodeID: "R_bad", FullName: "example/other"}}
	for i, r := range repos {
		p := orgNewSlice(r, now.Add(-10*time.Hour).Format(time.RFC3339Nano))
		p.Through = now.Add(-3 * time.Hour).Format(time.RFC3339Nano)
		p.PriorVerified = &orgVerifiedHistoryPredecessor{p.Generation, p.Through}
		p.Lanes[1] = orgSliceLane{Total: 1, Owed: 1}
		must(s.WithTx(ctx, func(tx *store.Store) error { return p.save(ctx, tx) }))
		v := fmt.Sprintf("%020d:1", now.Add(-time.Hour).Unix())
		if i == 1 {
			v = fmt.Sprintf("%020d:bad", now.Add(-time.Hour).Unix())
		}
		must(s.SetAnalyticsState(ctx, p.debtPrefix(1)+"8", v))
	}
	const key = "mature-debt-rotation"
	plan, e := planOrgHistoryMix(ctx, s, key, repos, 0)
	must(e)
	if plan == nil || plan.shortRefresh != sliceRepo.ID || plan.dueRepairs[repos[1].ID] != nil {
		t.Fatal("malformed neighbor suppressed or joined a real due repair", plan)
	}
	raw, _ := json.Marshal(orgHistoryMixCursor{LastWasRefresh: true})
	must(s.SetAnalyticsState(ctx, key+":mix_v1", string(raw)))
	pace := orgPace{start: time.Now(), due: time.Now().Add(time.Minute), remainingTurns: 1, headroom: func(t time.Time) (int, int, bool, gh.OrgHeadroomDecision) {
		return 500, 500, true, gh.OrgHeadroomDecision{ValidUntil: t.Add(time.Minute)}
	}}
	calls := 0
	stats, e := pace.turns(ctx, s, key, repos, func(step context.Context, r gh.OrgRepository) error {
		calls++
		h, _ := step.Value(orgHistoryBatchKey{}).(*orgHistoryAttempt)
		if r != sliceRepo || h == nil || h.maintenanceDebt != nil || h.shortRefresh {
			t.Fatal("unpromoted ordinary turn lost normal lane order", r, h)
		}
		return nil
	})
	must(e)
	if calls != 1 || stats.turns != 1 {
		t.Fatal(calls, stats)
	}
}

func TestOrgHistoryMaintainedDebtUsesCanonicalRowsAndLeavesActiveShadowToOwner(t *testing.T) {
	for _, mode := range []string{"odd-attempt", "odd-number", "plus-number", "odd-time", "active-shadow", "unknown-shadow", "malformed-shadow", "closed-shadow", "suspended-shadow"} {
		t.Run(mode, func(t *testing.T) {
			ctx := t.Context()
			store := sliceArchive(t, filepath.Join(t.TempDir(), "fixture.db"))
			defer store.Close()
			r := sliceRepo
			now := time.Now().UTC()
			p := orgNewSlice(r, now.Add(-10*time.Hour).Format(time.RFC3339Nano))
			p.Through = now.Add(-6 * time.Hour).Format(time.RFC3339Nano)
			p.PriorVerified = &orgVerifiedHistoryPredecessor{Generation: p.Generation, Through: p.Through}
			p.Lanes = [2]orgSliceLane{{Total: 1, Owed: 1}, {Total: 1, Owed: 1}}
			p.Next = 0
			encoded, e := json.Marshal(p)
			if e != nil {
				t.Fatal(e)
			}
			if e = store.SetAnalyticsState(ctx, orgSliceKey(r), string(encoded)); e != nil {
				t.Fatal(e)
			}
			due := fmt.Sprintf("%020d:1", now.Add(-time.Hour).Unix())
			key := p.debtPrefix(0) + "8"
			bad := due
			switch mode {
			case "odd-attempt":
				bad = due[:len(due)-1] + "01"
			case "odd-number":
				key = p.debtPrefix(0) + "0008"
			case "plus-number":
				key = p.debtPrefix(0) + "+8"
			case "odd-time":
				bad = "0000000000000000001:1"
			}
			if e = store.SetAnalyticsState(ctx, key, bad); e != nil {
				t.Fatal(e)
			}
			if e = store.SetAnalyticsState(ctx, p.debtPrefix(1)+"9", due); e != nil {
				t.Fatal(e)
			}
			var shadow string
			switch mode {
			case "active-shadow":
				shadow = `{"Mode":"active","CompatHash":"predecessor"}`
			case "unknown-shadow":
				shadow = `{"Mode":"alien"}`
			case "malformed-shadow":
				shadow = "{"
			case "closed-shadow":
				shadow = `{"Mode":"closed"}`
			case "suspended-shadow":
				shadow = `{"Mode":"suspended"}`
			}
			if shadow != "" {
				if e = store.SetAnalyticsState(ctx, orgFixedShadowKey(r.ID), shadow); e != nil {
					t.Fatal(e)
				}
			}
			hint, e := selectMaintainedDebt(ctx, store, r, string(encoded), now)
			if e != nil {
				t.Fatal(e)
			}
			switch mode {
			case "active-shadow", "unknown-shadow", "malformed-shadow":
				if hint != nil {
					t.Fatal("nonordinary shadow promoted", hint)
				}
			case "closed-shadow", "suspended-shadow":
				if hint == nil || hint.lane != 0 || hint.number != 8 {
					t.Fatal("inactive shadow hid ordinary debt", hint)
				}
			default:
				if hint == nil || hint.lane != 1 || hint.number != 9 || hint.key != p.debtPrefix(1)+"9" {
					t.Fatal("malformed first lane suppressed or displaced the eligible second lane", hint)
				}
			}
		})
	}
}
