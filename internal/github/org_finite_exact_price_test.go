package github

import (
	"context"
	"crypto/sha256"
	"encoding/json"
	"fmt"
	"net/http"
	"strconv"
	"testing"
	"time"
)

func exactGraphFixtureRequest(ctx context.Context, token string) *http.Request {
	req, _ := http.NewRequestWithContext(ctx, http.MethodPost, "https://api.github.com/graphql", nil)
	req.Header.Set("Authorization", "Bearer "+token)
	return req
}
func exactGraphFixtureOpening(t *testing.T, ctx context.Context, o *OrgFiniteProvider, remaining int, reset time.Time, valid bool) {
	t.Helper()
	req := exactGraphFixtureRequest(ctx, "fixture")
	opening, e := chargeFiniteProvider(req, "fixture", "graphql", 1)
	if e != nil {
		t.Fatal(e)
	}
	head := http.Header{}
	head.Set("Date", time.Now().UTC().Format(http.TimeFormat))
	head.Set("X-GitHub-Request-ID", "CABA:1:2:3:AB")
	head.Set("X-RateLimit-Resource", "graphql")
	head.Set("X-RateLimit-Limit", "20000")
	head.Set("X-RateLimit-Remaining", strconv.Itoa(remaining))
	head.Set("X-RateLimit-Reset", strconv.FormatInt(reset.Unix(), 10))
	if !valid {
		head.Set("X-RateLimit-Resource", "core")
	}
	raw, _ := json.Marshal(map[string]any{"rateLimit": map[string]any{"cost": 1, "limit": 20000, "remaining": remaining, "resetAt": reset}})
	settleFiniteGraph(&http.Response{Request: opening, StatusCode: 200, Header: head}, raw)
}
func TestFiniteExactGraphPriceReleasesOnlyItsOwnAuthenticatedDebit(t *testing.T) {
	for _, mode := range []string{"matched", "intervening-lower", "changed-reset", "wrong-header", "cached", "replay", "above-estimate", "unknown-at-dispatch", "missing-cost", "foreign-sibling", "overlapping-unanswered", "expired", "duplicate-settlement", "missing-id", "missing-date", "old-date", "wrong-token", "wrong-origin", "ambiguous-resource", "saturated-sibling", "null-returned-remaining"} {
		t.Run(mode, func(t *testing.T) {
			ctx, o := WithOrgFiniteProvider(t.Context(), nil)
			scope := sha256.Sum256([]byte("fixture"))
			key := finiteBalanceKey{scope, "graphql"}
			now := time.Now().UTC().Truncate(time.Second)
			reset := now.Add(time.Hour)
			exactGraphFixtureOpening(t, ctx, o, 17502, reset, mode != "unknown-at-dispatch")
			req := exactGraphFixtureRequest(context.WithValue(ctx, graphQLRequestEstimateKey{}, 16), "fixture")
			charged, e := chargeFiniteProvider(req, "fixture", "graphql", 1)
			if e != nil {
				t.Fatal(e)
			}
			if o.lower[key].Remaining != 17486 {
				t.Fatal("missing original 16-point reservation", o.lower[key])
			}
			cost, remaining := 7, 17495
			retReset := reset
			switch mode {
			case "intervening-lower":
				o.mu.Lock()
				o.observeLower(scope, RateLimitSnapshot{Resource: "graphql", Limit: 20000, Remaining: 17482, ResetAt: reset}, now)
				o.mu.Unlock()
			case "changed-reset":
				retReset = reset.Add(22 * time.Second)
			case "above-estimate":
				cost = 20
				remaining = 17482
			case "foreign-sibling":
				other, e := chargeFiniteProvider(req, "other", "graphql", 1)
				if e != nil {
					t.Fatal(e)
				}
				if other == nil {
					t.Fatal("no other scope")
				}
			case "overlapping-unanswered":
				if _, e := chargeFiniteProvider(req, "fixture", "graphql", 1); e != nil {
					t.Fatal(e)
				}
			case "saturated-sibling":
				nested := exactGraphFixtureRequest(context.WithValue(ctx, graphQLRequestEstimateKey{}, 18000), "fixture")
				if _, e := chargeFiniteProvider(nested, "fixture", "graphql", 1); e != nil {
					t.Fatal(e)
				}
			case "expired":
				x := charged.Context().Value(finiteSpendKey{}).(*finiteSpend)
				x.lowerReset = now.Add(-time.Second)
			}
			head := http.Header{}
			head.Set("Date", charged.Context().Value(finiteSpendKey{}).(*finiteSpend).at.UTC().Format(http.TimeFormat))
			head.Set("X-GitHub-Request-Id", "AABC:1:2:3:400")
			head.Set("X-RateLimit-Resource", "graphql")
			head.Set("X-RateLimit-Limit", "20000")
			head.Set("X-RateLimit-Remaining", strconv.Itoa(remaining))
			head.Set("X-RateLimit-Reset", strconv.FormatInt(retReset.Unix(), 10))
			if mode == "wrong-header" {
				head.Set("X-RateLimit-Remaining", "17497")
			}
			if mode == "cached" {
				head.Set("Age", "30")
			}
			switch mode {
			case "missing-id":
				head.Del("X-GitHub-Request-ID")
			case "missing-date":
				head.Del("Date")
			case "old-date":
				head.Set("Date", now.Add(-90*time.Second).Format(http.TimeFormat))
			case "wrong-token":
				charged.Header.Set("Authorization", "Bearer other")
			case "wrong-origin":
				u := *charged.URL
				u.Host = "other.example"
				charged.URL = &u
			case "ambiguous-resource":
				head.Add("X-RateLimit-Resource", "graphql")
			}
			resp := &http.Response{Request: charged, StatusCode: 200, Header: head}
			if mode == "replay" {
				o.mu.Lock()
				o.seal(resp, scope, RateLimitSnapshot{Resource: "graphql", Limit: 20000, Remaining: 17486, ResetAt: reset})
				o.mu.Unlock()
			}
			fields := map[string]any{"remaining": remaining, "limit": 20000, "cost": cost, "resetAt": retReset}
			if mode == "missing-cost" {
				delete(fields, "cost")
			}
			if mode == "null-returned-remaining" {
				fields["remaining"] = nil
				head.Set("X-RateLimit-Remaining", "0")
			}
			data, _ := json.Marshal(map[string]any{"rateLimit": fields})
			settleFiniteGraph(resp, data)
			if mode == "duplicate-settlement" {
				settleFiniteGraph(resp, data)
			}
			expect := 17486
			switch mode {
			case "matched", "duplicate-settlement", "foreign-sibling":
				expect = 17495
			case "overlapping-unanswered":
				expect = 17479
			case "saturated-sibling", "null-returned-remaining":
				expect = 0
			case "intervening-lower", "above-estimate":
				expect = 17482
			}
			if n := o.lower[key].Remaining; n != expect {
				t.Fatalf("guard remaining %d, want %d for %s; returned cost %d", n, expect, mode, cost)
			}
			if mode == "matched" || mode == "duplicate-settlement" {
				p := &finitePermit{scope: scope, from: now.Add(-time.Second), until: reset, graph: 7502, core: 10000}
				ledger := o.graphAccountingLocked(p, time.Now())
				if ledger == nil || ledger.LastRelease == nil || ledger.LastRelease.Estimate != 16 || ledger.LastRelease.ActualCost != 7 || ledger.LastRelease.Returned != 9 || ledger.LastRelease.LowerBefore+ledger.LastRelease.Returned != ledger.LastRelease.LowerAfter {
					t.Fatal("incomplete exact account provenance", ledger)
				}
				old := *p
				old.from = now.Add(-2 * orgQuotaFreshness)
				old.until = now.Add(-time.Second)
				if x := o.graphAccountingLocked(&old, time.Now()); x == nil || x.PermitUnexpired || x.RetainedHistoryCoversOrigin {
					t.Fatal("expired permit claimed complete retained history", x)
				}

				if charged.Context().Value(finiteSpendKey{}).(*finiteSpend).cost != 7 || o.decisions["returned_graph_estimate_points"] != 9 {
					t.Fatal("verified excess not settled exactly once")
				}
			}
			if mode == "overlapping-unanswered" || mode == "foreign-sibling" {
				permit := &finitePermit{scope: scope, from: now.Add(-time.Second), until: reset, graph: 7502, core: 10000, allowed: func() bool { return true }}
				if _, known := o.finiteAvailable(permit, "graphql", time.Now()); known {
					t.Fatal("unresolved sibling incorrectly funded")
				}
			}
			if mode == "missing-cost" && charged.Context().Value(finiteSpendKey{}).(*finiteSpend).measured {
				t.Fatal("unknown cost was made positive")
			}
		})
	}
}

func TestFiniteSerialGraphCostsCannotAccumulateBeyondVerifiedConsumption(t *testing.T) {
	ctx, o := WithOrgFiniteProvider(t.Context(), nil)
	scope := sha256.Sum256([]byte("fixture"))
	key := finiteBalanceKey{scope, "graphql"}
	now := time.Now().UTC().Truncate(time.Second)
	reset := now.Add(time.Hour)
	remaining := 10060
	exactGraphFixtureOpening(t, ctx, o, remaining, reset, true)
	from := time.Now()
	permit := &finitePermit{scope: scope, from: from, graphAt: from, until: reset, graph: 60, core: 10000, allowed: func() bool { return true }}
	for i := 0; i < 6; i++ {
		req := exactGraphFixtureRequest(context.WithValue(ctx, graphQLRequestEstimateKey{}, 16), "fixture")
		charged, e := chargeFiniteProvider(req, "fixture", "graphql", 1)
		if e != nil {
			t.Fatal(e)
		}
		remaining -= 7
		head := http.Header{}
		head.Set("Date", charged.Context().Value(finiteSpendKey{}).(*finiteSpend).at.UTC().Format(http.TimeFormat))
		head.Set("X-GitHub-Request-Id", fmt.Sprintf("CAFE:1:2:3:%X", i+1))
		head.Set("X-RateLimit-Limit", "20000")
		head.Set("X-RateLimit-Remaining", strconv.Itoa(remaining))
		head.Set("X-RateLimit-Reset", strconv.FormatInt(reset.Unix(), 10))
		head.Set("X-RateLimit-Resource", "graphql")
		raw, _ := json.Marshal(map[string]any{"rateLimit": map[string]any{"cost": 7, "limit": 20000, "remaining": remaining, "resetAt": reset}})
		settleFiniteGraph(&http.Response{Request: charged, StatusCode: 200, Header: head}, raw)
	}
	got, known := o.finiteAvailable(permit, "graphql", time.Now())
	if !known || got != 18 || o.lower[key].Remaining != 10018 {
		t.Fatalf("six actual seven-point queries produced effective room %d (known %t), lower remaining %d; expected 18 and 10018", got, known, o.lower[key].Remaining)
	}
}

func TestFiniteGraphOpeningRequiresValidQuotaNumbers(t *testing.T) {
	for _, mode := range []string{"cost-over-limit", "null-cost", "null-remaining", "null-limit"} {
		t.Run(mode, func(t *testing.T) {
			ctx, o := WithOrgFiniteProvider(t.Context(), nil)
			scope := sha256.Sum256([]byte("fixture"))
			key := finiteBalanceKey{scope, "graphql"}
			req, _ := chargeFiniteProvider(exactGraphFixtureRequest(ctx, "fixture"), "fixture", "graphql", 1)
			at := req.Context().Value(finiteSpendKey{}).(*finiteSpend).at.UTC()
			reset := at.Truncate(time.Second).Add(time.Hour)
			head := http.Header{}
			head.Set("Date", at.Format(http.TimeFormat))
			head.Set("X-GitHub-Request-Id", "CADE:1:2:3:1")
			head.Set("X-RateLimit-Resource", "graphql")
			head.Set("X-RateLimit-Limit", "20000")
			head.Set("X-RateLimit-Remaining", "17502")
			head.Set("X-RateLimit-Reset", strconv.FormatInt(reset.Unix(), 10))
			fields := map[string]any{"remaining": 17502, "limit": 20000, "cost": 1, "resetAt": reset}
			switch mode {
			case "cost-over-limit":
				fields["cost"] = 30000
			case "null-cost":
				fields["cost"] = nil
			case "null-remaining":
				fields["remaining"] = nil
				head.Set("X-RateLimit-Remaining", "0")
			case "null-limit":
				fields["limit"] = nil
				head.Set("X-RateLimit-Limit", "0")
			}
			b, _ := json.Marshal(map[string]any{"rateLimit": fields})
			settleFiniteGraph(&http.Response{Request: req, StatusCode: 200, Header: head}, b)
			if o.exactOpenings[key] != 0 {
				t.Fatal("invalid provider observation qualified a refundable debit", mode)
			}
		})
	}
}
