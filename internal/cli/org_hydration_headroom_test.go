package cli

import (
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"path/filepath"
	"slices"
	"strconv"
	"strings"
	"testing"
	"time"

	gh "github.com/openclaw/gitcrawl/internal/github"
	"github.com/openclaw/gitcrawl/internal/store"
)

func TestOrgHydrationAtKnownFloor(t *testing.T) {
	for _, tc := range []struct {
		name          string
		coreHeaders   bool
		optimisticRaw bool
	}{{"missing core headers", false, false}, {"healthy core headers", true, false}, {"raw balance exceeds reserved balance", false, true}} {
		t.Run(tc.name, func(t *testing.T) {
			s := sliceArchive(t, filepath.Join(t.TempDir(), "archive.db"))
			defer s.Close()
			f := &sliceFixture{t: t}
			var calls []string
			reset := time.Now().UTC().Add(time.Hour).Truncate(time.Second)
			c := gh.New(gh.Options{TokenProvider: func(context.Context) (string, error) { return "ghs_fixture", nil }, HTTPClient: &http.Client{Transport: orgCredentialTransport(func(req *http.Request) (*http.Response, error) {
				call := req.URL.Path
				if call == "/graphql" {
					query, err := io.ReadAll(req.Body)
					if err != nil {
						t.Fatal(err)
					}
					req.Body = io.NopCloser(bytes.NewReader(query))
					switch {
					case bytes.Contains(query, []byte("orderBy:")):
						call = "discovery"
					case bytes.Contains(query, []byte("repository(")):
						call = "history"
					default:
						call = "quota"
					}
				}
				calls = append(calls, call)
				resp, err := f.RoundTrip(req)
				if err != nil {
					return resp, err
				}
				resp.Header.Set("Date", time.Now().UTC().Format(http.TimeFormat))
				resp.Header.Set("X-GitHub-Request-Id", fmt.Sprintf("AAAA:B:0:0:%X", len(calls)))
				if req.URL.Path == "/graphql" {
					raw, err := io.ReadAll(resp.Body)
					resp.Body.Close()
					if err != nil {
						t.Fatal(err)
					}
					rawReset := reset
					if tc.optimisticRaw && call == "discovery" {
						// The history guard retains the probe boundary and its
						// reservation, even when content reports an early refill.
						rawReset = reset.Add(time.Hour)
					}
					body := strings.ReplaceAll(string(raw), "2099-01-01T00:00:00Z", rawReset.Format(time.RFC3339))
					remaining := "10001"
					if (call == "discovery" || f.confirmations >= 2) && !tc.optimisticRaw {
						remaining = "10000"
					}
					resp.Body = io.NopCloser(strings.NewReader(strings.ReplaceAll(body, `"remaining":19000`, `"remaining":`+remaining)))
				} else if call == "/repos/example/project" && tc.coreHeaders {
					resp.Header.Set("X-RateLimit-Resource", "core")
					resp.Header.Set("X-RateLimit-Limit", "20000")
					resp.Header.Set("X-RateLimit-Remaining", strconv.Itoa(19000-f.confirmations))
					resp.Header.Set("X-RateLimit-Reset", strconv.FormatInt(reset.Unix(), 10))
				}
				return resp, nil
			})}}).OrgExpansionClient()
			if err := c.RunOrgContentTurn(t.Context(), func(ctx context.Context) error { return New().orgSlice(ctx, s, c, sliceRepo) }); err != nil {
				t.Fatal(err)
			}
			if _, _, ok := c.OrgExpansionHeadroom(time.Now()); ok != tc.coreHeaders {
				t.Fatalf("combined headroom available=%v, core headers present=%v", ok, tc.coreHeaders)
			}
			lane := productiveSliceState(t, s).Lanes[0]
			want := []string{"/rate_limit", "/repos/example/project", "quota", "discovery", "/rate_limit", "/repos/example/project"}
			if !slices.Equal(calls, want) || len(f.history) != 0 || !slices.Equal(lane.Pending, []int{1, 2, 3, 4, 5}) || lane.Total != 6 || lane.Cursor != "more" || lane.Members != 0 || lane.Owed != 0 || sliceCount(t, s, "SELECT count(*) FROM analytics_collection_state WHERE name LIKE 'org_watch_debt_v1:%'") != 0 || sliceCount(t, s, "SELECT count(*) FROM threads") != 0 {
				t.Fatalf("calls=%v, lane=%+v, history=%v", calls, lane, f.history)
			}
		})
	}
}

// Exercise the selected writer, including the grant, SQLite page/batch commit
// and the final checkpoint, not a simulated successful HTTP consumer.
func TestOrgSelectedTurnCredit(t *testing.T) {
	for _, mode := range []string{"saved discovery", "ordinary history", "compound history", "rejected continuation", "excluded hydration", "checkpoint failed"} {
		t.Run(mode, func(t *testing.T) {
			s := sliceArchive(t, filepath.Join(t.TempDir(), "archive.db"))
			defer s.Close()
			now := time.Now().UTC().Truncate(time.Second)
			probeReset := now.Add(50 * time.Second)
			rawReset := now.Add(time.Hour)
			f := &sliceFixture{t: t}
			var gql []string
			c := gh.New(gh.Options{TokenProvider: func(context.Context) (string, error) { return "ghs_fixture", nil }, HTTPClient: &http.Client{Transport: orgCredentialTransport(func(r *http.Request) (*http.Response, error) {
				q := ""
				if r.URL.Path == "/graphql" {
					raw, err := io.ReadAll(r.Body)
					if err != nil {
						t.Fatal(err)
					}
					q = string(raw)
					r.Body = io.NopCloser(bytes.NewReader(raw))
				}
				resp, err := f.RoundTrip(r)
				if err != nil {
					return resp, err
				}
				if q == "" {
					if r.URL.Path == "/repos/example/project" {
						resp.Header.Set("X-RateLimit-Resource", "core")
						resp.Header.Set("X-RateLimit-Remaining", "19000")
						resp.Header.Set("X-RateLimit-Limit", "20000")
						resp.Header.Set("X-RateLimit-Reset", fmt.Sprint(rawReset.Unix()))
					}
					return resp, nil
				}
				var envelope struct {
					Data map[string]any `json:"data"`
				}
				if err := json.NewDecoder(resp.Body).Decode(&envelope); err != nil {
					t.Fatal(err)
				}
				resp.Body.Close()
				data := envelope.Data
				kind := "quota"
				reset := probeReset
				switch {
				case strings.Contains(q, "orderBy:"):
					kind = "discovery"
					reset = rawReset
				case strings.Contains(q, "issueOrPullRequest(number:"):
					kind = "history"
					reset = rawReset
					if mode == "compound history" || mode == "rejected continuation" {
						node := data["repository"].(map[string]any)["n0"].(map[string]any)
						node["labels"] = map[string]any{"totalCount": 1, "nodes": []any{}, "pageInfo": map[string]any{"hasNextPage": true, "endCursor": "next"}}
					}
				case strings.Contains(q, "node(id:"):
					kind = "continuation"
					reset = rawReset
					labels := sliceConnection([]any{map[string]any{"id": "L1", "name": "label", "__typename": "Label"}})
					if mode == "rejected continuation" {
						labels["nodes"] = []any{}
					}
					data["node"] = map[string]any{"id": "I_1", "repository": sliceRepoGraph(), "labels": labels}
				}
				gql = append(gql, kind)
				data["rateLimit"].(map[string]any)["resetAt"] = reset.Format(time.RFC3339)
				raw, err := json.Marshal(envelope)
				if err != nil {
					t.Fatal(err)
				}
				resp.Body = io.NopCloser(bytes.NewReader(raw))
				return resp, nil
			})}}).OrgExpansionClient()
			ctx, meter := gh.WithOrgQuotaMeter(t.Context())
			if mode == "saved discovery" {
				var cancel context.CancelFunc
				ctx, cancel = context.WithTimeout(ctx, orgHydrationStartWindow/2)
				defer cancel()
			}
			if mode == "excluded hydration" {
				for n := 1; n <= 4; n++ {
					if _, err := s.DB().Exec(`INSERT INTO thread_exclusions VALUES(?,?,'issue',0,'x','now','owner_requested','fixture')`, sliceRepo.FullName, n); err != nil {
						t.Fatal(err)
					}
				}
			}
			if mode == "checkpoint failed" {
				if _, err := s.DB().Exec(`CREATE TRIGGER block_member_checkpoint BEFORE INSERT ON analytics_collection_state WHEN NEW.name GLOB '*:issues:1' BEGIN SELECT RAISE(ABORT,'fixture refuses member checkpoint'); END`); err != nil {
					t.Fatal(err)
				}
			}
			w := &orgWatch{org: "example", orgID: 42, expansion: c}
			w.set(orgPublicSnapshot{Generation: "1", Complete: true, Observed: now.Format(time.RFC3339Nano), Expires: now.Add(orgFreshness).Format(time.RFC3339Nano), Repositories: []orgGrant{{orgBinding: binding(sliceRepo)}}})
			err := New().orgSelectedTurn(ctx, ctx, s, w, sliceRepo)
			fail := mode == "checkpoint failed" || mode == "rejected continuation"
			if (err != nil) != fail {
				t.Fatalf("writer error: %v", err)
			}
			wantCredit := !fail && mode != "excluded hydration"
			core, g, ok, d := c.OrgExpansionDecision(time.Now())
			if ok != wantCredit || ok && (core <= 0 || g <= 0 || !d.ValidUntil.Equal(probeReset) || d.GuardResetMatch == nil || *d.GuardResetMatch) {
				t.Fatalf("decision (%d,%d,%t) %+v", core, g, ok, d)
			}
			check := time.Now()
			_, stop, plan := (orgPace{start: check, due: check.Add(2 * time.Minute), headroom: c.OrgExpansionDecision}).next(check, 0, false)
			if stop != "" || (plan.ExtensionQuanta > 0) != wantCredit {
				t.Fatalf("turn extension: %+v", plan)
			}
			want := []string{"quota", "discovery"}
			if mode != "saved discovery" && mode != "excluded hydration" {
				want = append(want, "quota", "quota", "quota", "history")
			}
			if mode == "compound history" || mode == "rejected continuation" {
				want = append(want, "quota", "continuation")
			}
			u := meter.Snapshot()
			if !slices.Equal(want, gql) || u.MeasuredRequests != len(want) || u.MeasuredPoints != len(want) {
				t.Fatalf("calls=%v quota=%+v", gql, u)
			}
			n := 0
			if mode == "ordinary history" || mode == "compound history" || mode == "checkpoint failed" {
				n = 4
			}
			if got := sliceCount(t, s, "SELECT count(*) FROM threads"); got != n {
				t.Fatalf("threads=%d want %d", got, n)
			}
			// A real accepted writer earns the credit used by these follow-up
			// probes. Rejection before the transport must revoke it as well.
			switch mode {
			case "compound history":
				p := orgNewSlice(sliceRepo, sliceOld)
				if e := s.WithTx(ctx, func(tx *store.Store) error { return p.openFixed(ctx, tx, time.Now().UTC(), "provider_count_mismatch") }); e != nil {
					t.Fatal(e)
				}
				p, _ = fixedCheck(t, s)
				p.Fixed.Phase = "digest"
				if e := s.WithTx(ctx, func(tx *store.Store) error { return p.save(ctx, tx) }); e != nil {
					t.Fatal(e)
				}
				calls := len(gql)
				if e := New().orgSelectedTurn(ctx, ctx, s, w, sliceRepo); e != nil {
					t.Fatal(e)
				}
				coreAfter, graphAfter, current, proof := c.OrgExpansionDecision(time.Now())
				if !current || coreAfter != core || graphAfter != g || !proof.ValidUntil.Equal(d.ValidUntil) || len(gql) != calls {
					t.Fatal("local work changed provider evidence", proof, gql)
				}
			case "saved discovery", "ordinary history":
				if mode == "saved discovery" {
					denied := w.current
					denied.Expires = now.Add(-time.Minute).Format(time.RFC3339Nano)
					w.set(denied)
				} else if e := s.SetAnalyticsState(ctx, orgFixedShadowKey(sliceRepo.ID), "{"); e != nil {
					t.Fatal(e)
				}
				dispatched := len(gql)
				if e := New().orgSelectedTurn(ctx, ctx, s, w, sliceRepo); e == nil {
					t.Fatal("failed admission accepted")
				}
				if _, _, ok, _ := c.OrgExpansionDecision(time.Now()); ok || len(gql) != dispatched {
					t.Fatal("preflight failure retained old credit or issued provider request", ok, gql)
				}
			}
			if mode == "saved discovery" && !slices.Equal(productiveSliceState(t, s).Lanes[0].Pending, []int{1, 2, 3, 4, 5}) {
				t.Fatal("no durable discovery page")
			}
		})
	}
}
