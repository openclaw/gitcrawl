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
	"strings"
	"testing"
	"time"

	gh "github.com/openclaw/gitcrawl/internal/github"
	"github.com/openclaw/gitcrawl/internal/store"
)

func TestFiniteTurnSizesRealReservationAndRefillsSavedPage(t *testing.T) {
	for _, mode := range []string{"wide-issues", "wide-prs", "short-grant", "page", "zero-prior-total", "changed-checkpoint", "changed-shadow", "denied"} {
		t.Run(mode, func(t *testing.T) {
			s := sliceArchive(t, filepath.Join(t.TempDir(), "archive.db"))
			defer s.Close()
			ctx, provider := gh.WithOrgFiniteProvider(t.Context(), nil)
			ctx = gh.WithOrgID(ctx, 42)
			p := orgNewSlice(sliceRepo, sliceOld)
			refill := !strings.HasPrefix(mode, "wide") && mode != "short-grant"
			i := 0
			if mode == "wide-prs" {
				i = 1
			}
			p.Next = i
			p.Lanes[i] = orgSliceLane{Total: 36, Members: 5, Cursor: "saved"}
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
			requestID := 0
			sawPage := false
			stopHistory := errors.New("fixture stops after durable reservation")
			wire := orgCredentialTransport(func(req *http.Request) (*http.Response, error) {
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
					if strings.Contains(request.Query, "issueOrPullRequest(number:") {
						return nil, stopHistory
					}
				}
				resp, err := fixture.RoundTrip(req)
				if err == nil {
					requestID++
					resp.Header.Set("Date", time.Now().UTC().Format(http.TimeFormat))
					resp.Header.Set("X-GitHub-Request-Id", fmt.Sprintf("AAAA:B:0:0:%X", requestID))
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
			phase := &finitePhase{}
			ctx = context.WithValue(ctx, finitePhaseKey{}, phase)
			count, err := New().finiteTurn(ctx, s, w, gh.New(opts).OrgExpansionClient(), picks[0])
			raw, e := orgSchedulerState(ctx, s, sliceRepo)
			var after orgSliceState
			if e != nil || json.Unmarshal([]byte(raw), &after) != nil || count != 0 {
				t.Fatal(count, e, err)
			}
			l := after.Lanes[i]
			switch mode {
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
