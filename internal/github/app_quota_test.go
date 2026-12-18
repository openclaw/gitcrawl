//go:build unix

package github

import (
	"bufio"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"maps"
	"net"
	"net/http"
	"net/http/httptest"
	"os"
	"os/exec"
	"path/filepath"
	"reflect"
	"strconv"
	"strings"
	"sync/atomic"
	"testing"
	"time"
)

func TestAppQuotaAcrossProcesses(t *testing.T) {
	const helperDir = "GITCRAWL_TEST_SHARED_QUOTA_DIR"
	ctx, cancel := context.WithTimeout(context.Background(), 8*time.Second)
	defer cancel()
	if dir := os.Getenv(helperDir); dir != "" {
		quota, err := newAppQuota(dir, fixtureAppToken())
		if err != nil {
			t.Fatal(err)
		}
		claim, err := quota.acquire(ctx, "core")
		if err != nil {
			t.Fatal(err)
		}
		if err = claim.claim(RateLimitSnapshot{Limit: 40000, Remaining: 20001, ResetAt: time.Now().Add(time.Hour)}, 20000, 1); err != nil {
			t.Fatal(err)
		}
		fmt.Fprintln(os.Stdout, "locked")
		if _, err := io.Copy(io.Discard, os.Stdin); err != nil {
			t.Fatal(err)
		}
		os.Exit(0) // Exit with an unconfirmed provider charge and the lock held.
	}
	dir := privateQuotaTestDir(t)
	child := exec.CommandContext(ctx, os.Args[0], "-test.run=^TestAppQuotaAcrossProcesses$")
	child.Env = append(os.Environ(), helperDir+"="+dir)
	stdout, err := child.StdoutPipe()
	if err != nil {
		t.Fatal(err)
	}
	stdin, err := child.StdinPipe()
	if err != nil {
		t.Fatal(err)
	}
	child.Stderr = os.Stderr
	if err := child.Start(); err != nil {
		t.Fatal(err)
	}
	defer func() {
		stdin.Close()
		if child.ProcessState == nil {
			child.Wait()
		}
	}()
	if ready, err := bufio.NewReader(stdout).ReadString('\n'); err != nil || ready != "locked\n" {
		t.Fatal("competing process did not acquire quota lock", ready, err)
	}
	token := fixtureAppToken()
	token.Repository = "fixture/another"
	quota, err := newAppQuota(dir, token)
	if err != nil {
		t.Fatal(err)
	}
	lockCtx, stop := context.WithTimeout(ctx, 40*time.Millisecond)
	defer stop()
	if held, err := quota.acquire(lockCtx, "core"); !errors.Is(err, context.DeadlineExceeded) {
		if held != nil {
			held.close()
		}
		t.Fatalf("cross-process lock ignored cancellation: %v", err)
	}
	if err := stdin.Close(); err != nil {
		t.Fatal(err)
	}
	if err := child.Wait(); err != nil {
		t.Fatal("shared quota child", err)
	}
	second, err := quota.acquire(ctx, "core")
	if err != nil {
		t.Fatal(err)
	}
	defer second.close()
	var stopped *RateLimitReserveError
	if err = second.claim(RateLimitSnapshot{Limit: 40000, Remaining: 20001, ResetAt: time.Now().Add(time.Hour)}, 20000, 1); !errors.As(err, &stopped) {
		t.Fatalf("second process admitted an uncertain charge: %v", err)
	}

}

func TestSharedAppQuotaClearsConfirmedChargeAndRetainsMissingResponse(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), time.Minute)
	defer cancel()
	reset := time.Now().Add(time.Hour).Truncate(time.Second)
	var remaining, actualRemaining, issueRequests atomic.Int64
	var includeQuota atomic.Bool
	remaining.Store(4900)
	actualRemaining.Store(4900)
	includeQuota.Store(true)
	transport := appHTTPFixture(t, func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path == "/rate_limit" {
			writeRateLimits(t, w, reset, int(remaining.Load()), 4900)
			return
		}
		after := actualRemaining.Add(-1)
		if includeQuota.Load() {
			w.Header().Set("X-RateLimit-Limit", "5000")
			w.Header().Set("X-RateLimit-Remaining", strconv.FormatInt(after, 10))
			w.Header().Set("X-RateLimit-Reset", strconv.FormatInt(reset.Unix(), 10))
		}
		switch r.URL.Path {
		case "/installation/repositories":
			fmt.Fprint(w, "{\"total_count\":1,\"repositories\":["+appRepoJSON+"]}")
		case "/repos/fixture/repo":
			fmt.Fprint(w, appRepoJSON)
		case "/repos/fixture/repo/issues":
			issueRequests.Add(1)
			fmt.Fprint(w, `[]`)
		default:
			t.Error("unexpected provider request", r.URL.Path)
			w.WriteHeader(http.StatusNotFound)
		}
	})
	dir := privateQuotaTestDir(t)
	left, _, err := newAppAcquisition(ctx, fixtureAppToken(), transport, dir)
	if err != nil {
		t.Fatal(err)
	}
	right, _, err := newAppAcquisition(ctx, fixtureAppToken(), transport, dir)
	if err != nil {
		t.Fatal(err)
	}
	query := RESTPageRequest{Owner: "fixture", Repo: "repo", Family: "issues", PerPage: 20}
	remaining.Store(2502)
	actualRemaining.Store(2502)
	if _, err := left.ReadRESTPage(ctx, query, nil); err != nil {
		t.Fatal("confirmed request failed", err)
	}
	// The confirmed response leaves one point available above the floor.
	// A stale probe of the prior balance must not restore that charge.
	includeQuota.Store(false)
	if _, err := right.ReadRESTPage(ctx, query, nil); err != nil {
		t.Fatal("confirmed charge lingered", err)
	}
	var stopped *RateLimitReserveError
	if _, err := left.ReadRESTPage(ctx, query, nil); !errors.As(err, &stopped) || issueRequests.Load() != 2 {
		t.Fatalf("request without a usable quota response allowed a second dispatch: %v (%d requests)", err, issueRequests.Load())
	}
	remaining.Store(2499)
	if _, err := left.ReadRESTPage(ctx, query, nil); !errors.As(err, &stopped) {
		t.Fatalf("request at or below reserve was admitted: %v", err)
	}
	remaining.Store(2570)
	if _, err := right.ReadRESTPage(ctx, query, nil); !errors.As(err, &stopped) || stopped.RateLimit.Remaining != 2498 || issueRequests.Load() != 2 {
		t.Fatalf("a refused preflight did not retain the lower observed balance: %v (%d requests)", err, issueRequests.Load())
	}
}

func TestSharedAppGraphQLSettlesOnlyAcknowledgedCost(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), time.Minute)
	defer cancel()
	reset := time.Now().Add(time.Hour).Truncate(time.Second)
	const data = `{"repository": { "marker":1e-3, "body":"<fixture>" }}`
	const query = `query { repository(owner:"fixture",name:"repo") { id } }`
	var reads atomic.Int32
	transport := appHTTPFixture(t, func(w http.ResponseWriter, r *http.Request) {
		switch r.URL.Path {
		case "/rate_limit":
			writeRateLimits(t, w, reset, 4900, 2701)
		case "/installation/repositories":
			fmt.Fprint(w, "{\"total_count\":1,\"repositories\":["+appRepoJSON+"]}")
		case "/repos/fixture/repo":
			fmt.Fprint(w, appRepoJSON)
		case "/graphql":
			var request graphqlEnvelope
			if err := json.NewDecoder(r.Body).Decode(&request); err != nil {
				t.Error(err)
			}
			body := data
			// The next call receives no usable proof. Keep its full reservation.
			if reads.Add(1) == 1 && strings.Contains(request.Query, "gitcrawlAppQuota: rateLimit") {
				// The successful provider observation is newer than a high response,
				// but still above our previously known low balance.
				body = fmt.Sprintf(`{"gitcrawlAppQuota":{"cost":1,"limit":5000,"remaining":2900,"resetAt":%q},%s`,
					reset.Format(time.RFC3339), data[1:])
			}
			fmt.Fprintf(w, `{"data":%s}`, body)
		default:
			t.Error("unexpected provider request", r.URL.Path)
			w.WriteHeader(http.StatusNotFound)
		}
	})
	dir := privateQuotaTestDir(t)
	_, left, err := newAppAcquisition(ctx, fixtureAppToken(), transport, dir)
	if err != nil {
		t.Fatal(err)
	}
	_, right, err := newAppAcquisition(ctx, fixtureAppToken(), transport, dir)
	if err != nil {
		t.Fatal(err)
	}
	quota := left.Client.appQuota
	ledger := filepath.Join(dir, quota.identity+"-graphql.json")
	// A previous worker saved an earlier reset and one unacknowledged request.
	previous := appQuotaDebt{Reset: reset.Add(-527 * time.Second).Unix(), Remaining: 2701, Floor: 2500, Points: 100}
	raw, err := json.Marshal(previous)
	if err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(ledger, raw, 0600); err != nil {
		t.Fatal(err)
	}
	assertLedger := func(remaining, points int) {
		t.Helper()
		raw, err := os.ReadFile(ledger)
		if err != nil {
			t.Fatal(err)
		}
		var value appQuotaDebt
		if err := json.Unmarshal(raw, &value); err != nil {
			t.Fatal(err)
		}
		want := appQuotaDebt{Reset: reset.Unix(), Remaining: remaining, Floor: 2500, Points: points}
		if value != want {
			t.Fatalf("ledger = %+v, want %+v", value, want)
		}
	}
	for _, graph := range []*OctopoolConversations{left, right} {
		value, err := graph.requestConversationData(ctx, query, nil, nil)
		if err != nil || string(value) != data {
			t.Fatalf("raw GraphQL evidence = %s, err %v", value, err)
		}
		if graph == left {
			assertLedger(2700, 100)
		}
	}
	assertLedger(2700, 200)
	var reserve *RateLimitReserveError
	if _, err := left.requestConversationData(ctx, query, nil, nil); !errors.As(err, &reserve) || reserve.RateLimit.Remaining != 2500 || reads.Load() != 2 {
		t.Fatalf("unconfirmed request admitted a further dispatch: %v (%d requests)", err, reads.Load())
	}

	later, err := quota.acquire(ctx, "graphql")
	if err != nil {
		t.Fatal(err)
	}
	defer later.close()
	laterProbe := RateLimitSnapshot{Limit: 5000, Remaining: 5000, ResetAt: reset.Add(20 * time.Minute)}
	if err := later.claim(laterProbe, 2500, 100); !errors.As(err, &reserve) {
		t.Fatalf("later probe admitted a request below the shared reserve: %v", err)
	}
	assertLedger(2700, 200)
}

func TestSharedAppGraphQLSettlesAcknowledgedCostOnRejectedData(t *testing.T) {
	const query = "query { repository(owner:\"fixture\",name:\"repo\") { id } }"
	const data = `{"repository":null}`
	observedFailure := graphQLRejection(map[string]any{"repository": nil},
		[]graphqlResponseError{{Type: "NOT_FOUND", Path: []any{"repository"}}}, errors.New("rejected"))
	var want *HistoryFailure
	if !errors.As(observedFailure, &want) {
		t.Fatal("fixture lacks a partial response receipt")
	}

	for _, tc := range []struct {
		name       string
		stage      string
		outcome    string
		header     bool
		quota      func(time.Time) string
		admitAgain bool
	}{
		{
			name:    "same window",
			outcome: "bodyConfirmed",
			quota: func(reset time.Time) string {
				return fmt.Sprintf(`"gitcrawlAppQuota":{"cost":1,"limit":5000,"remaining":2900,"resetAt":%q},`, reset.Format(time.RFC3339))
			},
			admitAgain: true,
		},
		{
			name:       "matching headers",
			outcome:    "headerConfirmed",
			header:     true,
			quota:      func(time.Time) string { return "" },
			admitAgain: true,
		},
		{
			name:    "missing evidence",
			outcome: "bodyUnavailable",
			quota:   func(time.Time) string { return "" },
		},
		{
			name:    "duplicate cost",
			outcome: "bodyUnavailable",
			quota: func(reset time.Time) string {
				return fmt.Sprintf(`"gitcrawlAppQuota":{"cost":1,"Cost":1,"limit":5000,"remaining":2900,"resetAt":%q},`, reset.Format(time.RFC3339))
			},
		},
		{
			name:    "duplicate quota alias",
			stage:   "response_decode",
			outcome: "responseUnconfirmed",
			quota: func(reset time.Time) string {
				field := fmt.Sprintf(`"gitcrawlAppQuota":{"cost":1,"limit":5000,"remaining":2900,"resetAt":%q},`, reset.Format(time.RFC3339))
				return field + field
			},
		},
		{
			name:    "different window",
			outcome: "differentWindow",
			quota: func(reset time.Time) string {
				return fmt.Sprintf(`"gitcrawlAppQuota":{"cost":1,"limit":5000,"remaining":2900,"resetAt":%q},`, reset.Add(time.Minute).Format(time.RFC3339))
			},
		},
		{
			name:    "earlier window with confirmed cost",
			outcome: "bodyConfirmed",
			quota: func(reset time.Time) string {
				return fmt.Sprintf(`"gitcrawlAppQuota":{"cost":1,"limit":5000,"remaining":2900,"resetAt":%q},`, reset.Add(-547*time.Second).Format(time.RFC3339))
			},
			admitAgain: true,
		},
		{
			name:    "different limit",
			outcome: "differentLimit",
			quota: func(reset time.Time) string {
				return fmt.Sprintf(`"gitcrawlAppQuota":{"cost":1,"limit":5100,"remaining":2900,"resetAt":%q},`, reset.Format(time.RFC3339))
			},
		},
	} {
		t.Run(tc.name, func(t *testing.T) {
			ctx, cancel := context.WithTimeout(context.Background(), time.Minute)
			defer cancel()
			reset := time.Now().Add(time.Hour).Truncate(time.Second)
			var reads atomic.Int32
			transport := appHTTPFixture(t, func(w http.ResponseWriter, r *http.Request) {
				switch r.URL.Path {
				case "/rate_limit":
					writeRateLimits(t, w, reset, 4900, 2601)
				case "/installation/repositories":
					fmt.Fprint(w, `{"total_count":1,"repositories":[`+appRepoJSON+`]}`)
				case "/repos/fixture/repo":
					fmt.Fprint(w, appRepoJSON)
				case "/graphql":
					var request graphqlEnvelope
					if err := json.NewDecoder(r.Body).Decode(&request); err != nil || !strings.Contains(request.Query, "gitcrawlAppQuota: rateLimit") {
						t.Errorf("expected a guarded query, got %v", err)
					}
					if reads.Add(1) == 1 {
						if tc.header {
							w.Header().Set("X-RateLimit-Resource", "graphql")
							w.Header().Set("X-RateLimit-Limit", "5000")
							w.Header().Set("X-RateLimit-Remaining", "2600")
							w.Header().Set("X-RateLimit-Reset", strconv.FormatInt(reset.Unix(), 10))
						}
						fmt.Fprintf(w, `{"data":{%s%s,"errors":[{"type":"NOT_FOUND","path":["repository"],"message":"private provider text"}]}`, tc.quota(reset), data[1:])
						return
					}
					fmt.Fprint(w, `{"data":{"repository":{"id":"fixture"}}}`)
				default:
					t.Errorf("unexpected path %s", r.URL.Path)
					w.WriteHeader(http.StatusNotFound)
				}
			})
			dir := privateQuotaTestDir(t)
			_, first, err := newAppAcquisition(ctx, fixtureAppToken(), transport, dir)
			if err != nil {
				t.Fatal(err)
			}
			_, next, err := newAppAcquisition(ctx, fixtureAppToken(), transport, dir)
			if err != nil {
				t.Fatal(err)
			}
			response, err := first.requestConversationData(ctx, query, nil, nil)
			var rejected *HistoryFailure
			stage := tc.stage
			if stage == "" {
				stage = "partial_response"
			}
			if !errors.As(err, &rejected) || rejected.Stage != stage || response != nil || strings.Contains(err.Error(), "private provider text") {
				t.Fatalf("partial data was accepted or provider prose leaked: %s, %v", response, err)
			}
			_, err = next.requestConversationData(ctx, query, nil, nil)
			var reserve *RateLimitReserveError
			if tc.admitAgain {
				if err != nil || reads.Load() != 2 {
					t.Fatalf("acknowledged cost blocked the next request: %v (%d reads)", err, reads.Load())
				}
			} else if !errors.As(err, &reserve) || reads.Load() != 1 {
				t.Fatalf("unconfirmed cost admitted the next request: %v (%d reads)", err, reads.Load())
			}
			if stage == "partial_response" && string(rejected.Evidence) != string(want.Evidence) {
				t.Fatalf("quota alias changed the rejection receipt: %s", rejected.Evidence)
			}
			got := first.Client.SharedGraphQLQuotaAccounting()
			if !maps.Equal(got.Outcomes, map[string]int{tc.outcome: 1}) {
				t.Fatalf("first client outcomes = %v, want one %s", got, tc.outcome)
			}
			if (got.WindowMismatches != nil) != (tc.outcome == "differentWindow") {
				t.Fatalf("first client window mismatch details = %+v for %s", got.WindowMismatches, tc.outcome)
			}
			var nextOutcomes map[string]int
			if tc.admitAgain {
				nextOutcomes = map[string]int{"bodyUnavailable": 1}
			}
			if got := next.Client.SharedGraphQLQuotaAccounting(); !maps.Equal(got.Outcomes, nextOutcomes) || got.WindowMismatches != nil {
				t.Fatalf("next client outcomes = %v, want %v", got, nextOutcomes)
			}
		})
	}
}

func TestTakeAppQuotaGraphQLFieldPreservesProviderEvidence(t *testing.T) {
	const body = `"repository": {"id":"R","number":1e+01,"body":"<fixture>"}`
	const quota = `"gitcrawlAppQuota":{"cost":1,"limit":5000,"remaining":2800,"resetAt":"2026-12-02T05:00:00Z"}`
	for _, fixture := range []struct {
		name, input string
	}{
		{"first", "{" + quota + "," + body + "}"},
		{"escaped alias", "{" + strings.Replace(quota, `"gitcrawl`, `"\u0067itcrawl`, 1) + "," + body + "}"},
		{"last", "{" + body + "," + quota + "}"},
		{"nested key", `{"repository": {"gitcrawlAppQuota":{"cost":100}}}`},
	} {
		t.Run(fixture.name, func(t *testing.T) {
			data, evidence, err := takeAppQuotaGraphQLField(json.RawMessage(fixture.input))
			if err != nil {
				t.Fatal(err)
			}
			if fixture.name == "nested key" {
				if string(data) != fixture.input || evidence.Cost != 0 {
					t.Fatalf("nested provider field changed: %s, %+v", data, evidence)
				}
			} else if string(data) != "{"+body+"}" || evidence.Cost != 1 {
				t.Fatalf("provider evidence changed: %s, %+v", data, evidence)
			}
		})
	}
}

func TestSharedAppGraphQLPreservesOtherReservations(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), time.Minute)
	defer cancel()
	reset := time.Now().Add(time.Hour).Truncate(time.Second)
	quota, err := newAppQuota(privateQuotaTestDir(t), fixtureAppToken())
	if err != nil {
		t.Fatal(err)
	}
	snapshot := RateLimitSnapshot{Limit: 5000, Remaining: 3000, ResetAt: reset}
	r, err := quota.acquire(ctx, "graphql")
	if err != nil {
		t.Fatal(err)
	}
	defer r.close()
	for range 2 {
		if err := r.claim(snapshot, 2500, 100); err != nil {
			t.Fatal(err)
		}
	}
	guard := newRateLimitReserve(1, nil)
	guard.percent = 50
	lower := 2900
	if err := r.settleGraphQL(appQuotaGraphQLEvidence{Cost: 1, Limit: 5000, Remaining: &lower, ResetAt: reset.Add(time.Second)}, guard); err != nil {
		t.Fatal(err)
	}
	if r.debt.Points != 200 || r.debt.Remaining != 2900 {
		t.Fatal("shifted window cleared uncertain spend or ignored the lower balance", r.debt)
	}
	lower = 2800
	snapshot.Remaining = lower
	if err := r.settle(snapshot, 2500); err != nil {
		t.Fatal(err)
	}
	if err := r.settleGraphQL(appQuotaGraphQLEvidence{Cost: 1, Limit: 5000, Remaining: &lower, ResetAt: reset}, guard); err != nil {
		t.Fatal(err)
	}
	if r.debt.Points != 100 || r.debt.Remaining != 2800 {
		t.Fatal("body settlement changed a header-confirmed charge or prior unknown spend", r.debt)
	}

	if err := r.claim(snapshot, 2500, 100); err != nil {
		t.Fatal(err)
	}
	if err := r.settleGraphQL(appQuotaGraphQLEvidence{Cost: 3, Limit: 5000, Remaining: &lower, ResetAt: reset.Add(-547 * time.Second)}, guard); err != nil {
		t.Fatal(err)
	}
	if r.debt.Points != 100 || r.debt.Remaining != 2797 || r.debt.Reset != reset.Add(time.Second).Unix() || r.debt.Floor != 2500 {
		t.Fatal("earlier response changed prior debt, later expiry, or the reserve", r.debt)
	}
}

func TestSharedAppGraphQLReportsResetMismatch(t *testing.T) {
	for _, test := range []struct {
		name         string
		claimFromNow time.Duration
		ledgerShift  time.Duration
		bodyShift    time.Duration
		remaining    int
	}{
		{"claim", time.Hour, 30 * time.Second, 30 * time.Second, 2900},
		{"ledger", time.Hour, 30 * time.Second, 0, 2900},
		{"both", time.Hour, 30 * time.Second, 91 * time.Second, 2900},
		{"expired", -time.Hour, 0, 2 * time.Hour, 3000},
	} {
		t.Run(test.name, func(t *testing.T) {
			quota, err := newAppQuota(privateQuotaTestDir(t), fixtureAppToken())
			if err != nil {
				t.Fatal(err)
			}
			request, err := quota.acquire(context.Background(), "graphql")
			if err != nil {
				t.Fatal(err)
			}
			claimReset := time.Now().Truncate(time.Second).Add(test.claimFromNow)
			request.observed = RateLimitSnapshot{Limit: 5000, Remaining: 3000, ResetAt: claimReset}
			request.debt = appQuotaDebt{Reset: claimReset.Add(test.ledgerShift).Unix(), Remaining: 3000, Floor: 2500, Points: 200}
			request.cost = 100
			guard := newRateLimitReserve(1, nil)
			guard.percent = 50
			remaining := 2900
			err = request.settleGraphQL(appQuotaGraphQLEvidence{Cost: 1, Limit: 5000, Remaining: &remaining, ResetAt: claimReset.Add(test.bodyShift)}, guard)
			request.close()
			if err != nil {
				t.Fatal(err)
			}
			if request.debt.Points != 200 || request.debt.Remaining != test.remaining || request.cost != 100 {
				t.Fatal("mismatch changed reservation or discarded lower evidence", request.debt)
			}
			encoded, err := json.Marshal((&Client{appQuota: quota}).SharedGraphQLQuotaAccounting())
			if err != nil {
				t.Fatal(err)
			}
			var got struct {
				Outcomes   map[string]int `json:"sharedGraphQLQuota"`
				Mismatches struct {
					Causes map[string]int `json:"causes"`
					Claim  [2]int64       `json:"bodyMinusClaimMillis"`
					Ledger [2]int64       `json:"bodyMinusLedgerMillis"`
				} `json:"sharedGraphQLQuotaWindowMismatches"`
			}
			if err := json.Unmarshal(encoded, &got); err != nil {
				t.Fatal(err)
			}
			claimDelta := test.bodyShift.Milliseconds()
			ledgerDelta := (test.bodyShift - test.ledgerShift).Milliseconds()
			if !maps.Equal(got.Outcomes, map[string]int{"differentWindow": 1}) ||
				!maps.Equal(got.Mismatches.Causes, map[string]int{test.name: 1}) ||
				got.Mismatches.Claim != [2]int64{claimDelta, claimDelta} ||
				got.Mismatches.Ledger != [2]int64{ledgerDelta, ledgerDelta} {
				t.Fatalf("quota accounting = %s, want %s mismatch with claim delta %d and ledger delta %d", encoded, test.name, claimDelta, ledgerDelta)
			}
		})
	}
}

func TestSharedAppQuotaDoesNotReplayUnconfirmedProviderRead(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	reset := time.Now().Add(time.Hour).Truncate(time.Second)
	var charged atomic.Int32
	provider := httptest.NewUnstartedServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.ProtoMajor != 1 {
			t.Errorf("shared quota request used %s", r.Proto)
		}
		switch r.URL.Path {
		case "/rate_limit":
			// A counted request may not show up in the next provider probe.
			writeRateLimits(t, w, reset, 2501, 4900)
		case "/installation/repositories":
			charged.Add(1)
			conn, _, err := http.NewResponseController(w).Hijack()
			if err != nil {
				t.Error(err)
				return
			}
			conn.Close()
		default:
			t.Errorf("unexpected provider route %s", r.URL.Path)
			w.WriteHeader(http.StatusNotFound)
		}
	}))
	provider.EnableHTTP2 = true
	provider.StartTLS()
	defer provider.Close()
	transport := provider.Client().Transport.(*http.Transport).Clone()
	defer transport.CloseIdleConnections()
	transport.TLSClientConfig.ServerName = provider.Certificate().DNSNames[0]
	transport.DialContext = func(ctx context.Context, network, addr string) (net.Conn, error) {
		if addr != "api.github.com:443" {
			return nil, fmt.Errorf("unexpected test provider address %q", addr)
		}
		return (&net.Dialer{}).DialContext(ctx, network, provider.Listener.Addr().String())
	}
	original := http.DefaultTransport
	http.DefaultTransport = transport
	defer func() { http.DefaultTransport = original }()

	dir := privateQuotaTestDir(t)
	token := fixtureAppToken()
	if _, _, err := NewAppAcquisitionWithQuotaDir(ctx, token, dir); err == nil {
		t.Fatal("collector accepted a lost provider response")
	}
	token.Repository = "fixture/another"
	token.RepositoryID++
	var stopped *RateLimitReserveError
	if _, _, err := NewAppAcquisitionWithQuotaDir(ctx, token, dir); !errors.As(err, &stopped) || stopped.RateLimit.Remaining != 2500 {
		t.Fatalf("second worker spent an unsettled point: %v", err)
	}
	if got := charged.Load(); got != 1 {
		t.Fatalf("provider received %d charged requests for one reserved point", got)
	}
}

func privateQuotaTestDir(t *testing.T) string {
	t.Helper()
	dir := filepath.Join(t.TempDir(), "quota")
	if err := os.Mkdir(dir, 0700); err != nil {
		t.Fatal(err)
	}
	return dir
}

func TestSharedAppGraphQLCommitReadRetry(t *testing.T) {
	const oid = "aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa"
	const persistedCursor = "saved-page"
	const commit = `{"id":"commit-node", "oid":"` + oid + `","committedDate":"2026-01-01T12:00:00Z","repository":{"id":"repo-node","nameWithOwner":"fixture/repo"}}`
	const data = `{"repository":{"id":"repo-node","nameWithOwner":"fixture/repo","object":{"__typename":"Commit","oid":"` + oid + `","history":{"nodes":[` + commit + `],"pageInfo":{"hasNextPage":false,"endCursor":null}}}}}`
	for _, tc := range []struct {
		name              string
		statuses          []int
		remaining         int
		wantStatus        int
		preflight         string
		preflightStatus   int
		preflightFailures int32
		refreshedQuota    int
		cancel            bool
	}{
		{name: "retry exact page", statuses: []int{502, 200}, remaining: 4900},
		{name: "retry limit", statuses: []int{502, 503, 504}, remaining: 4900, wantStatus: 504},
		{name: "reserve after unconfirmed charge", statuses: []int{502}, remaining: 2600},
		{name: "quota preflight recovers", statuses: []int{200}, remaining: 4900, preflightStatus: 503, preflightFailures: 1},
		{name: "quota preflight still checks reserve", remaining: 4900, preflightStatus: 503, preflightFailures: 1, refreshedQuota: 2599},
		{name: "quota preflight HTTP failure", remaining: 4900, wantStatus: 503, preflight: "http_status", preflightStatus: 503, preflightFailures: 3},
		{name: "quota preflight permission failure", remaining: 4900, wantStatus: 403, preflight: "http_status", preflightStatus: 403, preflightFailures: 1},
		{name: "quota preflight decode failure", remaining: 4900, preflight: "rest_quota_decode_failed", preflightFailures: 1},
		{name: "quota preflight transport failure", remaining: 4900, preflight: "app_read_transport_failed", preflightFailures: 1},
		{name: "permission failure", statuses: []int{403}, remaining: 4900, wantStatus: 403},
		{name: "cancel during backoff", statuses: []int{502}, remaining: 4900, cancel: true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			ctx, cancel := context.WithTimeout(context.Background(), time.Minute)
			defer cancel()
			reset := time.Now().Add(time.Hour).Truncate(time.Second)
			var initialized atomic.Bool
			var calls atomic.Int32
			var preflightFailures atomic.Int32
			bodies := make(chan string, 3)
			fixture := appHTTPFixture(t, func(w http.ResponseWriter, r *http.Request) {
				switch r.URL.Path {
				case "/rate_limit":
					if initialized.Load() && (tc.preflightStatus != 0 || tc.preflight == "rest_quota_decode_failed") && preflightFailures.Load() < tc.preflightFailures {
						preflightFailures.Add(1)
						if tc.preflight == "rest_quota_decode_failed" {
							fmt.Fprint(w, "private invalid quota response")
						} else {
							http.Error(w, "private preflight error", tc.preflightStatus)
						}
						return
					}
					remaining := tc.remaining
					if initialized.Load() && tc.refreshedQuota != 0 {
						remaining = tc.refreshedQuota
					}
					writeRateLimits(t, w, reset, 4900, remaining)
				case "/installation/repositories":
					fmt.Fprint(w, `{"total_count":1,"repositories":[`+appRepoJSON+`]}`)
				case "/repos/fixture/repo":
					fmt.Fprint(w, appRepoJSON)
				case "/graphql":
					attempt := int(calls.Add(1)) - 1
					if attempt >= len(tc.statuses) {
						t.Error("unexpected GitHub dispatch")
						http.Error(w, "unexpected dispatch", http.StatusBadRequest)
						return
					}
					body, err := io.ReadAll(r.Body)
					var request graphqlEnvelope
					if err != nil || json.Unmarshal(body, &request) != nil || request.Variables["cursor"] != persistedCursor || request.Variables["oid"] != oid || !strings.Contains(request.Query, "gitcrawlAppQuota: rateLimit") {
						t.Error("retry lost the retained commit selection or quota guard")
					}
					bodies <- string(body)
					if status := tc.statuses[attempt]; status != http.StatusOK {
						http.Error(w, "private provider error", status)
						return
					}
					fmt.Fprintf(w, `{"data":%s}`, data)
				default:
					t.Error("unexpected request", r.URL.Path)
					w.WriteHeader(http.StatusNotFound)
				}
			})
			transport := contentRetryTransport(func(r *http.Request) (*http.Response, error) {
				if r.URL.Path == "/rate_limit" && tc.preflight == "app_read_transport_failed" && initialized.Load() {
					preflightFailures.Add(1)
					return nil, io.ErrUnexpectedEOF
				}
				return fixture.RoundTrip(r)
			})
			_, graph, err := newAppAcquisition(ctx, fixtureAppToken(), transport, privateQuotaTestDir(t))
			if err != nil {
				t.Fatal(err)
			}
			initialized.Store(true)
			var reporter Reporter
			if tc.cancel {
				reporter = func(message string) {
					if strings.Contains(message, "transient content retry") {
						cancel()
					}
				}
			}
			since := time.Date(2026, 1, 1, 0, 0, 0, 0, time.UTC)
			page, err := graph.ReadCommit(ctx, CommitQuery{
				Head:  CommitHead{Repository: "fixture/repo", NodeID: "repo-node", OID: oid},
				Since: since, Until: since.Add(24 * time.Hour), Cursor: persistedCursor,
			}, reporter)
			switch {
			case tc.wantStatus != 0:
				var failure *RequestError
				if !errors.As(err, &failure) || failure.Status != tc.wantStatus || failure.Body != "" || page.RawJSON != nil {
					t.Fatalf("expected sanitized HTTP %d, got %v", tc.wantStatus, err)
				}
				if tc.preflight != "" && (failure.Method != http.MethodGet || failure.URL != "/rate_limit") {
					t.Fatalf("quota preflight was classified as a GraphQL response: %v", err)
				}
			case tc.preflight != "":
				if err == nil || page.RawJSON != nil || strings.Contains(err.Error(), "private") {
					t.Fatalf("quota preflight failure was accepted or exposed: %v", err)
				}
			case tc.cancel:
				if !errors.Is(err, context.Canceled) || page.RawJSON != nil {
					t.Fatalf("backoff ignored cancellation: %v", err)
				}
			case tc.remaining == 2600:
				var reserve *RateLimitReserveError
				if !errors.As(err, &reserve) || reserve.RateLimit.Remaining != 2500 || page.RawJSON != nil {
					t.Fatalf("second attempt did not recheck the consumed reserve: %v", err)
				}
			case tc.refreshedQuota != 0:
				var reserve *RateLimitReserveError
				if !errors.As(err, &reserve) || reserve.RateLimit.Remaining != tc.refreshedQuota || page.RawJSON != nil {
					t.Fatalf("recovered preflight did not enforce the reserve: %v", err)
				}
			default:
				if err != nil || !page.Terminal || string(page.RawJSON) != commit {
					t.Fatalf("successful retry lost exact evidence: %+v, %v", page, err)
				}
			}
			if tc.preflight != "" {
				stages := []string{"graphql_request", "rest_preflight"}
				switch tc.preflight {
				case "rest_quota_decode_failed":
					stages = append(stages, "rest_quota_decode")
				case "app_read_transport_failed":
					stages = append(stages, "transport")
				}
				cause := RequestFailureEvidence(err)
				if cause["code"] != tc.preflight || !reflect.DeepEqual(cause["stages"], stages) {
					t.Fatalf("quota preflight was misclassified: %v", cause)
				}
			}
			if got := preflightFailures.Load(); got != tc.preflightFailures {
				t.Fatalf("quota preflight failed %d times, want %d", got, tc.preflightFailures)
			}
			if got := int(calls.Load()); got != len(tc.statuses) {
				t.Fatalf("called provider %d times, want %d", got, len(tc.statuses))
			}
			if len(bodies) > 0 {
				first := <-bodies
				for len(bodies) > 0 {
					if <-bodies != first {
						t.Fatal("retry changed the GraphQL request")
					}
				}
			}
		})
	}
}

func TestSharedAppQuotaRefreshesExpiredWindows(t *testing.T) {
	for _, tc := range []struct {
		name      string
		rest      int
		graphql   int
		want      bool
		startup   bool
		lostProbe bool
	}{
		{name: "above reserve", rest: 2501, graphql: 2600, want: true},
		{name: "below reserve", rest: 2500, graphql: 2599},
		{name: "startup refresh", graphql: 2600, want: true, startup: true},
		{name: "startup lost refresh", graphql: 2600, startup: true, lostProbe: true},
		{name: "content lost refresh", rest: 2501, graphql: 2600, want: true, lostProbe: true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			ctx, cancel := context.WithTimeout(context.Background(), 12*time.Second)
			defer cancel()
			epoch := time.Now()
			expired, fresh := epoch.Add(-time.Minute), epoch.Add(time.Hour)
			var mode atomic.Int32 // 1 for REST rollover, 2 for GraphQL rollover, 3 for startup.
			var restProbes, graphProbes, restReads, graphReads atomic.Int32
			confirmed := func(w http.ResponseWriter, remaining string) {
				w.Header().Set("X-RateLimit-Limit", "5000")
				w.Header().Set("X-RateLimit-Remaining", remaining)
				w.Header().Set("X-RateLimit-Reset", strconv.FormatInt(fresh.Unix(), 10))
				w.Header().Set("X-RateLimit-Resource", "core")
			}
			transport := appHTTPFixture(t, func(w http.ResponseWriter, r *http.Request) {
				switch r.URL.Path {
				case "/rate_limit":
					coreReset, graphReset := fresh, fresh
					core, graph := 4900, 4900
					switch mode.Load() {
					case 1:
						if restProbes.Add(1) == 1 {
							coreReset = expired
						}
						core = tc.rest
					case 2, 3:
						probe := graphProbes.Add(1)
						graph = tc.graphql
						// Startup checks GraphQL after two REST metadata requests.
						stale := int32(1)
						if mode.Load() == 3 {
							stale = 2
						}
						if probe <= stale {
							graphReset = expired
						} else if tc.lostProbe {
							fmt.Fprint(w, "{")
							return
						}
					}
					fmt.Fprintf(w, `{"resources":{"core":{"limit":5000,"remaining":%d,"reset":%d},"graphql":{"limit":5000,"remaining":%d,"reset":%d}}}`,
						core, coreReset.Unix(), graph, graphReset.Unix())
				case "/installation/repositories":
					confirmed(w, "4899")
					fmt.Fprint(w, `{"total_count":1,"repositories":[`+appRepoJSON+`]}`)
				case "/repos/fixture/repo":
					confirmed(w, "4898")
					fmt.Fprint(w, appRepoJSON)
				case "/repos/fixture/repo/issues":
					restReads.Add(1)
					fmt.Fprint(w, `[]`)
				case "/graphql":
					var request graphqlEnvelope
					if err := json.NewDecoder(r.Body).Decode(&request); err != nil {
						t.Error("invalid fixture request", err)
					}
					if request.Query == `query { rateLimit {cost remaining limit used resetAt} }` {
						t.Error("shared App acquisition attempted a charged quota probe")
						w.WriteHeader(http.StatusBadRequest)
						return
					}
					graphReads.Add(1)
					fmt.Fprintf(w, `{"data":{"repository":{"id":"fixture","nameWithOwner":"fixture/repo","defaultBranchRef":{"name":"main","target":{"oid":%q}}}}}`, strings.Repeat("a", 40))
				default:
					t.Error("unexpected provider route", r.URL.Path)
				}
			})
			if tc.startup {
				mode.Store(3)
			}
			rest, graph, err := newAppAcquisition(ctx, fixtureAppToken(), transport, privateQuotaTestDir(t))
			if tc.startup {
				if (err == nil) != tc.want || graphProbes.Load() != 3 || graphReads.Load() != 0 {
					t.Fatalf("startup quota refresh: probes=%d reads=%d err=%v", graphProbes.Load(), graphReads.Load(), err)
				}
				return
			}
			if err != nil {
				t.Fatal("initialize with fresh quota", err)
			}
			check := func(label string, err error, probes, reads, wantProbes int32) {
				t.Helper()
				var denied *RateLimitReserveError
				if probes != wantProbes || (tc.want && (err != nil || reads != 1)) ||
					(!tc.want && (!errors.As(err, &denied) || reads != 0)) {
					t.Errorf("%s: probes=%d reads=%d err=%v", label, probes, reads, err)
				}
			}
			mode.Store(1)
			_, err = rest.ReadRESTPage(ctx, RESTPageRequest{Owner: "fixture", Repo: "repo", Family: "issues", PerPage: 20}, nil)
			check("REST", err, restProbes.Load(), restReads.Load(), 2)
			mode.Store(2)
			_, err = graph.ReadCommitHead(ctx, nil)
			if tc.lostProbe {
				if err == nil || graphProbes.Load() != 2 || graphReads.Load() != 0 {
					t.Fatalf("GraphQL lost quota refresh: probes=%d reads=%d err=%v", graphProbes.Load(), graphReads.Load(), err)
				}
				return
			}
			check("GraphQL", err, graphProbes.Load(), graphReads.Load(), 2)
		})
	}
}

func TestAppQuotaRetainsLowerBalanceOverStaleProbe(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), time.Second)
	defer cancel()
	quota, err := newAppQuota(privateQuotaTestDir(t), fixtureAppToken())
	if err != nil {
		t.Fatal(err)
	}
	reset := time.Now().Add(time.Hour)
	point := RateLimitSnapshot{Limit: 40000, Remaining: 20001, ResetAt: reset}
	first, err := quota.acquire(ctx, "core")
	if err != nil {
		t.Fatal(err)
	}
	if err = first.claim(point, 20000, 1); err != nil {
		first.close()
		t.Fatal(err)
	}
	confirmed := point
	confirmed.Remaining--
	if err = first.settle(confirmed, 20000); err != nil {
		first.close()
		t.Fatal(err)
	}
	first.close()
	second, err := quota.acquire(ctx, "core")
	if err != nil {
		t.Fatal(err)
	}
	defer second.close()
	var stopped *RateLimitReserveError
	if err = second.claim(point, 20000, 1); !errors.As(err, &stopped) || stopped.RateLimit.Remaining != 20000 {
		t.Fatal("lost the confirmed quota balance across a stale probe", err)
	}
}

func TestAppQuotaKeepsDebtAcrossResetJitter(t *testing.T) {
	at := time.Unix(100, 0)
	debt := appQuotaDebt{Reset: at.Unix(), Remaining: 20000, Floor: 20000, Points: 1}
	jitter := RateLimitSnapshot{Remaining: 40000, ResetAt: at.Add(4 * time.Second)}
	debt.observe(jitter, 20000, at.Add(time.Second))
	if debt.Points != 1 || debt.Remaining != 20000 || debt.Reset != 104 {
		t.Fatal("nearby shifted reset restored quota", debt)
	}
	next := RateLimitSnapshot{Remaining: 39999, ResetAt: at.Add(time.Hour)}
	debt.observe(next, 20000, at.Add(5*time.Second))
	if debt.Points != 0 || debt.Remaining != 39999 || debt.Reset != next.ResetAt.Unix() {
		t.Fatal("next verified window did not clear expired charges", debt)
	}
}

func TestAppQuotaKeepsLowerShiftedResponse(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), time.Second)
	defer cancel()
	quota, err := newAppQuota(privateQuotaTestDir(t), fixtureAppToken())
	if err != nil {
		t.Fatal(err)
	}
	reset := time.Now().Add(time.Hour)
	start := RateLimitSnapshot{Limit: 5000, Remaining: 3000, ResetAt: reset}
	first, err := quota.acquire(ctx, "graphql")
	if err != nil {
		t.Fatal(err)
	}
	if err = first.claim(start, 2500, 100); err != nil {
		first.close()
		t.Fatal(err)
	}
	response := RateLimitSnapshot{Limit: 5200, Remaining: 2489, ResetAt: reset.Add(4 * time.Second)}
	if err = first.settle(response, 2600); err != nil {
		first.close()
		t.Fatal(err)
	}
	first.close()
	second, err := quota.acquire(ctx, "graphql")
	if err != nil {
		t.Fatal(err)
	}
	defer second.close()
	var stopped *RateLimitReserveError
	if err = second.claim(start, 2500, 100); !errors.As(err, &stopped) || stopped.RateLimit.Remaining != 2389 || stopped.Reserve != 2600 {
		t.Fatal("shifted response discarded the lower balance, higher floor or uncertain charge", err)
	}
}
