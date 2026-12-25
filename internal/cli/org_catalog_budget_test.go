package cli

import (
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"strconv"
	"strings"
	"testing"
	"time"

	gh "github.com/openclaw/gitcrawl/internal/github"
)

func TestOrgCatalogBudgetAccountsEveryCensusRequest(t *testing.T) {
	now := time.Now().UTC()
	for _, mode := range []string{"fresh", "floor", "missing", "stale", "cache", "duplicate", "incomplete", "failedComparison"} {
		t.Run(mode, func(t *testing.T) {
			b := newOrgCatalogBudget()
			for i := 0; i < 6; i++ {
				l, r, u := 20000, 19999-i, i+1
				o := gh.OrgCatalogObservation{Stage: "installation", Pass: 0, Page: 1, QuotaPreflight: i%2 == 0, Status: 200, Resource: "core", Date: now, Remaining: &r, Limit: &l, Used: &u, ResetAt: now.Add(time.Hour), RequestID: fmt.Sprintf("A:B:C:D:%X", i)}
				if i >= 2 {
					o.Stage = "public_catalog"
					o.Pass = i / 2
				}
				if i == 5 {
					switch mode {
					case "floor":
						r = 10020
					case "missing":
						o.Remaining = nil
					case "stale":
						o.Date = now.Add(-time.Minute)
					case "cache":
						o.SuspectCache = true
					case "duplicate":
						o.RequestID = "A:B:C:D:0"
					case "incomplete":
						continue
					}
				}
				b.observe(o)
			}
			b.traversed = mode != "failedComparison"
			s := b.summary()
			if (s["one_hour_plus_two_renewals_headroom"] == true) != (mode == "fresh") {
				t.Fatal(mode, s)
			}
			if mode == "fresh" && (s["metadata_reads_per_peak_hour"] != 54 || s["http_requests_per_peak_hour"] != 108 || b.Reads != 3 || b.Probes != 3 || *b.Minimum != 9994) {
				t.Fatal(s)
			}
		})
	}
}
func TestOrgCatalogUnknownEvidenceNotGranted(t *testing.T) {
	if (*orgCatalogBudget)(nil).summary() != nil {
		t.Fatal("unobserved budget synthesized")
	}
	b := newOrgCatalogBudget()
	if b.summary()["evidence_complete"] != false {
		t.Fatal(b.summary())
	}
}

func TestOrgCensusReportRebuildsBoundedQuotaEvidence(t *testing.T) {
	var out bytes.Buffer
	app := New()
	app.Stdout = &out
	app.format = FormatJSON
	watch := &orgWatch{org: "example", orgID: 42}
	quota := &sliceFixture{t: t}
	calls := 0
	requestID := func(i int) string { return fmt.Sprintf("A:B:C:D:%X", i) }
	transport := orgCredentialTransport(func(req *http.Request) (*http.Response, error) {
		calls++
		now := time.Now().UTC()
		headers := make(http.Header)
		headers.Set("Date", now.Format(http.TimeFormat))
		headers.Set("X-GitHub-Request-Id", requestID((calls-1)%14+1))
		headers.Set("X-RateLimit-Limit", "20000")
		headers.Set("X-RateLimit-Remaining", "19000")
		headers.Set("X-RateLimit-Used", "1000")
		headers.Set("X-RateLimit-Reset", strconv.FormatInt(now.Add(time.Hour).Unix(), 10))
		if calls != 12 {
			headers.Set("X-RateLimit-Resource", "core")
		}
		var body string
		switch req.URL.Path {
		case "/rate_limit":
			resp, err := quota.RoundTrip(req)
			if err != nil {
				return nil, err
			}
			resp.Header = headers
			return resp, nil
		case "/installation/repositories":
			body = `{"total_count":0,"repositories":[]}`
		case "/orgs/example/repos":
			query := req.URL.Query()
			page, err := strconv.Atoi(query.Get("page"))
			if err != nil || page < 1 || page > 3 {
				return nil, fmt.Errorf("unexpected catalog page %q", query.Get("page"))
			}
			body = fmt.Sprintf(`[{"id":%d,"node_id":"R_%d","name":"r%d","full_name":"example/r%d","owner":{"type":"Organization","login":"example","id":42},"private":false,"visibility":"public"}]`, page, page, page, page)
			if page < 3 {
				next := *req.URL
				query.Set("page", strconv.Itoa(page+1))
				next.RawQuery = query.Encode()
				headers.Set("Link", "<"+next.String()+`>; rel="next"`)
			}
		default:
			return nil, fmt.Errorf("unexpected catalog request %s", req.URL.RequestURI())
		}
		return &http.Response{Request: req, StatusCode: http.StatusOK, Header: headers, Body: io.NopCloser(strings.NewReader(body))}, nil
	})
	client := gh.New(gh.Options{
		HTTPClient:    &http.Client{Transport: transport},
		TokenProvider: func(context.Context) (string, error) { return "ghs_fixture", nil },
	})
	for run := 1; run <= 2; run++ {
		out.Reset()
		if err := app.orgCensusReport(t.Context(), client, watch); err != nil {
			t.Fatal(err)
		}
		var report struct {
			Quota struct {
				Complete *bool            `json:"evidence_complete"`
				Observed orgCatalogBudget `json:"observed"`
			} `json:"catalog_quota"`
		}
		if err := json.Unmarshal(out.Bytes(), &report); err != nil {
			t.Fatal(err)
		}
		b := report.Quota.Observed
		if calls != run*14 || b.HTTP != 14 || b.Probes != 7 || b.Reads != 7 || len(b.Samples) != 12 {
			t.Fatalf("census %d, %d calls: %s", run, calls, out.Bytes())
		}
		if report.Quota.Complete == nil || *report.Quota.Complete != (run == 2) {
			t.Fatalf("census %d evidence: %s", run, out.Bytes())
		}
		for i, sample := range b.Samples {
			want := i + 1
			if i == len(b.Samples)-1 {
				want = 14
			}
			if sample.RequestID != requestID(want) {
				t.Fatalf("census %d sample %d: got %q, want %q", run, i, sample.RequestID, requestID(want))
			}
		}
	}
}
