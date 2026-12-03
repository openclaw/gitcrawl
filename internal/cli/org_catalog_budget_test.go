package cli

import (
	"fmt"
	gh "github.com/openclaw/gitcrawl/internal/github"
	"testing"
	"time"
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
