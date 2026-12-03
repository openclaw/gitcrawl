package cli

import (
	"context"
	"encoding/json"
	"fmt"
	"time"

	gh "github.com/openclaw/gitcrawl/internal/github"
)

// The public catalog and the installation list are separate authorization
// sources, even when both use the same managed core quota. This diagnostic is
// not a reader grant, and it never enters the archive's v1 public grant row.
type orgCatalogBudget struct {
	Transport   string                     `json:"transport"`
	HTTP        int                        `json:"http_responses"`
	Reads       int                        `json:"metadata_responses"`
	Probes      int                        `json:"quota_preflight_responses"`
	Minimum     *int                       `json:"minimum_remaining_above_reserve,omitempty"`
	LatestReset time.Time                  `json:"latest_reset_at,omitzero"`
	Fresh       bool                       `json:"all_responses_fresh_and_identified"`
	Samples     []gh.OrgCatalogObservation `json:"samples"`
	// Keep output bounded even for thousands of installation repositories.
	seen      map[string]struct{}
	traversed bool
	stages    [3]int
}

const orgRenewalSeconds = 210

func newOrgCatalogBudget() *orgCatalogBudget {
	return &orgCatalogBudget{Transport: "managed_installation", Fresh: true, seen: map[string]struct{}{}}
}
func (b *orgCatalogBudget) observe(o gh.OrgCatalogObservation) {
	b.HTTP++
	if o.QuotaPreflight {
		b.Probes++
	} else {
		b.Reads++
		switch {
		case o.Stage == "installation" && o.Pass == 0:
			b.stages[0]++
		case o.Stage == "public_catalog" && o.Pass == 1:
			b.stages[1]++
		case o.Stage == "public_catalog" && o.Pass == 2:
			b.stages[2]++
		default:
			b.Fresh = false
		}
	}
	now := time.Now()
	_, duplicate := b.seen[o.RequestID]
	if len(b.seen) < 4096 {
		b.seen[o.RequestID] = struct{}{}
	} else {
		b.Fresh = false
	}
	if o.Resource != "core" || o.SuspectCache || o.RequestID == "" || duplicate || o.Status != 200 || o.RetryAfter != "" || o.Date.IsZero() || o.Date.After(now.Add(5*time.Second)) || now.Sub(o.Date) > 15*time.Second || !o.ResetAt.After(now) || o.Limit == nil || o.Remaining == nil || o.Used == nil {
		b.Fresh = false
	} else {
		l, r, u := *o.Limit, *o.Remaining, *o.Used
		if l <= 0 || r < 0 || r > l || u < 0 || u > l {
			b.Fresh = false
		} else {
			left := r - max(analyticsCoreReserve, l/2+l%2)
			if b.Minimum == nil || left < *b.Minimum {
				b.Minimum = &left
			}
		}
	}
	if o.ResetAt.After(b.LatestReset) {
		b.LatestReset = o.ResetAt
	}
	if len(b.Samples) < 12 {
		b.Samples = append(b.Samples, o)
	} else {
		b.Samples[11] = o
	}
}
func (b *orgCatalogBudget) summary() map[string]any {
	if b == nil {
		return nil
	}
	valid := b.traversed && b.Fresh && b.stages[0] > 0 && b.stages[1] > 0 && b.stages[1] == b.stages[2] && b.Probes == b.Reads && b.Minimum != nil
	const perHour = (3600 + orgRenewalSeconds - 1) / orgRenewalSeconds
	return map[string]any{"observed": b, "evidence_complete": valid, "lease_seconds": int(orgFreshness / time.Second), "planning_interval_seconds": orgRenewalSeconds, "metadata_reads_per_peak_hour": perHour * b.Reads, "http_requests_per_peak_hour": perHour * b.HTTP, "one_hour_plus_two_renewals_headroom": valid && *b.Minimum >= (perHour+2)*b.HTTP}
}
func catalogContext(ctx context.Context, w *orgWatch) context.Context {
	w.catalogBudget = newOrgCatalogBudget()
	return gh.WithOrgCatalogObservation(ctx, w.catalogBudget.observe)
}
func (a *App) reportOrgCensusFailure(w *orgWatch, e error) {
	msg := map[string]any{"event": "org_catalog_preflight_failed", "catalog_quota": w.catalogBudget.summary()}
	if at := gh.OrgRetryAt(e, time.Now()); !at.IsZero() {
		msg["not_before"] = at.UTC()
	}
	raw, _ := json.Marshal(msg)
	fmt.Fprintln(a.Stderr, string(raw))
}
