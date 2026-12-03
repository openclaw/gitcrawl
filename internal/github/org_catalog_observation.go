package github

import (
	"context"
	"time"
)

// OrgCatalogObservation describes one actual managed-census HTTP response, not a
// synthetic quota estimate. Missing or invalid provider fields remain absent.
// Pass is 1 or 2 for the public directory; QuotaPreflight identifies /rate_limit.
type OrgCatalogObservation struct {
	Stage          string    `json:"stage"`
	Page           int       `json:"page"`
	Pass           int       `json:"pass,omitempty"`
	QuotaPreflight bool      `json:"quota_preflight"`
	Resource       string    `json:"resource,omitempty"` // allowlisted provider quota resource only
	SuspectCache   bool      `json:"suspect_cache,omitempty"`
	Status         int       `json:"status"`
	Date           time.Time `json:"date,omitzero"`
	Remaining      *int      `json:"remaining,omitempty"`
	Limit          *int      `json:"limit,omitempty"`
	Used           *int      `json:"used,omitempty"`
	ResetAt        time.Time `json:"reset_at,omitzero"`
	RequestID      string    `json:"request_id,omitempty"`
	RetryAfter     string    `json:"retry_after,omitempty"`
}

type orgCatalogObserverKey struct{}

// WithOrgCatalogObservation installs a synchronous per-invocation callback.
// Observations contain no provider URLs, names, raw headers or body text.
func WithOrgCatalogObservation(ctx context.Context, observe func(OrgCatalogObservation)) context.Context {
	return context.WithValue(ctx, orgCatalogObserverKey{}, observe)
}
