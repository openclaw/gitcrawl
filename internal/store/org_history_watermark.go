package store

import (
	"context"
	"encoding/json"
	"fmt"
	"time"
)

type OrgIncrementalIdentity struct {
	ID   int64  `json:"github_repo_id"`
	Node string `json:"node_id"`
	Name string `json:"full_name"`
}
type OrgFirstIncrementalReceipt struct {
	Repo       OrgIncrementalIdentity `json:"repository"`
	Generation string                 `json:"baseline_generation"`
	Prior      string                 `json:"prior_verified_through"`
	Through    string                 `json:"through"`
	VerifiedAt string                 `json:"verified_at"`
}

// Read the prior successful baseline before the ordinary coverage write
// changes its native counts, split check or verification marker.
func (s *Store) ConfirmedOrgHistoryThrough(ctx context.Context, repo, through string) (bool, error) {
	var confirmed bool
	q := `select exists(select 1 from ` + s.currentSource(ctx, "analytics_coverage") + ` c join analytics_collection_state a on a.name='core_baseline_verified:'||c.repository and a.value='1' where c.repository=? and c.complete=1 and c.through=?)`
	e := s.q().QueryRowContext(ctx, q, repo, through).Scan(&confirmed)
	return confirmed, e
}

// The split archive keeps a prior coverage row across unchanged checks.
// A current source pair already proves a distinct ordinary incremental.
func (s *Store) NeedsFirstOrgIncremental(ctx context.Context, repo string, providerID int64, node, generation, through string) (bool, error) {
	if generation == "" || through == "" {
		return false, nil
	}
	ok, e := s.ConfirmedOrgHistoryThrough(ctx, repo, through)
	if e != nil || !ok {
		return false, e
	}
	key := fmt.Sprintf("org_first_verified_incremental_v1:%d:%s", providerID, generation)
	raw, e := s.AnalyticsState(ctx, key)
	if e != nil {
		return false, e
	}
	if raw != "" {
		var rec OrgFirstIncrementalReceipt
		if json.Unmarshal([]byte(raw), &rec) == nil && rec.Generation == generation && rec.Repo.ID == providerID && rec.Repo.Name == repo && rec.Repo.Node == node {
			start, se := time.Parse(time.RFC3339Nano, generation)
			first, fe := time.Parse(time.RFC3339Nano, rec.Prior)
			next, ne := time.Parse(time.RFC3339Nano, rec.Through)
			current, ce := time.Parse(time.RFC3339Nano, through)
			if se == nil && fe == nil && ne == nil && ce == nil && !first.Before(start) && next.After(first) && !next.After(current) {
				return false, nil
			}
		}
	}
	var distinct bool
	e = s.q().QueryRowContext(ctx, `select exists(select 1 from analytics_coverage c where c.repository=? and c.complete=1 and julianday(c.through)>=julianday(?) and julianday(c.through)<julianday(?))`, repo, generation, through).Scan(&distinct)
	return !distinct, e
}
