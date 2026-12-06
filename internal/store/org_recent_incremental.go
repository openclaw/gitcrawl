package store

import (
	"context"
	"database/sql"
	"encoding/json"
	"errors"
	"time"
)

const OrgVerifiedClusterCoverageInterval = 5 * time.Minute

// A verified delayed watermark can start a short routine refresh. For an
// incomplete watermark the source scheduler must also validate its saved
// verified predecessor and the unfinished lane before considering it.
type OrgClusterCoverageCandidate struct {
	Through  string
	Complete bool
}

// Select by repo/time/checkpoint only. The open-parent existence probe uses
// the repository/state index and stops at the first eligible stored vector.
func (s *Store) OrgClusterCoverageCandidates(ctx context.Context, ids []int64) (map[int64]OrgClusterCoverageCandidate, error) {
	out := map[int64]OrgClusterCoverageCandidate{}
	if len(ids) == 0 || !s.hasTable(ctx, "cluster_candidate_selection") {
		return out, nil
	}
	keys, e := json.Marshal(ids)
	if e != nil {
		return nil, e
	}
	rows, e := s.q().QueryContext(ctx, `select j.value,c.through,c.complete from json_each(?) j cross join repositories r on r.github_repo_id=cast(j.value as text)
 join `+s.currentSource(ctx, "analytics_coverage")+` c on c.repository=r.full_name
 join analytics_collection_state en on en.name='native_embed_inbox_v1:p:'||r.id
 join analytics_collection_state verified on verified.name='core_baseline_verified:'||r.full_name
 where json_valid(en.value) and json_extract(en.value,'$.Policy.RepoID')=r.id
 and json_extract(en.value,'$.Policy.ProviderID')=r.github_repo_id and json_extract(en.value,'$.Policy.Repository')=r.full_name
 and json_extract(en.value,'$.Policy.Basis')='title_original' and coalesce(json_extract(en.value,'$.Policy.IncludeClosed'),0)=0
 and ((c.complete=1 and verified.value='1' and (julianday(c.observed_at)-julianday(c.through))*86400>?)
      or (c.complete=0 and verified.value='0' and length(c.through)>0))
 and not exists(select 1 from cluster_candidate_selection selected where selected.repo_id=r.id)
 and exists(select 1 from threads t indexed by idx_threads_repo_state_closed
  where t.repo_id=r.id and t.state='open' and t.closed_at_local is null
  and not exists(select 1 from thread_exclusions x where x.repository=lower(r.full_name) and x.number=t.number)
  and exists(select 1 from thread_vectors v where v.thread_id=t.id and v.basis=json_extract(en.value,'$.Policy.Basis') and v.model=json_extract(en.value,'$.Policy.Model') and v.dimensions=json_extract(en.value,'$.Policy.Dimensions')))
 `, string(keys), OrgVerifiedClusterCoverageInterval.Seconds())
	if e != nil {
		return nil, e
	}
	defer rows.Close()
	for rows.Next() {
		var id int64
		var candidate OrgClusterCoverageCandidate
		if e = rows.Scan(&id, &candidate.Through, &candidate.Complete); e != nil {
			return nil, e
		}
		out[id] = candidate
	}
	return out, rows.Err()
}
func (s *Store) RecentOrgThrough(ctx context.Context, repo, through string) (bool, error) {
	if through == "" {
		return false, nil
	}
	var at, obs string
	e := s.q().QueryRowContext(ctx, "select c.through,c.observed_at from "+s.currentSource(ctx, "analytics_coverage")+" c join analytics_collection_state b on b.name='core_baseline_verified:'||c.repository and b.value='1' where c.repository=? and c.through=? and c.complete=1", repo, through).Scan(&at, &obs)
	if errors.Is(e, sql.ErrNoRows) {
		return false, nil
	}
	if e != nil {
		return false, e
	}
	a, e := time.Parse(time.RFC3339Nano, at)
	if e != nil {
		return false, e
	}
	b, e := time.Parse(time.RFC3339Nano, obs)
	if e != nil {
		return false, e
	}
	return !b.Before(a) && b.Sub(a) <= OrgVerifiedClusterCoverageInterval, nil
}
