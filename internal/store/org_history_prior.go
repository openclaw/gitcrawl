package store

import (
	"context"
	"database/sql"
	"encoding/json"
	"errors"
	"fmt"
	"strconv"
	"time"
)

type OrgHistoryRunEvidence struct {
	ID                              int64
	Scope, Stats, Started, Finished string
}
type OrgHistoryMembership struct {
	Generation, Acknowledged, AttemptFinished string
	Run                                       OrgHistoryRunEvidence
}
type OrgHistoryObservedRow struct{ At, Hash, Check string }

// The member acknowledges the source's exact-number history operation, which
// requires successful full application. A missing/released owner exclusion is
// never itself a completed provider observation.
func (s *Store) OrgPriorHistoryMembership(ctx context.Context, scope OrgHistoryWitness, memberKey string) (OrgHistoryMembership, bool, error) {
	var m OrgHistoryMembership
	e := s.q().QueryRowContext(ctx, "select value,updated_at from analytics_collection_state where name=?", memberKey).Scan(&m.Generation, &m.Acknowledged)
	if errors.Is(e, sql.ErrNoRows) {
		return m, false, nil
	}
	if e != nil {
		return m, false, e
	}
	generation, ge := time.Parse(time.RFC3339Nano, m.Generation)
	ack, ae := time.Parse(time.RFC3339Nano, m.Acknowledged)
	if ge != nil || ae != nil || ack.Before(generation) {
		return m, false, nil
	}
	// Read attempts for this exact owner and number, using the native item index.
	rows, e := s.q().QueryContext(ctx, `select started_at,finished_at,evidence_json from analytics_fetch_attempts where repository=? and number=? and operation='graphql_history' and status='success' order by id desc`, scope.Repository, scope.Number)
	if e != nil {
		return m, false, e
	}
	var start, stats string
	for rows.Next() {
		var beg, end, evidence string
		if e = rows.Scan(&beg, &end, &evidence); e != nil {
			rows.Close()
			return m, false, e
		}
		t, be := time.Parse(time.RFC3339Nano, beg)
		finish, fe := time.Parse(time.RFC3339Nano, end)
		if be != nil || fe != nil || t.After(finish) || finish.After(ack) {
			continue
		}
		if t.Before(generation) {
			continue
		}
		start, stats, m.AttemptFinished = beg, evidence, end
		break
	}
	e = rows.Err()
	rows.Close()
	if e != nil || start == "" {
		return m, false, e
	}
	e = s.q().QueryRowContext(ctx, `select sr.id,sr.scope,sr.stats_json,sr.started_at,sr.finished_at from repositories r join sync_runs sr on sr.repo_id=r.id where r.full_name=? and r.github_repo_id=? and sr.status='success' and sr.started_at=? and sr.stats_json=? order by sr.id desc limit 1`, scope.Repository, strconv.FormatInt(scope.RepositoryID, 10), start, stats).Scan(&m.Run.ID, &m.Run.Scope, &m.Run.Stats, &m.Run.Started, &m.Run.Finished)
	if errors.Is(e, sql.ErrNoRows) {
		return m, false, nil
	}
	if e != nil {
		return m, false, e
	}
	ran, re := time.Parse(time.RFC3339Nano, m.Run.Finished)
	done, _ := time.Parse(time.RFC3339Nano, m.AttemptFinished)
	return m, re == nil && !ran.After(done), nil
}
func (s *Store) OrgPriorRunMember(ctx context.Context, r OrgHistoryRunEvidence, repository string, number int) (bool, error) {
	var found int
	e := s.q().QueryRowContext(ctx, `select exists(select 1 from analytics_fetch_attempts where repository=? and number=? and operation='graphql_history' and status='success' and started_at=? and evidence_json=?)`, repository, number, r.Started, r.Stats).Scan(&found)
	return found == 1, e
}
func (s *Store) OrgPriorParent(ctx context.Context, id int64, full string, n int) (int64, int64, string, error) {
	var local, thread int64
	var kind string
	e := s.q().QueryRowContext(ctx, `select r.id,t.id,t.kind from repositories r join threads t on t.repo_id=r.id where r.github_repo_id=? and r.full_name=? and t.number=?`, strconv.FormatInt(id, 10), full, n).Scan(&local, &thread, &kind)
	if errors.Is(e, sql.ErrNoRows) {
		return 0, 0, "", nil
	}
	return local, thread, kind, e
}
func (s *Store) OrgPriorObservation(ctx context.Context, family, key, begin, end string) (OrgHistoryObservedRow, bool, error) {
	var o OrgHistoryObservedRow
	rows, e := s.q().QueryContext(ctx, `select observed_at,coalesce(evidence_sha256,''),check_json from record_check_observations where source_table=? and source_key=? and (source_table<>'pull_request_review_thread_syncs' or json_type(check_json,'$.review_thread_ids_json')='text') and substr(observed_at,1,19)>=substr(?,1,19) and substr(observed_at,1,19)<=substr(?,1,19) order by id`, family, key, begin, end)
	if e != nil {
		return o, false, e
	}
	defer rows.Close()
	first, fe := time.Parse(time.RFC3339Nano, begin)
	last, le := time.Parse(time.RFC3339Nano, end)
	if fe != nil || le != nil {
		return o, false, nil
	}
	seen := false
	for rows.Next() {
		var cur OrgHistoryObservedRow
		if e = rows.Scan(&cur.At, &cur.Hash, &cur.Check); e != nil {
			return o, false, e
		}
		at, e := time.Parse(time.RFC3339Nano, cur.At)
		if e != nil || at.Before(first) || at.After(last) {
			continue
		}
		if seen {
			if cur == o {
				continue
			}
			return o, false, nil
		}
		seen = true
		o = cur
	}
	return o, seen, rows.Err()
}
func (s *Store) OrgPriorObservationsEnabled(ctx context.Context) bool {
	return s.hasTable(ctx, "record_check_observations") && s.hasTable(ctx, "record_evidence_blobs")
}
func PriorHistoryThreadKey(repo int64, kind string, number int) string {
	return fmt.Sprintf("%d/%s/%d", repo, kind, number)
}
func (o OrgHistoryObservedRow) Sequence() int64 {
	var v struct {
		Sequence int64 `json:"observation_sequence"`
	}
	if json.Unmarshal([]byte(o.Check), &v) != nil {
		return 0
	}
	return v.Sequence
}
