package store

import (
	"context"
	"database/sql"
	"encoding/json"
	"errors"
	"strings"
)

type OrgFrontierControlRow struct{ Key, Value, UpdatedAt string }

// A bounded raw key page also advances over rows left by a rejected identity
// pass. The caller validates the attempt and exact repository ownership.
func (s *Store) OrgFrontierControlPage(ctx context.Context, prefix, after string, limit int) ([]OrgFrontierControlRow, error) {
	if !(strings.HasPrefix(prefix, "org_history_frontier_member_v1:") || strings.HasPrefix(prefix, "org_watch_slice_v1:") || strings.HasPrefix(prefix, "org_watch_debt_v1:") || strings.HasPrefix(prefix, "org_history_frontier_debt_v1:") || strings.HasPrefix(prefix, "org_history_excluded_wait_v1:")) || strings.ContainsAny(prefix, "*?[]") || limit < 1 || limit > 256 || after != "" && !strings.HasPrefix(after, prefix) {
		return nil, errors.New("invalid history control page")
	}
	rows, e := s.q().QueryContext(ctx, "select name,value,updated_at from analytics_collection_state where name glob ? and name>? order by name limit ?", prefix+"*", after, limit)
	if e != nil {
		return nil, e
	}
	defer rows.Close()
	var out []OrgFrontierControlRow
	for rows.Next() {
		var v OrgFrontierControlRow
		if e = rows.Scan(&v.Key, &v.Value, &v.UpdatedAt); e != nil {
			return nil, e
		}
		out = append(out, v)
	}
	return out, rows.Err()
}

// Previously policy-accounted targets are only returned after the owner
// exclusion is gone; the original election is never modified here.
func (s *Store) NextReleasedFrontierKey(ctx context.Context, id string) (string, string, error) {
	return s.DueReleasedFrontierKey(ctx, id, 0)
}
func (s *Store) DueReleasedFrontierKey(ctx context.Context, id string, now int64) (string, string, error) {
	var key, value string
	err := s.q().QueryRowContext(ctx, `select p.name,p.value from analytics_collection_state p where p.name glob ? and p.value<>'' and (?=0 or coalesce(json_extract(p.value,'$.NextTry'),0)<=?) and not exists(select 1 from thread_exclusions x where x.repository=lower(json_extract(p.value,'$.Repo.FullName')) and x.number=json_extract(p.value,'$.Number')) order by coalesce(json_extract(p.value,'$.NextTry'),0),p.name limit 1`, "org_history_excluded_wait_v1:"+id+":*", now, now).Scan(&key, &value)
	if errors.Is(err, sql.ErrNoRows) {
		return "", "", nil
	}
	return key, value, err
}

// Preserve both the complete active stock-reader checkpoint and a runnable
// predecessor projection. If an old source subsequently advances, its new
// genuine work is retained and the original fixed evidence remains available.
func (s *Store) SaveOrgFrontierProjection(ctx context.Context, progressKey, activeKey, ordinary, encoded string) error {
	if s.queries == nil {
		return s.WithTx(ctx, func(tx *Store) error {
			return tx.SaveOrgFrontierProjection(ctx, progressKey, activeKey, ordinary, encoded)
		})
	}
	if err := s.SetAnalyticsState(ctx, activeKey, encoded); err != nil {
		return err
	}
	return s.SetAnalyticsState(ctx, progressKey, ordinary)
}

func (s *Store) ReadOrgHistoryWitness(ctx context.Context, expected OrgHistoryWitness) (OrgHistoryWitness, bool, error) {
	raw, e := s.AnalyticsState(ctx, expected.key())
	var w OrgHistoryWitness
	if e != nil || raw == "" {
		return w, false, e
	}
	if json.Unmarshal([]byte(raw), &w) != nil {
		return w, false, errors.New("invalid existing native acquisition witness")
	}
	if w.RepositoryID != expected.RepositoryID || w.Repository != expected.Repository || w.RepositoryNode != expected.RepositoryNode || w.Kind != expected.Kind || w.Number != expected.Number || w.Node != expected.Node || w.LocalThreadID <= 0 {
		return w, false, nil
	}
	id, e := s.OrgWitnessThreadID(ctx, w)
	return w, id == w.LocalThreadID, e
}
func (s *Store) FirstUnretainedFrontierMember(ctx context.Context, prefix string, attempt int, repoID int64, repo string) (string, error) {
	var raw string
	e := s.q().QueryRowContext(ctx, `select m.value from analytics_collection_state m where m.name glob ? and json_extract(m.value,'$.Attempt')=? and (
  (json_extract(m.value,'$.Outcome')='full_history_applied' and not exists(select 1 from threads t join repositories r on r.id=t.repo_id where t.id=json_extract(m.value,'$.LocalThreadID') and t.number=json_extract(m.value,'$.Member.number') and json_extract(t.raw_json,'$.node_id')=json_extract(m.value,'$.Member.node') and r.full_name=? and r.github_repo_id=cast(? as text)))
  or (json_extract(m.value,'$.Outcome')='owner_excluded' and not exists(select 1 from thread_exclusions e where e.repository=lower(?) and e.number=json_extract(m.value,'$.Member.number')))) order by m.name limit 1`, prefix+"*", attempt, repo, repoID, repo).Scan(&raw)
	if errors.Is(e, sql.ErrNoRows) {
		return "", nil
	}
	return raw, e
}

// The installed change contract supplies an exact mutation fence across
// bounded retention pages. A standalone archive without it can verify in a
// single SQLite snapshot.
type OrgRetentionClock struct {
	Epoch                                string
	Generation, Sequence, Global, Pruned int64
}

func (s *Store) OrgRetentionClock(ctx context.Context) (OrgRetentionClock, bool, error) {
	var c OrgRetentionClock
	if !s.hasTable(ctx, "change_contract_state") {
		return c, false, nil
	}
	e := s.q().QueryRowContext(ctx, `select st.epoch,st.generation,coalesce((select max(last_seq) from change_contract_tables where table_name in ('threads','thread_exclusions','repositories')),0),seq.value,seq.pruned_through from change_contract_state st cross join change_contract_sequence seq where st.id=1 and seq.id=1 and st.contract_version>=3 and (select count(*) from change_contract_tables where table_name in ('threads','thread_exclusions','repositories') and mode='rows')=3`).Scan(&c.Epoch, &c.Generation, &c.Sequence, &c.Global, &c.Pruned)
	if errors.Is(e, sql.ErrNoRows) {
		return c, false, nil
	}
	return c, e == nil, e
}

type OrgRetentionEvent struct{ Family, Key string }

func (s *Store) OrgRetentionEvents(ctx context.Context, after, through int64) ([]OrgRetentionEvent, error) {
	rows, e := s.q().QueryContext(ctx, `select t.table_name,cast(l.row_key as text) from change_contract_log l join change_contract_tables t on t.table_id=l.table_id where l.seq>? and l.seq<=? and t.table_name in ('threads','thread_exclusions','repositories') order by l.seq`, after, through)
	if e != nil {
		return nil, e
	}
	defer rows.Close()
	var out []OrgRetentionEvent
	for rows.Next() {
		var v OrgRetentionEvent
		if e = rows.Scan(&v.Family, &v.Key); e != nil {
			return nil, e
		}
		out = append(out, v)
	}
	return out, rows.Err()
}
func (s *Store) OrgRetentionRepositoryCurrent(ctx context.Context, full string, ID int64, node string) (bool, error) {
	var ok bool
	e := s.q().QueryRowContext(ctx, "select exists(select 1 from repositories where full_name=? and github_repo_id=cast(? as text) and json_extract(raw_json,'$.node_id')=?)", full, ID, node).Scan(&ok)
	return ok, e
}
