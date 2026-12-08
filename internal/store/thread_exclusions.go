package store

import (
	"context"
	"crypto/sha256"
	"database/sql"
	"encoding/json"
	"errors"
	"fmt"
	"path/filepath"
	"sort"
	"strings"
	"time"
)

var ErrThreadExcluded = errors.New("thread is excluded by owner policy")

func (s *Store) ensureThreadExclusionsSchema(ctx context.Context) error {
	_, err := s.q().ExecContext(ctx, `
CREATE TABLE IF NOT EXISTS thread_exclusions(
 repository TEXT NOT NULL,number INTEGER NOT NULL CHECK(number>0),kind TEXT NOT NULL,
 original_thread_id INTEGER NOT NULL,github_id TEXT NOT NULL,excluded_at TEXT NOT NULL,
 reason TEXT NOT NULL CHECK(reason='owner_requested'),plan_id TEXT NOT NULL,
 PRIMARY KEY(repository,number));
CREATE TABLE IF NOT EXISTS thread_excluded_nodes(
 node_id TEXT PRIMARY KEY,repository TEXT NOT NULL,number INTEGER NOT NULL,
 FOREIGN KEY(repository,number) REFERENCES thread_exclusions(repository,number));
`)
	if err != nil {
		return err
	}

	if s.hasTable(ctx, "analytics_review_state_coverage") && !s.hasColumn(ctx, "analytics_review_state_coverage", "owner_excluded_items") {
		_, err = s.q().ExecContext(ctx, "ALTER TABLE analytics_review_state_coverage ADD COLUMN owner_excluded_items INTEGER NOT NULL DEFAULT 0")
	}
	return err
}

func (s *Store) ensureThreadExclusionGuards(ctx context.Context) error {
	_, err := s.q().ExecContext(ctx, `
CREATE TRIGGER IF NOT EXISTS owner_excluded_thread_insert BEFORE INSERT ON threads
 WHEN EXISTS(SELECT 1 FROM thread_exclusions e JOIN repositories r ON lower(r.full_name)=e.repository WHERE r.id=NEW.repo_id AND e.number=NEW.number)
 BEGIN SELECT RAISE(ABORT,'owner_excluded_thread'); END;
CREATE TRIGGER IF NOT EXISTS owner_excluded_thread_update BEFORE UPDATE ON threads
 WHEN EXISTS(SELECT 1 FROM thread_exclusions e JOIN repositories r ON lower(r.full_name)=e.repository WHERE r.id=NEW.repo_id AND e.number=NEW.number)
 BEGIN SELECT RAISE(ABORT,'owner_excluded_thread'); END;
`)
	if err != nil {
		return err
	}
	for _, guard := range []struct{ table, name, condition, message string }{
		{"analytics_fetch_attempts", "attempt", "EXISTS(SELECT 1 FROM thread_exclusions WHERE repository=lower(NEW.repository) AND number=NEW.number)", "owner_excluded_thread"},
		{"sync_attempt_failures", "failure", "EXISTS(SELECT 1 FROM thread_exclusions e JOIN repositories r ON lower(r.full_name)=e.repository WHERE r.id=NEW.repo_id AND e.number=NEW.number)", "owner_excluded_thread"},
		{"analytics_retries", "retry", "EXISTS(SELECT 1 FROM thread_exclusions WHERE repository=lower(NEW.repository) AND number=NEW.number)", "owner_excluded_thread"},
		{"actor_identity_evidence", "identity", "EXISTS(SELECT 1 FROM thread_excluded_nodes WHERE node_id=NEW.node_id)", "owner_excluded_node"},
		{"analytics_pending_nodes", "pending_node", "EXISTS(SELECT 1 FROM thread_excluded_nodes WHERE node_id=NEW.node_id)", "owner_excluded_node"},
	} {
		if !s.hasTable(ctx, guard.table) {
			continue
		}
		for _, event := range []string{"INSERT", "UPDATE"} {
			if _, err = s.q().ExecContext(ctx, "CREATE TRIGGER IF NOT EXISTS owner_excluded_"+guard.name+"_"+event+" BEFORE "+event+" ON "+guard.table+" WHEN "+guard.condition+" BEGIN SELECT RAISE(ABORT,'"+guard.message+"'); END"); err != nil {
				return err
			}
		}
	}
	return nil
}

func (s *Store) ThreadExcluded(ctx context.Context, repository string, number int) (bool, error) {
	var excluded bool
	err := s.q().QueryRowContext(ctx, "SELECT EXISTS(SELECT 1 FROM thread_exclusions WHERE repository=lower(?) AND number=?)", repository, number).Scan(&excluded)
	return excluded, err
}
func (s *Store) NodeExcluded(ctx context.Context, id string) (bool, error) {
	var excluded bool
	err := s.q().QueryRowContext(ctx, "SELECT EXISTS(SELECT 1 FROM thread_excluded_nodes WHERE node_id=?)", id).Scan(&excluded)
	return excluded, err
}
func (s *Store) FilterExcludedNumbers(ctx context.Context, repository string, numbers []int) ([]int, error) {
	kept := make([]int, 0, len(numbers))
	if len(numbers) == 0 {
		return kept, nil
	}
	raw, err := json.Marshal(numbers)
	if err != nil {
		return nil, err
	}
	// A whole discovered page uses one native snapshot/connection checkout.
	// json_each preserves array keys, including repeated requested numbers.
	rows, err := s.q().QueryContext(ctx, `select j.value from json_each(?) j where not exists(
		select 1 from thread_exclusions x where x.repository=lower(?) and x.number=j.value
	) order by j.key`, string(raw), repository)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	for rows.Next() {
		var n int
		if err = rows.Scan(&n); err != nil {
			return nil, err
		}
		kept = append(kept, n)
	}
	if err = rows.Err(); err != nil {
		return nil, err
	}
	return kept, nil
}
func (s *Store) OwnerExcludedCount(ctx context.Context, repository string, reviewOnly bool) (int, error) {
	var n int
	err := s.q().QueryRowContext(ctx, "SELECT count(*) FROM thread_exclusions WHERE repository=lower(?) AND (?=0 OR kind='pull_request')", repository, boolInt(reviewOnly)).Scan(&n)
	return n, err
}

type PurgeTarget struct {
	Number   int      `json:"number"`
	ThreadID int64    `json:"thread_id"`
	Kind     string   `json:"kind"`
	GitHubID string   `json:"github_id"`
	Nodes    []string `json:"content_node_ids"`
}
type ThreadPurgePlan struct {
	Repository string         `json:"repository"`
	RepoID     int64          `json:"repo_id"`
	Targets    []PurgeTarget  `json:"targets"`
	Counts     map[string]int `json:"counts"`
	PlanID     string         `json:"plan_id"`
	Archive    string         `json:"archive"`
	Applied    bool           `json:"applied"`
	Reason     string         `json:"reason"`
}

// Only source-owned relationships are traversed. Shared cluster descriptions
// need their own owner repair and are refused instead of discarding peer data.
func purgeRelations(ids string) map[string]string {
	rev := "select id from thread_revisions where thread_id in (" + ids + ")"
	snapshots := "select id from thread_code_snapshots where thread_revision_id in (" + rev + ")"
	out := map[string]string{}
	for _, table := range []string{"threads", "comments", "documents", "document_embeddings", "document_summaries", "pull_request_details", "pull_request_files", "pull_request_commits", "pull_request_checks", "pull_request_review_threads", "pull_request_review_thread_revisions", "pull_request_review_thread_syncs", "thread_revisions", "thread_vectors", "thread_child_observation_memberships", "thread_child_observation_reservations", "thread_checks", "pull_request_detail_fetches", "pull_request_merge_state_events", "cluster_members", "cluster_memberships", "cluster_overrides"} {
		col := "thread_id"
		if table == "threads" {
			col = "id"
		}
		out[table] = col + " in (" + ids + ")"
	}
	out["comment_revisions"] = "comment_id in (select id from comments where thread_id in (" + ids + "))"
	for _, table := range []string{"thread_code_snapshots", "thread_fingerprints", "thread_key_summaries"} {
		out[table] = "thread_revision_id in (" + rev + ")"
	}
	for _, table := range []string{"thread_changed_files", "thread_hunk_signatures"} {
		out[table] = "snapshot_id in (" + snapshots + ")"
	}
	out["similarity_edges"] = "left_thread_id in (" + ids + ") or right_thread_id in (" + ids + ")"
	out["cluster_candidate_members"] = "thread_id in (" + ids + ")"
	return out
}

var purgeBlobColumns = map[string][]string{"comments": {"raw_json_blob_id"}, "thread_revisions": {"raw_json_blob_id"}, "thread_changed_files": {"patch_blob_id"}, "thread_code_snapshots": {"raw_diff_blob_id"}}

func (s *Store) PlanThreadPurge(ctx context.Context, repository string, numbers []int) (plan ThreadPurgePlan, err error) {
	err = s.WithTx(ctx, func(tx *Store) error {
		plan, err = tx.planThreadPurge(ctx, repository, numbers)
		return err
	})
	return plan, err
}

func (s *Store) planThreadPurge(ctx context.Context, repository string, numbers []int) (ThreadPurgePlan, error) {
	p := ThreadPurgePlan{Repository: strings.ToLower(strings.TrimSpace(repository)), Reason: "owner_requested", Counts: map[string]int{}, Targets: []PurgeTarget{}}
	if s.hasTable(ctx, "portable_metadata") {
		return p, fmt.Errorf("purge requires a native local archive")
	}
	// Delta/shared evidence requires ownership-aware removal. Refuse rather
	// than claim a purge while leaving recoverable private payloads behind.
	if s.hasTable(ctx, "record_check_observations") {
		return p, fmt.Errorf("purge requires a separate record-evidence ownership repair")
	}
	archive, err := filepath.Abs(s.path)
	if err != nil {
		return p, err
	}
	p.Archive, err = filepath.EvalSymlinks(archive)
	if err != nil {
		return p, err
	}

	if len(numbers) == 0 || len(numbers) > 100 {
		return p, fmt.Errorf("purge requires 1..100 explicit numbers")
	}
	var canonical string
	var matches int
	if err := s.q().QueryRowContext(ctx, "SELECT count(*),coalesce(min(full_name),'') FROM repositories WHERE lower(full_name)=?", p.Repository).Scan(&matches, &canonical); err != nil {
		return p, err
	}
	if matches != 1 {
		return p, fmt.Errorf("purge repository must match exactly one local identity")
	}
	repo, err := s.RepositoryByFullName(ctx, canonical)
	if err != nil {
		return p, err
	}
	p.RepoID = repo.ID
	seen := map[int]bool{}
	var ids []string
	for _, n := range numbers {
		if n <= 0 || seen[n] {
			return p, fmt.Errorf("purge numbers must be positive and unique")
		}
		seen[n] = true
		t := PurgeTarget{Number: n, Nodes: []string{}}
		var matches int
		if err := s.q().QueryRowContext(ctx, "SELECT count(*) FROM threads WHERE repo_id=? AND number=?", repo.ID, n).Scan(&matches); err != nil {
			return p, err
		}
		if matches > 1 {
			return p, fmt.Errorf("ambiguous native thread number #%d", n)
		}
		err := s.q().QueryRowContext(ctx, "SELECT id,kind,github_id FROM threads WHERE repo_id=? AND number=?", repo.ID, n).Scan(&t.ThreadID, &t.Kind, &t.GitHubID)
		if err != nil {
			return p, fmt.Errorf("purge target #%d: %w", n, err)
		}
		ids = append(ids, fmt.Sprint(t.ThreadID))
		// historyProjection normalizes GraphQL id to node_id; top-level id
		// is the REST/fullDatabaseId and must not become a node exclusion.
		nodeQueries := []string{}
		for _, rel := range []struct{ table, predicate string }{
			{"threads", fmt.Sprintf("id=%d", t.ThreadID)},
			{"comments", fmt.Sprintf("thread_id=%d", t.ThreadID)},
			{"comment_revisions", fmt.Sprintf("comment_id IN(SELECT id FROM comments WHERE thread_id=%d)", t.ThreadID)},
			{"thread_revisions", fmt.Sprintf("thread_id=%d", t.ThreadID)},
		} {
			if s.hasColumn(ctx, rel.table, "raw_json") {
				nodeQueries = append(nodeQueries, "SELECT json_extract(CASE WHEN json_valid(raw_json) THEN raw_json ELSE '{}' END,'$.node_id') node_id FROM "+rel.table+" WHERE "+rel.predicate)
			}
		}
		if len(nodeQueries) > 0 {
			rows, e := s.q().QueryContext(ctx, "SELECT DISTINCT node_id FROM ("+strings.Join(nodeQueries, " UNION ALL ")+") WHERE node_id IS NOT NULL AND node_id<>'' ORDER BY node_id")
			if e != nil {
				return p, e
			}
			for rows.Next() {
				var node string
				if e = rows.Scan(&node); e != nil {
					rows.Close()
					return p, e
				}
				t.Nodes = append(t.Nodes, node)
			}
			e = rows.Err()
			rows.Close()
			if e != nil {
				return p, e
			}
		}
		p.Targets = append(p.Targets, t)
	}
	sort.Slice(p.Targets, func(i, j int) bool { return p.Targets[i].Number < p.Targets[j].Number })
	idSQL := strings.Join(ids, ",")
	relations := purgeRelations(idSQL)
	for _, table := range []string{"clusters", "cluster_groups"} {
		if !s.hasTable(ctx, table) {
			continue
		}
		var n int
		if err = s.q().QueryRowContext(ctx, "SELECT count(*) FROM "+table+" WHERE representative_thread_id in ("+idSQL+")").Scan(&n); err != nil {
			return p, err
		}
		if n > 0 {
			return p, fmt.Errorf("purge requires a separate cluster representative repair")
		}
	}
	for _, table := range []string{"cluster_members", "cluster_memberships", "cluster_overrides"} {
		var count int
		if err = s.q().QueryRowContext(ctx, "SELECT count(*) FROM "+table+" WHERE "+relations[table]).Scan(&count); err != nil {
			return p, err
		}
		if count > 0 {
			return p, fmt.Errorf("purge requires a separate shared cluster repair")
		}
	}
	// This deliberately bounded command does not resolve ownership inside
	// retained workflow payloads. Refuse the repository surface rather than
	// guessing from today's PR head or deleting a shared run.
	if s.hasTable(ctx, "github_workflow_runs") {
		var exists bool
		if err = s.q().QueryRowContext(ctx, "SELECT EXISTS(SELECT 1 FROM github_workflow_runs WHERE repo_id=?)", p.RepoID).Scan(&exists); err != nil {
			return p, err
		}
		if exists {
			return p, fmt.Errorf("purge requires a separate repository workflow-snapshot repair")
		}
	}
	heads := []string{}
	if s.hasTable(ctx, "pull_request_details") {
		heads = append(heads, "SELECT head_sha FROM pull_request_details WHERE thread_id IN("+idSQL+")")
	}
	if s.hasTable(ctx, "thread_code_snapshots") {
		heads = append(heads, "SELECT head_sha FROM thread_code_snapshots WHERE "+relations["thread_code_snapshots"])
	}
	for _, table := range []string{"threads", "thread_revisions"} {
		if !s.hasColumn(ctx, table, "raw_json") {
			continue
		}
		for _, path := range []string{"$._graphql.headRefOid", "$.head.sha"} {
			heads = append(heads, "SELECT json_extract(CASE WHEN json_valid(raw_json) THEN raw_json ELSE '{}' END,'"+path+"') FROM "+table+" WHERE "+relations[table])
		}
	}
	if s.hasTable(ctx, "workflow_run_observation_reservations") && len(heads) > 0 {
		var n int
		if err = s.q().QueryRowContext(ctx, "SELECT count(*) FROM workflow_run_observation_reservations WHERE repo_id=? AND head_sha IN("+strings.Join(heads, " UNION ")+")", p.RepoID).Scan(&n); err != nil {
			return p, err
		}
		if n > 0 {
			return p, fmt.Errorf("purge requires a separate linked workflow-reservation repair")
		}
		p.Counts["workflow_run_observation_reservations"] = 0
	}
	// Blob-backed payloads need an identity/ownership-aware repair of their
	// own. Do not silently leave their nodes behind or read unknown blob prose.
	for table, cols := range purgeBlobColumns {
		for _, col := range cols {
			if !s.hasColumn(ctx, table, col) {
				continue
			}
			var exists bool
			if err = s.q().QueryRowContext(ctx, "SELECT EXISTS(SELECT 1 FROM "+table+" WHERE ("+relations[table]+") AND "+col+" IS NOT NULL)").Scan(&exists); err != nil {
				return p, err
			}
			if exists {
				return p, fmt.Errorf("purge requires a separate blob-backed payload repair")
			}
		}
	}

	var numeric []string
	var nodes []string
	for _, t := range p.Targets {
		numeric = append(numeric, fmt.Sprint(t.Number))
		for _, node := range t.Nodes {
			nodes = append(nodes, "'"+strings.ReplaceAll(node, "'", "''")+"'")
		}
	}

	// Node identity belongs to one conversation. Refuse corrupt/shared native
	// keys instead of deleting a peer's evidence or suppressing its enrichment.
	if len(nodes) > 0 {
		for _, table := range []string{"threads", "comments", "comment_revisions"} {
			var shared bool
			if err := s.q().QueryRowContext(ctx, "SELECT EXISTS(SELECT 1 FROM "+table+" WHERE NOT ("+relations[table]+") AND json_extract(CASE WHEN json_valid(raw_json) THEN raw_json ELSE '{}' END,'$.node_id') IN("+strings.Join(nodes, ",")+"))").Scan(&shared); err != nil {
				return p, err
			}
			if shared {
				return p, fmt.Errorf("purge refuses shared content node identities")
			}
		}
	}
	for _, table := range []string{"analytics_retries", "analytics_fetch_attempts"} {
		relations[table] = fmt.Sprintf("lower(repository)='%s' AND number IN(%s)", strings.ReplaceAll(p.Repository, "'", "''"), strings.Join(numeric, ","))
	}
	relations["sync_attempt_failures"] = fmt.Sprintf("repo_id=%d AND number IN(%s)", p.RepoID, strings.Join(numeric, ","))
	for _, table := range []string{"actor_identity_evidence", "analytics_pending_nodes"} {
		relations[table] = "node_id IN(" + strings.Join(nodes, ",") + ")"
	}

	// A durable downstream exclusion is keyed by native row ID. Refuse a tail
	// deletion that SQLite could later reuse; never create dummy rows or IDs.
	for table, predicate := range relations {
		var singleID bool
		if err := s.q().QueryRowContext(ctx, "SELECT count(*)=1 AND min(name)='id' AND min(upper(type))='INTEGER' FROM pragma_table_info(?) WHERE pk>0", table).Scan(&singleID); err != nil {
			return p, err
		}
		if singleID {
			if err := s.guardPurgeIDTail(ctx, table, predicate); err != nil {
				return p, err
			}
		}
	}
	// Hash complete selected rows, not just counts: edits between preview and
	// apply must require a new plan. Sorted tables and rowids make it stable.
	tables := make([]string, 0, len(relations))
	for table := range relations {
		tables = append(tables, table)
	}
	sort.Strings(tables)
	digest := sha256.New()
	enc := json.NewEncoder(digest)
	for _, table := range tables {
		p.Counts[table] = 0
		if !s.hasTable(ctx, table) {
			continue
		}
		rows, err := s.q().QueryContext(ctx, "SELECT * FROM "+table+" WHERE "+relations[table]+" ORDER BY rowid")
		if err != nil {
			return p, err
		}
		columns, err := rows.Columns()
		if err != nil {
			rows.Close()
			return p, err
		}
		values := make([]any, len(columns))
		pointers := make([]any, len(columns))
		for i := range values {
			pointers[i] = &values[i]
		}
		p.Counts[table] = 0
		for rows.Next() {
			if err = rows.Scan(pointers...); err != nil {
				break
			}
			if err = enc.Encode([]any{table, columns, values}); err != nil {
				break
			}
			p.Counts[table]++
		}
		rowErr := rows.Err()
		rows.Close()
		if err != nil {
			return p, err
		}
		if rowErr != nil {
			return p, rowErr
		}
	}
	if err = enc.Encode(p); err != nil {
		return p, err
	}
	p.PlanID = fmt.Sprintf("%x", digest.Sum(nil))

	return p, nil
}

func (s *Store) guardPurgeIDTail(ctx context.Context, table, predicate string) error {
	var selected, maximum sql.NullInt64
	if err := s.q().QueryRowContext(ctx, "SELECT max(id) FROM "+table+" WHERE "+predicate).Scan(&selected); err != nil {
		return err
	}
	if !selected.Valid {
		return nil
	}
	if err := s.q().QueryRowContext(ctx, "SELECT max(id) FROM "+table).Scan(&maximum); err != nil {
		return err
	}
	if selected.Int64 == maximum.Int64 {
		return fmt.Errorf("purge would permit native ID reuse in %s; a retained higher ID is required", table)
	}
	return nil
}

// PurgeThreads is owner-directed removal, not a provider deletion or successful
// fetch. Caller holds runner.lock; a single transaction fences all native writes.
func (s *Store) PurgeThreads(ctx context.Context, repository string, numbers []int, planID string) (ThreadPurgePlan, error) {
	var result ThreadPurgePlan
	if len(planID) != 64 {
		return result, fmt.Errorf("purge requires the plan_id from a fresh preview")
	}
	err := s.WithTx(ctx, func(tx *Store) error {
		if err := tx.ensureThreadExclusionsSchema(ctx); err != nil {
			return err
		}
		if err := tx.ensureThreadExclusionGuards(ctx); err != nil {
			return err
		}
		p, err := tx.planThreadPurge(ctx, repository, numbers)
		if err != nil {
			return err
		}
		if p.PlanID != planID {
			return fmt.Errorf("purge plan changed; preview again before applying")
		}
		var enabled int
		if err = tx.q().QueryRowContext(ctx, "PRAGMA foreign_keys").Scan(&enabled); err != nil {
			return err
		}
		if enabled != 1 {
			return fmt.Errorf("purge requires foreign keys")
		}
		at := time.Now().UTC().Format(time.RFC3339Nano)
		for _, t := range p.Targets {
			if tx.hasTable(ctx, "analytics_collection_state") {
				key := prAuthorTrack + fmt.Sprint(t.ThreadID)
				repo, err := tx.AnalyticsState(ctx, key)
				if err != nil {
					return err
				}
				if repo != "" {
					if err = tx.putPRAuthorWitness(ctx, repo, fmt.Sprint(t.ThreadID), ""); err != nil {
						return err
					}
					if err = tx.putReaderTransferState(ctx, key, ""); err != nil {
						return err
					}
				}
			}
			if _, err = tx.q().ExecContext(ctx, `INSERT INTO thread_exclusions(repository,number,kind,original_thread_id,github_id,excluded_at,reason,plan_id) VALUES(?,?,?,?,?,?,'owner_requested',?)`, p.Repository, t.Number, t.Kind, t.ThreadID, t.GitHubID, at, planID); err != nil {
				return err
			}
			for _, node := range t.Nodes {
				if _, err = tx.q().ExecContext(ctx, "INSERT INTO thread_excluded_nodes(node_id,repository,number) VALUES(?,?,?)", node, p.Repository, t.Number); err != nil {
					return err
				}
				for _, table := range []string{"actor_identity_evidence", "analytics_pending_nodes"} {
					if !tx.hasTable(ctx, table) {
						continue
					}
					if _, err = tx.q().ExecContext(ctx, "DELETE FROM "+table+" WHERE node_id=?", node); err != nil {
						return err
					}
				}
			}
			for _, table := range []string{"analytics_retries", "analytics_fetch_attempts"} {
				if !tx.hasTable(ctx, table) {
					continue
				}
				if _, err = tx.q().ExecContext(ctx, "DELETE FROM "+table+" WHERE lower(repository)=? AND number=?", p.Repository, t.Number); err != nil {
					return err
				}
			}
			if tx.hasTable(ctx, "sync_attempt_failures") {
				if _, err = tx.q().ExecContext(ctx, "DELETE FROM sync_attempt_failures WHERE repo_id=? AND number=?", p.RepoID, t.Number); err != nil {
					return err
				}
			}
			if _, err = tx.q().ExecContext(ctx, "DELETE FROM threads WHERE id=?", t.ThreadID); err != nil {
				return err
			}
			// Computed candidate generations are immutable except for owner
			// removal; deleting the thread above admits this deletion.
			if tx.hasTable(ctx, "cluster_candidate_members") {
				if _, err = tx.q().ExecContext(ctx, "DELETE FROM cluster_candidate_members WHERE thread_id=?", t.ThreadID); err != nil {
					return err
				}
			}
		}
		// Never turn removal of unavailable work into claimed provider completeness.
		if tx.hasTable(ctx, "analytics_review_state_coverage") {
			if _, err = tx.q().ExecContext(ctx, `UPDATE analytics_review_state_coverage SET pending_items=(SELECT count(*) FROM analytics_retries WHERE lower(repository)=? AND operation='review_state' AND resolved_at IS NULL),owner_excluded_items=(SELECT count(*) FROM thread_exclusions WHERE repository=? AND kind='pull_request'),complete=0 WHERE lower(repository)=?`, p.Repository, p.Repository, p.Repository); err != nil {
				return err
			}
		}
		result = p
		return nil
	})
	if err == nil {
		result.Applied = true
	}
	return result, err
}
