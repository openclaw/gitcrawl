package store

// The inbox is opt-in. Its exact-key state lives in the existing private
// analytics table, and its source triggers travel with the source transaction.
// Both native lineages strip change_contract_* triggers and analytics state
// from derived stores. No change-contract table IDs are allocated or reused.
import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"math"
	"strconv"
	"strings"
	"time"
)

const inboxPrefix = "native_embed_inbox_v1:"
const inboxTrig = "change_contract_native_embed_inbox_v1_"
const inboxClock = "strftime('%Y-%m-%dT%H:%M:%fZ','now')"

type InboxPolicy struct {
	RepoID                                                              int64
	OrgID, ProviderID, NodeID, Repository, Basis, Model, ApprovalDigest string
	Dimensions                                                          int
	IncludeClosed                                                       bool
}
type inboxEnrollment struct {
	Policy                                InboxPolicy
	BootstrapNumber, BootstrapID, Ceiling int64
	Seeded                                bool
	Cookie                                int64
	Shape, Epoch, JournalEpoch            string
	JournalGeneration, JournalVersion     int64
}
type InboxJob struct {
	RepoID, ThreadID, Number                     int64
	Kind, ProviderThreadID, Version, Epoch, Hash string
	Text                                         string `json:"-"`
}

// A transport owner must keep its externally managed dispatch fence from the
// final authorization check through dispatch, and check it again at settlement.
// The store never discovers credentials, calls a provider or grants model access.
type InboxAuthorize func(context.Context, *Store, InboxPolicy) error

func inboxShape() string {
	return fmt.Sprintf("%s:%d:%d", embeddingContentHashVersion, MaxEmbeddingTextBytes, MaxEmbeddingTextRunes)
}
func inboxKey(class string, id int64) string { return fmt.Sprintf("%s%s:%d", inboxPrefix, class, id) }
func (s *Store) inboxTriggers(ctx context.Context) map[string]string {
	out := map[string]string{}
	// Queue rows use a fresh nonce (not a rowid): delete/reinsert ABA cannot ack
	// a successor with the same thread number or a reused SQLite row ID.
	enqueue := func(sel string) string {
		return `INSERT INTO analytics_collection_state(name,value,updated_at) SELECT '` + inboxPrefix + `q:'||t.repo_id||':'||t.id,json_object('RepoID',t.repo_id,'ThreadID',t.id,'Number',t.number,'Kind',t.kind,'ProviderThreadID',t.github_id,'Version',lower(hex(randomblob(16)))),` + inboxClock + ` FROM ` + sel + ` AND EXISTS(SELECT 1 FROM analytics_collection_state WHERE name='` + inboxPrefix + `p:'||t.repo_id) ON CONFLICT(name) DO UPDATE SET value=excluded.value,updated_at=excluded.updated_at;`
	}
	add := func(table, op, tag, condition, sel, row string) {
		name := inboxTrig + table + "_" + tag
		w := ""
		if condition != "" {
			w = " WHEN " + condition
		}
		body := ""
		if table != "thread_vectors" {
			queueSel := sel
			summary := `(select json_extract(value,'$.Policy.Basis') from analytics_collection_state where name='` + inboxPrefix + `p:'||t.repo_id)='llm_key_summary'`
			switch table {
			case "thread_checks", "thread_revisions", "thread_key_summaries":
				queueSel += " AND " + summary
			case "threads":
				if tag == "new" {
					queueSel += " AND (OLD.raw_json IS NOT NEW.raw_json OR OLD.labels_json IS NOT NEW.labels_json OR OLD.title IS NOT NEW.title OR OLD.body IS NOT NEW.body OR OLD.kind IS NOT NEW.kind OR OLD.number IS NOT NEW.number OR OLD.repo_id IS NOT NEW.repo_id OR OLD.id IS NOT NEW.id OR OLD.github_id IS NOT NEW.github_id OR OLD.state IS NOT NEW.state OR OLD.closed_at_local IS NOT NEW.closed_at_local OR " + summary + ")"
				}
			}
			body = enqueue(queueSel)
		}
		// Node exclusions are global. Release of a node hold wakes previously
		// waiting scopes with bounded seed pages, not recurring historical scans.
		if table == "thread_excluded_nodes" {
			body += inboxGlobalNodeChange(tag)
		}
		out[name] = "CREATE TRIGGER " + name + " " + op + " ON " + table + w + " BEGIN " + body + inboxJournalSQL(table, tag, sel, row) + " END"
	}
	changed := func(cols string) string {
		a := []string{}
		for _, c := range strings.Fields(cols) {
			a = append(a, "OLD."+c+" IS NOT NEW."+c)
		}
		return strings.Join(a, " OR ")
	}
	defs := []struct{ table, cols, sel string }{{"comments", "id thread_id raw_json body author_login is_bot deleted_at created_at_gh", "threads t WHERE t.id=X.thread_id"}, {"thread_vectors", "thread_id basis model dimensions content_hash vector_backend vector_json", "threads t WHERE t.id=X.thread_id"}, {"threads", "title body kind state closed_at_local number github_id raw_json labels_json content_hash evidence_observation_sequence evidence_source_updated_at updated_at_gh updated_at observation_sequence", "threads t WHERE t.id=X.id"}, {"documents", "thread_id title body raw_text dedupe_text", "threads t WHERE t.id=X.thread_id"}, {"thread_revisions", "thread_id content_hash observation_sequence source_updated_at created_at", "thread_revisions r JOIN threads t ON t.id=r.thread_id WHERE r.id=X.id"}, {"thread_key_summaries", "thread_revision_id summary_kind key_text created_at", "thread_revisions r JOIN threads t ON t.id=r.thread_id WHERE r.id=X.thread_revision_id"}, {"thread_excluded_nodes", "node_id repository number", "threads t JOIN repositories r ON r.id=t.repo_id WHERE lower(r.full_name)=lower(X.repository) AND t.number=X.number"}, {"thread_exclusions", "repository number", "threads t JOIN repositories r ON r.id=t.repo_id WHERE lower(r.full_name)=lower(X.repository) AND t.number=X.number"}}
	if s.hasTable(ctx, "thread_checks") {
		defs = append(defs, struct{ table, cols, sel string }{"thread_checks", "thread_id evidence_observation_sequence evidence_source_updated_at evidence_complete content_evidence_source_snapshot observation_sequence checked_at evidence_source_order_key content_evidence_source_order_key", "threads t WHERE t.id=X.thread_id"})
	}
	for _, d := range defs {
		for _, e := range []struct{ op, tag, row string }{{"AFTER INSERT", "ins", "NEW"}, {"BEFORE DELETE", "del", "OLD"}, {"BEFORE UPDATE", "old", "OLD"}, {"AFTER UPDATE", "new", "NEW"}} {
			cond := ""
			if strings.Contains(e.op, "UPDATE") {
				cond = changed(d.cols)
				if d.table == "threads" {
					cond += " OR OLD.repo_id IS NOT NEW.repo_id OR OLD.id IS NOT NEW.id"
				}
			}
			if e.tag == "old" {
				ids := map[string]string{"comments": "id thread_id", "threads": "id repo_id number github_id kind", "documents": "id thread_id", "thread_revisions": "id thread_id", "thread_key_summaries": "id thread_revision_id", "thread_exclusions": "repository number", "thread_excluded_nodes": "node_id repository number", "thread_vectors": "thread_id basis model", "thread_checks": "thread_id"}
				cond = changed(ids[d.table])
			}
			add(d.table, e.op, e.tag, cond, strings.ReplaceAll(d.sel, "X.", e.row+"."), e.row)
		}
	}
	return out
}

func inboxGlobalNodeChange(op string) string {
	p := inboxPrefix
	state := "analytics_collection_state"
	from := " from " + state + " sub where sub.name glob '" + p + "p:*'"
	rid := "json_extract(sub.value,'$.Policy.RepoID')"
	seq := "(select cast(value as integer) from " + state + " where name='" + p + "s:'||" + rid + ")"
	q := "insert into " + state + " select '" + p + "s:'||" + rid + ",'1'," + inboxClock + from + " on conflict(name) do update set value=cast(value as integer)+1,updated_at=excluded.updated_at;" + "insert into " + state + " select '" + p + "e:'||" + rid + "||':'||printf('%020d'," + seq + "),json_object('seq'," + seq + ",'table','thread_excluded_nodes','op','revalidate_scope','key',null,'number',0)," + inboxClock + from + ";delete from " + state + " where name in(select '" + p + "e:'||" + rid + "||':'||printf('%020d'," + seq + "-1024)" + from + ");"
	if op == "del" || op == "old" {
		q += "update " + state + " set value=json_set(value,'$.Seeded',json('false'),'$.BootstrapNumber',-1,'$.BootstrapID',0,'$.Ceiling',(select coalesce(max(number),0) from threads where repo_id=json_extract(" + state + ".value,'$.Policy.RepoID'))) where name glob '" + p + "p:*';"
	}
	return q
}

// Each enrolled repository has its own bounded stream. Source keys and ops,
// never content/vectors, are recorded in the same SQLite transaction. Native
// consumers re-read exact keys; prefix snapshots are not publication grants.
func inboxJournalSQL(table, operation, sel, row string) string {
	if table == "threads" && (operation == "del" || operation == "old") {
		operation = "subtree_removed"
	}
	key := row + ".id"
	from := sel
	rid := "t.repo_id"
	num := "t.number"
	switch table {
	case "thread_checks":
		key = row + ".thread_id"
	case "thread_vectors":
		key = "json_array(" + row + ".thread_id," + row + ".basis," + row + ".model)"
	case "thread_exclusions", "thread_excluded_nodes":
		from = "repositories r where lower(r.full_name)=lower(" + row + ".repository)"
		rid = "r.id"
		num = row + ".number"
		key = "json_array(" + row + ".repository," + num + ")"
		if table == "thread_excluded_nodes" {
			key = row + ".node_id"
		}
	}
	source := " FROM " + from + " AND EXISTS(SELECT 1 FROM analytics_collection_state WHERE name='" + inboxPrefix + "p:'||" + rid + ")"
	seq := "(SELECT CAST(value AS INTEGER) FROM analytics_collection_state WHERE name='" + inboxPrefix + "s:'||" + rid + ")"
	return `INSERT INTO analytics_collection_state(name,value,updated_at) SELECT '` + inboxPrefix + `s:'||` + rid + `,1,` + inboxClock + source + ` ON CONFLICT(name) DO UPDATE SET value=CAST(value AS INTEGER)+1,updated_at=excluded.updated_at;` +
		`INSERT INTO analytics_collection_state(name,value,updated_at) SELECT '` + inboxPrefix + `e:'||` + rid + `||':'||printf('%020d',` + seq + `),json_object('seq',` + seq + `,'table','` + table + `','op','` + operation + `','key',` + key + `,'number',` + num + `),` + inboxClock + source + `;` +
		`DELETE FROM analytics_collection_state WHERE name IN (SELECT '` + inboxPrefix + `e:'||` + rid + `||':'||printf('%020d',` + seq + `-1024)` + source + `);`
}
func (s *Store) inboxVerify(ctx context.Context) error { return s.inboxVerifyMode(ctx, false) }
func (s *Store) inboxVerifyMode(ctx context.Context, allowMissing bool) error {
	want := s.inboxTriggers(ctx)
	rows, e := s.q().QueryContext(ctx, `select name,sql from sqlite_schema where type='trigger' and name glob ?`, inboxTrig+"*")
	if e != nil {
		return e
	}
	defer rows.Close()
	for rows.Next() {
		var n, q string
		if e = rows.Scan(&n, &q); e != nil {
			return e
		}
		if want[n] != q {
			return errors.New("native inbox trigger mismatch")
		}
		delete(want, n)
	}
	if e = rows.Err(); e != nil {
		return e
	}
	if len(want) != 0 && !allowMissing {
		return errors.New("native inbox hook missing; reconcile before resuming")
	}
	return nil
}

// A converged enrolled archive must not run DDL on an ordinary writable open.
// Validate every active subscription before using its already-qualified schema.
// Migrations require an explicit park; unknown DDL never earns a new cursor.
func (s *Store) inboxPinnedOpen(ctx context.Context) (bool, error) {
	var has bool
	if e := s.q().QueryRowContext(ctx, `select exists(select 1 from sqlite_schema where name='analytics_collection_state' and type='table')`).Scan(&has); e != nil {
		return false, e
	}
	if !has {
		return false, nil
	}
	rows, e := s.q().QueryContext(ctx, `select name from analytics_collection_state where name glob ? limit 1025`, inboxPrefix+"p:*")
	if e != nil {
		return false, e
	}
	var ids []int64
	for rows.Next() {
		var key string
		if e = rows.Scan(&key); e != nil {
			rows.Close()
			return false, e
		}
		id, e := strconv.ParseInt(strings.TrimPrefix(key, inboxPrefix+"p:"), 10, 64)
		if e != nil {
			rows.Close()
			return false, e
		}
		ids = append(ids, id)
	}
	e = rows.Err()
	rows.Close()
	if e != nil || len(ids) == 0 {
		return false, e
	}
	if len(ids) > 1024 {
		return false, errors.New("too many active inbox subscriptions")
	}
	v, e := s.schemaVersion(ctx)
	if e != nil || v != schemaVersion {
		return false, errors.New("park embedding inbox before schema migration")
	}
	if e = s.checkInboxLineage(ctx); e != nil {
		return false, e
	}
	for _, id := range ids {
		if _, e := s.inboxLoad(ctx, id); e != nil {
			return false, e
		}
	}
	return true, nil
}

func (s *Store) inboxCookie(ctx context.Context) (int64, error) {
	var cookie int64
	e := s.q().QueryRowContext(ctx, "pragma schema_version").Scan(&cookie)
	return cookie, e
}
func (s *Store) inboxLoad(ctx context.Context, id int64) (inboxEnrollment, error) {
	var p inboxEnrollment
	v, e := s.AnalyticsState(ctx, inboxKey("p", id))
	if e != nil {
		return p, e
	}
	if e = json.Unmarshal([]byte(v), &p); e != nil {
		return p, fmt.Errorf("native inbox not enrolled: %w", e)
	}
	cookie, e := s.inboxCookie(ctx)
	if e != nil {
		return p, e
	}
	if p.Policy.RepoID != id || p.Epoch == "" || p.Shape != inboxShape() {
		return p, errors.New("native inbox binding changed")
	}
	var epoch string
	var generation, version int64
	if e = s.q().QueryRowContext(ctx, "select epoch,generation,contract_version from change_contract_state where id=1").Scan(&epoch, &generation, &version); e != nil {
		return p, e
	}
	if epoch != p.JournalEpoch || generation != p.JournalGeneration || version != p.JournalVersion {
		return p, errors.New("native source journal identity changed")
	}
	if p.Cookie != cookie {
		return p, errors.New("native inbox DDL continuity lost; park and reconcile")
	}

	return p, e
}
func (s *Store) inboxSave(ctx context.Context, p inboxEnrollment) error {
	v, e := json.Marshal(p)
	if e != nil {
		return e
	}
	return s.SetAnalyticsState(ctx, inboxKey("p", p.Policy.RepoID), string(v))
}
func (s *Store) inboxCheck(ctx context.Context, p InboxPolicy, auth InboxAuthorize) error {
	if auth == nil {
		return errors.New("explicit model-egress authorization required")
	}
	if e := s.currentNativeRepositoryAuthority(ctx, p, time.Now().UTC()); e != nil {
		return e
	}
	return auth(ctx, s, p)
}
func (s *Store) currentNativeRepositoryAuthority(ctx context.Context, p InboxPolicy, now time.Time) error {
	org, _, ok := strings.Cut(p.Repository, "/")
	if !ok {
		return errors.New("invalid repo binding")
	}
	if _, _, e := s.checkOrgCodeAuthority(ctx, OrgCodeReceipt{OrgLogin: org, OrgID: p.OrgID, RepoID: p.RepoID, GitHubRepoID: p.ProviderID, NodeID: p.NodeID, FullName: p.Repository, SourceTime: now.Format(time.RFC3339Nano)}, now); e != nil {
		return e
	}
	var bound []struct {
		ID   string `json:"github_repo_id"`
		Node string `json:"node_id"`
		Name string `json:"full_name"`
	}
	raw, e := s.AnalyticsState(ctx, "org_watch_bindings_v1:"+org)
	if e != nil {
		return e
	}
	if e = orgCodeDecode(raw, &bound); e != nil {
		return e
	}
	matches := 0
	for _, b := range bound {
		if b.ID == p.ProviderID || b.Node == p.NodeID || strings.EqualFold(b.Name, p.Repository) {
			if b.ID != p.ProviderID || b.Node != p.NodeID || b.Name != p.Repository {
				return errors.New("ambiguous historical binding")
			}
			matches++
		}
	}
	if matches != 1 {
		return errors.New("historical binding not current")
	}
	return nil
}

// These persisted IDs are deliberately different on the installed split
// lineage. Its qualified port replaces this exact layout predicate, never
// upgrades/rearms an archive merely to make the predicate pass.
const inboxJournalLayout = `((contract_version=2 and exists(select 1 from change_contract_tables where table_id=15 and table_name='comments' and mode='table')) or (contract_version in (3,4) and exists(select 1 from change_contract_tables where table_id=15 and table_name='comments' and mode='rows'))) and (select count(*) from change_contract_tables where (table_id=38 and table_name='thread_checks' and mode='rows') or (table_id=39 and table_name='pull_request_detail_fetches' and mode='rows') or (table_id=46 and table_name='record_check_observations' and mode='rows'))=3`

func (s *Store) checkInboxLineage(ctx context.Context) error {
	var ok bool
	e := s.q().QueryRowContext(ctx, `select exists(select 1 from change_contract_state where id=1 and `+inboxJournalLayout+`)`).Scan(&ok)
	if e != nil {
		return e
	}
	if !ok {
		return errors.New("archive source tracking layout not admitted")
	}
	return nil
}

// EnrollEmbeddingInbox explicitly attaches hooks; default archive opens do not.
func (s *Store) EnrollEmbeddingInbox(ctx context.Context, p InboxPolicy, auth InboxAuthorize) error {
	if p.RepoID <= 0 || !orgCodePositiveID(p.OrgID) || p.ProviderID == "" || p.NodeID == "" || p.Repository == "" || p.Basis == "" || !SupportsEmbeddingBasis(p.Basis) || p.Model == "" || p.Dimensions < 1 || p.Dimensions > 16384 {
		return errors.New("invalid embedding inbox policy")
	}
	return s.WithTx(ctx, func(tx *Store) error {
		if e := tx.checkInboxLineage(ctx); e != nil {
			return e
		}
		if e := tx.inboxCheck(ctx, p, auth); e != nil {
			return e
		}
		var count int
		if e := tx.q().QueryRowContext(ctx, `select exists(select 1 from analytics_collection_state where name glob ?)`, inboxPrefix+"p:*").Scan(&count); e != nil {
			return e
		}
		parked, e := tx.AnalyticsState(ctx, inboxKey("parked", p.RepoID))
		if e != nil {
			return e
		}
		if parked != "" {
			return errors.New("parked inbox requires owner reconciliation")
		}
		if count == 0 {
			// Establish the normal purge guards before taking the DDL continuity anchor.
			if e := tx.ensureThreadExclusionGuards(ctx); e != nil {
				return e
			}
			for _, q := range tx.inboxTriggers(ctx) {
				if _, e := tx.q().ExecContext(ctx, q); e != nil {
					return e
				}
			}
		}
		if e := tx.inboxVerify(ctx); e != nil {
			return e
		}
		v, e := tx.AnalyticsState(ctx, inboxKey("p", p.RepoID))
		if e != nil {
			return e
		}
		if v != "" {
			bound, e := tx.inboxLoad(ctx, p.RepoID)
			if e != nil {
				return e
			}
			if bound.Policy != p {
				return errors.New("inbox policy differs from enrollment")
			}
			return nil
		}
		var enrolled int
		if e := tx.q().QueryRowContext(ctx, `select count(*) from (select 1 from analytics_collection_state where name glob ? limit 1024)`, inboxPrefix+"p:*").Scan(&enrolled); e != nil {
			return e
		}
		if enrolled >= 1024 {
			return errors.New("active inbox subscription limit reached")
		}
		// Provision the normal local publisher's generation schema before
		// pinning the first enrollment cookie. Existing active archives are
		// never silently migrated here.
		if enrolled == 0 {
			if e = tx.ensureClusterCandidateGenerationSchema(ctx); e != nil {
				return e
			}
		}
		var en = inboxEnrollment{Policy: p, Shape: inboxShape(), BootstrapNumber: -1}
		if e = tx.q().QueryRowContext(ctx, `select coalesce(max(number),0),lower(hex(randomblob(16))) from threads where repo_id=?`, p.RepoID).Scan(&en.Ceiling, &en.Epoch); e != nil {
			return e
		}
		if en.Cookie, e = tx.inboxCookie(ctx); e != nil {
			return e
		}
		if e = tx.q().QueryRowContext(ctx, "select epoch,generation,contract_version from change_contract_state where id=1").Scan(&en.JournalEpoch, &en.JournalGeneration, &en.JournalVersion); e != nil {
			return e
		}

		return tx.inboxSave(ctx, en)
	})
}

// Seed one bounded page. Insert only missing entries; never overwrite a newer
// change. The cursor and queue inserts commit together, including terminality.
func (s *Store) SeedEmbeddingInbox(ctx context.Context, id int64, limit int) (bool, error) {
	if limit < 1 || limit > 128 {
		return false, errors.New("invalid bootstrap page")
	}
	var done bool
	err := s.WithTx(ctx, func(tx *Store) error {
		p, e := tx.inboxLoad(ctx, id)
		if e != nil {
			return e
		}
		if p.Seeded {
			done = true
			return nil
		}
		selection := ""
		args := []any{id, p.BootstrapNumber, p.BootstrapNumber, p.BootstrapID, p.Ceiling}
		if p.JournalVersion == 4 && !p.Policy.IncludeClosed {
			selection = " and state='open' and closed_at_local is null and not exists(select 1 from thread_exclusions x where x.repository=lower(?) and x.number=threads.number)"
			args = append(args, p.Policy.Repository)
		}
		args = append(args, limit)
		rows, e := tx.q().QueryContext(ctx, `select id,number,kind,github_id,lower(hex(randomblob(16))) from threads indexed by idx_threads_repo_number where repo_id=? and number>=? and (number,id)>(?,?) and number<=?`+selection+" order by number,id limit ?", args...)
		if e != nil {
			return e
		}
		var jobs []InboxJob
		for rows.Next() {
			j := InboxJob{RepoID: id}
			if err := rows.Scan(&j.ThreadID, &j.Number, &j.Kind, &j.ProviderThreadID, &j.Version); err != nil {
				rows.Close()
				return err
			}
			jobs = append(jobs, j)
		}
		e = rows.Err()
		rows.Close()
		if e != nil {
			return e
		}
		for _, j := range jobs {
			v, _ := json.Marshal(j)
			_, e = tx.q().ExecContext(ctx, `insert into analytics_collection_state(name,value,updated_at) values(?,?,`+inboxClock+`) on conflict(name) do nothing`, fmt.Sprintf("%sq:%d:%d", inboxPrefix, id, j.ThreadID), string(v))
			if e != nil {
				return e
			}
			p.BootstrapID, p.BootstrapNumber = j.ThreadID, j.Number
		}
		p.Seeded = len(jobs) < limit
		done = p.Seeded
		return tx.inboxSave(ctx, p)
	})
	return done, err
}

func inboxJobKey(j InboxJob) string {
	return fmt.Sprintf("%sq:%d:%d", inboxPrefix, j.RepoID, j.ThreadID)
}

var ErrInboxStale = errors.New("embedding inbox source changed")

func (s *Store) inboxCurrent(ctx context.Context, p inboxEnrollment, j InboxJob) (EmbeddingTask, string, error) {
	var live bool
	e := s.q().QueryRowContext(ctx, `select exists(select 1 from threads t where t.repo_id=? and t.id=? and t.number=? and t.kind=? and t.github_id=? and (? or(t.state='open' and t.closed_at_local is null)) and not exists(select 1 from thread_exclusions where repository=lower(?) and number=t.number) )`, j.RepoID, j.ThreadID, j.Number, j.Kind, j.ProviderThreadID, p.Policy.IncludeClosed, p.Policy.Repository).Scan(&live)
	if e != nil || !live {
		return EmbeddingTask{}, "withdrawn", e
	}
	return s.inboxTask(ctx, p, j)
}
func (s *Store) inboxDelete(ctx context.Context, j InboxJob) error {
	res, e := s.q().ExecContext(ctx, `delete from analytics_collection_state where name=? and json_extract(value,'$.Version')=?`, inboxJobKey(j), j.Version)
	if e != nil {
		return e
	}
	n, e := res.RowsAffected()
	if e != nil {
		return e
	}
	if n != 1 {
		return ErrInboxStale
	}
	return nil
}

// Next removes hash-matched work, parks not-ready inputs until a genuine source
// event wakes them, and preserves every actionable job until CAS settlement.
func (s *Store) NextEmbeddingInbox(ctx context.Context, id int64, limit int, auth InboxAuthorize) ([]InboxJob, error) {
	return s.nextEmbeddingInboxWindow(ctx, id, limit, limit, auth)
}
func (s *Store) nextEmbeddingInboxWindow(ctx context.Context, id int64, limit, readyLimit int, auth InboxAuthorize) ([]InboxJob, error) {
	if limit < 1 || limit > 128 {
		return nil, errors.New("invalid inbox batch limit")
	}
	var jobs []InboxJob
	useFair := false
	e := s.WithTx(ctx, func(tx *Store) error {
		jobs = nil
		en, e := tx.inboxLoad(ctx, id)
		if e != nil {
			return e
		}
		mode, e := tx.AnalyticsState(ctx, OrgInputProofMode)
		if e != nil {
			return e
		}
		if en.JournalVersion == 4 && en.Policy.Basis == "llm_key_summary" && en.Policy.Model == "text-embedding-3-large" {
			if e = tx.inboxCheck(ctx, en.Policy, auth); e != nil {
				return e
			}
			if e = tx.requeuePriorInputWaits(ctx, en, fmt.Sprintf("native_embed_summary_wait_upgrade_v2:%d", id)); e != nil {
				return e
			}
			d := summaryVectorDependencies(id)
			if e = d.advance(ctx, tx, en.JournalEpoch, en.JournalGeneration, map[int64]bool{id: true}); e != nil {
				return e
			}
		}
		if en.JournalVersion == 4 && mode == "enabled" {
			if e = tx.seedPriorProofWaits(ctx, en); e != nil {
				return e
			}
		}
		cursorKey := fmt.Sprintf("native_embed_prefix_fair_v1:%d", id)
		last := ""
		useFair = en.JournalVersion == 4 && mode == "enabled"
		if useFair {
			last, e = tx.AnalyticsState(ctx, cursorKey)
			if e != nil {
				return e
			}
		}
		read := func(op string, edge string, n int) error {
			rows, e := tx.q().QueryContext(ctx, "select value from analytics_collection_state where name glob ? and name"+op+"? order by name limit ?", inboxKey("q", id)+":*", edge, n)
			if e != nil {
				return e
			}
			defer rows.Close()
			for rows.Next() {
				var v string
				var j InboxJob
				if e = rows.Scan(&v); e != nil {
					return e
				}
				if e = json.Unmarshal([]byte(v), &j); e != nil {
					return e
				}
				jobs = append(jobs, j)
			}
			return rows.Err()
		}
		if e = read(">", last, limit); e != nil {
			return e
		}
		if last != "" && len(jobs) < limit {
			if e = read("<=", last, limit-len(jobs)); e != nil {
				return e
			}
		}

		return nil
	})
	if e != nil {
		return nil, e
	}
	var out []InboxJob

	for _, j := range jobs {

		var candidate *InboxJob
		e = s.WithTx(ctx, func(tx *Store) error {
			candidate = nil
			work := func() error {
				p, e := tx.inboxLoad(ctx, id)
				if e != nil {
					return e
				}
				if e = tx.inboxCheck(ctx, p.Policy, auth); e != nil {
					return e
				}
				var version string
				if e = tx.q().QueryRowContext(ctx, `select coalesce((select json_extract(value,'$.Version') from analytics_collection_state where name=?),'')`, inboxJobKey(j)).Scan(&version); e != nil {
					return e
				}
				if version != j.Version {
					return nil
				}
				if j.RepoID != id {
					return ErrInboxStale
				}
				task, status, e := tx.inboxCurrent(ctx, p, j)
				if e != nil {
					return e
				}
				if status == "preparing" {
					return nil
				}
				if p.JournalVersion == 4 && p.Policy.Basis == "llm_key_summary" && p.Policy.Model == "text-embedding-3-large" {
					if e := summaryVectorDependencies(id).waitState(ctx, tx, OrgSummaryProfile{Policy: p.Policy, Model: "gpt-5.4"}, OrgSummaryJob{Number: int(j.Number), Version: j.Version}, status == "waiting"); e != nil {
						return e
					}
				}
				if status == "waiting" {
					value, _ := json.Marshal(j)
					if e := tx.SetAnalyticsState(ctx, fmt.Sprintf("%sw:%d:%d", inboxPrefix, id, j.ThreadID), string(value)); e != nil {
						return e
					}
				} else if _, e := tx.q().ExecContext(ctx, `delete from analytics_collection_state where name=?`, fmt.Sprintf("%sw:%d:%d", inboxPrefix, id, j.ThreadID)); e != nil {
					return e
				}
				if status == "ready" {
					var match bool
					e = tx.q().QueryRowContext(ctx, `select exists(select 1 from thread_vectors where thread_id=? and basis=? and model=? and dimensions=? and content_hash=? and vector_backend='openai')`, j.ThreadID, p.Policy.Basis, p.Policy.Model, p.Policy.Dimensions, task.ContentHash).Scan(&match)
					if e != nil {
						return e
					}
					if !match {
						j.Hash, j.Text, j.Epoch = task.ContentHash, task.Text, p.Epoch
						candidate = &j
						return nil
					}
					j.Hash, j.Epoch = task.ContentHash, p.Epoch
					if e := tx.inboxReceipt(ctx, j); e != nil {
						return e
					}
				}
				if e = tx.inboxDelete(ctx, j); e != nil {
					return e
				}
				return nil
			}
			if e := work(); e != nil {
				return e
			}
			if useFair {
				return tx.SetAnalyticsState(ctx, fmt.Sprintf("native_embed_prefix_fair_v1:%d", id), inboxJobKey(j))
			}
			return nil
		})
		if e != nil {
			return nil, e
		}
		if candidate != nil {
			out = append(out, *candidate)
			if len(out) == readyLimit {
				break
			}
		}
	}

	return out, nil
}

// Settle writes only a currently authorized, still-current response. A crash
// after provider acceptance but before commit may repeat billing, not rows.
func (s *Store) SettleEmbeddingInbox(ctx context.Context, j InboxJob, vector []float64, auth InboxAuthorize) error {
	return s.WithTx(ctx, func(tx *Store) error {
		p, err := tx.inboxLoad(ctx, j.RepoID)
		if err != nil {
			return err
		}
		if err = tx.inboxCheck(ctx, p.Policy, auth); err != nil {
			return err
		}
		return tx.settleInboxJob(ctx, p, j, vector)
	})
}

func (tx *Store) settleInboxJob(ctx context.Context, p inboxEnrollment, j InboxJob, vector []float64) error {
	if p.Epoch != j.Epoch || len(vector) != p.Policy.Dimensions {
		return ErrInboxStale
	}
	for _, v := range vector {
		if math.IsNaN(v) || math.IsInf(v, 0) {
			return errors.New("invalid vector")
		}
	}
	var e error
	if e = tx.inboxDelete(ctx, j); e != nil {
		return e
	}
	task, status, e := tx.inboxCurrent(ctx, p, j)
	if e != nil {
		return e
	}
	if status != "ready" || task.ContentHash != j.Hash {
		return ErrInboxStale
	}
	b, e := json.Marshal(vector)
	if e != nil {
		return e
	}
	now := time.Now().UTC().Format(time.RFC3339Nano)
	_, e = tx.q().ExecContext(ctx, `insert into thread_vectors(thread_id,basis,model,dimensions,content_hash,vector_json,vector_backend,created_at,updated_at) values(?,?,?,?,?,?,'openai',?,?) on conflict(thread_id,basis,model) do update set dimensions=excluded.dimensions,content_hash=excluded.content_hash,vector_json=excluded.vector_json,vector_backend=excluded.vector_backend,updated_at=excluded.updated_at`, j.ThreadID, p.Policy.Basis, p.Policy.Model, p.Policy.Dimensions, j.Hash, string(b), now, now)
	if e != nil {
		return e
	}
	return tx.inboxReceipt(ctx, j)
}

func (s *Store) inboxReceipt(ctx context.Context, j InboxJob) error {
	j.Text = ""
	receipt, e := json.Marshal(j)
	if e != nil {
		return e
	}
	return s.SetAnalyticsState(ctx, fmt.Sprintf("%sr:%d:%d", inboxPrefix, j.RepoID, j.ThreadID), string(receipt))
}

// Revalidate at the dispatch boundary while the transport owner holds the
// pinned grant/egress fence. Do not dispatch a cached Next result blindly.
func (s *Store) RevalidateEmbeddingInbox(ctx context.Context, j InboxJob, auth InboxAuthorize) error {
	_, err := s.RevalidateEmbeddingBatch(ctx, j.RepoID, []InboxJob{j}, auth)
	return err
}

// All contributors are read from the same source snapshot under one original
// grant. The caller still holds the cross-process dispatch/withdrawal fence.
func (s *Store) RevalidateEmbeddingBatch(ctx context.Context, id int64, jobs []InboxJob, auth InboxAuthorize) (InboxPolicy, error) {
	var policy InboxPolicy
	if len(jobs) == 0 || len(jobs) > 128 {
		return policy, errors.New("invalid native batch size")
	}
	err := s.WithTx(ctx, func(tx *Store) error {
		p, err := tx.inboxLoad(ctx, id)
		if err != nil {
			return err
		}
		policy = p.Policy
		if err = tx.inboxCheck(ctx, policy, auth); err != nil {
			return err
		}
		seen := make(map[int64]bool, len(jobs))
		for _, j := range jobs {
			if j.RepoID != id || j.Epoch != p.Epoch || seen[j.ThreadID] {
				return ErrInboxStale
			}
			seen[j.ThreadID] = true
			if err = tx.revalidateInboxJob(ctx, p, j); err != nil {
				return err
			}
		}
		return ctx.Err()
	})
	return policy, err
}
func (tx *Store) revalidateInboxJob(ctx context.Context, p inboxEnrollment, j InboxJob) error {
	var v string
	if e := tx.q().QueryRowContext(ctx, `select coalesce((select json_extract(value,'$.Version') from analytics_collection_state where name=?),'')`, inboxJobKey(j)).Scan(&v); e != nil {
		return e
	}
	task, status, e := tx.inboxCurrent(ctx, p, j)
	if e != nil {
		return e
	}
	if v != j.Version || status != "ready" || task.ContentHash != j.Hash || task.Text != j.Text {
		return ErrInboxStale
	}
	return nil
}

// InboxTransport is provided by the native owner. Fence must serialize native
// model dispatches and protect grant/egress withdrawal; it may not outlive the
// callback. No unguarded HTTP transport or background scheduler is installed.
type InboxTransport struct {
	Authorize  InboxAuthorize
	Fence      func(context.Context, func(context.Context) error) error
	Embed      func(context.Context, InboxPolicy, InboxJob) ([]float64, error)
	EmbedBatch func(context.Context, InboxPolicy, []InboxJob) ([][]float64, error)
}

func (s *Store) DrainEmbeddingInbox(ctx context.Context, id int64, limit int, tr InboxTransport) (int, error) {
	return s.DrainEmbeddingInboxWindow(ctx, id, limit, limit, tr)
}
func (s *Store) DrainEmbeddingInboxWindow(ctx context.Context, id int64, scan, limit int, tr InboxTransport) (int, error) {
	if limit < 1 || scan < limit || scan > 128 {
		return 0, errors.New("invalid queue scan or dispatch count")
	}

	if tr.Authorize == nil || tr.Fence == nil || (tr.Embed == nil && tr.EmbedBatch == nil) {
		return 0, errors.New("native dispatch, egress authority and fence required")
	}
	jobs, e := s.nextEmbeddingInboxWindow(ctx, id, scan, limit, tr.Authorize)
	if e != nil {
		return 0, e
	}
	if len(jobs) == 0 {
		return 0, nil
	}
	if tr.EmbedBatch != nil {
		count := 0
		for start := 0; start < len(jobs); start += 8 {
			group := jobs[start:min(start+8, len(jobs))]
			settled := 0
			err := tr.Fence(ctx, func(fenced context.Context) error {
				policy, err := s.RevalidateEmbeddingBatch(fenced, id, group, tr.Authorize)
				if err != nil {
					return err
				}
				vectors, err := tr.EmbedBatch(fenced, policy, group)
				if err != nil {
					return err
				}
				if len(vectors) != len(group) {
					return errors.New("native provider batch length mismatch")
				}
				return s.WithTx(fenced, func(tx *Store) error {
					settled = 0 // SQLite busy retry restarts only this local transaction.
					p, err := tx.inboxLoad(fenced, id)
					if err != nil {
						return err
					}
					if p.Policy != policy {
						return ErrInboxStale
					}
					if err = tx.inboxCheck(fenced, p.Policy, tr.Authorize); err != nil {
						return err
					}
					for i, j := range group {
						if err = tx.revalidateInboxJob(fenced, p, j); errors.Is(err, ErrInboxStale) {
							continue
						} else if err != nil {
							return err
						}
						if j.RepoID != id {
							return ErrInboxStale
						}
						if err = tx.settleInboxJob(fenced, p, j, vectors[i]); err != nil {
							return err
						}
						settled++
					}
					// Recheck external scope and its elapsed-clock deadline at commit.
					return tx.inboxCheck(fenced, p.Policy, tr.Authorize)
				})
			})

			if err != nil {
				return count, err
			}
			count += settled
		}
		return count, nil
	}

	count := 0
	for _, j := range jobs {
		e := tr.Fence(ctx, func(fenced context.Context) error {
			if e := s.RevalidateEmbeddingInbox(fenced, j, tr.Authorize); e != nil {
				return e
			}
			p, e := s.inboxLoad(fenced, id)
			if e != nil {
				return e
			}
			v, e := tr.Embed(fenced, p.Policy, j)
			if e != nil {
				return e
			}
			return s.SettleEmbeddingInbox(fenced, j, v, tr.Authorize)
		})
		if e != nil {
			return count, e
		}
		count++
	}
	return count, nil
}

// InboxChangeCursor belongs to an already authorized native snapshot, not to
// a reader account or a provider grant. Another epoch requires a new baseline.
type InboxChangeCursor struct {
	Epoch   string
	Through int64
}
type InboxChange struct {
	Seq    int64           `json:"seq"`
	Table  string          `json:"table"`
	Op     string          `json:"op"`
	Key    json.RawMessage `json:"key"`
	Number int64           `json:"number"`
}

// ReadEmbeddingInboxChanges returns a contiguous bounded interval. The caller
// separately gates reader visibility; an egress grant is never a reader grant.
// Omitted catalog/visibility and code families still require native authority.
func (s *Store) ReadEmbeddingInboxChanges(ctx context.Context, id int64, c InboxChangeCursor, limit int, readAuthority InboxAuthorize) ([]InboxChange, InboxChangeCursor, error) {
	if limit < 1 || limit > 128 || c.Through < 0 || c.Epoch == "" {
		return nil, c, errors.New("invalid inbox journal cursor or limit")
	}
	next := c
	var out []InboxChange
	e := s.WithTx(ctx, func(tx *Store) error {
		next = c
		out = nil
		p, e := tx.inboxLoad(ctx, id)
		if e != nil {
			return e
		}
		if p.Epoch != c.Epoch {
			return ErrInboxStale
		}
		if e = tx.inboxCheck(ctx, p.Policy, readAuthority); e != nil {
			return e
		}
		var high int64
		if e = tx.q().QueryRowContext(ctx, `select cast(coalesce((select value from analytics_collection_state where name=?),0) as integer)`, inboxKey("s", id)).Scan(&high); e != nil {
			return e
		}
		if c.Through < high-1024 || c.Through > high {
			return ErrInboxStale
		}
		for seq := c.Through + 1; seq <= high && len(out) < limit; seq++ {
			v, e := tx.AnalyticsState(ctx, fmt.Sprintf("%se:%d:%020d", inboxPrefix, id, seq))
			if e != nil {
				return e
			}
			var event InboxChange
			if json.Unmarshal([]byte(v), &event) != nil || event.Seq != seq {
				return ErrInboxStale
			}
			out = append(out, event)
			next.Through = seq
		}
		return nil
	})
	if e != nil {
		return nil, c, e
	}
	return out, next, nil
}

// ParkEmbeddingInbox only withdraws this repository's enrollment. Leave hooks
// for other owners; the last parked subscription removes them atomically.
func (s *Store) ParkEmbeddingInbox(ctx context.Context, id int64) error {
	return s.WithTx(ctx, func(tx *Store) error {
		if raw, e := tx.AnalyticsState(ctx, inboxKey("p", id)); e != nil || raw == "" {
			return errors.New("no active inbox to park")
		}
		if _, e := tx.q().ExecContext(ctx, `update analytics_collection_state set name=? where name=?`, inboxKey("parked", id), inboxKey("p", id)); e != nil {
			return e
		}
		var left bool
		if e := tx.q().QueryRowContext(ctx, `select exists(select 1 from analytics_collection_state where name glob ?)`, inboxPrefix+"p:*").Scan(&left); e != nil {
			return e
		}
		if left {
			return nil
		}
		if e := tx.inboxVerifyMode(ctx, true); e != nil {
			return e
		}
		for n := range tx.inboxTriggers(ctx) {
			if _, e := tx.q().ExecContext(ctx, "drop trigger if exists "+n); e != nil {
				return e
			}
		}
		return nil
	})
}
func (s *Store) CheckInboxJournal(ctx context.Context, epoch string, generation int64) error {
	var ok bool
	e := s.q().QueryRowContext(ctx, `select exists(select 1 from change_contract_state where id=1 and epoch=? and generation=? and `+inboxJournalLayout+`)`, epoch, generation).Scan(&ok)
	if e != nil {
		return e
	}
	if !ok {
		return errors.New("archive contract lineage mismatch")
	}
	return nil
}
func (s *Store) CheckInboxPolicy(ctx context.Context, p InboxPolicy) error {
	en, e := s.inboxLoad(ctx, p.RepoID)
	if e != nil {
		return e
	}
	if en.Policy != p {
		return errors.New("approved policy differs from active subscription")
	}
	return nil
}

// CheckParkPolicy can revoke a matching approval after an unknown DDL gap;
// this never certifies the interval or allows work past the gap.
func (s *Store) CheckParkPolicy(ctx context.Context, p InboxPolicy) error {
	raw, e := s.AnalyticsState(ctx, inboxKey("p", p.RepoID))
	if e != nil {
		return e
	}
	var en inboxEnrollment
	if json.Unmarshal([]byte(raw), &en) != nil || en.Policy != p {
		return errors.New("park approval differs from registered digest")
	}
	return nil
}
