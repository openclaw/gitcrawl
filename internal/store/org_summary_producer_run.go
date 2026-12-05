package store

import (
	"context"
	"database/sql"
	"encoding/json"
	"errors"
	"fmt"
	"strconv"
)

func summaryProducerRunKey(repo, rev int64, model, input, output string) string {
	return fmt.Sprintf("org_native_summary_producer_v1:%d:%d:%s:%s:%s", repo, rev, model, input, output)
}

type producerSummaryRun struct {
	Repository                   string `json:"repository"`
	Model                        string `json:"model"`
	Kind                         string `json:"kind"`
	Status                       string `json:"status"`
	RevisionID                   int64  `json:"revision_id"`
	Number, Selected, Summarized int
	Input                        string `json:"input_hash"`
	Output                       string `json:"output_hash"`
}

func (s *Store) orgSummaryGeneratedHere(ctx context.Context, p InboxPolicy, cur OrgSummarySelection, model string) (bool, bool, error) {
	key := summaryProducerRunKey(p.RepoID, cur.Task.RevisionID, model, cur.Task.InputHash, cur.StoredOutputHash)
	run, e := s.AnalyticsState(ctx, key)
	if e != nil {
		return false, false, e
	}
	cursor := fmt.Sprintf("org_native_summary_producer_run_cursor_v1:%d", p.RepoID)
	var more bool
	if run == "" {
		// Migrate historical producer receipts once, a bounded primary-key interval
		// per turn. Every new ordinary summary records its own direct pointer.
		mark, e := s.AnalyticsState(ctx, cursor)
		if e != nil {
			return false, false, e
		}
		var start int64
		if mark != "" {
			start, e = strconv.ParseInt(mark, 10, 64)
			if e != nil || start < 0 {
				return false, false, errors.New("invalid source summary receipt cursor")
			}
		}
		var high int64
		if e = s.q().QueryRowContext(ctx, "select coalesce(max(id),0) from summary_runs").Scan(&high); e != nil {
			return false, false, e
		}
		end := min(high, start+64)
		rows, e := s.q().QueryContext(ctx, "select id,repo_id,scope,status,stats_json from summary_runs where id>? and id<=? and repo_id=? order by id", start, end, p.RepoID)
		if e != nil {
			return false, false, e
		}
		type ref struct {
			key string
			id  int64
		}
		var refs []ref

		for rows.Next() {
			var id int64
			var repo sql.NullInt64
			var scope, state string
			var raw sql.NullString
			if e = rows.Scan(&id, &repo, &scope, &state, &raw); e != nil {
				rows.Close()
				return false, false, e
			}

			var receipt producerSummaryRun
			if repo.Valid && state == "success" && json.Unmarshal([]byte(raw.String), &receipt) == nil && receipt.Repository == p.Repository && receipt.Model == "gpt-5.4" && receipt.Kind == SummaryKindLLMKey && receipt.Status == "success" && receipt.Selected == 1 && receipt.Summarized == 1 && receipt.RevisionID > 0 && receipt.Number > 0 && scope == fmt.Sprintf("number:%d", receipt.Number) && orgCodeHex(receipt.Input, 64) && orgCodeHex(receipt.Output, 64) {
				refs = append(refs, ref{summaryProducerRunKey(repo.Int64, receipt.RevisionID, receipt.Model, receipt.Input, receipt.Output), id})
			}
		}
		e = rows.Err()
		rows.Close()
		if e != nil {
			return false, false, e
		}
		for _, v := range refs {
			// A newer summary can be produced between persisted migration pages.
			_, e = s.q().ExecContext(ctx, `insert into analytics_collection_state(name,value,updated_at)values(?,cast(? as text),strftime('%Y-%m-%dT%H:%M:%fZ','now')) on conflict(name)do update set value=excluded.value,updated_at=excluded.updated_at where cast(analytics_collection_state.value as integer)<cast(excluded.value as integer)`, v.key, v.id)
			if e != nil {
				return false, false, e
			}
		}
		if end != start {
			if e = s.SetAnalyticsState(ctx, cursor, strconv.FormatInt(end, 10)); e != nil {
				return false, false, e
			}
		}
		more = end < high
		run, e = s.AnalyticsState(ctx, key)
		if e != nil {
			return false, false, e
		}
	}
	if run == "" {
		return false, more, nil
	}
	id, e := strconv.ParseInt(run, 10, 64)
	if e != nil || id <= 0 {
		return false, false, errors.New("invalid native summary producer reference")
	}
	var raw string
	e = s.q().QueryRowContext(ctx, "select stats_json from summary_runs where id=? and repo_id=? and scope=? and status='success' and finished_at is not null", id, p.RepoID, fmt.Sprintf("number:%d", cur.Task.Number)).Scan(&raw)
	if errors.Is(e, sql.ErrNoRows) {
		return false, false, nil
	}
	if e != nil {
		return false, false, e
	}
	var v producerSummaryRun
	return json.Unmarshal([]byte(raw), &v) == nil && v.Repository == p.Repository && v.Number == cur.Task.Number && v.Model == model && v.Kind == SummaryKindLLMKey && v.Status == "success" && v.Selected == 1 && v.Summarized == 1 && v.RevisionID == cur.Task.RevisionID && v.Input == cur.Task.InputHash && v.Output == cur.StoredOutputHash, false, nil
}

// Preserve the ordinary basis's selected edition. Only the exact current
// Studio-generated summary may pass the stricter contributor proof.
func (s *Store) provedSummaryEmbedding(ctx context.Context, p inboxEnrollment, j InboxJob) (EmbeddingTask, string, error) {
	empty := EmbeddingTask{}
	var rev int64
	var kind, prompt, provider, model, input, output string
	e := s.q().QueryRowContext(ctx, `select r.id,k.summary_kind,k.prompt_version,k.provider,k.model,k.input_hash,k.output_hash from `+s.currentSource(ctx, "threads")+` t join thread_revisions r on r.id=(select latest.id from thread_revisions latest where latest.thread_id=t.id order by `+s.latestThreadRevisionConsumerOrder(ctx, "latest", "t")+` limit 1) join thread_key_summaries k on k.id=(select k2.id from thread_key_summaries k2 where k2.thread_revision_id=r.id and k2.summary_kind='llm_key_summary' order by k2.created_at desc,k2.id desc limit 1) where t.id=? and t.repo_id=? and t.number=? and `+s.threadRevisionFreshnessPredicate(ctx, "r", "t"), j.ThreadID, p.Policy.RepoID, j.Number).Scan(&rev, &kind, &prompt, &provider, &model, &input, &output)
	if errors.Is(e, sql.ErrNoRows) {
		return empty, "waiting", nil
	}
	if e != nil {
		return empty, "", e
	}
	if kind != SummaryKindLLMKey || prompt != SummaryPromptVersionV1 || provider != "openai" || model != "gpt-5.4" {
		return empty, "waiting", nil
	}
	cur, e := s.currentSummaryEvidence(ctx, OrgSummaryProfile{Policy: p.Policy, Model: model}, p.Epoch, int(j.Number), p.Policy.IncludeClosed)
	if e != nil {
		return empty, "", e
	}
	if cur.Status != "reused" || cur.Task.ThreadID != j.ThreadID || cur.Task.RevisionID != rev || cur.Task.InputHash != input || cur.StoredOutputHash != output || cur.storedText == "" {
		return empty, "waiting", nil
	}
	ok, more, e := s.orgSummaryGeneratedHere(ctx, p.Policy, cur, model)
	if e != nil {
		return empty, "", e
	}
	if !ok {
		if more {
			return empty, "preparing", nil
		}
		return empty, "waiting", nil
	}
	text, _, e := embeddingTextForBasisWithMeta(p.Policy.Basis, cur.Task.Title, "", "", "", cur.storedText)
	if e != nil || text == "" {
		return empty, "waiting", e
	}
	return EmbeddingTask{ThreadID: j.ThreadID, Text: text, ContentHash: embeddingContentHash(p.Policy.Basis, p.Policy.Model, text)}, "ready", nil
}

func (s *Store) SummaryEmbeddingNeedsQueueCheck(ctx context.Context, rid int64) (bool, error) {
	// Fixed-cost journal and checkpoint probes only. Advance the keyed source
	// interval on the next authorized step when a waiting source input exists.
	var yes bool
	e := s.q().QueryRowContext(ctx, `select exists(select 1 from change_contract_state where contract_version=4) and exists(select 1 from analytics_collection_state w where name glob ?) and (not exists(select 1 from analytics_collection_state u join analytics_collection_state p on p.name=? where u.name=? and u.value='done/'||json_extract(p.value,'$.Epoch')) or not exists(select 1 from analytics_collection_state c where c.name=? and coalesce(json_extract(c.value,'$.Repair'),0)=0 and json_extract(c.value,'$.Through') >= (select coalesce(max(last_seq),0) from change_contract_tables where table_id in(4,5,11,12,13,14,16))))`, inboxKey("w", rid)+":*", inboxKey("p", rid), fmt.Sprintf("native_embed_summary_wait_upgrade_v1:%d", rid), summaryVectorDependencies(rid).cursor).Scan(&yes)
	return yes, e
}
