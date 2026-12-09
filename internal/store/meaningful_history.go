package store

import (
	"context"
	"crypto/sha256"
	"database/sql"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"reflect"
	"strconv"
	"strings"
)

const meaningfulHistoryKey = "thread_meaningful_history_merge_floor_v1"
const contentRevisionFamily = "thread_content_revision"

// Existing overlay triggers keep their names and ABI. They can still update
// freshness and scheduling state; their forensic side inserts stop here.
const meaningfulHistoryGuard = "record_meaningful_history_v1"
const meaningfulHistoryGuardSQL = "CREATE TRIGGER " + meaningfulHistoryGuard + " BEFORE INSERT ON record_check_observations WHEN NEW.source_table NOT IN ('thread_content_revision','repository_metric_observation') BEGIN SELECT RAISE(IGNORE); END"

func (s *Store) meaningfulHistoryFloor(ctx context.Context) (*int64, error) {
	value, err := s.AnalyticsState(ctx, meaningfulHistoryKey)
	if err != nil {
		return nil, err
	}
	var ddl string
	err = s.q().QueryRowContext(ctx, "select sql from sqlite_schema where type='trigger' and name=?", meaningfulHistoryGuard).Scan(&ddl)
	if value == "" && errors.Is(err, sql.ErrNoRows) {
		return nil, nil
	}
	floor, parseErr := strconv.ParseInt(value, 10, 64)
	if err != nil || ddl != meaningfulHistoryGuardSQL || parseErr != nil || floor < 0 || strconv.FormatInt(floor, 10) != value {
		return nil, errors.New("meaningful thread history marker and guard disagree")
	}
	return &floor, nil
}
func (s *Store) loadMeaningfulHistory(ctx context.Context) error {
	if !s.recordChecks {
		return nil
	}
	floor, err := s.meaningfulHistoryFloor(ctx)
	if err != nil {
		return err
	}
	s.meaningfulMergeFloor = floor
	return nil
}

// EnableMeaningfulHistory affects future writes only. Its sole schema change
// is an insertion guard on the existing v4 check family. Paged file state and
// an enrolled embedding worker retain their verified values across that DDL.
func (s *Store) EnableMeaningfulHistory(ctx context.Context) error {
	if !s.recordChecks || s.hasTable(ctx, "portable_metadata") {
		return errors.New("meaningful history requires a native split archive")
	}
	err := s.withTxOnce(ctx, func(tx *Store) error {
		if _, err := tx.q().ExecContext(ctx, "update analytics_collection_state set value=value where 0"); err != nil {
			return err
		}
		if err := tx.loadMeaningfulHistory(ctx); err != nil {
			return err
		}
		if tx.meaningfulMergeFloor != nil {
			return nil
		}
		var protected bool
		if err := tx.q().QueryRowContext(ctx, `select exists(select 1 from analytics_collection_state where name in (?,?,?) or name glob 'native_embed_inbox_v1:p:*' or name glob ? or name glob ?)`, OrgInputProofMode, nativeInputCookieKey, OrgCodePagingMode, orgCodeSealPrefix+"*", orgCodePageKey+"*").Scan(&protected); err != nil {
			return err
		}
		if protected {
			before, err := tx.inputGuardCookie(ctx)
			if err != nil {
				return err
			}
			pinned, err := tx.inboxPinnedOpen(ctx)
			if err != nil {
				return err
			}
			mode, err := tx.AnalyticsState(ctx, OrgInputProofMode)
			if err != nil {
				return err
			}
			stamp, err := tx.AnalyticsState(ctx, nativeInputCookieKey)
			if err != nil {
				return err
			}
			if mode != "" || stamp != "" {
				var index string
				if err = tx.q().QueryRowContext(ctx, "select sql from sqlite_schema where type='index' and name=?", nativeInputIndexName).Scan(&index); err != nil {
					return err
				}
				if !pinned || index != nativeInputIndexSQL || mode != "enabled" || stamp != strconv.FormatInt(before, 10) {
					return errors.New("source chronology proof requires reconciliation")
				}
			}
			after, err := tx.advanceInputSchema(ctx, before, meaningfulHistoryGuardSQL)
			if err != nil {
				return err
			}
			if mode == "enabled" {
				if err = tx.SetAnalyticsState(ctx, nativeInputCookieKey, strconv.FormatInt(after, 10)); err != nil {
					return err
				}
			}
		} else if _, err := tx.q().ExecContext(ctx, meaningfulHistoryGuardSQL); err != nil {
			return err
		}
		var floor int64
		if err := tx.q().QueryRowContext(ctx, "select coalesce(max(id),0) from pull_request_merge_state_events").Scan(&floor); err != nil {
			return err
		}
		return tx.SetAnalyticsState(ctx, meaningfulHistoryKey, strconv.FormatInt(floor, 10))
	})
	if err != nil {
		return err
	}
	return s.loadMeaningfulHistory(ctx)
}

type threadMilestone struct {
	Number int    `json:"number"`
	Title  string `json:"title"`
	State  string `json:"state"`
	Due    string `json:"due_on"`
	URL    string `json:"url"`
}
type authoredThreadState struct {
	StateReason string           `json:"state_reason"`
	Locked      *bool            `json:"locked"`
	LockReason  string           `json:"lock_reason"`
	Milestone   *threadMilestone `json:"milestone"`

	Repository     string   `json:"repository"`
	LocalRepoID    string   `json:"local_repo_id"`
	GitHubRepoID   string   `json:"github_repo_id"`
	RepositoryNode string   `json:"repository_node_id"`
	ThreadID       string   `json:"thread_id"`
	GitHubID       string   `json:"github_id"`
	Node           string   `json:"node_id"`
	Number         int      `json:"number"`
	Kind           string   `json:"kind"`
	Title          string   `json:"title"`
	Author         string   `json:"author_login"`
	AuthorType     string   `json:"author_type"`
	Association    string   `json:"author_association"`
	URL            string   `json:"html_url"`
	Labels         []string `json:"labels"`
	Assignees      []string `json:"assignees"`
	State          string   `json:"state"`
	Draft          bool     `json:"is_draft"`
	Created        string   `json:"created_at_gh"`
	Closed         string   `json:"closed_at_gh"`
	Merged         string   `json:"merged_at_gh"`
	MergedBy       string   `json:"merged_by"`
	MergeCommit    string   `json:"merge_commit_sha"`
	ClosedLocal    string   `json:"closed_at_local"`
	CloseReason    string   `json:"close_reason_local"`
	BodySHA        string   `json:"body_sha256"`
}
type threadContentRevision struct {
	authoredThreadState
	Schema                                      string `json:"schema"`
	SourceUpdated                               string `json:"updated_at_gh"`
	observed                                    string
	body                                        string
	hasStateReason, hasLockReason, hasMilestone bool
}

func (s *Store) threadContentRevision(ctx context.Context, id int64) (*threadContentRevision, error) {
	v := &threadContentRevision{Schema: "gitcrawl.thread-content-revision.v1"}
	var labels, assignees, milestone, detailMerge, detailBy, detailCommit string
	var locked sql.NullBool
	err := s.q().QueryRowContext(ctx, `select r.full_name,cast(r.id as text),coalesce(r.github_repo_id,''),coalesce(json_extract(case when json_valid(r.raw_json) then r.raw_json end,'$.node_id'),''),
    cast(t.id as text),t.github_id,coalesce(json_extract(j,'$.node_id'),json_extract(j,'$._graphql.id'),''),t.number,t.kind,t.title,coalesce(t.body,''),coalesce(t.author_login,''),coalesce(t.author_type,''),coalesce(t.author_association,''),t.html_url,t.labels_json,t.assignees_json,t.state,t.is_draft,
    coalesce(t.created_at_gh,''),coalesce(t.closed_at_gh,''),coalesce(t.merged_at_gh,''),coalesce(json_extract(j,'$.merged_by.login'),json_extract(j,'$._graphql.mergedBy.login'),''),coalesce(json_extract(j,'$.merge_commit_sha'),json_extract(j,'$._graphql.mergeCommit.oid'),''),coalesce(t.closed_at_local,''),coalesce(t.close_reason_local,''),
    coalesce(t.updated_at_gh,''),t.updated_at,
    coalesce(json_extract(j,'$.state_reason'),json_extract(j,'$._graphql.stateReason'),''),coalesce(json_extract(j,'$.locked'),json_extract(j,'$._graphql.locked')),
    coalesce(json_extract(j,'$.active_lock_reason'),json_extract(j,'$._graphql.activeLockReason'),''),coalesce(json_extract(j,'$.milestone'),json_extract(j,'$._graphql.milestone'),''),
    coalesce(json_extract(detail,'$.merged_at'),json_extract(detail,'$._graphql_pr.mergedAt'),''),
    coalesce(json_extract(detail,'$.merged_by.login'),json_extract(detail,'$._graphql_pr.mergedBy.login'),''),
    coalesce(json_extract(detail,'$.merge_commit_sha'),json_extract(detail,'$._graphql_pr.mergeCommit.oid'),''),
    coalesce(json_type(j,'$.state_reason'),json_type(j,'$._graphql.stateReason')) is not null,
    coalesce(json_type(j,'$.active_lock_reason'),json_type(j,'$._graphql.activeLockReason')) is not null,
    coalesce(json_type(j,'$.milestone'),json_type(j,'$._graphql.milestone')) is not null
    from (select threads.*,case when json_valid(raw_json) then raw_json end j from threads where id=?) t join repositories r on r.id=t.repo_id
    left join (select thread_id,case when json_valid(raw_json) then raw_json end detail from pull_request_details) d on d.thread_id=t.id`, id).Scan(
		&v.Repository, &v.LocalRepoID, &v.GitHubRepoID, &v.RepositoryNode, &v.ThreadID, &v.GitHubID, &v.Node, &v.Number, &v.Kind, &v.Title, &v.body, &v.Author, &v.AuthorType, &v.Association, &v.URL, &labels, &assignees, &v.State, &v.Draft,
		&v.Created, &v.Closed, &v.Merged, &v.MergedBy, &v.MergeCommit, &v.ClosedLocal, &v.CloseReason, &v.SourceUpdated, &v.observed, &v.StateReason, &locked, &v.LockReason, &milestone, &detailMerge, &detailBy, &detailCommit, &v.hasStateReason, &v.hasLockReason, &v.hasMilestone)
	if err != nil {
		return nil, err
	}
	// REST can supply a provisional test-merge SHA on an open PR. Only an
	// actual source merge can attribute a completed merger or merge commit.
	v.StateReason = strings.ToLower(v.StateReason)
	v.LockReason = strings.ReplaceAll(strings.ToLower(v.LockReason), "-", "_")
	if locked.Valid {
		v.Locked = &locked.Bool
	}
	if milestone != "" {
		var m struct {
			Number                   int
			Title, State, URL, DueOn string
			Due                      string `json:"due_on"`
			HTML                     string `json:"html_url"`
		}
		if err = json.Unmarshal([]byte(milestone), &m); err != nil {
			return nil, err
		}
		if m.DueOn == "" {
			m.DueOn = m.Due
		}
		if m.HTML != "" {
			m.URL = m.HTML
		}
		v.Milestone = &threadMilestone{Number: m.Number, Title: m.Title, State: strings.ToLower(m.State), URL: m.URL, Due: m.DueOn}
	}
	if v.Merged != "" && v.Merged == detailMerge {
		if v.MergedBy == "" {
			v.MergedBy = detailBy
		}
		if v.MergeCommit == "" {
			v.MergeCommit = detailCommit
		}
	}
	if v.Merged == "" {
		v.MergedBy = ""
		v.MergeCommit = ""
	}
	v.Labels = canonicalNameList(labels, "name")
	v.Assignees = canonicalNameList(assignees, "login")
	digest := sha256.Sum256([]byte(v.body))
	v.BodySHA = hex.EncodeToString(digest[:])
	return v, nil
}
func (s *Store) saveThreadContentRevision(ctx context.Context, v *threadContentRevision) error {
	if _, err := s.q().ExecContext(ctx, "insert into record_evidence_blobs(sha256,raw_bytes) values(?,?) on conflict(sha256) do nothing", v.BodySHA, []byte(v.body)); err != nil {
		return err
	}
	payload, err := json.Marshal(v)
	if err != nil {
		return err
	}
	_, err = s.q().ExecContext(ctx, `insert into record_check_observations(source_table,source_key,observed_at,evidence_sha256,check_json) values(?,?,?,?,?)`, contentRevisionFamily, v.ThreadID, v.observed, v.BodySHA, string(payload))
	return err
}
func (v *threadContentRevision) inheritUnobserved(prior *threadContentRevision) {
	if prior == nil || prior.GitHubID != v.GitHubID || prior.Node != v.Node || prior.GitHubRepoID != v.GitHubRepoID {
		return
	}
	if !v.hasStateReason {
		v.StateReason = prior.StateReason
	}
	if v.Locked == nil {
		v.Locked = prior.Locked
	}
	if !v.hasLockReason {
		v.LockReason = prior.LockReason
	}
	if !v.hasMilestone {
		v.Milestone = prior.Milestone
	}
	if v.Merged != "" && v.Merged == prior.Merged {
		if v.MergedBy == "" {
			v.MergedBy = prior.MergedBy
		}
		if v.MergeCommit == "" {
			v.MergeCommit = prior.MergeCommit
		}
	}
}

func (s *Store) recordThreadContentEdit(ctx context.Context, id int64, old *threadContentRevision, observed string) error {
	next, err := s.threadContentRevision(ctx, id)
	if err != nil {
		return err
	}
	if observed != "" {
		next.observed = observed
	}
	var stored string
	err = s.q().QueryRowContext(ctx, "select check_json from record_check_observations where source_table=? and source_key=? order by id desc limit 1", contentRevisionFamily, next.ThreadID).Scan(&stored)
	if err != nil && !errors.Is(err, sql.ErrNoRows) {
		return err
	}
	prior := old
	if err == nil {
		var accepted threadContentRevision
		if err = json.Unmarshal([]byte(stored), &accepted); err != nil || accepted.Schema != next.Schema || accepted.ThreadID != next.ThreadID {
			return errors.New("invalid stored thread content version")
		}
		prior = &accepted
	}
	incoming := next.authoredThreadState
	next.inheritUnobserved(prior)
	if prior != nil && reflect.DeepEqual(prior.authoredThreadState, next.authoredThreadState) {
		// A first sparse write can erase the only copy of an older observed
		// relationship from threads.raw_json. Save that baseline once before
		// losing the ability to distinguish an omitted field from a removal.
		if stored == "" && old != nil && !reflect.DeepEqual(incoming, next.authoredThreadState) {
			return s.saveThreadContentRevision(ctx, old)
		}
		return nil
	}
	if stored == "" && old != nil {
		// Preserve the preceding accepted source value on its first
		// post-cutover change, including parents without enrichment history.
		if err = s.saveThreadContentRevision(ctx, old); err != nil {
			return fmt.Errorf("record prior thread content: %w", err)
		}
	}
	return s.saveThreadContentRevision(ctx, next)
}

func (s *Store) localThreadHistoryChange(ctx context.Context, repoID int64, number int, at string, apply func(*Store) (int64, error)) (int64, error) {
	if !s.recordChecks {
		return apply(s)
	}
	if s.queries == nil {
		var affected int64
		e := s.WithTx(ctx, func(tx *Store) error {
			var err error
			affected, err = tx.localThreadHistoryChange(ctx, repoID, number, at, apply)
			return err
		})
		return affected, e
	}
	if s.meaningfulMergeFloor == nil {
		return apply(s)
	}
	rows, e := s.q().QueryContext(ctx, "select id from threads where repo_id=? and number=?", repoID, number)
	if e != nil {
		return 0, e
	}
	var ids []int64
	for rows.Next() {
		var id int64
		if e = rows.Scan(&id); e != nil {
			rows.Close()
			return 0, e
		}
		ids = append(ids, id)
	}
	e = rows.Err()
	rows.Close()
	if e != nil {
		return 0, e
	}
	prior := make([]*threadContentRevision, len(ids))
	for i, id := range ids {
		prior[i], e = s.threadContentRevision(ctx, id)
		if e != nil {
			return 0, e
		}
	}
	affected, e := apply(s)
	if e != nil {
		return 0, e
	}
	for i, id := range ids {
		if e = s.recordThreadContentEdit(ctx, id, prior[i], at); e != nil {
			return 0, e
		}
	}
	return affected, nil
}
func (s *Store) recordRepositoryMetricObservation(ctx context.Context, repoID int64, r Repository) error {
	var raw map[string]json.RawMessage
	if json.Unmarshal([]byte(r.RawJSON), &raw) != nil {
		return nil
	}
	counters := map[string]int64{}
	add := func(k string, data json.RawMessage) {
		if len(data) == 0 || string(data) == "null" {
			return
		}
		var n int64
		if json.Unmarshal(data, &n) == nil && n >= 0 {
			counters[k] = n
		}
	}
	for _, k := range []string{"stargazers_count", "watchers_count", "watchers", "forks_count", "forks", "open_issues_count", "open_issues", "size", "network_count", "subscribers_count"} {
		add(k, raw[k])
	}
	var gql map[string]json.RawMessage
	if json.Unmarshal(raw["_graphql"], &gql) == nil {
		add("graphql_stargazer_count", gql["stargazerCount"])
		add("graphql_fork_count", gql["forkCount"])
	}
	if len(counters) == 0 {
		return nil
	}
	var external, node string
	if err := s.q().QueryRowContext(ctx, `select coalesce(github_repo_id,''),coalesce(json_extract(case when json_valid(raw_json) then raw_json end,'$.node_id'),'') from repositories where id=?`, repoID).Scan(&external, &node); err != nil {
		return err
	}
	key := strconv.FormatInt(repoID, 10)
	payload, err := json.Marshal(map[string]any{"schema": "gitcrawl.repository-metric-observation.v1", "repository": r.FullName, "local_repo_id": key, "github_repo_id": external, "repository_node_id": node, "provider_updated_at": repositoryProviderUpdatedAt(r.RawJSON), "counters": counters})
	if err != nil {
		return err
	}
	_, err = s.q().ExecContext(ctx, "insert into record_check_observations(source_table,source_key,observed_at,check_json) values('repository_metric_observation',?,?,?)", key, r.UpdatedAt, string(payload))
	return err
}
