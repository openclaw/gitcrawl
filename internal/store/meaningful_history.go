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
)

const meaningfulHistoryKey = "thread_meaningful_history_merge_floor_v1"
const contentRevisionFamily = "thread_content_revision"

// Existing overlay triggers keep their names and ABI. They can still update
// freshness and scheduling state; their forensic side inserts stop here.
const meaningfulHistoryGuard = "record_meaningful_history_v1"
const meaningfulHistoryGuardSQL = "CREATE TRIGGER " + meaningfulHistoryGuard + " BEFORE INSERT ON record_check_observations WHEN NEW.source_table <> 'thread_content_revision' BEGIN SELECT RAISE(IGNORE); END"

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
			if err != nil || !pinned {
				return errors.New("source proof is not enrolled")
			}
			mode, err := tx.AnalyticsState(ctx, OrgInputProofMode)
			if err != nil {
				return err
			}
			stamp, err := tx.AnalyticsState(ctx, nativeInputCookieKey)
			if err != nil {
				return err
			}
			var index string
			if err = tx.q().QueryRowContext(ctx, "select sql from sqlite_schema where type='index' and name=?", nativeInputIndexName).Scan(&index); err != nil {
				return err
			}
			if index != nativeInputIndexSQL || mode != "enabled" || stamp != strconv.FormatInt(before, 10) {
				return errors.New("source chronology proof requires reconciliation")
			}
			after, err := tx.advanceInputSchema(ctx, before, meaningfulHistoryGuardSQL)
			if err != nil {
				return err
			}
			if err = tx.SetAnalyticsState(ctx, nativeInputCookieKey, strconv.FormatInt(after, 10)); err != nil {
				return err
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

type authoredThreadState struct {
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
	Schema        string `json:"schema"`
	SourceUpdated string `json:"updated_at_gh"`
	observed      string
	body          string
}

func (s *Store) threadContentRevision(ctx context.Context, id int64) (*threadContentRevision, error) {
	v := &threadContentRevision{Schema: "gitcrawl.thread-content-revision.v1"}
	var labels, assignees string
	err := s.q().QueryRowContext(ctx, `select r.full_name,cast(r.id as text),coalesce(r.github_repo_id,''),coalesce(json_extract(case when json_valid(r.raw_json) then r.raw_json end,'$.node_id'),''),
    cast(t.id as text),t.github_id,coalesce(json_extract(j,'$.node_id'),json_extract(j,'$._graphql.id'),''),t.number,t.kind,t.title,coalesce(t.body,''),coalesce(t.author_login,''),coalesce(t.author_type,''),coalesce(t.author_association,''),t.html_url,t.labels_json,t.assignees_json,t.state,t.is_draft,
    coalesce(t.created_at_gh,''),coalesce(t.closed_at_gh,''),coalesce(t.merged_at_gh,''),coalesce(json_extract(j,'$.merged_by.login'),json_extract(j,'$._graphql.mergedBy.login'),''),coalesce(json_extract(j,'$.merge_commit_sha'),json_extract(j,'$._graphql.mergeCommit.oid'),''),coalesce(t.closed_at_local,''),coalesce(t.close_reason_local,''),
    coalesce(t.updated_at_gh,''),t.updated_at from (select threads.*,case when json_valid(raw_json) then raw_json end j from threads where id=?) t join repositories r on r.id=t.repo_id`, id).Scan(
		&v.Repository, &v.LocalRepoID, &v.GitHubRepoID, &v.RepositoryNode, &v.ThreadID, &v.GitHubID, &v.Node, &v.Number, &v.Kind, &v.Title, &v.body, &v.Author, &v.AuthorType, &v.Association, &v.URL, &labels, &assignees, &v.State, &v.Draft,
		&v.Created, &v.Closed, &v.Merged, &v.MergedBy, &v.MergeCommit, &v.ClosedLocal, &v.CloseReason, &v.SourceUpdated, &v.observed)
	if err != nil {
		return nil, err
	}
	// REST can supply a provisional test-merge SHA on an open PR. Only an
	// actual source merge can attribute a completed merger or merge commit.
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
func (s *Store) recordThreadContentEdit(ctx context.Context, id int64, old *threadContentRevision) error {
	next, err := s.threadContentRevision(ctx, id)
	if err != nil {
		return err
	}
	if old != nil {
		if reflect.DeepEqual(old.authoredThreadState, next.authoredThreadState) {
			return nil
		}
		// On the first change after cutover, preserve the prior accepted value
		// even when no complete enrichment revision was ever available.
		var saved bool
		if err = s.q().QueryRowContext(ctx, "select exists(select 1 from record_check_observations where source_table=? and source_key=?)", contentRevisionFamily, old.ThreadID).Scan(&saved); err != nil {
			return err
		}
		if !saved {
			if err = s.saveThreadContentRevision(ctx, old); err != nil {
				return fmt.Errorf("record prior thread content: %w", err)
			}
		}
	}
	return s.saveThreadContentRevision(ctx, next)
}
