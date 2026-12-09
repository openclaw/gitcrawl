package store

import (
	"context"
	"database/sql"
	"encoding/json"
	"errors"
	"fmt"
	"strings"
	"time"
)

type OrgSummarySelection struct {
	StoredOutputHash string
	storedText       string
	EnrollmentEpoch  string
	Task             SummaryTask
	Status           string
}
type OrgSummaryProfile struct {
	Policy InboxPolicy
	Model  string
}

func (s *Store) SelectOrgSummary(ctx context.Context, p OrgSummaryProfile, number int, auth InboxAuthorize) (out OrgSummarySelection, err error) {
	err = s.WithTx(ctx, func(tx *Store) error { var e error; out, e = tx.selectOrgSummary(ctx, p, number, auth); return e })
	return
}

func (tx *Store) selectOrgSummary(ctx context.Context, p OrgSummaryProfile, number int, auth InboxAuthorize) (OrgSummarySelection, error) {
	var empty OrgSummarySelection
	if p.Model != "gpt-5.4" || number < 1 {
		return empty, errors.New("invalid enrolled native summary scope")
	}
	en, e := tx.inboxLoad(ctx, p.Policy.RepoID)
	if e != nil || en.Policy != p.Policy {
		return empty, errors.New("native summary scope is not enrolled")
	}
	if e = tx.inboxCheck(ctx, en.Policy, auth); e != nil {
		return empty, e
	}
	return tx.currentSummaryEvidence(ctx, p, en.Epoch, number, false)
}

// The caller has already verified its own enrollment and the actor's authority.
// This shared selection rechecks the source graph at both model boundaries.
func (tx *Store) currentSummaryEvidence(ctx context.Context, p OrgSummaryProfile, epoch string, number int, includeClosed bool) (OrgSummarySelection, error) {
	var empty OrgSummarySelection
	var tid int64
	var raw string
	e := tx.q().QueryRowContext(ctx, `select t.id,t.raw_json from threads t where t.repo_id=? and t.number=? and (? or (t.state='open' and t.closed_at_local is null)) and not exists(select 1 from thread_exclusions x where lower(x.repository)=lower(?) and x.number=t.number)`, p.Policy.RepoID, number, includeClosed, p.Policy.Repository).Scan(&tid, &raw)
	if errors.Is(e, sql.ErrNoRows) {
		return OrgSummarySelection{Status: "withdrawn"}, nil
	}
	if e != nil {
		return empty, e
	}
	parent, ok := inboxNode(raw)
	if !ok {
		return OrgSummarySelection{Status: "waiting"}, nil
	}
	excluded, e := tx.NodeExcluded(ctx, parent)
	if e != nil {
		return empty, e
	}
	if excluded {
		return OrgSummarySelection{Status: "withdrawn"}, nil
	}
	tasks, e := tx.ListSummaryTasks(ctx, SummaryTaskOptions{IncludeClosed: includeClosed, UseImmutableSourceEvidence: true, RepoID: p.Policy.RepoID, Provider: "openai", Model: p.Model, SummaryKind: SummaryKindLLMKey, PromptVersion: SummaryPromptVersionV1, Number: number, Limit: 1, Force: true})
	if e != nil {
		return empty, e
	}
	if len(tasks) != 1 || tasks[0].ThreadID != tid {
		return OrgSummarySelection{Status: "waiting"}, nil
	}
	task := tasks[0]
	var canonical canonicalThreadEvidence
	if orgCodeDecode(task.Text, &canonical) != nil || mustStableJSON(canonical) != task.Text {
		return OrgSummarySelection{Status: "waiting"}, nil
	}
	// Native global exclusions index conversation nodes. Reconstruct the current
	// contributing comments by their real backing identity and exact contents.
	if ok, e := tx.summaryContributors(ctx, tid, parent, canonical); e != nil || !ok {
		return OrgSummarySelection{Status: "waiting"}, e
	}
	var hash, output, text string
	e = tx.q().QueryRowContext(ctx, `select input_hash,output_hash,key_text from thread_key_summaries where thread_revision_id=? and summary_kind=? and prompt_version=? and provider='openai' and model=?`, task.RevisionID, SummaryKindLLMKey, SummaryPromptVersionV1, p.Model).Scan(&hash, &output, &text)
	if e != nil && !errors.Is(e, sql.ErrNoRows) {
		return empty, e
	}
	if e == nil && hash == task.InputHash {
		if strings.TrimSpace(text) == "" || StableHash(text) != output {
			return empty, errors.New("stored native key summary failed its digest")
		}
		return OrgSummarySelection{EnrollmentEpoch: epoch, Task: task, Status: "reused", StoredOutputHash: output, storedText: text}, nil
	}
	sel := OrgSummarySelection{EnrollmentEpoch: epoch, Task: task, Status: "ready"}
	rejected, err := tx.AnalyticsState(ctx, summaryLimitKey(p, number))
	if err != nil {
		return empty, err
	}
	if rejected == summaryLimitIdentity(p, sel) {
		sel.Status = "provider_input_limit"
	}
	return sel, nil
}

func (tx *Store) summaryContributors(ctx context.Context, tid int64, parent string, expected canonicalThreadEvidence) (bool, error) {
	var t Thread
	e := tx.q().QueryRowContext(ctx, `select id,repo_id,number,kind,state,title,coalesce(body,''),coalesce(labels_json,'[]'),coalesce(assignees_json,'[]'),coalesce(author_login,''),coalesce(author_type,''),coalesce(author_association,''),is_draft from `+tx.currentSource(ctx, "threads")+` where id=?`, tid).Scan(&t.ID, &t.RepoID, &t.Number, &t.Kind, &t.State, &t.Title, &t.Body, &t.LabelsJSON, &t.AssigneesJSON, &t.AuthorLogin, &t.AuthorType, &t.AuthorAssociation, &t.IsDraft)
	if e != nil {
		return false, e
	}
	current := ThreadEvidence{Thread: t}
	current.Comments, e = tx.ListComments(ctx, tid)
	if e != nil {
		return false, e
	}
	type child struct {
		number, kind, body, author string
		graphql                    map[string]json.RawMessage
	}
	members := map[string]child{}
	for _, c := range current.Comments {
		if !orgSummaryPublicComment(c) {
			return false, nil
		}
		node, ok := inboxNode(c.RawJSON)
		if !ok || node == parent {
			return false, nil
		}
		if _, duplicate := members[node]; duplicate {
			return false, nil
		}
		bad, e := tx.NodeExcluded(ctx, node)
		if e != nil || bad {
			return false, e
		}
		var meta struct {
			GraphQL map[string]json.RawMessage `json:"_graphql"`
		}
		if e = json.Unmarshal([]byte(c.RawJSON), &meta); e != nil {
			return false, e
		}
		members[node] = child{c.GitHubID, c.CommentType, c.Body, c.AuthorLogin, meta.GraphQL}
	}
	if t.Kind == "pull_request" {
		detail, ok, e := tx.PullRequestDetailByThread(ctx, tid)
		if e != nil {
			return false, e
		}
		if ok {
			current.Detail = &detail
		}
		current.Files, e = tx.PullRequestFiles(ctx, tid)
		if e != nil {
			return false, e
		}
		current.Commits, e = tx.PullRequestCommits(ctx, tid)
		if e != nil {
			return false, e
		}
		current.Checks, e = tx.PullRequestChecks(ctx, tid)
		if e != nil {
			return false, e
		}
		if ok && detail.HeadSHA != "" {
			current.WorkflowRuns, e = tx.ListWorkflowRuns(ctx, t.RepoID, WorkflowRunListOptions{HeadSHA: detail.HeadSHA, Limit: -1})
			if e != nil {
				return false, e
			}
		}
		current.ReviewThreads, e = tx.PullRequestReviewThreads(ctx, tid)
		if e != nil {
			return false, e
		}
		for _, review := range current.ReviewThreads {
			if review.DeletedAt != "" {
				return false, nil
			}
			bad, e := tx.NodeExcluded(ctx, review.ReviewThreadID)
			if e != nil || bad {
				return false, e
			}
			var rows []map[string]json.RawMessage
			raw := review.CommentsJSON
			if raw != "" && raw != "null" {
				if e = orgCodeDecode(raw, &rows); e != nil {
					return false, nil
				}
			}
			if len(rows) == 0 && (review.FirstCommentBody != "" || review.FirstAuthorLogin != "") {
				return false, nil
			}
			for i, r := range rows {
				var node, body string
				if json.Unmarshal(r["id"], &node) != nil || json.Unmarshal(r["body"], &body) != nil {
					return false, nil
				}
				src, ok := members[node]
				if !ok || src.kind != "pull_review_comment" || src.body != body || src.graphql == nil {
					return false, nil
				}
				// All outbound fields, including nested metadata, must be represented by
				// this exact current authorized comment. Missing evidence remains pending.
				for key, value := range r {
					switch key {
					case "databaseId", "fullDatabaseId":
						var num json.Number
						if json.Unmarshal(value, &num) != nil || num.String() != src.number {
							return false, nil
						}
					case "__typename", "author", "authorAssociation", "body", "commit", "createdAt", "diffHunk", "id", "isMinimized", "line", "minimizedReason", "originalCommit", "originalLine", "originalPosition", "originalStartLine", "outdated", "path", "position", "publishedAt", "pullRequestReview", "replyTo", "startLine", "state", "subjectType", "updatedAt", "url":
						cur, ok := src.graphql[key]
						if !ok || !orgSummaryProjection(value, cur) {
							return false, nil
						}
					default:
						return false, nil
					}
				}
				if i == 0 && (review.FirstCommentBody != src.body || review.FirstAuthorLogin != src.author) {
					return false, nil
				}
			}
		}
	}
	// Native sync materializes this same canonical revision from the selected
	// parent and all its source-owned child tables. Verify the complete bytes,
	// including cached PR metadata, commit subjects, files, checks and workflows.
	if tx.meaningfulMergeFloor != nil && current.Detail != nil {
		// Compare the stored historical value of this retired observation
		// while continuing to verify every meaningful field and child.
		detail := *current.Detail
		detail.MergeableState = expected.MergeableState
		current.Detail = &detail
	}
	rebuilt, _ := buildThreadEnrichment(current, "")
	return rebuilt.EvidenceJSON == mustStableJSON(expected), nil
}
func (s *Store) SettleOrgSummary(ctx context.Context, p OrgSummaryProfile, j SummaryTask, epoch, claim, keyText string, force bool, auth InboxAuthorize) (bool, error) {
	saved := false
	err := s.WithTx(ctx, func(tx *Store) error {
		saved = false
		if _, e := tx.q().ExecContext(ctx, "update analytics_collection_state set value=value where 0"); e != nil {
			return e
		}
		x, e := tx.selectOrgSummary(ctx, p, j.Number, auth)
		if e != nil {
			return e
		}
		if x.EnrollmentEpoch != epoch {
			return ErrInboxStale
		}
		if e = tx.checkOrgSummaryClaim(ctx, p, j, epoch, claim); e != nil {
			return e
		}
		if !force && x.Status == "reused" && x.Task.RevisionID == j.RevisionID && x.Task.InputHash == j.InputHash {
			return nil
		}
		if (x.Status != "ready" && !(force && x.Status == "reused")) || x.Task.ThreadID != j.ThreadID || x.Task.RevisionID != j.RevisionID || x.Task.InputHash != j.InputHash || x.Task.Text != j.Text {
			return ErrInboxStale
		}
		keyText = strings.TrimSpace(keyText)
		if keyText == "" {
			return fmt.Errorf("empty native key summary")
		}
		e = tx.UpsertThreadKeySummary(ctx, ThreadKeySummary{ThreadRevisionID: j.RevisionID, SummaryKind: SummaryKindLLMKey, PromptVersion: SummaryPromptVersionV1, Provider: "openai", Model: p.Model, InputHash: j.InputHash, OutputHash: StableHash(keyText), KeyText: keyText, CreatedAt: time.Now().UTC().Format(time.RFC3339Nano)})
		if e != nil {
			return e
		}
		now := time.Now().UTC().Format(time.RFC3339Nano)
		data, _ := json.Marshal(map[string]any{"repository": p.Policy.Repository, "model": p.Model, "kind": SummaryKindLLMKey, "selected": 1, "summarized": 1, "status": "success", "number": j.Number, "revision_id": j.RevisionID, "input_hash": j.InputHash, "output_hash": StableHash(keyText)})
		runID, e := tx.RecordRun(ctx, RunRecord{RepoID: p.Policy.RepoID, Kind: "summary", Scope: "number:" + fmt.Sprint(j.Number), Status: "success", StartedAt: now, FinishedAt: now, StatsJSON: string(data)})
		if e != nil {
			return e
		}
		if e = tx.SetAnalyticsState(ctx, summaryProducerRunKey(p.Policy.RepoID, j.RevisionID, p.Model, j.InputHash, StableHash(keyText)), fmt.Sprint(runID)); e != nil {
			return e
		}
		if e = tx.ReleaseOrgSummaryClaim(ctx, p, j.Number, claim); e != nil {
			return e
		}
		saved = true
		return tx.inboxCheck(ctx, p.Policy, auth)
	})
	return saved && err == nil, err
}

func orgSummaryProjection(selected, current json.RawMessage) bool {
	var a, b map[string]json.RawMessage
	if len(selected) > 0 && selected[0] == '{' {
		if orgCodeDecode(string(selected), &a) != nil || orgCodeDecode(string(current), &b) != nil {
			return false
		}
		for k, v := range a {
			src, ok := b[k]
			if !ok || !orgSummaryProjection(v, src) {
				return false
			}
		}
		return true
	}
	return canonicalJSON(string(selected)) == canonicalJSON(string(current))
}

func orgSummaryPublicComment(c Comment) bool {
	if c.DeletedAt != "" || c.Publication.Published == "" {
		return false
	}
	switch c.CommentType {
	case "issue_comment", "pull_review", "pull_review_comment":
	default:
		return false
	}
	var m map[string]json.RawMessage
	if orgCodeDecode(c.RawJSON, &m) != nil || m == nil {
		return false
	}
	var g map[string]json.RawMessage
	if v, ok := m["_graphql"]; ok && orgCodeDecode(string(v), &g) != nil {
		return false
	}
	for _, obj := range []map[string]json.RawMessage{m, g} {
		// A published comment may be collapsed by GitHub moderation. The
		// native document retains its original content and moderation metadata.
		// Draft status remains an independent publication boundary.
		for _, k := range []string{"draft", "isDraft"} {
			if v, ok := obj[k]; ok && string(v) != "false" {
				return false
			}
		}
		if v, ok := obj["state"]; ok {
			var state string
			if json.Unmarshal(v, &state) != nil || strings.EqualFold(state, "pending") || strings.EqualFold(state, "draft") {
				return false
			}
		}
	}
	return true
}

func summaryLimitKey(p OrgSummaryProfile, number int) string {
	return summaryNumKey("org_native_summary_input_limit_v1:", p.Policy.RepoID, number)
}

func summaryLimitIdentity(p OrgSummaryProfile, sel OrgSummarySelection) string {
	return fmt.Sprintf("%s/%s/%s/%d/%s", sel.EnrollmentEpoch, p.Model, SummaryPromptVersionV1, sel.Task.RevisionID, sel.Task.InputHash)
}

// A deterministic upstream rejection applies only to this submitted input.
// Retiring the matching flight and storing its identity commit together.
func (s *Store) RecordOrgSummaryLimit(ctx context.Context, p OrgSummaryProfile, sel OrgSummarySelection, token string) error {
	return s.WithTx(ctx, func(tx *Store) error {
		if err := tx.checkOrgSummaryClaim(ctx, p, sel.Task, sel.EnrollmentEpoch, token); err != nil {
			return err
		}
		if err := tx.SetAnalyticsState(ctx, summaryLimitKey(p, sel.Task.Number), summaryLimitIdentity(p, sel)); err != nil {
			return err
		}
		return tx.ReleaseOrgSummaryClaim(ctx, p, sel.Task.Number, token)
	})
}
