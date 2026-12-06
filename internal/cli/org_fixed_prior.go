package cli

import (
	"context"
	"database/sql"
	"encoding/json"
	"errors"
	"fmt"
	gh "github.com/openclaw/gitcrawl/internal/github"
	"github.com/openclaw/gitcrawl/internal/store"
	"github.com/openclaw/gitcrawl/internal/syncer"
	"slices"
	"strconv"
	"strings"
	"time"
)

type orgPriorCompletion struct {
	RunID, ThreadID, Sequence                                   int64
	Kind, Node, Created, ParentHash, HydrationHash, DetailsHash string
	AppliedAt, Generation                                       string
}
type orgPriorMember struct {
	orgPriorCompletion
	Comments, ReviewCount int
}

func priorMemberEvidence(ctx context.Context, s *store.Store, r gh.OrgRepository, run store.OrgHistoryRunEvidence, n int) (orgPriorMember, bool, error) {
	var p orgPriorMember
	matched, e := s.OrgPriorRunMember(ctx, run, r.FullName, n)
	if e != nil || !matched {
		return p, false, e
	}
	repo, thread, kind, e := s.OrgPriorParent(ctx, r.ID, r.FullName, n)
	if e != nil || thread == 0 {
		return p, false, e
	}
	obs, ok, e := s.OrgPriorObservation(ctx, "threads", store.PriorHistoryThreadKey(repo, kind, n), run.Started, run.Finished)
	if e != nil || !ok || obs.Sequence() <= 0 || len(obs.Hash) != 64 {
		return p, false, e
	}
	raw, e := s.EvidenceRaw(ctx, obs.Hash)
	if errors.Is(e, sql.ErrNoRows) {
		return p, false, nil
	}
	if e != nil {
		return p, false, e
	}
	parent, ok := gh.QualifyRetainedOrgParent(raw, r, n)
	if !ok || parent.Kind != kind {
		return p, false, nil
	}
	p = orgPriorMember{orgPriorCompletion: orgPriorCompletion{RunID: run.ID, ThreadID: thread, Sequence: obs.Sequence(), Kind: kind, Node: parent.Node, Created: parent.Created, ParentHash: obs.Hash, AppliedAt: run.Finished}, Comments: parent.Comments, ReviewCount: len(parent.ReviewThreads)}
	if kind == "issue" {
		return p, true, nil
	}
	key := strconv.FormatInt(thread, 10)
	h, ok, e := s.OrgPriorObservation(ctx, "hydration_inputs", key, run.Started, run.Finished)
	if e != nil || !ok || h.Sequence() != obs.Sequence() || len(h.Hash) != 64 {
		return p, false, e
	}
	buffer, e := s.EvidenceRaw(ctx, h.Hash)
	if errors.Is(e, sql.ErrNoRows) {
		return p, false, nil
	}
	if e != nil {
		return p, false, e
	}
	if !gh.RetainedOrgHydrationMatches(buffer, parent, h.At) {
		return p, false, nil
	}
	details, ok, e := s.OrgPriorObservation(ctx, "pull_request_details", key, h.At, h.At)
	if e != nil || !ok || len(details.Hash) != 64 {
		return p, false, e
	}
	buffer, e = s.EvidenceRaw(ctx, details.Hash)
	if errors.Is(e, sql.ErrNoRows) {
		return p, false, nil
	}
	if e != nil {
		return p, false, e
	}
	if !gh.RetainedOrgPullMatches(buffer, parent) {
		return p, false, nil
	}
	reviews, ok, e := s.OrgPriorObservation(ctx, "pull_request_review_thread_syncs", key, h.At, h.At)
	if e != nil || !ok {
		return p, false, e
	}
	var reviewState struct {
		IDs string `json:"review_thread_ids_json"`
		At  string `json:"fetched_at"`
	}
	var ids []string
	if json.Unmarshal([]byte(reviews.Check), &reviewState) != nil || reviewState.At != h.At || json.Unmarshal([]byte(reviewState.IDs), &ids) != nil {
		return p, false, nil
	}
	slices.Sort(ids)
	slices.Sort(parent.ReviewThreads)
	if !slices.Equal(ids, parent.ReviewThreads) {
		return p, false, nil
	}
	p.HydrationHash = h.Hash
	p.DetailsHash = details.Hash
	return p, true, nil
}
func priorRunEvidence(ctx context.Context, s *store.Store, r gh.OrgRepository, run store.OrgHistoryRunEvidence) (map[int]orgPriorMember, error) {
	var stats syncer.Stats
	if json.Unmarshal([]byte(run.Stats), &stats) != nil || stats.Repository != r.FullName || stats.StartedAt != run.Started || stats.FinishedAt != run.Finished || stats.MetadataOnly || stats.ReviewStateOnly || stats.OwnerExcluded != 0 || stats.ThreadsSkippedStale != 0 || len(stats.Numbers) < 1 || len(stats.Numbers) > 100 || stats.ThreadsSynced != len(stats.Numbers) {
		return nil, nil
	}
	candidates := make(map[int]orgPriorMember, len(stats.Numbers))
	names := make([]string, 0, len(stats.Numbers))
	issues, prs, comments, reviews := 0, 0, 0, 0
	for _, n := range stats.Numbers {
		if n <= 0 {
			return nil, nil
		}
		if _, seen := candidates[n]; seen {
			return nil, nil
		}
		member, ok, e := priorMemberEvidence(ctx, s, r, run, n)
		if e != nil || !ok {
			return nil, e
		}
		candidates[n] = member
		names = append(names, strconv.Itoa(n))
		if member.Kind == "issue" {
			issues++
		} else {
			prs++
		}
		comments += member.Comments
		reviews += member.ReviewCount
	}
	if run.Scope != "numbers:"+strings.Join(names, ",") || issues != stats.IssuesSynced || prs != stats.PullRequestsSynced || prs != stats.PRDetailsSynced || comments != stats.CommentsSynced || reviews != stats.ReviewThreadsSynced {
		return nil, nil
	}
	return candidates, nil
}

// Historical reads may decompress earlier source envelopes. Do this outside
// the writer transaction. Revalidate identity and retention in the short
// checkpoint commit before an authenticated acquisition receives any credit.
func (a *App) preparePriorHistory(ctx context.Context, s *store.Store, p orgSliceState) error {
	f := p.Fixed
	i := 0
	if f.Lanes[i].HistoricalAfter == "done" {
		i = 1
	}
	if f.Lanes[i].HistoricalAfter == "done" {
		return s.WithTx(ctx, func(tx *store.Store) error {
			trial, e := sourceFixedCAS(ctx, tx, p)
			if e != nil {
				return e
			}
			trial.Fixed.Phase = "hydrate"
			return trial.save(ctx, tx)
		})
	}
	rows, e := s.OrgFrontierControlPage(ctx, f.prefix(i), f.Lanes[i].HistoricalAfter, 12)
	if e != nil {
		return e
	}
	candidate := map[string]orgPriorCompletion{}
	runs := map[int64]map[int]orgPriorMember{}
	enabled := s.OrgPriorObservationsEnabled(ctx)
	for _, row := range rows {
		if !enabled {
			break
		}
		var m orgFixedMember
		if json.Unmarshal([]byte(row.Value), &m) != nil {
			return errors.New("invalid retained history target")
		}
		if m.Attempt != f.Attempt || !m.Compared || m.Outcome != "" {
			continue
		}
		expected := f.retained(i, m)
		member, ok, e := s.OrgPriorHistoryMembership(ctx, expected, orgMemberKey(f.Scope, i, m.Member.Number))
		if e != nil {
			return e
		}
		if !ok {
			continue
		}
		cohort, known := runs[member.Run.ID]
		if !known {
			cohort, e = priorRunEvidence(ctx, s, p.Repo, member.Run)
			if e != nil {
				return e
			}
			runs[member.Run.ID] = cohort
		}
		resolved, ok := cohort[m.Member.Number]
		if !ok || resolved.Node != m.Member.Node || resolved.Created != m.Member.Created || resolved.Kind != expected.Kind {
			continue
		}
		resolved.Generation = member.Generation
		candidate[row.Key] = resolved.orgPriorCompletion
	}
	return s.WithTx(ctx, func(tx *store.Store) error {
		trial, e := sourceFixedCAS(ctx, tx, p)
		if e != nil {
			return e
		}
		l := &trial.Fixed.Lanes[i]
		for _, row := range rows {
			l.HistoricalAfter = row.Key
			proof, eligible := candidate[row.Key]
			if !eligible {
				continue
			}
			m, e := readFrontierMember(ctx, tx, row.Key)
			if e != nil {
				return e
			}
			if m.Attempt != f.Attempt || !m.Compared || m.Outcome != "" || m.Member.Node != proof.Node {
				return errors.New("native legacy proof target moved")
			}
			expected := f.retained(i, m)
			expected.LocalThreadID = proof.ThreadID
			id, e := tx.OrgWitnessThreadID(ctx, expected)
			if e != nil {
				return e
			}
			if id != proof.ThreadID {
				continue
			}
			wait := orgReleasedFrontierParent{Repo: f.Scope, Kind: i, Number: m.Member.Number}
			obligation, e := tx.AnalyticsState(ctx, wait.key())
			if e != nil {
				return e
			}
			if obligation != "" {
				continue
			}
			m.OriginalAttempt = f.Attempt
			m.LocalThreadID = id
			m.Prior = &proof
			m.HistoricalEvidence = "retained_ordinary_batch_and_child_observations"
			m.VerifiedAt = proof.AppliedAt
			m.PayloadHash = proof.ParentHash
			m.Outcome = "full_history_applied"
			if e = saveFrontierMember(ctx, tx, row.Key, m); e != nil {
				return e
			}
			// Older generation acknowledgements remain traceable under their own
			// receipt. Rebind this membership for the subsequent ordinary delta.
			if e = tx.SetAnalyticsState(ctx, orgMemberKey(f.Scope, i, m.Member.Number), trial.Generation); e != nil {
				return e
			}
			earlier, _ := time.Parse(time.RFC3339Nano, proof.Generation)
			replay, _ := time.Parse(time.RFC3339Nano, trial.Fixed.ReplayFrom)
			if earlier.Before(replay) {
				trial.Fixed.ReplayFrom = proof.Generation
			}
			l.Accepted++
		}
		if !enabled || len(rows) < 12 {
			l.HistoricalAfter = "done"
		}
		return trial.save(ctx, tx)
	})
}
func sourceFixedCAS(ctx context.Context, s *store.Store, p orgSliceState) (orgSliceState, error) {
	raw, e := fixedShadowState(ctx, s, p.Repo)
	if e != nil {
		return p, e
	}
	var current orgSliceState
	if json.Unmarshal([]byte(raw), &current) != nil || current.Fixed == nil || p.Fixed == nil || *p.Fixed != *current.Fixed {
		return p, fmt.Errorf("source cohort checkpoint advanced")
	}
	return current, nil
}
