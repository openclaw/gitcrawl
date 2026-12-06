package cli

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	gh "github.com/openclaw/gitcrawl/internal/github"
	"github.com/openclaw/gitcrawl/internal/store"
	"strconv"
	"strings"
	"time"
)

type orgFrozenReplacement struct{ number int }

func (e *orgFrozenReplacement) Error() string {
	return "confirmed source parent differs from the earlier observed identity"
}
func frontierChanged(e error, selection []int) bool {
	var floor *gh.RateLimitReserveError
	if gh.IsOrgIdentityError(e) || errors.As(e, &floor) || gh.IsRateLimited(e) || !gh.OrgProviderRetryAt(e, time.Now()).IsZero() {
		return false
	}
	var changed *orgFrozenReplacement
	if errors.As(e, &changed) {
		return true
	}
	var hf *gh.HistoryFailure
	if !errors.As(e, &hf) {
		return false
	}
	if hf.Stage == "missing_item" && hf.Number > 0 {
		return true
	}
	if hf.Stage != "partial_response" || len(selection) != 1 {
		return false
	}
	var receipt struct {
		Errors struct {
			Count     int
			Truncated bool
			Items     []struct {
				Type      string
				Path      []string
				Truncated bool `json:"path_truncated"`
			}
		} `json:"graphql_errors"`
	}
	if json.Unmarshal(hf.Evidence, &receipt) != nil || receipt.Errors.Count != 1 || receipt.Errors.Truncated || len(receipt.Errors.Items) != 1 {
		return false
	}
	item := receipt.Errors.Items[0]
	return item.Type == "NOT_FOUND" && !item.Truncated && len(item.Path) == 2 && item.Path[0] == "repository" && item.Path[1] == "n0"
}
func (p orgSliceState) debtPrefix(kind int) string {
	if p.Fixed == nil {
		return orgDebtPrefix(p.Repo, kind)
	}
	return fmt.Sprintf("%s:%d:", p.Fixed.pkey("debt"), kind)
}
func (p orgSliceState) restartFrontier(ctx context.Context, s *store.Store, at time.Time, reason string) error {
	return s.WithTx(ctx, func(tx *store.Store) error {
		raw, e := fixedShadowState(ctx, tx, p.Repo)
		if e != nil {
			return e
		}
		var saved orgSliceState
		if json.Unmarshal([]byte(raw), &saved) != nil || saved.Fixed == nil || *saved.Fixed != *p.Fixed {
			return errors.New("fixed acquisition advanced before reconciliation")
		}
		receipt, _ := json.Marshal(map[string]any{"reason": reason, "at": at, "checkpoint": saved})
		if e = tx.SetAnalyticsState(ctx, saved.Fixed.pkey("reassessment")+fmt.Sprintf(":%d", saved.Fixed.Attempt), string(receipt)); e != nil {
			return e
		}
		saved.Fixed.reset(at)
		return saved.save(ctx, tx)
	})
}
func (f *orgFixedHistory) retained(i int, m orgFixedMember) store.OrgHistoryWitness {
	return store.OrgHistoryWitness{RepositoryID: f.Scope.ID, RepositoryNode: f.Scope.NodeID, Repository: f.Scope.FullName, Kind: []string{"issue", "pull_request"}[i], Number: m.Member.Number, Node: m.Member.Node, LocalThreadID: m.LocalThreadID}
}

// Credit the committed historical observation at its own time. Its hash says
// nothing about changes after the observation; the ordinary incremental pass
// still starts at ReplayFrom.
func (f *orgFixedHistory) recoverWitness(ctx context.Context, tx *store.Store, i int, m *orgFixedMember) (bool, error) {
	w, ok, e := tx.ReadOrgHistoryWitness(ctx, f.retained(i, *m))
	if e != nil || !ok {
		return false, e
	}
	start, e := time.Parse(time.RFC3339Nano, w.FetchBegan)
	if e != nil {
		return false, nil
	}
	after, e := time.Parse(time.RFC3339Nano, f.ReplayFrom)
	if e != nil {
		return false, e
	}
	if start.Before(after) || w.Created != m.Member.Created || len(w.PayloadSHA256) != 64 {
		return false, nil
	}
	wait := orgReleasedFrontierParent{Repo: f.Scope, Kind: i, Number: m.Member.Number}
	raw, e := tx.AnalyticsState(ctx, wait.key())
	if e != nil || raw != "" {
		return false, e
	}
	m.LocalThreadID = w.LocalThreadID
	m.OriginalAttempt = f.Attempt
	m.HistoricalEvidence = "ordinary_full_acquisition_witness"
	m.PayloadHash = w.PayloadSHA256
	m.VerifiedAt = w.AppliedAt
	m.Outcome = "full_history_applied"
	return true, nil
}

// Reconcile isolated retry obligations only after two source observations agree.
// The original dated obligation survives if its number left this observed set.
func (f *orgFixedHistory) reconcileOutstanding(ctx context.Context, tx *store.Store, p *orgSliceState) (bool, error) {
	for i := range f.Lanes {
		l := &f.Lanes[i]
		if l.DebtAfter == "done" {
			continue
		}
		prefix := p.debtPrefix(i)
		rows, e := tx.OrgFrontierControlPage(ctx, prefix, l.DebtAfter, 128)
		if e != nil {
			return false, e
		}
		for _, r := range rows {
			l.DebtAfter = r.Key
			if r.Value == "" {
				continue
			}
			n, e := strconv.Atoi(strings.TrimPrefix(r.Key, prefix))
			if e != nil || n <= 0 {
				return false, errors.New("invalid fixed parent debt")
			}
			m, e := readFrontierMember(ctx, tx, f.key(i, n))
			if e != nil {
				return false, e
			}
			if m.Attempt == f.Attempt && m.Compared && m.Outcome == "" {
				l.RetainedDebt++
				continue
			}
			raw, _ := json.Marshal(r)
			if e = tx.SetAnalyticsState(ctx, f.pkey("prior_debt")+fmt.Sprintf(":%d:%d:%d", f.Attempt, i, n), string(raw)); e != nil {
				return false, e
			}
			if e = tx.SetAnalyticsState(ctx, r.Key, ""); e != nil {
				return false, e
			}
		}
		if len(rows) < 128 {
			l.DebtAfter = "done"
		}
		return false, nil
	}
	return f.reconcileReleased(ctx, tx)
}
func (f *orgFixedHistory) repairRetained(ctx context.Context, tx *store.Store, p *orgSliceState, i int, m orgFixedMember) error {
	f.Audit = orgFixedAudit{}
	if m.Supplemental {
		kind := i % 2
		f.Phase = "catchup"
		p.Lanes[kind].Pending = []int{m.Member.Number}
		p.Lanes[kind].Done = false
		p.Lanes[kind].End = true
		return nil
	}
	l := &f.Lanes[i]
	if m.Outcome == "owner_excluded" {
		l.Excluded--
	} else {
		l.Accepted--
	}
	historical, _ := json.Marshal(m)
	k := f.pkey("previous_outcome") + fmt.Sprintf(":%d:%d:%d:%d", f.Attempt, f.Repairs, i, m.Member.Number)
	if e := tx.SetAnalyticsState(ctx, k, string(historical)); e != nil {
		return e
	}
	f.Repairs++
	m.Outcome = ""
	m.VerifiedAt = ""
	m.LocalThreadID = 0
	m.PayloadHash = ""
	m.HistoricalEvidence = ""
	if e := saveFrontierMember(ctx, tx, f.key(i, m.Member.Number), m); e != nil {
		return e
	}
	p.Lanes[i].Done = false
	p.Lanes[i].End = true
	p.Lanes[i].Pending = []int{m.Member.Number}
	f.Phase = "hydrate"
	return nil
}

// The pre-upgrade collector may already have opened a replacement generation.
// Detect an actual impending repeat of a previously acknowledged parent. Do
// not wait for a second expensive sweep to reach another mismatching total.
func (p orgSliceState) beginOnPriorReservation(ctx context.Context, s *store.Store, i int, at time.Time) (bool, error) {
	limit := min(len(p.Lanes[i].Pending), orgFundedReservationLimit(ctx, 0, i))
	for _, n := range p.Lanes[i].Pending[:limit] {
		generation, e := s.AnalyticsState(ctx, orgMemberKey(p.Repo, i, n))
		if e != nil {
			return false, e
		}
		if generation == "" || generation == p.Generation {
			continue
		}
		if _, e = time.Parse(time.RFC3339Nano, generation); e != nil {
			continue
		}
		e = s.WithTx(ctx, func(tx *store.Store) error {
			raw, e := tx.AnalyticsState(ctx, orgSliceKey(p.Repo))
			if e != nil {
				return e
			}
			var before orgSliceState
			if json.Unmarshal([]byte(raw), &before) != nil || before.Generation != p.Generation || before.Through != "" || before.Lanes[0].Owed+before.Lanes[1].Owed != 0 {
				return errors.New("prior generation reservation changed")
			}
			if e = orgUnverify(ctx, tx, p.Repo); e != nil {
				return e
			}
			return before.openFixed(ctx, tx, time.Now().UTC(), "prior_generation_parent_reserved_again")
		})
		return true, e
	}
	return false, nil
}
func (p orgSliceState) openFixed(ctx context.Context, tx *store.Store, at time.Time, reason string) error {
	fresh := p.copyForFrontier()
	fresh.PriorVerified = nil
	fresh.Fixed = frontierStart(p.Repo, p.Generation, at)
	if p.Through != "" {
		fresh.Fixed.ReplayFrom = p.Through
	}
	previous, e := json.Marshal(p)
	if e != nil {
		return e
	}
	if e = tx.SetAnalyticsState(ctx, fresh.Fixed.pkey("predecessor"), string(previous)); e != nil {
		return e
	}
	receipt, _ := json.Marshal(map[string]any{"repository": binding(p.Repo), "generation": p.Generation, "action": reason, "creation_cutoff": fresh.Fixed.Cutoff, "prior_through": p.Through, "prior_start": p.Started, "issue_members": p.Lanes[0].Members, "issue_total": p.Lanes[0].Total, "pr_members": p.Lanes[1].Members, "pr_total": p.Lanes[1].Total})
	if e = tx.SetAnalyticsState(ctx, fmt.Sprintf("org_history_count_reset_v1:%d:%s", p.Repo.ID, fresh.Fixed.Identity), string(receipt)); e != nil {
		return e
	}
	return fresh.save(ctx, tx)
}

// Catch-up may acquire a newly created parent outside the frozen set. Retain
// its actual local binding for the same final audit as the original cohort.
func (f *orgFixedHistory) recordCatchupMember(ctx context.Context, tx *store.Store, i, n int, w store.OrgHistoryWitness, policyOnly bool) error {
	k := f.key(i+2, n)
	m, e := readFrontierMember(ctx, tx, k)
	if e != nil {
		return e
	}
	if m.Outcome != "" {
		raw, _ := json.Marshal(m)
		if e = tx.SetAnalyticsState(ctx, f.pkey("earlier_catchup_observation")+fmt.Sprintf(":%d:%d:%s", i, n, m.VerifiedAt), string(raw)); e != nil {
			return e
		}
	}
	m = orgFixedMember{Supplemental: true, Attempt: f.Attempt, Compared: true, OriginalAttempt: f.Attempt, Member: gh.OrgFrontierMember{Number: n}, VerifiedAt: time.Now().UTC().Format(time.RFC3339Nano)}
	if policyOnly {
		m.Outcome = "owner_excluded"
	} else {
		id, e := tx.OrgWitnessThreadID(ctx, w)
		if e != nil {
			return e
		}
		if id <= 0 {
			return errors.New("catch-up history parent unavailable after genuine acquisition")
		}
		m.Member.Node = w.Node
		m.Member.Created = w.Created
		m.PayloadHash = w.PayloadSHA256
		m.LocalThreadID = id
		m.VerifiedAt = w.AppliedAt
		m.Outcome = "full_history_applied"
		m.HistoricalEvidence = "ordinary_full_catchup"
	}
	return saveFrontierMember(ctx, tx, k, m)
}
