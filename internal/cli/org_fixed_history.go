package cli

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	gh "github.com/openclaw/gitcrawl/internal/github"
	"github.com/openclaw/gitcrawl/internal/store"
	"strconv"
	"strings"
	"time"
)

type orgFrontierLane struct {
	HistoricalAfter                         string
	RawSeen                                 int
	LastCreation                            string
	FirstProviderTotal, SecondProviderTotal int
	DebtAfter                               string
	RetainedDebt                            int
	ProviderCursor                          string `json:"provider_cursor,omitempty"`
	ProviderEnd                             bool   `json:"provider_end,omitempty"`
	First, Second                           int
	ScanAfter                               string `json:"scan_after,omitempty"`
	Digest                                  string `json:"digest,omitempty"`
	Digested                                int
	HydrateAfter                            string `json:"hydrate_after,omitempty"`
	Accepted, Excluded                      int
	CleanupAfter                            string `json:"cleanup_after,omitempty"`
	Cleaned                                 bool   `json:"cleaned,omitempty"`
	RetainedOutside                         int
}
type orgFixedHistory struct {
	Audit                                                                orgFixedAudit
	Identity                                                             string `json:"frontier_id"`
	Scope                                                                gh.OrgRepository
	Generation, Cutoff, Phase, ReplayFrom                                string
	Repairs                                                              int
	WaitAfter                                                            string
	Attempt, Next                                                        int
	FirstBegan, FirstEnded, SecondBegan, SecondEnded, IdentitiesAccepted string
	Lanes                                                                [2]orgFrontierLane
}
type orgFixedMember struct {
	Supplemental                     bool
	Prior                            *orgPriorCompletion
	OriginalAttempt                  int
	LocalThreadID                    int64
	HistoricalEvidence               string
	Attempt                          int
	Member                           gh.OrgFrontierMember
	Compared                         bool
	Outcome, VerifiedAt, PayloadHash string
}
type orgFixedTargetKey struct{}

func frontierStart(r gh.OrgRepository, generation string, at time.Time) *orgFixedHistory {
	return &orgFixedHistory{Identity: at.UTC().Format(time.RFC3339Nano), Scope: r, Generation: generation, Cutoff: at.UTC().Truncate(time.Second).Add(-time.Second).Format(time.RFC3339Nano), Phase: "first", ReplayFrom: generation, Attempt: 1, FirstBegan: at.UTC().Format(time.RFC3339Nano)}
}
func (f *orgFixedHistory) prefix(kind int) string {
	return fmt.Sprintf("org_history_frontier_member_v1:%d:%s:%d:", f.Scope.ID, f.Identity, kind)
}
func (f *orgFixedHistory) key(kind, n int) string { return fmt.Sprintf("%s%020d", f.prefix(kind), n) }
func (f *orgFixedHistory) nodeKey(node string) string {
	return fmt.Sprintf("org_history_frontier_node_v1:%d:%s:%s", f.Scope.ID, f.Identity, node)
}
func (f *orgFixedHistory) pkey(suffix string) string {
	return fmt.Sprintf("org_history_frontier_%s_v1:%d:%s", suffix, f.Scope.ID, f.Identity)
}
func (f *orgFixedHistory) reset(at time.Time) {
	f.Phase = "first"
	f.Audit = orgFixedAudit{}
	f.Attempt++
	f.Next = 0
	f.WaitAfter = ""
	f.Lanes = [2]orgFrontierLane{}
	f.FirstBegan = at.UTC().Format(time.RFC3339Nano)
	f.FirstEnded = ""
	f.SecondBegan = ""
	f.SecondEnded = ""
	f.IdentitiesAccepted = ""
}
func (f *orgFixedHistory) validate(p orgSliceState) error {
	if f.Scope != p.Repo || f.Generation != p.Generation || f.Attempt < 1 || f.Next < 0 || f.Next > 1 {
		return errors.New("history cohort owner or generation changed")
	}
	if _, e := time.Parse(time.RFC3339Nano, f.Identity); e != nil {
		return e
	}
	if _, e := time.Parse(time.RFC3339Nano, f.Cutoff); e != nil {
		return e
	}
	switch f.Phase {
	case "first", "second", "digest", "historical", "hydrate", "finalize", "recorded", "catchup", "audit":
	default:
		return errors.New("unknown native history cohort phase")
	}
	return nil
}
func readFrontierMember(ctx context.Context, s *store.Store, k string) (orgFixedMember, error) {
	raw, e := s.AnalyticsState(ctx, k)
	var v orgFixedMember
	if e == nil && raw != "" {
		e = json.Unmarshal([]byte(raw), &v)
	}
	return v, e
}
func saveFrontierMember(ctx context.Context, s *store.Store, k string, v orgFixedMember) error {
	b, e := json.Marshal(v)
	if e != nil {
		return e
	}
	return s.SetAnalyticsState(ctx, k, string(b))
}
func (f *orgFixedHistory) capture(ctx context.Context, tx *store.Store, i int, page gh.OrgFrontierPage, at time.Time) error {
	l := &f.Lanes[i]
	crossed := false
	for _, member := range page.Members {
		created, e := time.Parse(time.RFC3339Nano, member.Created)
		if e != nil {
			return e
		}
		cut, _ := time.Parse(time.RFC3339Nano, f.Cutoff)
		if l.LastCreation != "" {
			last, e := time.Parse(time.RFC3339Nano, l.LastCreation)
			if e != nil {
				return e
			}
			if created.Before(last) {
				f.reset(at)
				return nil
			}
		}
		l.LastCreation = member.Created
		if created.After(cut) {
			crossed = true
			break
		}
		l.RawSeen++

		k := f.key(i, member.Number)
		existing, e := readFrontierMember(ctx, tx, k)
		if e != nil {
			return e
		}
		if f.Phase == "first" {
			// A member number is shared by issues and PRs, and one provider node
			// cannot identify two members. Pass two compares these stored
			// identities directly and rejects a second comparison of the same row.
			other, e := readFrontierMember(ctx, tx, f.key(1-i, member.Number))
			if e != nil {
				return e
			}
			prior, e := tx.AnalyticsState(ctx, f.nodeKey(member.Node))
			if e != nil {
				return e
			}
			if other.Attempt == f.Attempt || prior == strconv.Itoa(f.Attempt) {
				f.reset(at)
				return nil
			}
			if e = tx.SetAnalyticsState(ctx, f.nodeKey(member.Node), strconv.Itoa(f.Attempt)); e != nil {
				return e
			}
			if existing.Attempt == f.Attempt {
				f.reset(at)
				return nil
			}
			carry := false
			if existing.Member == member && existing.Outcome == "full_history_applied" {
				id, e := tx.OrgWitnessThreadID(ctx, f.retained(i, existing))
				if e != nil {
					return e
				}
				carry = id > 0 && id == existing.LocalThreadID
			}
			if existing.Outcome != "" {
				// Every actual prior acquisition remains addressable even if a
				// later observed set changes the occupant of this number.
				historical := f.pkey("original_payload") + fmt.Sprintf(":%d:%d:%d", i, member.Number, existing.Attempt)
				if e = saveFrontierMember(ctx, tx, historical, existing); e != nil {
					return e
				}
			}
			if carry {
				existing.Attempt = f.Attempt
				existing.Compared = false
				l.Accepted++
			} else {
				existing = orgFixedMember{Attempt: f.Attempt, Member: member}
				if reused, e := f.recoverWitness(ctx, tx, i, &existing); e != nil {
					return e
				} else if reused {
					l.Accepted++
				}
			}

			l.First++
		} else {
			if existing.Attempt != f.Attempt || existing.Member != member || existing.Compared {
				f.reset(at)
				return nil
			}
			existing.Compared = true
			l.Second++
		}
		if e = saveFrontierMember(ctx, tx, k, existing); e != nil {
			return e
		}
	}
	if !page.More || crossed {
		if !crossed && l.RawSeen != page.Total {
			f.reset(at)
			return nil
		}
		if f.Phase == "first" {
			l.FirstProviderTotal = page.Total
		} else {
			l.SecondProviderTotal = page.Total
		}
	}
	l.ProviderCursor = page.After
	l.ProviderEnd = !page.More || crossed
	f.Next = 1 - i
	if !(f.Lanes[0].ProviderEnd && f.Lanes[1].ProviderEnd) {
		return nil
	}
	stamp := at.UTC().Format(time.RFC3339Nano)
	if f.Phase == "first" {
		f.FirstEnded = stamp
		f.SecondBegan = stamp
		f.Phase = "second"
		for n := range f.Lanes {
			f.Lanes[n].ProviderEnd = false
			f.Lanes[n].ProviderCursor = ""
			f.Lanes[n].RawSeen = 0
			f.Lanes[n].LastCreation = ""
		}
		return nil
	}
	if f.Lanes[0].First != f.Lanes[0].Second || f.Lanes[1].First != f.Lanes[1].Second {
		f.reset(at)
		return nil
	}
	f.SecondEnded = stamp
	f.Phase = "digest"
	return nil
}
func (f *orgFixedHistory) digest(ctx context.Context, tx *store.Store, p *orgSliceState) error {
	for i := range f.Lanes {
		l := &f.Lanes[i]
		if l.ScanAfter == "done" {
			continue
		}
		rows, e := tx.OrgFrontierControlPage(ctx, f.prefix(i), l.ScanAfter, 128)
		if e != nil {
			return e
		}
		for _, v := range rows {
			l.ScanAfter = v.Key
			var m orgFixedMember
			if json.Unmarshal([]byte(v.Value), &m) != nil {
				return errors.New("invalid native history identity record")
			}
			if m.Attempt != f.Attempt {
				continue
			}
			if !m.Compared || v.Key != f.key(i, m.Member.Number) {
				return errors.New("uncertified history target")
			}
			b, _ := json.Marshal([]any{f.Scope.ID, i, m.Member.Number, m.Member.Node, m.Member.Created})
			sum := sha256.Sum256(append([]byte(l.Digest+"\x00"), b...))
			l.Digest = hex.EncodeToString(sum[:])
			l.Digested++
		}
		if len(rows) == 128 {
			return nil
		}
		if l.Digested != l.First {
			return errors.New("native identity cohort count changed")
		}
		if l.Digest == "" {
			sum := sha256.Sum256(nil)
			l.Digest = hex.EncodeToString(sum[:])
		}
		l.ScanAfter = "done"
		return nil
	}
	if finished, e := f.reconcileOutstanding(ctx, tx, p); e != nil || !finished {
		return e
	}
	f.Phase = "historical"
	f.IdentitiesAccepted = time.Now().UTC().Format(time.RFC3339Nano)
	f.Next = 0
	for i := range p.Lanes {
		p.Lanes[i] = orgSliceLane{Members: p.Lanes[i].Members, Total: f.Lanes[i].First, Owed: f.Lanes[i].RetainedDebt, RetryTurn: true}
	}
	raw, _ := json.Marshal(f)
	return tx.SetAnalyticsState(ctx, f.pkey("identities")+fmt.Sprintf(":%d", f.Attempt), string(raw))
}
func (a *App) fixedOrgPreparation(ctx context.Context, s *store.Store, c *gh.Client, p orgSliceState, at time.Time) error {
	f := p.Fixed
	if e := f.validate(p); e != nil {
		return e
	}
	if f.Phase == "audit" {
		return s.WithTx(ctx, func(tx *store.Store) error {
			trial, e := sourceFixedCAS(ctx, tx, p)
			if e != nil {
				return e
			}
			if e = trial.Fixed.auditRetainedPage(ctx, tx, &trial); e != nil {
				return e
			}
			return trial.save(ctx, tx)
		})
	}
	if f.Phase == "historical" {
		return a.preparePriorHistory(ctx, s, p)
	}
	if f.Phase == "digest" || f.Phase == "finalize" {
		return s.WithTx(ctx, func(tx *store.Store) error {
			trial := p.copyForFrontier()
			stored, e := fixedShadowState(ctx, tx, trial.Repo)
			if e != nil {
				return e
			}
			var actual orgSliceState
			if json.Unmarshal([]byte(stored), &actual) != nil || actual.Fixed == nil || actual.Fixed.Identity != f.Identity || *actual.Fixed != *f {
				return errors.New("native cohort control moved")
			}
			if trial.Fixed.Phase == "digest" {
				e = trial.Fixed.digest(ctx, tx, &trial)
			} else {
				e = trial.Fixed.finalize(ctx, tx, &trial)
			}
			if e != nil {
				return e
			}
			return trial.save(ctx, tx)
		})
	}
	if f.Phase != "first" && f.Phase != "second" {
		return errors.New("unexpected native cohort operation")
	}
	i := f.Next
	if f.Lanes[i].ProviderEnd {
		i = 1 - i
	}
	if e := c.ConfirmOrgRepository(ctx, p.Repo); e != nil {
		return scopeAssertion("frontier_repository_confirmation", "repository", nil, e)
	}
	cut, _ := time.Parse(time.RFC3339Nano, f.Cutoff)
	page, e := c.OrgHistoryFrontierPage(ctx, p.Repo, orgKinds[i], f.Lanes[i].ProviderCursor, cut)
	if e != nil {
		return scopeAssertion("frontier_identity_page", "unresolved", nil, e)
	}
	if e = c.ConfirmOrgRepository(ctx, p.Repo); e != nil {
		return scopeAssertion("frontier_postpage_confirmation", "repository", nil, e)
	}
	raw, e := json.Marshal(p)
	if e != nil {
		return e
	}
	return s.WithTx(ctx, func(tx *store.Store) error {
		var trial orgSliceState
		if e := json.Unmarshal(raw, &trial); e != nil {
			return e
		}
		previous, e := fixedShadowState(ctx, tx, trial.Repo)
		if e != nil {
			return e
		}
		var before orgSliceState
		if json.Unmarshal([]byte(previous), &before) != nil || before.Fixed == nil || *before.Fixed != *trial.Fixed {
			return errors.New("native provider cohort checkpoint moved")
		}
		if e = trial.Fixed.capture(ctx, tx, i, page, at); e != nil {
			return e
		}
		return trial.save(ctx, tx)
	})
}
func (f *orgFixedHistory) nextPage(ctx context.Context, s *store.Store, kind int) ([]int, bool, error) {
	l := &f.Lanes[kind]
	rows, e := s.OrgFrontierControlPage(ctx, f.prefix(kind), l.HydrateAfter, 100)
	if e != nil {
		return nil, false, e
	}
	var nums []int
	for _, row := range rows {
		l.HydrateAfter = row.Key
		var m orgFixedMember
		if json.Unmarshal([]byte(row.Value), &m) != nil {
			return nil, false, errors.New("invalid stored history candidate")
		}
		if m.Attempt != f.Attempt {
			continue
		}
		if !m.Compared || f.key(kind, m.Member.Number) != row.Key {
			return nil, false, errors.New("unqualified frozen history member")
		}
		if m.Outcome == "" {
			nums = append(nums, m.Member.Number)
		}
	}
	return nums, len(rows) < 100, nil
}
func (f *orgFixedHistory) settle(ctx context.Context, tx *store.Store, kind, n int, captured map[int]store.OrgHistoryWitness) error {
	k := f.key(kind, n)
	m, e := readFrontierMember(ctx, tx, k)
	if e != nil {
		return e
	}
	if m.Attempt != f.Attempt || !m.Compared || m.Member.Number != n {
		return errors.New("unowned fixed native history receipt")
	}
	if m.Outcome != "" {
		return nil
	}
	if receipt, ok := captured[n]; ok && receipt.Node == m.Member.Node && len(receipt.PayloadSHA256) == 64 {
		id, e := tx.OrgWitnessThreadID(ctx, receipt)
		if e != nil {
			return e
		}
		if id <= 0 {
			return errors.New("accepted source payload is no longer retained")
		}
		m.LocalThreadID = id
		m.Outcome = "full_history_applied"
		m.OriginalAttempt = f.Attempt
		m.PayloadHash = receipt.PayloadSHA256
		m.HistoricalEvidence = "full_native_acquisition"
		f.Lanes[kind].Accepted++
		wait := orgReleasedFrontierParent{Repo: f.Scope, Kind: kind, Number: n}
		wraw, e := tx.AnalyticsState(ctx, wait.key())
		if e != nil {
			return e
		}
		if wraw != "" {
			var previous orgReleasedFrontierParent
			if json.Unmarshal([]byte(wraw), &previous) != nil {
				return errors.New("invalid earlier exclusion obligation")
			}
			if previous.NumberOnly || previous.Node == m.Member.Node {
				if e = tx.SetAnalyticsState(ctx, wait.key(), ""); e != nil {
					return e
				}
			}
		}
	} else {
		allowed, e := tx.FilterExcludedNumbers(ctx, f.Scope.FullName, []int{n})
		if e != nil {
			return e
		}
		if len(allowed) != 0 {
			return errors.New("missing authenticated full native history evidence")
		}
		m.Outcome = "owner_excluded"
		wait := orgReleasedFrontierParent{Repo: f.Scope, Number: n, Kind: kind, Node: m.Member.Node, Frontier: f.Identity, Generation: f.Generation}
		data, _ := json.Marshal(wait)
		if e = tx.SetAnalyticsState(ctx, wait.key(), string(data)); e != nil {
			return e
		}
		f.Lanes[kind].Excluded++
	}
	m.VerifiedAt = time.Now().UTC().Format(time.RFC3339Nano)
	return saveFrontierMember(ctx, tx, k, m)
}
func (f *orgFixedHistory) finalize(ctx context.Context, tx *store.Store, p *orgSliceState) error {
	for i := range p.Lanes {
		l := &f.Lanes[i]
		if l.Cleaned {
			continue
		}
		prefix := fmt.Sprintf("%s:%s:", orgSliceKey(p.Repo), orgKinds[i])
		rows, e := tx.OrgFrontierControlPage(ctx, prefix, l.CleanupAfter, 128)
		if e != nil {
			return e
		}
		for _, row := range rows {
			l.CleanupAfter = row.Key
			if row.Value != p.Generation {
				continue
			}
			n, e := strconv.Atoi(strings.TrimPrefix(row.Key, prefix))
			if e != nil || n <= 0 {
				return errors.New("invalid prior source membership")
			}
			m, e := readFrontierMember(ctx, tx, f.key(i, n))
			if e != nil {
				return e
			}
			if m.Attempt == f.Attempt && m.Compared && m.Outcome != "" {
				continue
			}
			// Retain the actual historical acknowledgement under its original
			// scope. A later incremental can admit a post-cutoff row on its own.
			archive := fmt.Sprintf("org_history_retained_membership_v1:%d:%s:%d:%d", f.Scope.ID, f.Identity, i, n)
			if e = tx.SetAnalyticsState(ctx, archive, func() string {
				b, _ := json.Marshal(map[string]any{"original_name": row.Key, "original_value": row.Value, "original_updated_at": row.UpdatedAt, "frontier_id": f.Identity})
				return string(b)
			}()); e != nil {
				return e
			}
			if e = tx.SetAnalyticsState(ctx, row.Key, "retained/"+p.Generation); e != nil {
				return e
			}
			l.RetainedOutside++
		}
		if len(rows) < 128 {
			l.Cleaned = true
		}
		return nil
	}
	for i := range p.Lanes {
		l := &f.Lanes[i]
		if l.Accepted+l.Excluded != l.First || l.First != l.Digested {
			return errors.New("fixed history target unresolved")
		}
		p.Lanes[i] = orgSliceLane{Members: l.First, Total: l.First, End: true, Done: true}
	}
	f.Phase = "recorded"
	p.PriorVerified = nil

	raw, _ := json.Marshal(map[string]any{"status": "all_target_payloads_accounted", "accounted_at": time.Now().UTC().Format(time.RFC3339Nano), "frontier": f})
	if e := tx.SetAnalyticsState(ctx, f.pkey("payloads")+fmt.Sprintf(":%d:%d", f.Attempt, f.Repairs), string(raw)); e != nil {
		return e
	}
	return nil
}

func (p orgSliceState) copyForFrontier() orgSliceState {
	if p.Fixed != nil {
		fixed := *p.Fixed
		p.Fixed = &fixed
	}
	return p
}
