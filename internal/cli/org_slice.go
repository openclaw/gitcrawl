package cli

import (
	"context"

	"database/sql"

	"encoding/json"
	"errors"
	"fmt"
	"net/http"
	"slices"
	"strconv"
	"strings"
	"time"

	gh "github.com/openclaw/gitcrawl/internal/github"
	"github.com/openclaw/gitcrawl/internal/store"
	"github.com/openclaw/gitcrawl/internal/syncer"
)

// A page is checkpointed before hydration. A native write is checkpointed only
// AFTER it succeeds; an interrupted batch leaves independent repair work.
// Both kinds must reconcile distinct admitted parents against provider counts.
// Do not use status.json, a missing cursor or pre-existing archive rows as proof.
const (
	orgFundedHistoryBatch   = 8
	orgHistoryBatch         = 4 // One native batch; each PR may require extra backing and child reads.
	orgHydrationStartWindow = 3 * time.Second
)

// Starting a batch near the end of a shared wave would needlessly turn fresh
// parents into backed-off repairs. A deferred page remains ordinary pending work.
func orgCanStartHydration(ctx context.Context) bool {
	deadline, ok := ctx.Deadline()
	return ctx.Err() == nil && (!ok || time.Until(deadline) >= orgHydrationStartWindow)
}

var errOrgShortHydrationWindow = errors.New("insufficient time to reserve organization history")

var orgKinds = [2]string{"issues", "pullRequests"}

const orgWideStartWindow = 12 * time.Second

type orgHistoryBatchKey struct{}
type orgOnlyPendingLane struct{}
type orgHistoryAttempt struct {
	maintenanceDebt                  *orgMaintenanceDebt
	widerPullRequests                bool
	shortRefresh                     bool
	fundedReservation                bool
	wide                             bool
	quanta                           int
	parents, applied                 int
	fixedSteps                       int
	graphQL, backing, confirm, apply time.Duration
}

// Finite acquisition runs outside its short SQLite writer lease. Its deadline
// is captured after the provider, work-turn and current public grant limits
// have all been applied. The transaction itself keeps its own shorter context.
func orgReservationDeadline(ctx context.Context) (time.Time, bool) {
	if plan, ok := ctx.Value(finiteAcquisitionDeadlineKey{}).(time.Time); ok {
		return plan, true
	}
	return ctx.Deadline()
}

func orgReservationLimit(ctx context.Context, retry int) int {
	hint, _ := ctx.Value(orgHistoryBatchKey{}).(*orgHistoryAttempt)
	deadline, ok := orgReservationDeadline(ctx)
	if retry == 0 && hint != nil && hint.wide && ok && time.Until(deadline) >= orgWideStartWindow {
		return orgFundedHistoryBatch
	}
	return orgHistoryBatch
}

// Native GraphQL history packs up to 25 aliases per content request. Reuse
// an authenticated surplus and a sufficiently long actual callback only.
func orgFundedReservationLimit(ctx context.Context, retry, kind int) int {
	base := orgReservationLimit(ctx, retry)
	hint, _ := ctx.Value(orgHistoryBatchKey{}).(*orgHistoryAttempt)
	deadline, ok := orgReservationDeadline(ctx)
	if base != orgFundedHistoryBatch || hint == nil || hint.quanta < 4 || !ok || time.Until(deadline) < 18*time.Second {
		return base
	}
	if kind == 0 {
		return 24
	}
	// This limit measures the time window only. The transaction classifies
	// the actual selected cost, including pending sibling prices, before commit.
	if hint.widerPullRequests {
		return 24
	}
	return 16
}

type orgSliceLane struct {
	Owed      int    `json:"owed,omitempty"`
	RetryTurn bool   `json:"retry_turn,omitempty"`
	Cursor    string `json:"cursor,omitempty"`
	Pending   []int  `json:"pending,omitempty"`
	End       bool   `json:"end,omitempty"`
	Done      bool   `json:"done,omitempty"`
	Total     int    `json:"total"`
	Members   int    `json:"members"`
}
type orgVerifiedHistoryPredecessor struct{ Generation, Through string }
type orgSliceState struct {
	Fixed         *orgFixedHistory               `json:"fixed_history,omitempty"`
	PriorVerified *orgVerifiedHistoryPredecessor `json:"prior_verified,omitempty"`
	Repo          gh.OrgRepository               `json:"repository"`
	Generation    string                         `json:"generation"`
	Started       string                         `json:"started"`
	Scanned       string                         `json:"scanned,omitempty"` // discovery only, never a coverage receipt
	Through       string                         `json:"through,omitempty"`
	Next          int                            `json:"next"`
	Lanes         [2]orgSliceLane                `json:"lanes"`
}

func orgSliceKey(r gh.OrgRepository) string {
	return "org_watch_slice_v1:" + strconv.FormatInt(r.ID, 10)
}
func (p *orgSliceState) save(ctx context.Context, s *store.Store) error {
	if pin, orgID, ok := gh.OrgHistoryPin(ctx); ok {
		if pin != p.Repo {
			return orgSliceIdentity("checkpoint repository identity changed")
		}
		if err := s.CheckPinnedHistoryCheckpoint(ctx, pin.FullName, strconv.FormatInt(pin.ID, 10), pin.NodeID, orgID); err != nil {
			return err
		}
	}
	raw, e := json.Marshal(p)
	if e != nil {
		return e
	}
	if p.Fixed != nil {
		// A predecessor begins an ordinary full discovery in its own generation.
		// No fixed membership, pending page or isolated fixed debt is projected.
		fallback := orgNewSlice(p.Repo, p.Fixed.Identity)
		view := p.copyForFrontier()
		view.Through = ""
		compat, e := json.Marshal(struct {
			orgSliceState
			Scheduler orgSliceState `json:"native_frontier_scheduler"`
		}{fallback, view})
		if e != nil {
			return e
		}
		shadow, _ := json.Marshal(orgFixedShadow{Mode: "active", CompatHash: store.StableHash(string(compat)), Checkpoint: raw})
		return s.SaveOrgFrontierProjection(ctx, orgSliceKey(p.Repo), orgFixedShadowKey(p.Repo.ID), string(compat), string(shadow))
	}
	return s.SetAnalyticsState(ctx, orgSliceKey(p.Repo), string(raw))
}
func orgNewSlice(r gh.OrgRepository, at string) orgSliceState {
	return orgSliceState{Repo: r, Started: at, Generation: at}
}

func (a *App) orgSlice(ctx context.Context, s *store.Store, c *gh.Client, r gh.OrgRepository) error {
	return a.orgSliceAt(ctx, s, c, r, time.Now().UTC())
}

func (a *App) orgSliceAt(ctx context.Context, s *store.Store, c *gh.Client, r gh.OrgRepository, at time.Time) error {
	ctx, finishActivity := gh.BeginOrgHistoryTurn(ctx)
	ctx = store.WithOrgHistorySQLClock(ctx, gh.OrgHistorySQLClock(ctx))
	defer finishActivity()
	ctx, cancel := context.WithTimeout(ctx, orgSliceBudget)
	defer cancel()
	owner, repo, e := parseOwnerRepo(r.FullName)
	if e != nil {
		return e
	}
	if r.ID <= 0 || r.NodeID == "" {
		return errors.New("missing organization repository identity")
	}
	ctx = gh.WithOrgRepository(ctx, r)
	if _, _, pinned := gh.OrgHistoryPin(ctx); pinned {
		ctx = context.WithValue(ctx, orgPayloadWitnessKey{}, &orgPayloadWitnesses{})
	}
	raw, e := s.AnalyticsState(ctx, orgSliceKey(r))
	if e != nil {
		return e
	}
	var maintained *orgMaintenanceDebt
	if note, _ := ctx.Value(orgHistoryBatchKey{}).(*orgHistoryAttempt); note != nil && note.maintenanceDebt != nil {
		maintained = note.maintenanceDebt
		if raw != maintained.expected.compat {
			return nil
		}
		if err := maintained.check(ctx, s, r); err != nil {
			if errors.Is(err, errMaintainedDebtChanged) {
				return nil
			}
			return err
		}
		ctx = context.WithValue(ctx, orgMaintenanceDebtKey{}, maintained)
	}
	now := at.Format(time.RFC3339Nano)
	p := orgNewSlice(r, now)
	if raw != "" {
		p = orgSliceState{}
		if e = json.Unmarshal([]byte(raw), &p); e != nil {
			return e
		}
		if maintained == nil {
			if e = restoreFixedShadow(ctx, s, raw, &p); e != nil {
				return e
			}
		} else if p.Fixed != nil {
			return nil
		}
		if p.Repo != r || p.Next < 0 || p.Next > 1 || p.Generation == "" {
			return errors.New("invalid organization slice checkpoint")
		}
		if _, e = time.Parse(time.RFC3339Nano, p.Generation); e != nil {
			return e
		}
		if p.Started == "" {
			if p.Through == "" && p.Scanned == "" {
				return errors.New("missing organization watermark")
			}
			p.Started = now
		}
		if _, e = time.Parse(time.RFC3339Nano, p.Started); e != nil {
			return e
		}
	}

	if ctx.Value(orgLocalCohortOnly{}) == true && (p.Fixed == nil || !localCohortPhase(p.Fixed.Phase)) {
		return errNotLocalCohort
	}
	if ctx.Value(orgClosedCohortSlotKey{}) == true && !p.hasClosedCompletion() {
		return nil
	}
	if maintained == nil && (p.Fixed == nil || p.Fixed.Phase == "catchup") && ctx.Value(orgOnlyPendingLane{}) != true && ctx.Value(orgFinishDiscoveryKey{}) != true && orgCanStartHydration(ctx) && !orgHydrationAtKnownFloor(c) {
		if handled, err := a.releasedFrontierSource(ctx, s, c, &p, at); handled || err != nil {
			return err
		}
	}
	if p.Fixed != nil {
		if e := p.Fixed.validate(p); e != nil {
			return e
		}
		switch p.Fixed.Phase {
		case "first", "second", "digest", "historical", "finalize", "audit":
			// A sealed cohort is explicitly queued native work. The single
			// owner can advance it in a normal funded supplemental turn. An
			// overlapping pair is still restricted to pending payloads.
			if pair, _ := ctx.Value(orgPairCommitKey{}).(*orgPairCommit); pair != nil {
				return nil
			}
			return a.runFixedPreparation(ctx, s, c, p, at)
		case "hydrate":
			ctx = context.WithValue(ctx, orgFixedTargetKey{}, p.Fixed)

		case "catchup":
			if p.Lanes[0].Done && p.Lanes[1].Done && p.Lanes[0].Owed+p.Lanes[1].Owed == 0 {
				return fixedStepCommitted(ctx, s.WithTx(ctx, func(tx *store.Store) error { trial := p.copyForFrontier(); return trial.advance(ctx, tx, 0) }))
			}
		case "recorded":
			return fixedStepCommitted(ctx, s.WithTx(ctx, func(tx *store.Store) error { trial := p.copyForFrontier(); return trial.advance(ctx, tx, 0) }))
		}
	}
	scan := p.Scanned
	if scan == "" {
		scan = p.Through
	}
	var since time.Time
	scanReady := true
	if scan != "" {
		since, e = time.Parse(time.RFC3339Nano, scan)
		if e != nil {
			return e
		}
		scanReady = p.Scanned == "" || !at.Before(since.Add(time.Minute))
		since = since.Add(-time.Minute)
	}
	// Scan and repair have independent turns. A finished scan with debt can
	// still pick up subsequent edits/new parents without publishing coverage.
	for k := 0; k < 2; k++ {
		i := (p.Next + k) % 2
		if maintained != nil && i != maintained.lane {
			continue
		}
		l := &p.Lanes[i]
		if only, _ := ctx.Value(orgOnlyPendingLane{}).(bool); only && len(l.Pending) == 0 {
			pair, _ := ctx.Value(orgPairCommitKey{}).(*orgPairCommit)
			if pair != nil || p.Fixed == nil || (p.Fixed.Phase != "hydrate" && !(ctx.Value(orgClosedCohortSlotKey{}) == true && p.Fixed.Phase == "catchup")) {
				continue
			}
		}
		fresh := !l.Done && scanReady
		retry := 0
		attempts := 0
		if maintained != nil {
			retry, attempts = maintained.number, maintained.attempts
		} else if l.Owed > 0 && (l.RetryTurn || !fresh) {
			retry, attempts, e = orgDueNamedDebt(ctx, s, p.debtPrefix(i), at)
			if e != nil {
				return e
			}
		}
		if retry == 0 && !fresh {
			continue
		}
		p.Next = 1 - i
		if retry == 0 && len(l.Pending) == 0 && l.End {
			e := s.WithTx(ctx, func(tx *store.Store) error { trial := p.copyForFrontier(); return trial.advance(ctx, tx, i) })
			if p.Fixed != nil && p.Fixed.Phase == "hydrate" {
				return fixedStepCommitted(ctx, e)
			}
			return e
		}
		confirmed := false
		if retry == 0 && len(l.Pending) == 0 {
			if e = c.ConfirmOrgRepository(ctx, r); e != nil {
				return scopeAssertion("discovery_or_reservation_repository_confirmation", "repository", nil, e)
			}
			var page gh.UpdatedPage
			if p.Fixed != nil && p.Fixed.Phase == "hydrate" {
				var done bool
				page.Numbers, done, e = p.Fixed.nextPage(ctx, s, i)
				page.Total = p.Fixed.Lanes[i].First
				page.More = !done
			} else {
				page, e = c.UpdatedNumbers(ctx, owner, repo, orgKinds[i], l.Cursor, since)
			}
			if e != nil {
				return scopeAssertion("updated_number_discovery", "unresolved", nil, e)
			}
			if e = p.setDiscoveryPage(i, page, since); e != nil {
				return e
			}
			if e = c.ConfirmOrgRepository(ctx, r); e != nil {
				return scopeAssertion("discovery_or_reservation_repository_confirmation", "repository", nil, e)
			}
			confirmed = true // This post-discovery check also precedes history.
			l.RetryTurn = true
			// Publish the entire authenticated page before spending this turn's
			// hydration allowance. On restart, no discovery replay is necessary.
			e = s.WithTx(ctx, func(tx *store.Store) error { trial := p.copyForFrontier(); return trial.advance(ctx, tx, i) })
			if p.Fixed != nil && p.Fixed.Phase == "hydrate" {
				fixedStepCommitted(ctx, e)
			}
			if e == nil && len(l.Pending) == 0 && p.Through != "" {
				if observed, _ := ctx.Value(orgEmptyDiscoveryKey{}).(*bool); observed != nil {
					*observed = true
				}
			}
			if e != nil || len(l.Pending) == 0 || ctx.Value(orgFinishDiscoveryKey{}) == true {
				return e
			}
		}
		if retry == 0 && p.Fixed == nil && p.Through == "" && p.Scanned == "" && p.Lanes[0].Owed+p.Lanes[1].Owed == 0 {
			if _, _, ok := gh.OrgHistoryPin(ctx); ok {
				started, e := p.beginOnPriorReservation(ctx, s, i, at)
				if e != nil || started {
					return e
				}
			}
		}
		if !orgCanStartHydration(ctx) || orgHydrationAtKnownFloor(c) {
			return ctx.Err() // Keep the page pending; no history attempt was admitted.
		}
		if !confirmed {
			if e = c.ConfirmOrgRepository(ctx, r); e != nil {
				return scopeAssertion("discovery_or_reservation_repository_confirmation", "repository", nil, e)
			}
			if orgHydrationAtKnownFloor(c) {
				return ctx.Err()
			}
		}
		// A hydration selection replaces discovery as the productive operation,
		// even when all selected parents turn out to be excluded or already owed.
		c.DiscardOrgContent()
		l.RetryTurn = retry == 0
		reserved, selected, e := p.reserve(ctx, s, i, retry, attempts, at)
		if errors.Is(e, errMaintainedDebtChanged) {
			return nil
		}
		if errors.Is(e, errOrgShortHydrationWindow) {
			return ctx.Err() // Defer without converting ordinary pending work into debt.
		}
		if e != nil {
			return e
		}
		if len(selected) > 0 {
			if e = orgHydrate(ctx, s, c, r, owner, repo, i, selected); e != nil {
				if reserved.Fixed != nil && frontierChanged(e, selected) {
					if check := c.ConfirmOrgRepository(ctx, r); check != nil {
						return check
					}
					return reserved.restartFrontier(ctx, s, at, "member_unavailable_or_replaced")
				}
				return e
			}
		}
		ackDone := gh.OrgHistoryLocalWork(ctx, true)
		e = reserved.applied(ctx, s, i, selected)
		ackDone()
		if e != nil {
			return e
		}
		if maintained != nil && a.Stderr != nil {
			_ = json.NewEncoder(a.Stderr).Encode(map[string]any{"event": "native_due_history_retry", "at": time.Now().UTC(), "repository_id": r.ID, "lane": i, "prior_attempts": maintained.attempts, "reservation_count": len(selected)})
		}
		return nil
	}
	return nil
}

func (p *orgSliceState) setDiscoveryPage(i int, page gh.UpdatedPage, since time.Time) error {
	if len(page.Numbers) > 100 || len(page.Cursor) > 4096 {
		return errors.New("organization discovery page exceeds bounds")
	}
	l := &p.Lanes[i]
	l.Pending, l.Cursor, l.Total = page.Numbers, page.Cursor, page.Total
	l.End = !page.More || (p.Fixed == nil || p.Fixed.Phase != "hydrate") && !since.IsZero() && page.Oldest.Before(since)
	return nil
}

// Atomically detach this selection before any slow content request.
// A killed/timed-out process leaves one single-parent retry per item;
// a failed batch is never replayed as an inseparable unit. Only local
// scheduler metadata changes before history is verified.
func (p orgSliceState) reserve(ctx context.Context, s *store.Store, i, retry, attempts int, at time.Time) (orgSliceState, []int, error) {
	r := p.Repo
	var reserved orgSliceState
	var previousBaseline, existingPass int
	selected := make([]int, 0, orgHistoryBatch)
	e := s.WithTx(ctx, func(tx *store.Store) error {
		if debt, _ := ctx.Value(orgMaintenanceDebtKey{}).(*orgMaintenanceDebt); debt != nil {
			if debt.lane != i || debt.number != retry || debt.attempts != attempts {
				return errMaintainedDebtChanged
			}
			if err := debt.check(ctx, tx, r); err != nil {
				return err
			}
		}
		if expected, ok := ctx.Value(finiteCheckpointKey{}).(finiteExpectedCheckpoint); ok {
			if err := expected.check(ctx, tx, r); err != nil {
				return err
			}
			if err := gh.FiniteReservationDecision(ctx, 0, i == 1); err != nil {
				return err
			}
		}
		// WithTx may replay after SQLite contention. Admit every attempt on
		// its current window, not the window before the identity probe.
		if !orgCanStartHydration(ctx) {
			return errOrgShortHydrationWindow
		}
		limit := orgFundedReservationLimit(ctx, retry, i)
		trial := p.copyForFrontier()
		previousBaseline, existingPass = 0, 0
		if e := trial.rememberVerifiedThrough(ctx, tx); e != nil {
			return e
		}
		selected = selected[:0]
		numbers := trial.Lanes[i].Pending
		if len(numbers) > 100 {
			return errors.New("organization pending page exceeds bounds")
		}
		if retry != 0 {
			numbers = []int{retry}
		}
		for _, n := range numbers {
			if retry == 0 {
				trial.Lanes[i].Pending = trial.Lanes[i].Pending[1:]
			}
			key := trial.debtPrefix(i) + strconv.Itoa(n)
			old, e := tx.AnalyticsState(ctx, key)
			if e != nil {
				return e
			}
			// Rediscovery cannot shorten an existing obligation's backoff.
			if retry == 0 && old != "" {
				continue
			}
			if old == "" {
				trial.Lanes[i].Owed++
				member := orgMemberKey(r, i, n)
				receipt, e := tx.AnalyticsState(ctx, member)
				if e != nil {
					return e
				}
				if receipt != "" && receipt != trial.Generation && p.Through == "" && p.Scanned == "" {
					previousBaseline++
				}
				if receipt == trial.Generation {
					existingPass++
				}
				if receipt == trial.Generation { // An older complete version is not evidence for this edit.
					if e = tx.SetAnalyticsState(ctx, member, ""); e != nil {
						return e
					}
					trial.Lanes[i].Members--
				}
			}
			delay := time.Minute << min(attempts, 6)
			v := fmt.Sprintf("%020d:%d", at.Add(delay).Unix(), min(attempts+1, 7))
			if e = tx.SetAnalyticsState(ctx, key, v); e != nil {
				return e
			}
			selected = append(selected, n)
			if len(selected) == limit {
				break
			}
		}
		if len(selected) > 0 {
			if e := orgUnverify(ctx, tx, r); e != nil {
				return e
			}
		}
		if e := trial.save(ctx, tx); e != nil {
			return e
		}
		if !orgCanStartHydration(ctx) || len(selected) > orgFundedReservationLimit(ctx, retry, i) { // Roll back if local writes used the window.
			return errOrgShortHydrationWindow
		}
		if _, finite := ctx.Value(finiteCheckpointKey{}).(finiteExpectedCheckpoint); finite {
			if err := gh.FiniteReservationDecision(ctx, len(selected), i == 1); err != nil {
				return err
			}
		}
		reserved = trial
		return nil
	})
	if hint, _ := ctx.Value(orgHistoryBatchKey{}).(*orgHistoryAttempt); hint != nil {
		hint.fundedReservation = e == nil && retry == 0 && len(selected) > orgHistoryBatch && orgReservationLimit(ctx, retry) > orgHistoryBatch
	}
	if e == nil {
		gh.OrgHistoryCount(ctx, "reserved_previously_other_generation", previousBaseline)
		gh.OrgHistoryCount(ctx, "reserved_prior_member_current_generation", existingPass)
		gh.OrgHistoryCount(ctx, "reserved_parents", len(selected))
	}
	return reserved, selected, e
}

func (reserved orgSliceState) applied(ctx context.Context, s *store.Store, i int, selected []int) error {
	r := reserved.Repo
	added := 0
	if e := s.WithTx(ctx, func(tx *store.Store) error {
		if expected, ok := ctx.Value(finiteCheckpointKey{}).(finiteExpectedCheckpoint); ok {
			if err := expected.check(ctx, tx, r); err != nil {
				return err
			}
		}
		added = 0
		trial := reserved.copyForFrontier() // single owner; WithTx can replay the commit
		for _, n := range selected {
			var captures map[int]store.OrgHistoryWitness
			if witnesses, _ := ctx.Value(orgPayloadWitnessKey{}).(*orgPayloadWitnesses); witnesses != nil {
				captures = witnesses.members
				if w, ok := captures[n]; ok {
					if e := tx.StoreOrgHistoryWitness(ctx, w, trial.Generation); e != nil {
						return e
					}
				}
			}
			if trial.Fixed != nil && trial.Fixed.Phase == "hydrate" {
				if err := trial.Fixed.settle(ctx, tx, i, n, captures); err != nil {
					return err
				}
			} else if _, _, pinned := gh.OrgHistoryPin(ctx); pinned {
				// An update discovered during catch-up can be outside the fixed
				// creation cohort. Retain any exclusion-only acknowledgement so a
				// release without a new provider edit still receives a full fetch.
				if _, ok := captures[n]; !ok {
					held, e := tx.ThreadExcluded(ctx, r.FullName, n)
					if e != nil {
						return e
					}
					if held {
						wait := orgReleasedFrontierParent{Repo: r, Kind: i, Number: n, Generation: trial.Generation, Frontier: trial.Generation, NumberOnly: true, ObservedAt: time.Now().UTC().Format(time.RFC3339Nano)}
						if trial.Fixed != nil {
							wait.Frontier = trial.Fixed.Identity
						}
						stored, e := tx.AnalyticsState(ctx, wait.key())
						if e != nil {
							return e
						}
						if stored == "" {
							raw, _ := json.Marshal(wait)
							if e = tx.SetAnalyticsState(ctx, wait.key(), string(raw)); e != nil {
								return e
							}
						}
					}
				}
			}
			if trial.Fixed != nil && trial.Fixed.Phase == "catchup" {
				w, ok := captures[n]
				if !ok {
					held, e := tx.ThreadExcluded(ctx, r.FullName, n)
					if e != nil {
						return e
					}
					if !held {
						return errors.New("unbound catch-up source acquisition")
					}
				}
				if e := trial.Fixed.recordCatchupMember(ctx, tx, i, n, w, !ok); e != nil {
					return e
				}
			}
			key := orgMemberKey(r, i, n)
			old, e := tx.AnalyticsState(ctx, key)
			if e != nil {
				return e
			}
			if old != trial.Generation {
				if e = tx.SetAnalyticsState(ctx, key, trial.Generation); e != nil {
					return e
				}
				trial.Lanes[i].Members++
				added++
			}
			if e = tx.SetAnalyticsState(ctx, trial.debtPrefix(i)+strconv.Itoa(n), ""); e != nil {
				return e
			}
			trial.Lanes[i].Owed--
		}
		return trial.advance(ctx, tx, i)
	}); e != nil {
		return e
	}
	if note, _ := ctx.Value(orgHistoryBatchKey{}).(*orgHistoryAttempt); note != nil {
		note.applied = note.parents
		gh.OrgHistoryCount(ctx, "fully_applied_parents", note.parents)
	}
	gh.OrgHistoryCount(ctx, "committed_generation_members_added_or_reacknowledged", added)
	// Keep the due scan proportional to unresolved work, not archive size.
	// An interruption before this optional trim leaves an inert empty row;
	// no history, receipt or nonempty obligation can be removed here.
	if len(selected) > 0 {
		args := make([]any, len(selected))
		for j, n := range selected {
			args[j] = reserved.debtPrefix(i) + strconv.Itoa(n)
		}
		_, e := s.DB().ExecContext(ctx, "DELETE FROM analytics_collection_state WHERE value='' AND name IN ("+strings.TrimRight(strings.Repeat("?,", len(args)), ",")+")", args...)
		if e != nil {
			gh.OrgHistoryCount(ctx, "deferred_empty_debt_trim", 1)
		}
	}
	return nil
}

func orgMemberKey(r gh.OrgRepository, i, n int) string {
	return fmt.Sprintf("%s:%s:%d", orgSliceKey(r), orgKinds[i], n)
}
func orgDebtPrefix(r gh.OrgRepository, i int) string {
	return fmt.Sprintf("org_watch_debt_v1:%d:%d:", r.ID, i)
}
func orgDebtKey(r gh.OrgRepository, i, n int) string { return orgDebtPrefix(r, i) + strconv.Itoa(n) }
func orgDueDebt(ctx context.Context, s *store.Store, r gh.OrgRepository, i int, at time.Time) (int, int, error) {
	return orgDueNamedDebt(ctx, s, orgDebtPrefix(r, i), at)
}
func orgDueNamedDebt(ctx context.Context, s *store.Store, prefix string, at time.Time) (int, int, error) {
	n, tries, _, _, e := orgDueNamedDebtValue(ctx, s, prefix, at)
	return n, tries, e
}

var errOrgInvalidRetryObligation = errors.New("invalid organization retry obligation")

func orgDueNamedDebtValue(ctx context.Context, s *store.Store, prefix string, at time.Time) (int, int, string, string, error) {
	key, val, e := s.FirstDueOrgDebt(ctx, prefix, fmt.Sprintf("%020d;", at.Unix()))
	if errors.Is(e, sql.ErrNoRows) {
		return 0, 0, "", "", nil
	}
	if e != nil {
		return 0, 0, "", "", e
	}
	n, e := strconv.Atoi(strings.TrimPrefix(key, prefix))
	_, a, _ := strings.Cut(val, ":")
	attempts, ae := strconv.Atoi(a)
	if e != nil || ae != nil || n <= 0 || attempts < 1 || attempts > 7 {
		return 0, 0, "", "", errOrgInvalidRetryObligation
	}
	return n, attempts, key, val, nil
}
func orgUnverify(ctx context.Context, tx *store.Store, r gh.OrgRepository) error {
	if e := tx.SetAnalyticsCoverageComplete(ctx, r.FullName, false); e != nil {
		return e
	}
	return tx.SetAnalyticsState(ctx, "core_baseline_verified:"+r.FullName, "0")
}

// The source temporarily clears outward completeness while a selected update
// has debt. Preserve its verified predecessor in the same transaction before
// that change, so a real edited-parent incremental has the same receipt as a no-op.
func (p *orgSliceState) rememberVerifiedThrough(ctx context.Context, s *store.Store) error {
	if p.PriorVerified != nil {
		if p.PriorVerified.Generation != p.Generation || p.PriorVerified.Through != p.Through || p.Through == "" {
			return errors.New("historical predecessor does not match current source generation")
		}
		return nil
	}
	if p.Through == "" {
		return nil
	}
	ok, e := s.ConfirmedOrgHistoryThrough(ctx, p.Repo.FullName, p.Through)
	if e == nil && ok {
		p.PriorVerified = &orgVerifiedHistoryPredecessor{p.Generation, p.Through}
	}
	return e
}
func (p *orgSliceState) advance(ctx context.Context, tx *store.Store, i int) error {
	if e := p.rememberVerifiedThrough(ctx, tx); e != nil {
		return e
	}
	l := &p.Lanes[i]
	if len(l.Pending) == 0 && l.End {
		l.Done = true
	}
	if p.Lanes[0].Done && p.Lanes[1].Done {
		if p.Lanes[0].Owed+p.Lanes[1].Owed > 0 {
			if p.Fixed != nil && p.Fixed.Phase == "hydrate" {
				for j := range p.Lanes {
					p.Lanes[j].RetryTurn = true
				}
				return p.save(ctx, tx)
			}
			p.Scanned, p.Started = p.Started, ""
			for j, l := range p.Lanes {
				p.Lanes[j] = orgSliceLane{Members: l.Members, Total: l.Total, Owed: l.Owed, RetryTurn: true}
			}
			return p.save(ctx, tx)
		}
		if p.Fixed != nil && p.Fixed.Phase == "hydrate" {
			for j := range p.Lanes {
				l := p.Fixed.Lanes[j]
				if l.Accepted+l.Excluded != l.First {
					return errors.New("unresolved fixed source payloads")
				}
			}
			p.Fixed.Phase = "finalize"
			return p.save(ctx, tx)
		}
		if p.Lanes[0].Members != p.Lanes[0].Total || p.Lanes[1].Members != p.Lanes[1].Total {
			if e := orgUnverify(ctx, tx, p.Repo); e != nil {
				return e
			}
			now := time.Now().UTC()
			pin, _, pinned := gh.OrgHistoryPin(ctx)
			if !pinned || pin != p.Repo {
				// Preserve the ordinary non-organization discovery contract.
				fresh := orgNewSlice(p.Repo, now.Format(time.RFC3339Nano))
				data, _ := json.Marshal(map[string]any{"repository": binding(p.Repo), "previous_generation": p.Generation, "generation": fresh.Generation, "issue_members": p.Lanes[0].Members, "issue_total": p.Lanes[0].Total, "pr_members": p.Lanes[1].Members, "pr_total": p.Lanes[1].Total})
				if e := tx.SetAnalyticsState(ctx, fmt.Sprintf("org_history_count_reset_v1:%d:%s", p.Repo.ID, fresh.Generation), string(data)); e != nil {
					return e
				}
				return fresh.save(ctx, tx)
			}
			return p.openFixed(ctx, tx, now, "provider_count_mismatch")
		}
		if p.Fixed != nil && p.Fixed.Phase == "recorded" {
			if e := p.Fixed.checkRetained(ctx, tx, p); e != nil {
				return e
			}
			if p.Fixed.Phase != "recorded" {
				return p.save(ctx, tx)
			}
			p.Scanned = p.Fixed.ReplayFrom
			p.Through = ""
			p.Started = ""
			p.PriorVerified = nil
			p.Fixed.Phase = "catchup"
			for j, l := range p.Lanes {
				p.Lanes[j] = orgSliceLane{Members: l.Members, Total: l.Total}
			}
			// The ordinary incremental collector must catch up before publishing
			// any new native coverage or assigning a verified-through timestamp.
			if e := orgUnverify(ctx, tx, p.Repo); e != nil {
				return e
			}
			return p.save(ctx, tx)
		}
		if p.Fixed != nil && p.Fixed.Phase == "catchup" {
			if e := p.Fixed.checkRetained(ctx, tx, p); e != nil {
				return e
			}
			if p.Fixed.Phase != "catchup" || !p.Lanes[0].Done || !p.Lanes[1].Done || len(p.Lanes[0].Pending)+len(p.Lanes[1].Pending) > 0 {
				return p.save(ctx, tx)
			}
		}
		remaining, e := tx.AnalyticsCoreOutstanding(ctx, p.Repo.FullName)
		if e != nil {
			return e
		}
		if remaining != 0 {

			if e := orgUnverify(ctx, tx, p.Repo); e != nil {
				return e
			}
			p.Scanned, p.Started = p.Started, ""
			for j, l := range p.Lanes {
				p.Lanes[j] = orgSliceLane{Members: l.Members, Total: l.Total}
			}
			return p.save(ctx, tx)
		}
		// Empty repositories have no exact-number transaction to create their row.
		if p.Lanes[0].Members+p.Lanes[1].Members == 0 {
			owner, name, _ := strings.Cut(p.Repo.FullName, "/")
			raw, _ := json.Marshal(map[string]any{"id": p.Repo.ID, "node_id": p.Repo.NodeID, "full_name": p.Repo.FullName, "private": false, "visibility": "public"})
			row := store.Repository{Owner: owner, Name: name, FullName: p.Repo.FullName, GitHubRepoID: strconv.FormatInt(p.Repo.ID, 10), RawJSON: string(raw), UpdatedAt: p.Started}
			if pin, orgID, ok := gh.OrgHistoryPin(ctx); ok {
				if pin != p.Repo {
					return orgSliceIdentity("empty repository identity changed")
				}
				_, e = tx.WritePinnedOrgHistoryRepo(ctx, row, pin.NodeID, orgID, false, true)
			} else {
				_, e = tx.UpsertRepository(ctx, row)
			}
			if e != nil {
				return e
			}
		}
		if e = tx.SaveAnalyticsCoverage(ctx, p.Repo.FullName, p.Started, p.Lanes[0].Total, p.Lanes[1].Total); e != nil {
			return e
		}
		excluded, e := tx.OwnerExcludedCount(ctx, p.Repo.FullName, false)
		if e != nil {
			return e
		}
		marker := "1"
		released, _, re := tx.NextReleasedFrontierKey(ctx, strconv.FormatInt(p.Repo.ID, 10))
		if re != nil {
			return re
		}
		if excluded != 0 || released != "" {
			marker = "0"
			if e = tx.SetAnalyticsCoverageComplete(ctx, p.Repo.FullName, false); e != nil {
				return e
			}
		}
		if e = tx.SetAnalyticsState(ctx, "core_baseline_verified:"+p.Repo.FullName, marker); e != nil {
			return e
		}
		if marker == "1" && p.PriorVerified != nil && p.Fixed == nil {
			previous, pe := time.Parse(time.RFC3339Nano, p.Through)
			current, ce := time.Parse(time.RFC3339Nano, p.Started)
			if pe != nil || ce != nil {
				return errors.New("invalid verified incremental watermark")
			}
			if current.After(previous) {
				key := fmt.Sprintf("org_first_verified_incremental_v1:%d:%s", p.Repo.ID, p.Generation)
				old, err := tx.AnalyticsState(ctx, key)
				if err != nil {
					return err
				}
				if old == "" {
					v, _ := json.Marshal(store.OrgFirstIncrementalReceipt{Repo: store.OrgIncrementalIdentity{ID: p.Repo.ID, Node: p.Repo.NodeID, Name: p.Repo.FullName}, Generation: p.Generation, Prior: p.Through, Through: p.Started, VerifiedAt: time.Now().UTC().Format(time.RFC3339Nano)})
					if e = tx.SetAnalyticsState(ctx, key, string(v)); e != nil {
						return e
					}
				}
			}
		}
		if p.Fixed != nil && marker != "1" {
			p.Scanned, p.Started = p.Started, ""
			p.Through = ""
			for j, l := range p.Lanes {
				p.Lanes[j] = orgSliceLane{Members: l.Members, Total: l.Total}
			}
			return p.save(ctx, tx)
		}
		if p.Fixed != nil {
			if e = clearFixedShadow(ctx, tx, p); e != nil {
				return e
			}
		}
		p.Fixed = nil
		p.PriorVerified = nil
		p.Through, p.Started, p.Scanned = p.Started, "", ""
		for j, l := range p.Lanes {
			p.Lanes[j] = orgSliceLane{Members: l.Members, Total: l.Total}
		}

	}
	return p.save(ctx, tx)
}

// The native projector can only replay already validated provider values. It
// has no transport or token and cannot re-fetch a different repository after
// the final visibility confirmation. Only these two reads are used by exact
// GraphQL history, on both main and the deployed record-efficient lineage.
type orgReplayDeny struct{}

func (orgReplayDeny) RoundTrip(*http.Request) (*http.Response, error) {
	return nil, errors.New("unexpected network read during validated organization replay")
}

var orgOffline = gh.New(gh.Options{HTTPClient: &http.Client{Transport: orgReplayDeny{}}})

type orgFrozenHistory struct {
	*gh.Client
	repo    string
	numbers []int
	batch   gh.HistoryBatch
	backing map[int]map[string]any
}

func (f orgFrozenHistory) FetchGraphQLHistory(_ context.Context, owner, repo string, numbers []int, _ gh.Reporter) (gh.HistoryBatch, error) {
	if owner+"/"+repo != f.repo || !slices.Equal(numbers, f.numbers) {
		return gh.HistoryBatch{}, errors.New("frozen history selection changed")
	}
	return f.batch, nil
}
func (f orgFrozenHistory) GetIssue(_ context.Context, owner, repo string, n int, _ gh.Reporter) (map[string]any, error) {
	b := f.backing[n]
	if b == nil || owner+"/"+repo != f.repo {
		return nil, errors.New("missing frozen backing issue")
	}
	return b, nil
}

// Local replay binding checks have the same revocation semantics as the
// provider's opaque identity error. Keep its public classifier authoritative.
type orgSliceIdentity string

func (e orgSliceIdentity) Error() string        { return string(e) }
func (e orgSliceIdentity) Is(target error) bool { return gh.IsOrgIdentityError(target) }
func orgHydrate(ctx context.Context, s *store.Store, c *gh.Client, r gh.OrgRepository, owner, repo string, i int, numbers []int) error {
	settlement := ctx
	lease, _ := ctx.Value(finiteLeaseKey{}).(*finiteLease)
	if lease != nil && !lease.acquireUntil.IsZero() {
		var cancel context.CancelFunc
		ctx, cancel = context.WithDeadline(ctx, lease.acquireUntil)
		defer cancel()
	}
	allowed, e := s.FilterExcludedNumbers(ctx, r.FullName, numbers)
	if e != nil {
		return e
	}
	if lease != nil && len(allowed) == 0 {
		return lease.settle(settlement, s, c, allowed, nil, nil)
	}
	// Owner-excluded members count as policy-accounted, never ingested.
	if len(allowed) == 0 {
		return c.ConfirmOrgRepository(ctx, r)
	}
	attempt, _ := ctx.Value(orgHistoryBatchKey{}).(*orgHistoryAttempt)
	if attempt == nil {
		attempt = new(orgHistoryAttempt)
	}
	attempt.parents = len(allowed)
	elapsed := time.Now()
	acquisitionStart := time.Now().UTC()
	var batch gh.HistoryBatch
	var prefetch gh.OrgBackingPrefetch
	var snapshotBacking func()
	if lease != nil {
		if i == 1 {
			var counts *gh.OrgBackingLookupCounts
			c, counts = c.CountFiniteBackingLookups(r)
			sampled := false
			snapshotBacking = func() {
				if sampled {
					return
				}
				sampled = true
				if phase, _ := ctx.Value(finitePhaseKey{}).(*finitePhase); phase != nil {
					phase.BackingDetails, phase.BackingPages, phase.BackingQuota = counts.Counts()
				}
			}
			defer snapshotBacking()
		}
		ctx = gh.WithFiniteReadRetry(ctx, lease.retryPreemptedRead)
		if i == 1 && attempt.fundedReservation {
			ctx = c.WithFiniteBackingPrefetch(ctx, allowed)
			queued, err := s.FilterExcludedNumbers(ctx, r.FullName, lease.state.Lanes[i].Pending)
			if err != nil {
				return err
			}
			ctx = c.WithFiniteBackingPageCandidates(ctx, lease.epoch, allowed, queued)
		}
	}
	if i == 1 {
		batch, prefetch, e = c.FetchOrgHistoryWithBacking(ctx, owner, repo, allowed, nil)
	} else {
		batch, e = c.FetchGraphQLHistory(ctx, owner, repo, allowed, nil)
	}
	adopted, listed, cached := 0, 0, 0
	defer func() {
		if phase, _ := ctx.Value(finitePhaseKey{}).(*finitePhase); lease != nil && phase != nil {
			phase.Prefetched = prefetch.Attempted
			phase.Adopted = adopted - listed
			phase.ListPhase = prefetch.PagePhase
			phase.ListElapsedMS = prefetch.PageDuration.Milliseconds()
			phase.ListRequests = prefetch.PageRequests
			phase.ListRecords = prefetch.PageRecords
			phase.ListCandidates = prefetch.PageCandidates
			phase.ListAdopted = listed
			phase.CachedAdopted = cached
		}
		gh.OrgHistoryCount(ctx, "backing_prefetch_adopted", adopted-listed)
		gh.OrgHistoryCount(ctx, "backing_issue_list_adopted", listed)
		gh.OrgHistoryCount(ctx, "backing_prefetch_discarded", prefetch.Attempted-(adopted-listed))
	}()
	if prefetch.GraphDuration > 0 {
		attempt.graphQL += prefetch.GraphDuration
		attempt.backing += prefetch.JoinWait
	} else {
		attempt.graphQL += time.Since(elapsed)
	}
	if prefetch.Err != nil {
		return scopeAssertion("backing_issue_prefetch", "unresolved", allowed[:len(prefetch.Rows)], errors.Join(prefetch.Err, e))
	}
	if e != nil {
		var hf *gh.HistoryFailure
		if errors.As(e, &hf) && (hf.Stage == "identity" || gh.RequestFailureEvidence(e)["code"] == "connection_identity") {
			detail := errors.Join(e, orgSliceIdentity("unbound organization history member"))
			if hf != nil && hf.Number > 0 && slices.Contains(allowed, hf.Number) {
				return scopeAssertion("graphql_history_member", "selected_parent", []int{hf.Number}, detail)
			}
			return scopeAssertion("graphql_history_member", "unresolved", allowed, detail)
		}
		return scopeAssertion("graphql_history", "unresolved", allowed, e)
	}
	if len(batch.Items) != len(allowed) || batch.Repository["private"] != false || batch.Repository["visibility"] != "public" || batch.Repository["full_name"] != r.FullName || batch.Repository["node_id"] != r.NodeID || fmt.Sprint(batch.Repository["id"]) != strconv.FormatInt(r.ID, 10) {
		return scopeAssertion("graphql_history_repository_binding", "repository", allowed, orgSliceIdentity("unbound organization history response"))
	}
	frozen := orgFrozenHistory{Client: orgOffline, repo: r.FullName, numbers: allowed, batch: batch, backing: map[int]map[string]any{}}
	wantComments, wantReviewThreads := 0, 0
	var group []map[string]any
	if f, _ := ctx.Value(orgFixedTargetKey{}).(*orgFixedHistory); f != nil {
		for j, item := range batch.Items {
			m, err := readFrontierMember(ctx, s, f.key(i, allowed[j]))
			if err != nil {
				return err
			}
			if m.Attempt != f.Attempt || !m.Compared || m.Member.Number != allowed[j] {
				return errors.New("invalid stored frontier parent")
			}
			if m.Member.Node != item.Thread["node_id"] {
				return &orgFrozenReplacement{allowed[j]}
			}
		}
	}
	if explicit, _ := ctx.Value(orgExplicitFrontierTarget{}).(map[int]string); explicit != nil {
		for j, item := range batch.Items {
			if explicit[allowed[j]] != item.Thread["node_id"] {
				return &orgFrozenReplacement{allowed[j]}
			}
		}
	}
	// Validate all GraphQL member shapes before starting any backing lookup.
	for j, item := range batch.Items {
		if fmt.Sprint(item.Thread["number"]) != strconv.Itoa(allowed[j]) || (item.Pull != nil) != (i == 1) {
			return scopeAssertion("graphql_parent_number_or_kind", "selected_parent", []int{allowed[j]}, orgSliceIdentity("unexpected organization history member"))
		}
	}

	if lease != nil && i == 1 {
		if err := c.ResolveFiniteBackingPage(ctx, owner, repo, allowed, &prefetch); err != nil {
			return scopeAssertion("backing_issue_list", "unresolved", allowed, err)
		}
	}
	if len(prefetch.Rows) > 0 {
		group = make([]map[string]any, len(allowed))
		for j, row := range prefetch.Rows {
			bulk, fromCache := prefetch.IssueListSource(j)
			if bulk && !prefetch.IssueListRowCurrent(ctx, j) {
				continue
			}
			ok, err := gh.MatchOrgPrefetchedBacking(row, batch.Items[j].Thread)
			if bulk && !ok {
				prefetch.RejectIssueListRow(j, allowed[j])
			}
			if err != nil && !bulk {
				return scopeAssertion("graphql_rest_parent_node", "selected_parent", []int{allowed[j]}, err)
			}
			if ok {
				group[j] = row
				adopted++
				if bulk {
					listed++
				}
				if fromCache {
					cached++
				}
			}
		}
	}
	if i == 1 && attempt.fundedReservation && attempt.quanta >= 4 && len(allowed) > orgHistoryBatch {
		elapsed = time.Now()
		if group == nil {
			group = make([]map[string]any, len(allowed))
		}
		members := make([]gh.OrgBackingMember, 0, len(allowed))
		positions := make([]int, 0, len(allowed))
		for j, n := range allowed {
			if group[j] != nil {
				continue
			}
			node, _ := batch.Items[j].Thread["node_id"].(string)
			members = append(members, gh.OrgBackingMember{Number: n, NodeID: node})
			positions = append(positions, j)
		}
		if len(members) > 0 {
			fetched, err := c.GetOrgBackingIssueGroup(ctx, owner, repo, members)
			attempt.backing += time.Since(elapsed)
			if err != nil {
				return scopeAssertion("backing_issue_group", "unresolved", allowed, err)
			}
			for k, pos := range positions {
				group[pos] = fetched[k]
			}
		}
	}
	for j, item := range batch.Items {
		wantComments += len(item.Comments) + len(item.Reviews) + len(item.ReviewComments)
		wantReviewThreads += len(item.ReviewThreads)
		n := allowed[j]
		if i == 1 {
			var issue map[string]any
			if group != nil && group[j] != nil {
				issue = group[j]
			} else {
				elapsed = time.Now()
				issue, e = c.GetOrgBackingIssue(ctx, owner, repo, n, nil)
				for lease.retryPreemptedRead(ctx, e) {
					issue, e = c.GetOrgBackingIssue(ctx, owner, repo, n, nil)
				}
				attempt.backing += time.Since(elapsed)
				if e != nil {
					return scopeAssertion("backing_issue_read", "selected_parent", []int{n}, e)
				}
			}
			api := "https://api.github.com/repos/" + r.FullName
			pull, ok := issue["pull_request"].(map[string]any)
			id, e := strconv.ParseInt(fmt.Sprint(issue["id"]), 10, 64)
			tag := ""
			switch {
			case !ok:
				tag = "backing_pull_shape"
			case e != nil || id <= 0:
				tag = "backing_positive_id"
			case fmt.Sprint(issue["number"]) != strconv.Itoa(n):
				tag = "backing_parent_number"
			case issue["repository_url"] != api:
				tag = "backing_repository_url"
			case pull["url"] != fmt.Sprintf("%s/pulls/%d", api, n):
				tag = "backing_pull_url"
			case issue["node_id"] != item.Thread["node_id"]:
				tag = "graphql_rest_parent_node"
			}
			if tag != "" {
				return scopeAssertion(tag, "selected_parent", []int{n}, orgSliceIdentity("unbound organization backing issue"))
			}
			// The installed syncer preserves any existing stored ID. For a new
			// PR use its validated backing Issue ID; retain GraphQL content.
			item.Thread["id"] = issue["id"]
			// No REST body or unrelated link is needed by the backing ID resolver.
			frozen.backing[n] = map[string]any{"id": issue["id"], "number": n, "pull_request": map[string]any{}}
		}
	}
	// Paired acquisitions retain their verified payloads in memory until one
	// serialized writer can freshly confirm, apply and acknowledge that repo.
	if order, _ := ctx.Value(orgPairCommitKey{}).(*orgPairCommit); order != nil {
		if e := order.enter(ctx); e != nil {
			return e
		}
	}
	if lease != nil {
		if snapshotBacking != nil {
			snapshotBacking()
		}
		err := lease.settle(settlement, s, c, allowed, batch.Items, func(commit context.Context) error {
			return applyFiniteOrOrdinaryHistory(commit, s, c, r, owner, repo, i, allowed, batch, frozen, attempt, wantComments, wantReviewThreads, acquisitionStart, false)
		})
		if err == nil && listed > cached && lease.fetched > 0 {
			if kept, e := s.FilterExcludedNumbers(settlement, r.FullName, prefetch.PageCandidateNumbers()); e == nil {
				prefetch.AcceptIssuePage(settlement, kept)
			}
		}
		return err
	}
	return applyFiniteOrOrdinaryHistory(ctx, s, c, r, owner, repo, i, allowed, batch, frozen, attempt, wantComments, wantReviewThreads, acquisitionStart, true)
}
func applyFiniteOrOrdinaryHistory(ctx context.Context, s *store.Store, c *gh.Client, r gh.OrgRepository, owner, repo string, i int, allowed []int, batch gh.HistoryBatch, frozen orgFrozenHistory, attempt *orgHistoryAttempt, wantComments, wantReviewThreads int, acquisitionStart time.Time, confirm bool) error {
	var e error
	elapsed := time.Now()
	if confirm {
		elapsed = time.Now()
		e = c.ConfirmOrgRepository(ctx, r)
		attempt.confirm += time.Since(elapsed)
		if e != nil {
			return scopeAssertion("precommit_repository_confirmation", "repository", allowed, e)
		}
	}
	elapsed = time.Now()
	applyDone := gh.OrgHistoryLocalWork(ctx, false)
	stats, e := syncer.New(frozen, s).Sync(ctx, syncer.Options{Owner: owner, Repo: repo, Numbers: allowed, State: "all", GraphQLHistory: true, IncludeComments: true, IncludePRMetadata: true})
	applyDone()
	attempt.apply += time.Since(elapsed)
	if e != nil {
		return scopeAssertion("native_payload_application", "unresolved", allowed, e)
	}
	if stats.ThreadsSynced != len(allowed) || stats.ThreadsSkippedStale != 0 || stats.CommentsSynced != wantComments || stats.ReviewThreadsSynced != wantReviewThreads || i == 1 && stats.PRDetailsSynced != len(allowed) {
		return errors.New("organization history not fully applied")
	}
	if witnesses, _ := ctx.Value(orgPayloadWitnessKey{}).(*orgPayloadWitnesses); witnesses != nil {
		return witnesses.record(r, i, allowed, batch, acquisitionStart, time.Now().UTC())
	}
	return nil
}
