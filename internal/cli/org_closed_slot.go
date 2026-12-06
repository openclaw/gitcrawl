package cli

import (
	"context"
	"encoding/json"
	"errors"
	"sort"
	"strconv"
	"time"

	gh "github.com/openclaw/gitcrawl/internal/github"
	"github.com/openclaw/gitcrawl/internal/store"
)

type orgClosedCohortSlotKey struct{}
type orgCohortChoice struct {
	repo    gh.OrgRepository
	phase   string
	attempt int
}

func chooseClosedCohort(ctx context.Context, s *store.Store, eligible []gh.OrgRepository, after int64) (orgCohortChoice, error) {
	// One bounded scheduler prefix contains at most one control record per
	// enrolled repo; the member and payload namespaces are disjoint.
	possible := map[int64]gh.OrgRepository{}
	ids := make([]int64, 0, len(eligible))
	for _, r := range eligible {
		possible[r.ID] = r
		ids = append(ids, r.ID)
	}
	keys, _ := json.Marshal(ids)
	rows, e := s.DB().QueryContext(ctx, `select cast(k.value as integer),c.value from json_each(?) k join analytics_collection_state c on c.name='org_history_fixed_active_v1:'||k.value`, string(keys))
	if e != nil {
		return orgCohortChoice{}, e
	}
	defer rows.Close()
	var list []orgCohortChoice
	for rows.Next() {
		var id int64
		var raw []byte
		if e = rows.Scan(&id, &raw); e != nil {
			return orgCohortChoice{}, e
		}
		var wire orgFixedShadow
		if json.Unmarshal(raw, &wire) != nil || wire.Mode != "active" {
			continue
		}
		var p orgSliceState
		if json.Unmarshal(wire.Checkpoint, &p) != nil || p.Fixed == nil || p.Fixed.validate(p) != nil || p.Repo != possible[id] {
			continue
		}
		if p.hasClosedCompletion() {
			list = append(list, orgCohortChoice{p.Repo, p.Fixed.Phase, p.Fixed.Attempt})
		}
	}
	if e = rows.Err(); e != nil {
		return orgCohortChoice{}, e
	}
	if len(list) == 0 {
		return orgCohortChoice{}, nil
	}
	sort.Slice(list, func(i, j int) bool { return list[i].repo.ID < list[j].repo.ID })
	next := sort.Search(len(list), func(i int) bool { return list[i].repo.ID > after })
	return list[next%len(list)], nil
}
func (a *App) closedCohortSlot(ctx context.Context, s *store.Store, w *orgWatch, eligible []gh.OrgRepository, pace orgPace, run func(context.Context, gh.OrgRepository) error) (orgPaceStats, error) {
	var stats orgPaceStats
	if len(eligible) == 0 || pace.due.IsZero() {
		return stats, nil
	}
	started := time.Now()
	room := time.Until(pace.due.Add(-orgPrimaryMargin))
	if room < 2*orgMinTurnWindow {
		return stats, nil
	}
	// Keep at least half the currently safe window for ordinary payloads/files.
	end := started.Add(min(orgSliceBudget/2, room/2))
	key := "org_history_census_slot_cursor_v1:" + w.org
	lookup, finish := context.WithTimeout(ctx, min(time.Second, time.Until(end)))
	raw, e := s.AnalyticsState(lookup, key)
	var last int64
	if e == nil && raw != "" {
		last, e = strconv.ParseInt(raw, 10, 64)
	}
	if e != nil {
		lookupErr := lookup.Err()
		finish()
		if lookupErr != nil && ctx.Err() == nil {
			return stats, nil
		}
		return stats, e
	}
	picked, e := chooseClosedCohort(lookup, s, eligible, last)
	expire := lookup.Err()
	finish()
	if expire != nil && ctx.Err() == nil {
		return stats, nil
	}
	if e != nil || picked.repo.ID == 0 {
		return stats, e
	}
	if w.expansion == nil || w.expansion.OrgExpansionAtKnownFloor(started) {
		return stats, nil
	}
	maxVisits := orgSlicesPerPoll / 2
	if pace.remainingTurns > 0 {
		maxVisits = min(maxVisits, pace.remainingTurns)
	}
	for stats.turns < maxVisits && time.Until(end) >= orgMinTurnWindow {
		now := time.Now()
		bound, stop, decision := pace.next(now, stats.turns, false)
		if stop != "" {
			stats.stop = stop
			break
		}
		if end.Before(bound) {
			bound = end
		}
		if time.Until(bound) < orgMinTurnWindow {
			break
		}
		step, cancel := context.WithDeadline(ctx, bound)
		if stats.turns == 0 {
			if e = s.SetAnalyticsState(step, key, strconv.FormatInt(picked.repo.ID, 10)); e != nil {
				cancel()
				return stats, e
			}
		}
		note := &orgHistoryAttempt{quanta: decision.ExtensionQuanta, wide: decision.ExtensionQuanta > 0 && time.Until(bound) >= orgWideStartWindow}
		step = context.WithValue(step, orgClosedCohortSlotKey{}, true)
		step = context.WithValue(step, orgFinishDiscoveryKey{}, true)
		step = context.WithValue(step, orgHistoryBatchKey{}, note)
		before, readErr := s.AnalyticsState(step, orgSliceKey(picked.repo))
		if readErr != nil {
			cancel()
			return stats, readErr
		}
		e = run(step, picked.repo)
		if e == nil && note.fixedSteps == 0 && note.applied == 0 && step.Err() == nil {
			after, readErr := s.AnalyticsState(step, orgSliceKey(picked.repo))
			if readErr != nil {
				e = readErr
			} else if before != after {
				note.fixedSteps++
			}
		}
		stepErr := step.Err()
		cancel()
		stats.turns++
		stats.fixedSteps += note.fixedSteps
		stats.applied += note.applied
		stats.hydrationParents += note.parents
		stats.graphQL += note.graphQL
		stats.backing += note.backing
		stats.confirm += note.confirm
		stats.apply += note.apply
		if e != nil {
			// An ordinary turn deadline leaves the durably committed partial census
			// in place. Repository denial and provider retry instructions still flow
			// through the owner rather than being treated as a successful visit.
			if stepErr != nil && e == context.DeadlineExceeded && ctx.Err() == nil {
				e = nil
				stats.stop = "window"
			}
			break
		}
		if (note.fixedSteps == 0 && note.applied == 0) || w.expansion.OrgExpansionAtKnownFloor(time.Now()) {
			break
		}
	}
	if stats.turns > 0 && a.Stderr != nil {
		_ = json.NewEncoder(a.Stderr).Encode(map[string]any{"event": "native_closed_cohort_visit", "at": time.Now().UTC(), "repository_id": picked.repo.ID, "phase_at_selection": picked.phase, "attempt": picked.attempt, "visits": stats.turns, "fixed_steps": stats.fixedSteps, "hydration_applied": stats.applied, "elapsed_ms": time.Since(started).Milliseconds(), "stop": stats.stop})
	}
	return stats, e
}

// A failed optional visit must not make a different repository unavailable.
// Preserve the same shared resource failures that stop the regular rotation.
func closedSlotSharedFailure(ctx context.Context, e error) bool {
	if e == nil {
		return false
	}
	var reserve *gh.RateLimitReserveError
	return ctx.Err() != nil || errors.Is(e, errOrgCooldown) || errors.Is(e, errOrgCooldownStorage) || errors.As(e, &reserve) || !gh.OrgRetryAt(e, time.Now()).IsZero() || gh.IsRateLimited(e)
}
func (a *App) localClosedSlotError(ctx context.Context, e error) bool {
	if e == nil || closedSlotSharedFailure(ctx, e) {
		return false
	}
	if a.Stderr != nil {
		_ = json.NewEncoder(a.Stderr).Encode(map[string]any{"event": "native_closed_cohort_deferred", "at": time.Now().UTC()})
	}
	return true
}

// A frozen cohort with only a normal small acquisition left may finish without
// another fleet rotation. Catch-up discovery still stages its authenticated
// page before hydration. Larger pages return to the ordinary payload lane.
func (p orgSliceState) hasClosedCompletion() bool {
	if p.hasFixedPreparation() {
		return true
	}
	if p.Fixed == nil || p.Lanes[0].Owed+p.Lanes[1].Owed != 0 {
		return false
	}
	pending := len(p.Lanes[0].Pending) + len(p.Lanes[1].Pending)
	switch p.Fixed.Phase {
	case "hydrate":
		remaining := 0
		for _, l := range p.Fixed.Lanes {
			remaining += l.First - l.Accepted - l.Excluded
		}
		return remaining > 0 && remaining <= orgHistoryBatch && pending > 0 && pending <= orgHistoryBatch
	case "catchup":
		return pending <= orgHistoryBatch
	}
	return false
}
