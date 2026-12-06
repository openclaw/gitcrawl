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

// Leave room for in-flight shutdown, a durable 5s cooldown receipt, and a
// bounded identity withdrawal. The watch loop supplies its actual next due
// time, not a new two-minute period starting after the flagship finishes.
const (
	orgPrimaryMargin  = 20 * time.Second
	orgMinTurnWindow  = 4 * time.Second
	orgMaxIdleTurns   = 96
	orgPlanningPoints = 32 // cautious admission quantum, NOT a per-request cost
)

type orgPace struct {
	priorTurns     int
	remainingTurns int       // optional remainder from the same real primary poll
	start, due     time.Time // no due time: conservative single poll
	headroom       func(time.Time) (int, int, bool, gh.OrgHeadroomDecision)
}

type orgPaceStats struct {
	fixedSteps                                                  int
	backlogTurns, maintainedTurns, widerTurns, hydrationParents int
	applied                                                     int
	graphQL, backing, confirm, apply                            time.Duration
	turns                                                       int
	stop                                                        string
	last                                                        *orgPaceDecision
}

// All times are relative to expansion start or the decision, not log emission.
// A candidate deadline on a stop is not a granted turn.
type orgPaceDecision struct {
	ElapsedMS       int64                   `json:"elapsed_ms"`
	ToCutoffMS      *int64                  `json:"to_safe_cutoff_ms,omitempty"`
	DeadlineMS      *int64                  `json:"deadline_from_start_ms,omitempty"`
	ExtensionQuanta int                     `json:"extension_quanta"`
	Headroom        *gh.OrgHeadroomDecision `json:"headroom,omitempty"`
	Outcome         string                  `json:"outcome"`
}

// next is pure apart from a local observation read. Adaptive time and turn
// allowances shrink independently. Underlying dispatch guards, not estimates,
// enforce each resource's reserve even if another consumer spends it first.
func (p orgPace) next(now time.Time, turns int, repeat bool) (deadline time.Time, stop string, d orgPaceDecision) {
	turns += p.priorTurns
	d.ElapsedMS = now.Sub(p.start).Milliseconds()
	defer func() {
		d.Outcome = stop
		if stop == "" {
			d.Outcome = "allow"
		}
	}()
	deadline = p.start.Add(orgSliceBudget)
	limit := orgSlicesPerPoll
	if !p.due.IsZero() {
		cutoff := p.due.Add(-orgPrimaryMargin)
		ms := cutoff.Sub(now).Milliseconds()
		d.ToCutoffMS = &ms
		if cutoff.Sub(now) < orgMinTurnWindow {
			return time.Time{}, "primary_due", d
		}
		core, gql, ok, receipt := p.headroom(now)
		d.Headroom = &receipt
		if ok {
			headroom := min(core, gql)
			if headroom <= 0 {
				return time.Time{}, "protected_reserve", d
			}
			extra := min(orgMaxIdleTurns-orgSlicesPerPoll, headroom/orgPlanningPoints)
			if receipt.ValidUntil.Sub(now) < orgMinTurnWindow {
				extra = 0
			}
			if extra > 0 {
				d.ExtensionQuanta = extra
				limit += extra
				// Each quantum permits one extra second, up to all safe idle
				// time. Never grant any one repository more than 25 seconds.
				deadline = p.start.Add(orgSliceBudget + time.Duration(extra)*time.Second)
				if receipt.ValidUntil.Before(deadline) {
					deadline = receipt.ValidUntil
				}
				if perTurn := now.Add(orgSliceBudget); perTurn.Before(deadline) {
					deadline = perTurn
				}
			}
		}
		if cutoff.Before(deadline) {
			deadline = cutoff
		}
	}
	ms := deadline.Sub(p.start).Milliseconds()
	d.DeadlineMS = &ms
	if repeat && limit == orgSlicesPerPoll {
		return time.Time{}, "rotation_complete", d
	}
	if turns >= limit {
		return time.Time{}, "turn_cap", d
	}
	if deadline.Sub(now) < orgMinTurnWindow {
		return time.Time{}, "window", d
	}
	return deadline, "", d
}

// Reserve each turn before provider work. Only revisit after a full circuit,
// and only if the last successful turn left a changed, durable page of parents
// to hydrate. Never retry failures, idle/no-op slices, or completed baselines.
func (p orgPace) turns(ctx context.Context, s *store.Store, key string, rows []gh.OrgRepository, run func(context.Context, gh.OrgRepository) error) (stats orgPaceStats, err error) {
	stats.stop = "rotation_complete"
	if len(rows) == 0 {
		return stats, nil
	}
	raw, err := s.AnalyticsState(ctx, key)
	if err != nil {
		stats.stop = "checkpoint"
		return stats, err
	}
	var last int64
	if raw != "" {
		last, err = strconv.ParseInt(raw, 10, 64)
		if err != nil || last < 1 {
			stats.stop = "checkpoint"
			return stats, errors.New("invalid org scheduler checkpoint")
		}
	}
	start := sort.Search(len(rows), func(i int) bool { return rows[i].ID > last })
	// Keep the common large-inventory case linear without copying or reading
	// slice records. Small inventories can make a second productive circuit.
	wave := rows
	var mix *orgHistoryMix
	if !p.due.IsZero() && len(rows) > 1 && (len(rows) > orgSlicesPerPoll || ctx.Value(orgOnlyPendingLane{}) != true) {
		now := time.Now()
		deadline := p.due.Add(-orgPrimaryMargin)
		if len(rows) > orgSlicesPerPoll {
			planned, stop, decision := p.next(now, stats.turns, false)
			if stop != "" {
				stats.stop, stats.last = stop, &decision
				return stats, nil
			}
			deadline = planned
		}
		// For a small cohort this is only a bounded local lookup. The original
		// single quota decision remains immediately before actual admission.
		// Classification is optional and may never consume the next primary
		// window. Fall back to the ordinary rotation if local contention wins.
		if bound := now.Add(time.Second); bound.Before(deadline) {
			deadline = bound
		}
		lookup, done := context.WithDeadline(ctx, deadline)
		var readErr error
		mix, readErr = planOrgHistoryMix(lookup, s, key, rows, last)
		lookupErr := lookup.Err()
		done()
		if readErr != nil && lookupErr == nil {
			stats.stop = "checkpoint"
			return stats, readErr
		}
		if lookupErr != nil {
			mix = nil
		}
		if mix != nil {
			wave = mix.order
			start = 0
		}
	}
	prior := make(map[int64]string)
	repeat := false
	for len(wave) > 0 {
		var next []gh.OrgRepository
		for i := range wave {
			if p.remainingTurns > 0 && stats.turns >= p.remainingTurns {
				stats.stop = "poll_allowance"
				return stats, err
			}
			if ctx.Err() != nil {
				stats.stop = "canceled"
				return stats, errors.Join(err, ctx.Err())
			}
			d, stop, decision := p.next(time.Now(), stats.turns, repeat)
			stats.last = &decision
			if stop != "" {
				stats.stop = stop
				return stats, err
			}
			step, cancel := context.WithDeadline(ctx, d)
			r := wave[(start+i)%len(wave)]
			follow := !p.due.IsZero() && len(rows) < orgMaxIdleTurns
			before := prior[r.ID]
			if follow && !repeat {
				var e error
				before, e = orgSchedulerState(step, s, r)
				if e != nil {
					cancel()
					stats.stop = "checkpoint"
					return stats, errors.Join(err, e)
				}
			}
			// The caller may have an earlier deadline, or the checkpoint read
			// may have consumed the window. Leave this successor for next wave.
			if d, _ := step.Deadline(); time.Until(d) < orgMinTurnWindow {
				cancel()
				stats.stop = "window"
				return stats, err
			}
			var markErr error
			if mix == nil {
				markErr = s.SetAnalyticsState(step, key, strconv.FormatInt(r.ID, 10))
			} else {
				markErr = mix.mark(step, s, key, r.ID)
			}
			if e := markErr; e != nil {
				cancel()
				stats.stop = "checkpoint"
				return stats, errors.Join(err, e)
			}
			stats.turns++
			attempt := &orgHistoryAttempt{}
			if mix != nil {
				if mix.pending[r.ID] {
					stats.backlogTurns++
					bound, _ := step.Deadline()
					attempt.quanta = decision.ExtensionQuanta
					attempt.wide = decision.ExtensionQuanta > 0 && time.Until(bound) >= orgWideStartWindow
				} else {
					stats.maintainedTurns++
					if r.ID == mix.shortRefresh {
						attempt.maintenanceDebt = mix.dueRepairs[r.ID]
					}
					attempt.shortRefresh = mix.delayed[r.ID] || attempt.maintenanceDebt != nil
				}
			}
			if mix == nil && ctx.Value(orgOnlyPendingLane{}) == true {
				// This collection was selected from genuine pending parent pages.
				// A small cohort still uses the same actual authenticated surplus,
				// deadline and group reservation as an ordinary larger rotation.
				bound, _ := step.Deadline()
				attempt.quanta = decision.ExtensionQuanta
				attempt.wide = attempt.quanta > 0 && time.Until(bound) >= orgWideStartWindow
			}
			step = context.WithValue(step, orgHistoryBatchKey{}, attempt)
			e := run(step, r)
			stats.hydrationParents += attempt.parents
			stats.applied += attempt.applied
			stats.fixedSteps += attempt.fixedSteps
			stats.graphQL += attempt.graphQL
			stats.backing += attempt.backing
			stats.confirm += attempt.confirm
			stats.apply += attempt.apply
			if attempt.parents > orgHistoryBatch {
				stats.widerTurns++
			}
			// The page is bounded (two queues of at most 100 numbers each).
			// An expired slice gets no extension, even for this optional read.
			if e == nil && follow && step.Err() == nil {
				after, readErr := orgPendingChange(step, s, r, before)
				if readErr != nil {
					cancel()
					stats.stop = "checkpoint"
					return stats, errors.Join(err, readErr)
				}
				if after != "" {
					prior[r.ID] = after
					next = append(next, r)
				}
			}
			cancel()
			if ctx.Err() != nil {
				stats.stop = "canceled"
				return stats, errors.Join(err, e, ctx.Err())
			}
			if e != nil {
				err = errors.Join(err, e)
				if errors.Is(e, errOrgCooldown) || errors.Is(e, errOrgCooldownStorage) || !gh.OrgRetryAt(e, time.Now()).IsZero() || gh.IsRateLimited(e) {
					stats.stop = "cooldown"
					return stats, err
				}
			}
		}
		wave, start, repeat = next, 0, true
	}
	return stats, err
}

// Empty means no productive follow-up receipt (including an unchanged page).
func orgPendingChange(ctx context.Context, s *store.Store, r gh.OrgRepository, before string) (string, error) {
	raw, e := orgSchedulerState(ctx, s, r)
	if e != nil || raw == "" || raw == before {
		return "", e
	}
	var state orgSliceState
	if e = json.Unmarshal([]byte(raw), &state); e != nil {
		return "", e
	}
	if state.Repo == r && (state.hasFixedPreparation() || state.Started != "" && (len(state.Lanes[0].Pending) > 0 || len(state.Lanes[1].Pending) > 0)) {
		return raw, nil
	}
	return "", nil
}

// Single-poll contract: preserve the original 16-turn/25-second wave.
func orgTurns(ctx context.Context, s *store.Store, key string, rows []gh.OrgRepository, run func(context.Context, gh.OrgRepository) error) error {
	_, err := (orgPace{start: time.Now()}).turns(ctx, s, key, rows, run)
	return err
}
