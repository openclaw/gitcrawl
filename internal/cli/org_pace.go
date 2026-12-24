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

const (
	orgPrimaryMargin  = 20 * time.Second
	orgMinTurnWindow  = 4 * time.Second
	orgMaxIdleTurns   = 96
	orgPlanningPoints = 32
)

type orgPace struct {
	start, due time.Time
	headroom   func(time.Time) (int, int, bool, gh.OrgHeadroomDecision)
}

type orgPaceStats struct {
	turns int
	stop  string
	last  *orgPaceDecision
}

type orgPaceDecision struct {
	ElapsedMS       int64                   `json:"elapsed_ms"`
	ToCutoffMS      *int64                  `json:"to_safe_cutoff_ms,omitempty"`
	DeadlineMS      *int64                  `json:"deadline_from_start_ms,omitempty"`
	ExtensionQuanta int                     `json:"extension_quanta"`
	Headroom        *gh.OrgHeadroomDecision `json:"headroom,omitempty"`
	Outcome         string                  `json:"outcome"`
}

func (p orgPace) next(now time.Time, turns int, repeat bool) (deadline time.Time, stop string, d orgPaceDecision) {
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
	wave := rows
	prior := make(map[int64]string)
	repeat := false
	for len(wave) > 0 {
		var next []gh.OrgRepository
		for i := range wave {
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
				before, e = s.AnalyticsState(step, orgSliceKey(r))
				if e != nil {
					cancel()
					stats.stop = "checkpoint"
					return stats, errors.Join(err, e)
				}
			}
			if d, _ := step.Deadline(); time.Until(d) < orgMinTurnWindow {
				cancel()
				stats.stop = "window"
				return stats, err
			}
			if e := s.SetAnalyticsState(step, key, strconv.FormatInt(r.ID, 10)); e != nil {
				cancel()
				stats.stop = "checkpoint"
				return stats, errors.Join(err, e)
			}
			stats.turns++
			e := run(step, r)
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

func orgPendingChange(ctx context.Context, s *store.Store, r gh.OrgRepository, before string) (string, error) {
	raw, e := s.AnalyticsState(ctx, orgSliceKey(r))
	if e != nil || raw == "" || raw == before {
		return "", e
	}
	var state orgSliceState
	if e = json.Unmarshal([]byte(raw), &state); e != nil {
		return "", e
	}
	if state.Repo == r && state.Started != "" && (len(state.Lanes[0].Pending) > 0 || len(state.Lanes[1].Pending) > 0) {
		return raw, nil
	}
	return "", nil
}

func orgTurns(ctx context.Context, s *store.Store, key string, rows []gh.OrgRepository, run func(context.Context, gh.OrgRepository) error) error {
	_, err := (orgPace{start: time.Now()}).turns(ctx, s, key, rows, run)
	return err
}
