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

// This is not a second expansion pool: only time left after the primary and
// selected history work may be used. Dispatch still enforces both reserves.
const orgCodeMaxIdle = 18 * time.Second
const orgCodeMaxTurns = 8

func orgCodeWindow(now, due time.Time) (time.Time, bool) {
	if due.IsZero() {
		return time.Time{}, false
	}
	stop := due.Add(-orgPrimaryMargin)
	if cap := now.Add(orgCodeMaxIdle); cap.Before(stop) {
		stop = cap
	}
	return stop, stop.Sub(now) >= orgMinTurnWindow
}

func orgCodeOrder(rows []gh.OrgRepository, last int64) ([]gh.OrgRepository, error) {
	ordered := append([]gh.OrgRepository(nil), rows...)
	sort.Slice(ordered, func(i, j int) bool { return ordered[i].ID < ordered[j].ID })
	for i, r := range ordered {
		if r.ID < 1 || r.NodeID == "" || r.FullName == "" || (i > 0 && r.ID == ordered[i-1].ID) {
			return nil, errors.New("invalid organization code inventory")
		}
	}
	ix := sort.Search(len(ordered), func(i int) bool { return ordered[i].ID > last })
	return append(ordered[ix:len(ordered):len(ordered)], ordered[:ix]...), nil
}

func prioritizeOrgCodeHead(ctx context.Context, s *store.Store, order []gh.OrgRepository, now, end time.Time) ([]gh.OrgRepository, bool) {
	if end.Sub(now) < 8*time.Second+orgMinTurnWindow+time.Second {
		return order, false
	}
	// The separate flagship publisher needs a fresh, independently observed
	// default head. A full rotation across many peers can take hours. A due
	// head-only turn shares the ordinary time and quota limits and never moves
	// the peer cursor. A scheduled slot for the same repo is consumed once.
	priority := false
	for i, r := range order {
		if !store.IsIncumbentOrgCodeRepo(strconv.FormatInt(r.ID, 10)) {
			continue
		}
		v, err := s.AnalyticsState(ctx, "org_code_progress_v1:"+strconv.FormatInt(r.ID, 10))
		if err != nil {
			return order, false
		}
		var p orgCodeProgress
		if v != "" {
			if json.Unmarshal([]byte(v), &p) != nil || p.Repository != binding(r) {
				return order, false
			}
			if !p.NextCheck.IsZero() && now.Before(p.NextCheck) {
				break
			}
		}
		if i != 0 {
			reordered := make([]gh.OrgRepository, 0, len(order))
			reordered = append(reordered, r)
			reordered = append(reordered, order[:i]...)
			order = append(reordered, order[i+1:]...)
			priority = true
		}
		break
	}
	return order, priority
}

func (a *App) orgCodeIdle(ctx context.Context, s *store.Store, w *orgWatch, rows []gh.OrgRepository, due time.Time, beforeOptional ...func(time.Time)) {
	end, ok := orgCodeWindow(time.Now(), due)
	if !ok {
		return
	}
	step, cancel := context.WithDeadline(ctx, end)
	defer cancel()
	const prefix = "org_code_last_id_v1:"
	key := prefix + w.org
	raw, e := s.AnalyticsState(step, key)
	if e != nil {
		return
	}
	var last int64
	if raw != "" {
		last, e = strconv.ParseInt(raw, 10, 64)
		if e != nil || last <= 0 {
			return
		}
	}
	order, e := orgCodeOrder(rows, last)
	if e != nil {
		return
	}
	order, priority := prioritizeOrgCodeHead(step, s, order, time.Now(), end)
	offered := false
	for i, r := range order {
		// Let the due incumbent head run first even when it was already
		// naturally first in the rotation (the promotion flag is then false).
		if !offered && len(beforeOptional) > 0 && !(i == 0 && (priority || store.IsIncumbentOrgCodeRepo(strconv.FormatInt(r.ID, 10)))) {
			offered = true
			beforeOptional[0](end)
		}
		if i >= orgCodeMaxTurns || step.Err() != nil || time.Until(end) < orgMinTurnWindow || w.expansionReady(step, s) != nil || w.expansion.OrgExpansionAtKnownFloor(time.Now()) {
			return
		}
		if !(priority && i == 0) {
			if e = s.SetAnalyticsState(step, key, strconv.FormatInt(r.ID, 10)); e != nil {
				return
			}
		}
		// The code staging engine gets a distinct per-repository turn; preemption
		// leaves its last durable stage and any previously published manifest intact.
		turn, stop := context.WithTimeout(step, 8*time.Second)
		var outcome string
		e = w.runSelected(step, context.WithValue(turn, orgExpansionKindKey{}, orgOwnerFiles), s, r, func(bound context.Context) error {
			var err error
			outcome, err = a.orgCodeStep(bound, s, w, r)
			return err
		})
		stop()
		if e != nil && outcome == "" {
			outcome = "deferred"
		}
		_ = json.NewEncoder(a.Stderr).Encode(map[string]any{"event": "org_code_turn", "repository_id": strconv.FormatInt(r.ID, 10), "outcome": outcome})
		if e != nil && (!(priority && i == 0) || errors.Is(e, errOrgCooldown) || errors.Is(e, errOrgCooldownStorage) || gh.IsRateLimited(e) || !gh.OrgRetryAt(e, time.Now()).IsZero()) {
			return
		}
		// A promoted, repo-local head refusal cannot starve the following peer.
		// Normal time, cancellation, grant and provider gates run again above.
	}
}
