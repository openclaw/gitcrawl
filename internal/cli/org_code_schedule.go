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

func (a *App) orgCodeIdle(ctx context.Context, s *store.Store, w *orgWatch, rows []gh.OrgRepository, due time.Time) {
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
	for i, r := range order {
		if i >= orgCodeMaxTurns || step.Err() != nil || time.Until(end) < orgMinTurnWindow || w.expansionReady(step, s) != nil || w.expansion.OrgExpansionAtKnownFloor(time.Now()) {
			return
		}
		if e = s.SetAnalyticsState(step, key, strconv.FormatInt(r.ID, 10)); e != nil {
			return
		}
		// The code staging engine gets a distinct per-repository turn; preemption
		// leaves its last durable stage and any previously published manifest intact.
		turn, stop := context.WithTimeout(step, 8*time.Second)
		var outcome string
		e = w.runSelected(step, turn, s, r, func(bound context.Context) error {
			var err error
			outcome, err = a.orgCodeStep(bound, s, w, r)
			return err
		})
		stop()
		if e != nil && outcome == "" {
			outcome = "deferred"
		}
		_ = json.NewEncoder(a.Stderr).Encode(map[string]any{"event": "org_code_turn", "repository_id": strconv.FormatInt(r.ID, 10), "outcome": outcome})
		if e != nil {
			return
		}
	}
}
