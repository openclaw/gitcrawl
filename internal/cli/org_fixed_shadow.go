package cli

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	gh "github.com/openclaw/gitcrawl/internal/github"
	"github.com/openclaw/gitcrawl/internal/store"
	"strings"
	"time"
)

type orgFixedShadow struct {
	Mode, CompatHash string
	Checkpoint       json.RawMessage
}

func orgFixedShadowKey(id int64) string { return fmt.Sprintf("org_history_fixed_active_v1:%d", id) }
func fixedShadowState(ctx context.Context, s *store.Store, r gh.OrgRepository) (string, error) {
	raw, e := s.AnalyticsState(ctx, orgFixedShadowKey(r.ID))
	if e != nil || raw == "" {
		return "", e
	}
	var v orgFixedShadow
	if json.Unmarshal([]byte(raw), &v) != nil {
		return "", errors.New("invalid private native frontier state")
	}
	if v.Mode != "active" {
		return "", nil
	}
	compat, e := s.AnalyticsState(ctx, orgSliceKey(r))
	if e != nil {
		return "", e
	}
	if store.StableHash(compat) != v.CompatHash {
		return "", errors.New("ordinary source checkpoint advanced independently")
	}
	return string(v.Checkpoint), nil
}
func restoreFixedShadow(ctx context.Context, s *store.Store, ordinary string, p *orgSliceState) error {
	key := orgFixedShadowKey(p.Repo.ID)
	raw, e := s.AnalyticsState(ctx, key)
	if e != nil || raw == "" {
		return e
	}
	var q orgFixedShadow
	if json.Unmarshal([]byte(raw), &q) != nil {
		return errors.New("invalid native frontier checkpoint")
	}
	if q.Mode == "closed" || q.Mode == "suspended" {
		return nil
	}
	if q.Mode != "active" {
		return errors.New("unknown native frontier checkpoint mode")
	}
	var saved orgSliceState
	if json.Unmarshal(q.Checkpoint, &saved) != nil || saved.Fixed == nil || saved.Repo != p.Repo || saved.Fixed.validate(saved) != nil {
		return errors.New("unbound source cohort checkpoint")
	}
	if store.StableHash(ordinary) == q.CompatHash {
		*p = saved
		return nil
	}
	// A predecessor actually advanced its own runnable state. Archive the exact
	// fixed checkpoint and the independently advanced native state atomically.
	// The current source can keep collecting; an unproved merge cannot revive
	// old work or lose a real acknowledged child.
	return s.WithTx(ctx, func(tx *store.Store) error {
		cur, e := tx.AnalyticsState(ctx, orgSliceKey(p.Repo))
		if e != nil || cur != ordinary {
			return errors.New("legacy checkpoint changed during reconciliation")
		}
		active, e := tx.AnalyticsState(ctx, key)
		if e != nil || active != raw {
			return errors.New("fixed checkpoint changed during reconciliation")
		}
		a, _ := json.Marshal(map[string]any{"fixed": q, "ordinary": json.RawMessage(ordinary), "at": time.Now().UTC().Format(time.RFC3339Nano)})
		if e = tx.SetAnalyticsState(ctx, saved.Fixed.pkey("paused_on_legacy_advance"), string(a)); e != nil {
			return e
		}
		q.Mode = "suspended"
		b, _ := json.Marshal(q)
		return tx.SetAnalyticsState(ctx, key, string(b))
	})
}
func clearFixedShadow(ctx context.Context, s *store.Store, p *orgSliceState) error {
	b, _ := json.Marshal(p)
	encoded, _ := json.Marshal(orgFixedShadow{Mode: "closed", Checkpoint: b})
	return s.SetAnalyticsState(ctx, orgFixedShadowKey(p.Repo.ID), string(encoded))
}
func (a *App) runFixedPreparation(ctx context.Context, s *store.Store, c *gh.Client, p orgSliceState, at time.Time) error {
	begin := time.Now()
	for units := 0; units < 128; units++ {
		phase := p.Fixed.Phase
		if e := a.fixedOrgPreparation(ctx, s, c, p, at); e != nil {
			return e
		}
		fixedStepCommitted(ctx, nil)
		if ctx.Err() != nil {
			return ctx.Err()
		}
		raw, e := fixedShadowState(ctx, s, p.Repo)
		if e != nil {
			return e
		}
		var next orgSliceState
		if json.Unmarshal([]byte(raw), &next) != nil || next.Fixed == nil {
			return errors.New("committed source frontier unavailable")
		}
		p = next
		if ctx.Value(orgLocalCohortOnly{}) == true && !localCohortPhase(p.Fixed.Phase) {
			return nil
		}
		if p.Fixed.Phase == "hydrate" || p.Fixed.Phase == "recorded" || p.Fixed.Phase == "catchup" {
			return nil
		}
		if end, ok := ctx.Deadline(); ok && time.Until(end) < orgMinTurnWindow {
			return nil
		}
		if ctx.Value(orgClosedCohortSlotKey{}) == true && (phase == "first" || phase == "second") {
			return nil
		}
		if phase == "first" || phase == "second" {
			// Use only the surplus admitted by the scheduler before this content
			// operation. This page's own provisional quota receipt is ineligible.
			hint, _ := ctx.Value(orgHistoryBatchKey{}).(*orgHistoryAttempt)
			if hint == nil || !hint.wide || hint.quanta < 4 || orgHydrationAtKnownFloor(c) || units >= 3 || time.Since(begin) > 6*time.Second {
				return nil
			}
		} else if time.Since(begin) > time.Second {
			return nil
		}
		at = time.Now().UTC()
	}
	return nil
}

// Rollback state and active scheduler state share the ordinary keyed row so
// selectors and pending telemetry do not need any additional SQLite lookup.
// A predecessor serializing its own checkpoint naturally drops this field.
func orgSchedulerState(ctx context.Context, s *store.Store, r gh.OrgRepository) (string, error) {
	raw, e := s.AnalyticsState(ctx, orgSliceKey(r))
	if e != nil {
		return raw, e
	}
	return orgSchedulerProjection(raw, r)
}
func orgSchedulerProjection(raw string, r gh.OrgRepository) (string, error) {
	if !strings.Contains(raw, `"native_frontier_scheduler"`) {
		return raw, nil
	}
	var view struct {
		Repo      gh.OrgRepository `json:"repository"`
		Scheduler json.RawMessage  `json:"native_frontier_scheduler"`
	}
	if e := json.Unmarshal([]byte(raw), &view); e != nil || view.Repo != r {
		return raw, e
	}
	var selected struct {
		Repo gh.OrgRepository `json:"repository"`
	}
	if json.Unmarshal(view.Scheduler, &selected) != nil || selected.Repo != r {
		return raw, nil
	}
	return string(view.Scheduler), nil
}

func (p orgSliceState) hasFixedPreparation() bool {
	if p.Fixed == nil {
		return false
	}
	switch p.Fixed.Phase {
	case "first", "second", "digest", "historical", "finalize", "audit", "recorded":
		return true
	case "hydrate":
		return len(p.Lanes[0].Pending)+len(p.Lanes[1].Pending) == 0 && (!p.Lanes[0].Done || !p.Lanes[1].Done)
	case "catchup":
		return p.Lanes[0].Done && p.Lanes[1].Done && p.Lanes[0].Owed+p.Lanes[1].Owed == 0
	}
	return false
}

func fixedStepCommitted(ctx context.Context, e error) error {
	if e == nil {
		if hint, _ := ctx.Value(orgHistoryBatchKey{}).(*orgHistoryAttempt); hint != nil {
			hint.fixedSteps++
		}
		gh.OrgHistoryCount(ctx, "committed_fixed_cohort_steps", 1)
	}
	return e
}
