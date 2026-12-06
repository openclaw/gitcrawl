package cli

import (
	"context"
	"encoding/json"
	gh "github.com/openclaw/gitcrawl/internal/github"
	"github.com/openclaw/gitcrawl/internal/store"
	"time"
)

type orgRecentMaintenanceKey struct{}

// A lengthy fair rotation can advance the two real lanes hours apart. Complete
// a short new verified pass inside this already-budgeted maintenance opportunity.
func (a *App) finishRecentOrgIncremental(ctx context.Context, s *store.Store, w *orgWatch, r gh.OrgRepository, note *orgHistoryAttempt) error {
	end, ok := ctx.Deadline()
	if !ok {
		return nil
	}
	start := time.Now()
	end = minTime(end, start.Add(14*time.Second))
	bound, done := context.WithDeadline(ctx, end)
	defer done()
	freshStarted := false
	units := 0
	for ; units < 4 && time.Until(end) >= orgMinTurnWindow && !w.expansion.OrgExpansionAtKnownFloor(time.Now()); units++ {
		raw, e := orgSchedulerState(bound, s, r)
		if e != nil {
			return e
		}
		var p orgSliceState
		if json.Unmarshal([]byte(raw), &p) != nil || p.Repo != r || p.Fixed != nil || p.Through == "" || p.Scanned != "" || p.Lanes[0].Owed+p.Lanes[1].Owed != 0 {
			return nil
		}
		if p.Started == "" {
			recent, e := s.RecentOrgThrough(bound, r.FullName, p.Through)
			if e != nil {
				return e
			}
			if recent {
				if a.Stderr != nil {
					_ = json.NewEncoder(a.Stderr).Encode(map[string]any{"event": "native_recent_incremental", "at": time.Now().UTC(), "repository_id": r.ID, "through": p.Through, "additional_source_steps": units, "parents": note.applied})
				}
				return nil
			}
			if freshStarted || time.Until(end) < 2*orgMinTurnWindow {
				return nil
			}
			freshStarted = true
		}
		pending := len(p.Lanes[0].Pending) + len(p.Lanes[1].Pending)
		if pending > 0 && (note.parents > 0 || pending > orgHistoryBatch) {
			return nil
		}
		step := &orgHistoryAttempt{}
		work := context.WithValue(bound, orgHistoryBatchKey{}, step)
		if pending > 0 {
			work = context.WithValue(work, orgOnlyPendingLane{}, true)
		} else {
			work = context.WithValue(work, orgFinishDiscoveryKey{}, true)
		}
		e = a.orgSlice(work, s, w.expansion, r)
		note.parents += step.parents
		note.applied += step.applied
		note.fixedSteps += step.fixedSteps
		note.graphQL += step.graphQL
		note.backing += step.backing
		note.confirm += step.confirm
		note.apply += step.apply
		if e != nil {
			if bound.Err() != nil && ctx.Err() == nil && analyticsCancellationOnly(e) {
				return nil
			}
			return e
		}
		after, e := orgSchedulerState(bound, s, r)
		if e != nil {
			return e
		}
		if after == raw {
			return nil
		}
	}
	return nil
}
func minTime(a, b time.Time) time.Time {
	if a.Before(b) {
		return a
	}
	return b
}
