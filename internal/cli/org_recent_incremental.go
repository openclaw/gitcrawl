package cli

import (
	"context"
	"encoding/json"
	gh "github.com/openclaw/gitcrawl/internal/github"
	"github.com/openclaw/gitcrawl/internal/store"
	"time"
)

type orgRecentMaintenanceKey struct{}

func eligibleClusterRefresh(raw string, r gh.OrgRepository, through string, candidate store.OrgClusterCoverageCandidate, now time.Time) bool {
	if candidate.Complete {
		return true
	} // Preserve the ordinary verified delayed-candidate policy.
	return candidate.Through == through && resumableClusterIncremental(raw, r, through, now)
}

// Completing one old half-finished pass is an ordinary maintenance turn.
// No unverified history is published by selecting it. Both real provider
// lanes and the source's regular membership and authority checks still run.
func resumableClusterIncremental(raw string, r gh.OrgRepository, through string, now time.Time) bool {
	type recordedLane struct {
		orgSliceLane
		Total   *int `json:"total"`
		Members *int `json:"members"`
	}
	var p struct {
		orgSliceState
		Lanes []*recordedLane `json:"lanes"`
		Next  *int            `json:"next"`
	}
	if json.Unmarshal([]byte(raw), &p) != nil || len(p.Lanes) != 2 || p.Lanes[0] == nil || p.Lanes[1] == nil || p.Repo != r || p.Fixed != nil || p.Scanned != "" || p.Through == "" || p.Through != through || p.PriorVerified == nil || p.PriorVerified.Generation != p.Generation || p.PriorVerified.Through != through || p.Next == nil || *p.Next < 0 || *p.Next > 1 {
		return false
	}
	started, err := time.Parse(time.RFC3339Nano, p.Started)
	if err != nil || now.Sub(started) < store.OrgVerifiedClusterCoverageInterval {
		return false
	}
	prior, err := time.Parse(time.RFC3339Nano, through)
	if err != nil || !started.After(prior) {
		return false
	}
	gen, err := time.Parse(time.RFC3339Nano, p.Generation)
	if err != nil || prior.Before(gen) {
		return false
	}
	if p.Lanes[0].Done == p.Lanes[1].Done {
		return false
	}
	for _, l := range p.Lanes {
		if l.Owed != 0 || len(l.Pending) != 0 || l.Done != l.End || l.Members == nil || l.Total == nil || *l.Members < 0 || *l.Members != *l.Total {
			return false
		}
	}
	return true
}

// A lengthy fair rotation can advance the two real lanes hours apart. Complete
// a short new verified pass inside this already-budgeted maintenance opportunity.
func (a *App) finishRecentOrgIncremental(ctx context.Context, s *store.Store, w *orgWatch, r gh.OrgRepository, note *orgHistoryAttempt) error {
	if note.maintenanceDebt != nil && note.applied == 0 {
		return nil
	}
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
		if json.Unmarshal([]byte(raw), &p) != nil || p.Repo != r || p.Fixed != nil || p.Through == "" || (p.Scanned != "" && note.maintenanceDebt == nil) || p.Lanes[0].Owed+p.Lanes[1].Owed != 0 {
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
