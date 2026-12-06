package cli

import (
	"context"
	"encoding/json"
	"errors"
	"github.com/openclaw/gitcrawl/internal/store"
	"time"
)

func (a *App) sampleNativeHistoryReadiness(ctx context.Context, source *store.Store, w *orgWatch) {
	if w.historyActivity == nil {
		return
	}
	var read *store.Store
	var nextOpen time.Time
	defer func() {
		if read != nil {
			read.Close()
		}
	}()

	tick := time.NewTicker(time.Second)
	defer tick.Stop()
	next := time.Now().Add(2 * time.Minute)
	for {
		if ctx.Err() != nil {
			return
		}
		lookup, stop := context.WithTimeout(ctx, 300*time.Millisecond)
		now := time.Now()
		if read == nil && !now.Before(nextOpen) {
			read, _ = store.OpenReadOnly(lookup, source.Path())
			nextOpen = now.Add(10 * time.Second)
		}
		w.mu.RLock()
		gen := w.current.Generation
		expiry, ze := time.Parse(time.RFC3339Nano, w.current.Expires)
		grant := w.current.Complete && !w.publicationFailed && ze == nil && now.Before(expiry)
		w.mu.RUnlock()
		var pending bool
		var e error
		if read == nil {
			e = errors.New("native sampling connection unavailable")
		} else {
			// The generation and full provider tuple must match the ordinary
			// peer checkpoint; the primary is maintained on a different route.
			e = read.DB().QueryRowContext(lookup, `select exists(select 1 from json_each(g.value,'$.repositories') j join analytics_collection_state s on s.name='org_watch_slice_v1:'||json_extract(j.value,'$.github_repo_id') where json_extract(j.value,'$.visibility')='public' and json_extract(j.value,'$.membership') in('public_org','installation') and json_extract(j.value,'$.full_name')<>? and case when json_valid(s.value) then cast(json_extract(s.value,'$.repository.ID') as text)=json_extract(j.value,'$.github_repo_id') and json_extract(s.value,'$.repository.NodeID')=json_extract(j.value,'$.node_id') and json_extract(s.value,'$.repository.FullName')=json_extract(j.value,'$.full_name') and coalesce(json_array_length(s.value,'$.native_frontier_scheduler.lanes[0].pending'),json_array_length(s.value,'$.lanes[0].pending'),0)+coalesce(json_array_length(s.value,'$.native_frontier_scheduler.lanes[1].pending'),json_array_length(s.value,'$.lanes[1].pending'),0)>0 else 0 end) from analytics_collection_state g where g.name=? and json_extract(g.value,'$.generation')=?`, w.primary, "org_watch_public_v1:"+w.org, gen).Scan(&pending)
		}
		w.mu.RLock()
		same := gen == w.current.Generation && !w.publicationFailed
		w.mu.RUnlock()
		if e != nil || !same {
			w.historyActivity.Unknown()
		} else {
			reason := "outside_primary_safe_window"
			external, funded, other := false, false, false
			observationKnown := true
			if !grant {
				reason = "no_current_grant"
			} else if window, ok := w.nativeModelWindow(); ok && time.Until(window.due.Add(-orgPrimaryMargin)) >= orgMinTurnWindow && w.expansion != nil {
				w.retryMu.Lock()
				queuedRetry := w.pendingRetry
				w.retryMu.Unlock()
				if w.expansion.OrgExpansionAtKnownFloor(now) {
					reason = "observed_quota_floor"
				} else if now.Before(queuedRetry) {
					reason = "source_cooldown"
				} else if check := w.expansionReady(lookup, read); check != nil {
					if errors.Is(check, errOrgCooldown) {
						reason = "source_cooldown"
					} else {
						observationKnown = false
					}
				} else {
					external = true
					c, g, yes, receipt := w.expansion.OrgExpansionDecision(now)
					funded = yes && c >= orgPlanningPoints && g >= orgPlanningPoints && time.Until(receipt.ValidUntil) >= orgMinTurnWindow
					w.expansionOnce.Do(func() { w.expansionSlot = make(chan struct{}, 1) })
					other = len(w.expansionSlot) > 0
				}
			}
			if observationKnown {
				w.historyActivity.Sample(pending, external, funded, other, source.DB().Stats().InUse > 0, reason, orgOwnerKind(w.expansionOwner.Load()).String())
			} else {
				w.historyActivity.Unknown()
			}
		}
		stop()
		if !time.Now().Before(next) {
			if a.Stderr != nil {
				_ = json.NewEncoder(a.Stderr).Encode(w.historyActivity.Report())
			}
			next = next.Add(2 * time.Minute)
		}
		select {
		case <-ctx.Done():
			return
		case <-tick.C:
		}
	}
}
