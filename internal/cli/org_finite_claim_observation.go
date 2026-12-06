package cli

import (
	"context"
	"encoding/json"
	"fmt"
	"time"

	"github.com/openclaw/gitcrawl/internal/store"
)

type finiteHeldFrontier struct {
	pick    finitePick
	lease   *finiteLease
	pending []int
}

// The source scheduler calls this only when every otherwise eligible repo is
// already active. Use the exact post-reservation selection, never a candidate
// which predates the active owner's removal of pending or already-owed rows.
func (f *finiteHistory) heldPendingFrontier(list []finitePick, active map[int64]bool) (finiteHeldFrontier, bool) {
	var empty finiteHeldFrontier
	if f.largestID <= 0 || !active[f.largestID] || len(active) >= 4 {
		return empty, false
	}
	held, _ := f.busy.Load(f.largestID)
	lease, ok := held.(*finiteLease)
	if !ok || len(lease.numbers) == 0 {
		return empty, false
	}
	for _, v := range list {
		if v.repo.ID != f.largestID || v.remaining <= 0 || v.page || v.retry != 0 || v.lane < 0 || v.lane > 1 || lease.state.Repo != v.repo {
			continue
		}
		snapshot, err := orgSchedulerProjection(lease.checkpoint, v.repo)
		if err != nil || snapshot != v.checkpoint {
			return empty, false
		}
		lane := lease.state.Lanes[v.lane]
		if lane.Done {
			return empty, false
		}
		seen := make(map[int]bool, len(lease.numbers))
		for _, n := range lease.numbers {
			seen[n] = true
		}
		pending := make([]int, 0, len(lane.Pending))
		for _, n := range lane.Pending {
			if n > 0 && !seen[n] {
				seen[n] = true
				pending = append(pending, n)
			}
		}
		if len(pending) > 0 {
			return finiteHeldFrontier{v, lease, pending}, true
		}
	}
	return empty, false
}

// Reuse the same source checkpoint and already-owed/excluded parent keys a
// real reservation would see. This SELECT cannot advance the source.
func (p finiteHeldFrontier) pendingCounts(ctx context.Context, s *store.Store) (eligible, newMembers int, err error) {
	r := p.pick.repo
	b, err := json.Marshal(p.pending)
	if err != nil {
		return 0, 0, err
	}
	prefix := fmt.Sprintf("%s:%s:", orgSliceKey(r), orgKinds[p.pick.lane])
	err = s.DB().QueryRowContext(ctx, `select count(*),coalesce(sum(coalesce((select value from analytics_collection_state where name=?1||n.value),'')<>?2),0)
	from json_each(?3) n where coalesce((select value from analytics_collection_state where name=?4),'')=?5
	and coalesce((select value from analytics_collection_state where name=?6),'')=?7
	and not exists(select 1 from thread_exclusions x where x.repository=lower(?8) and x.number=n.value)
	and not exists(select 1 from analytics_collection_state d where d.name=?9||n.value and d.value<>'')`,
		prefix, p.lease.state.Generation, string(b), orgSliceKey(r), p.lease.checkpoint, orgFixedShadowKey(r.ID), p.lease.shadow, r.FullName, p.lease.state.debtPrefix(p.pick.lane)).Scan(&eligible, &newMembers)
	return
}

func (a *App) observeIdleFiniteClaim(ctx context.Context, s *store.Store, w *orgWatch, list []finitePick, active map[int64]bool, extra bool, now time.Time) bool {
	f := w.finite
	frontier, ok := f.heldPendingFrontier(list, active)
	if !ok {
		return false
	}
	// Even a spare base seat is sampled under the stricter three-seat rule.
	total := max(3, len(active)+1)
	// Refuse to wait behind an active SQLite writer merely for diagnostics.
	stats := s.DB().Stats()
	if stats.MaxOpenConnections > 0 && stats.InUse >= stats.MaxOpenConnections {
		return false
	}
	read, done := context.WithTimeout(ctx, 75*time.Millisecond)
	defer done()
	eligible, newMembers, err := frontier.pendingCounts(read, s)
	if err != nil || eligible == 0 {
		return false
	}
	room, ready, ok := f.extraWriterRoom(s, total, time.Now())
	if !ok {
		return false
	}
	capacity, ok := f.provider.AdditionalFiniteCapacity(total, time.Now())
	if !ok {
		return false
	}
	r := frontier.pick.repo
	if read.Err() != nil || !w.mu.TryRLock() {
		return false
	}
	epoch, granted := w.finiteEpochLocked(r)
	held, _ := f.busy.Load(r.ID)
	w.mu.RUnlock()
	if read.Err() != nil || !granted || epoch != frontier.lease.epoch || held != frontier.lease {
		return false
	}
	_ = json.NewEncoder(a.Stderr).Encode(map[string]any{"event": "native_finite_claim_opportunity", "at": now.UTC(), "sampling_us": time.Since(now).Microseconds(), "repository_id": r.ID, "lane": frontier.pick.lane, "held_lane": frontier.lease.lane, "gap": frontier.pick.remaining, "active_preparations": len(active), "idle_preparations": 4 - len(active), "next_seat_optional": extra, "held_parents": len(frontier.lease.numbers), "distinct_pending_outside_claim": len(frontier.pending), "eligible_pending": eligible, "pending_new_members": newMembers, "ready_settlements": ready, "writer_room_ms": room.Milliseconds(), "funded_capacity": capacity})
	return true
}
