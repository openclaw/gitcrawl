package cli

import (
	"context"
	"encoding/json"
	"errors"
	gh "github.com/openclaw/gitcrawl/internal/github"
	"github.com/openclaw/gitcrawl/internal/store"
	"sort"
	"sync"
	"time"
)

type orgPairCommitKey struct{}
type orgPairCommit struct {
	gate chan struct{}
	held bool
}

func (p *orgPairCommit) enter(ctx context.Context) error {
	if p.held {
		return nil
	}
	select {
	case p.gate <- struct{}{}:
		p.held = true
		return ctx.Err()
	case <-ctx.Done():
		return ctx.Err()
	}
}
func (p *orgPairCommit) release() {
	if p.held {
		<-p.gate
		p.held = false
	}
}

type pairPendingCursor struct{ Heavy, Fair int64 }
type pairDebt struct {
	repo      gh.OrgRepository
	remaining int
}

func pairSelection(rows []pairDebt, cur pairPendingCursor) ([2]gh.OrgRepository, pairPendingCursor, bool) {
	var result [2]gh.OrgRepository
	if len(rows) < 2 {
		return result, cur, false
	}
	sort.Slice(rows, func(i, j int) bool {
		if rows[i].remaining != rows[j].remaining {
			return rows[i].remaining > rows[j].remaining
		}
		return rows[i].repo.ID < rows[j].repo.ID
	})
	heavy := append([]pairDebt(nil), rows[:min(3, len(rows))]...)
	sort.Slice(heavy, func(i, j int) bool { return heavy[i].repo.ID < heavy[j].repo.ID })
	k := sort.Search(len(heavy), func(i int) bool { return heavy[i].repo.ID > cur.Heavy })
	result[0] = heavy[k%len(heavy)].repo
	sort.Slice(rows, func(i, j int) bool { return rows[i].repo.ID < rows[j].repo.ID })
	k = sort.Search(len(rows), func(i int) bool { return rows[i].repo.ID > cur.Fair })
	for i := 0; i < len(rows); i++ {
		candidate := rows[(k+i)%len(rows)].repo
		if candidate.ID != result[0].ID {
			result[1] = candidate
			break
		}
	}
	return result, pairPendingCursor{result[0].ID, result[1].ID}, true
}
func (a *App) orgOverlapPendingHistory(ctx context.Context, s *store.Store, w *orgWatch, pending []gh.OrgRepository, pace orgPace) (orgPaceStats, bool, error) {
	var result orgPaceStats
	outer, ok := ctx.Value(nativeOrgRunnerKey{}).(nativeOrgRunnerLease)
	if !ok || outer.file == nil || outer.store != s || outer.archive != s.Path() || s.DB().Stats().MaxOpenConnections != 1 {
		return result, false, nil
	}
	now := time.Now()
	deadline, stop, decision := pace.next(now, 0, false)
	second, secondStop, secondDecision := pace.next(now, 1, false)
	if secondStop != "" || secondDecision.ExtensionQuanta < 4 || pace.remainingTurns < 2 {
		return result, false, nil
	}
	if second.Before(deadline) {
		deadline = second
	}
	decision.ExtensionQuanta = min(decision.ExtensionQuanta, secondDecision.ExtensionQuanta)
	if stop != "" || decision.ExtensionQuanta < 4 || time.Until(deadline) < 18*time.Second {
		return result, false, nil
	}
	wave, end := context.WithDeadline(ctx, deadline)
	defer end()
	key := "org_history_parallel_pending_v1:" + w.org
	started := false
	err := w.dispatchExpansion(context.WithValue(wave, orgExpansionKindKey{}, orgOwnerPair), s, func() error {
		var choices []pairDebt
		for _, r := range pending {
			if w.finite != nil && w.finite.hasReservation(r.ID) {
				continue
			}
			raw, e := orgSchedulerState(wave, s, r)
			if e != nil {
				return e
			}
			var p orgSliceState
			if json.Unmarshal([]byte(raw), &p) != nil || p.Repo != r {
				return errors.New("uncertain historical backlog owner")
			}
			if p.hasFixedPreparation() || p.Through != "" || p.Scanned != "" || len(p.Lanes[0].Pending)+len(p.Lanes[1].Pending) == 0 || !w.allowActor(r.NodeID, r.FullName) {
				continue
			}
			choices = append(choices, pairDebt{r, max(0, p.Lanes[0].Total-p.Lanes[0].Members) + max(0, p.Lanes[1].Total-p.Lanes[1].Members)})
		}
		raw, e := s.AnalyticsState(wave, key)
		if e != nil {
			return e
		}
		var cur pairPendingCursor
		if raw != "" && json.Unmarshal([]byte(raw), &cur) != nil {
			return errors.New("invalid paired native history rotation")
		}
		pair, next, ok := pairSelection(choices, cur)
		if !ok {
			return gh.ErrOrgHistoryPairUnavailable
		}
		gate := make(chan struct{}, 1)
		counts := [2]orgHistoryAttempt{}
		var slots [2]error
		w.mu.RLock()
		expires, e := time.Parse(time.RFC3339Nano, w.current.Expires)
		w.mu.RUnlock()
		if e != nil {
			return e
		}
		bound, cancel := context.WithDeadline(wave, expires)
		defer cancel()
		var admission sync.Once
		var markErr error
		var wire gh.OrgHistoryPairMetrics
		e = w.expansion.RunOrgHistoryPair(bound, pair, &wire, func(call context.Context, client *gh.Client, r gh.OrgRepository, i int) error {
			admission.Do(func() {
				b, _ := json.Marshal(next)
				markErr = s.SetAnalyticsState(call, key, string(b))
				started = markErr == nil
			})
			if markErr != nil {
				return markErr
			}
			if !w.allowActor(r.NodeID, r.FullName) {
				return errors.New("historical source grant changed")
			}
			lease := &orgPairCommit{gate: gate}
			defer lease.release()
			counts[i].wide = true
			counts[i].quanta = decision.ExtensionQuanta
			call = context.WithValue(call, orgPairCommitKey{}, lease)
			call = context.WithValue(call, orgHistoryBatchKey{}, &counts[i])
			er := a.orgSlice(call, s, client, r)
			slots[i] = er
			return er
		})
		for i, r := range pair {
			n := counts[i]
			result.applied += n.applied
			result.hydrationParents += n.parents
			result.graphQL += n.graphQL
			result.backing += n.backing
			result.confirm += n.confirm
			result.apply += n.apply
			if err := slots[i]; err != nil && gh.IsOrgIdentityError(err) {
				e = errors.Join(e, w.revoke(ctx, s, r, err))
			}
		}
		if started {
			result.turns = 2
			result.backlogTurns = 2
			result.stop = "paired_history"
			if a.Stderr != nil {
				_ = json.NewEncoder(a.Stderr).Encode(map[string]any{"event": "native_concurrent_history", "repositories": []int64{pair[0].ID, pair[1].ID}, "parents": [2]int{counts[0].parents, counts[1].parents}, "applied": [2]int{counts[0].applied, counts[1].applied}, "at": time.Now().UTC().Format(time.RFC3339Nano), "wire": wire, "elapsed_ms": time.Since(now).Milliseconds()})
			}
		}
		return e
	})
	if errors.Is(err, gh.ErrOrgHistoryPairUnavailable) && !started {
		return result, false, nil
	}
	if !started && err != nil {
		return result, false, err
	}
	return result, started, err
}
