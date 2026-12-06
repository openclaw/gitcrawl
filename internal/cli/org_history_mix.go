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

// Keep a fresh incremental turn in every four opportunities while unfinished
// history is available. Each group has its own stable round-robin resume point.
const orgBacklogShare = 3

type orgHistoryMixCursor struct {
	RefreshID      int64 `json:"short_refresh_id,omitempty"`
	LastWasRefresh bool  `json:"last_maintained_was_short_refresh,omitempty"`
	FirstID        int64 `json:"first_incremental_id,omitempty"`
	LastWasFirst   bool  `json:"last_maintained_was_first,omitempty"`
	BacklogID      int64 `json:"backlog_id"`
	MaintainedID   int64 `json:"maintained_id"`
	Slot           int   `json:"slot"`
}
type orgHistoryMix struct {
	dueRepairs   map[int64]*orgMaintenanceDebt
	shortRefresh int64
	delayed      map[int64]bool
	promoted     int64
	cursor       orgHistoryMixCursor
	pending      map[int64]bool
	order        []gh.OrgRepository
}

func (c orgHistoryMixCursor) next(id int64, backlog bool) orgHistoryMixCursor {
	if backlog {
		c.BacklogID = id
		c.Slot = min(c.Slot+1, orgBacklogShare)
	} else {
		c.MaintainedID = id
		c.Slot = 0
	}
	return c
}

func planOrgHistoryMix(ctx context.Context, s *store.Store, key string, rows []gh.OrgRepository, last int64) (*orgHistoryMix, error) {
	m := &orgHistoryMix{cursor: orgHistoryMixCursor{BacklogID: last, MaintainedID: last}, pending: make(map[int64]bool, len(rows))}
	var backlog, maintained, first, refresh []gh.OrgRepository
	var clusterCandidates map[int64]store.OrgClusterCoverageCandidate
	now := time.Now()
	if ctx.Value(orgRecentMaintenanceKey{}) == true {
		m.delayed = map[int64]bool{}
		m.dueRepairs = map[int64]*orgMaintenanceDebt{}
		ids := make([]int64, len(rows))
		for i, r := range rows {
			ids[i] = r.ID
		}
		var e error
		clusterCandidates, e = s.OrgClusterCoverageCandidates(ctx, ids)
		if e != nil {
			return nil, e
		}
	}
	for _, r := range rows {
		// Exact primary-key lookup of one scheduler record per enrolled repo. Do not
		// scan the prefix: it also contains per-thread member and debt records.
		raw, err := orgSchedulerState(ctx, s, r)
		if err != nil {
			return nil, err
		}
		waiting := raw == ""
		if raw != "" {
			var checkpoint struct {
				Repo       gh.OrgRepository `json:"repository"`
				Through    string           `json:"through"`
				Generation string           `json:"generation"`
				Lanes      []struct {
					Owed int `json:"owed"`
				} `json:"lanes"`
			}
			// A malformed scoped checkpoint stays on the ordinary repair/rotation path.
			matched := json.Unmarshal([]byte(raw), &checkpoint) == nil && checkpoint.Repo == r
			waiting = matched && checkpoint.Through == ""
			if matched && !waiting && checkpoint.Generation != "" {
				if candidate, ok := clusterCandidates[r.ID]; ok {
					m.delayed[r.ID] = eligibleClusterRefresh(raw, r, checkpoint.Through, candidate, now)
				}
				needed, err := s.NeedsFirstOrgIncremental(ctx, r.FullName, r.ID, r.NodeID, checkpoint.Generation, checkpoint.Through)
				if err != nil {
					return nil, err
				}
				if !needed && m.dueRepairs != nil && ctx.Value(orgOnlyPendingLane{}) != true && len(checkpoint.Lanes) == 2 && (checkpoint.Lanes[0].Owed > 0 || checkpoint.Lanes[1].Owed > 0) {
					debt, e := selectMaintainedDebt(ctx, s, r, raw, now)
					if e != nil {
						return nil, e
					}
					if debt != nil {
						m.dueRepairs[r.ID] = debt
					}
				}
				if needed {
					first = append(first, r)
				} else if m.delayed[r.ID] || m.dueRepairs[r.ID] != nil {
					refresh = append(refresh, r)
				}
			}
		}
		m.pending[r.ID] = waiting
		if waiting {
			backlog = append(backlog, r)
		} else {
			maintained = append(maintained, r)
		}
	}
	if len(maintained) == 0 || len(first) == 0 && len(refresh) == 0 && (len(backlog) == 0 || len(rows) <= orgSlicesPerPoll) {
		return nil, nil
	}
	raw, err := s.AnalyticsState(ctx, key+":mix_v1")
	if err != nil {
		return nil, err
	}
	if raw != "" {
		if json.Unmarshal([]byte(raw), &m.cursor) != nil || m.cursor.Slot < 0 || m.cursor.Slot > orgBacklogShare || m.cursor.BacklogID < 0 || m.cursor.MaintainedID < 0 || m.cursor.FirstID < 0 || m.cursor.RefreshID < 0 {
			return nil, errors.New("invalid organization dual rotation cursor")
		}
	}
	rotate := func(list []gh.OrgRepository, after int64) []gh.OrgRepository {
		ix := sort.Search(len(list), func(i int) bool { return list[i].ID > after })
		return append(list[ix:len(list):len(list)], list[:ix]...)
	}
	backlog = rotate(backlog, m.cursor.BacklogID)
	maintained = rotate(maintained, m.cursor.MaintainedID)
	// Reserve at most the next maintenance opportunity. The original stable
	// rotation owns the following maintenance slot even if the first update fails.
	if (len(first) > 0 || len(refresh) > 0) && !m.cursor.LastWasFirst && !m.cursor.LastWasRefresh {
		var selected gh.OrgRepository
		if len(first) > 0 {
			selected = rotate(first, m.cursor.FirstID)[0]
			m.promoted = selected.ID
		} else {
			selected = rotate(refresh, m.cursor.RefreshID)[0]
			m.shortRefresh = selected.ID
		}
		for i, r := range maintained {
			if r.ID == selected.ID {
				copy(maintained[1:i+1], maintained[:i])
				maintained[0] = selected
				break
			}
		}
	}
	cur := m.cursor
	for len(backlog) > 0 || len(maintained) > 0 {
		take := len(maintained) == 0 || (len(backlog) > 0 && cur.Slot < orgBacklogShare)
		var r gh.OrgRepository
		if take {
			r, backlog = backlog[0], backlog[1:]
		} else {
			r, maintained = maintained[0], maintained[1:]
		}
		m.order = append(m.order, r)
		cur = cur.next(r.ID, take)
	}
	return m, nil
}

// The old global cursor and both new group cursors commit before dispatch.
// A restart never resets the incremental opportunity or monopolizes one repo.
func (m *orgHistoryMix) mark(ctx context.Context, s *store.Store, key string, id int64) error {
	next := m.cursor.next(id, m.pending[id])
	if !m.pending[id] {
		next.LastWasFirst = id == m.promoted
		next.LastWasRefresh = id == m.shortRefresh
		if next.LastWasRefresh {
			next.RefreshID = id
			next.MaintainedID = m.cursor.MaintainedID
		}
		if next.LastWasFirst {
			next.FirstID = id
			next.MaintainedID = m.cursor.MaintainedID
		}
	}
	b, err := json.Marshal(next)
	if err != nil {
		return err
	}
	err = s.WithTx(ctx, func(tx *store.Store) error {
		if err := tx.SetAnalyticsState(ctx, key, strconv.FormatInt(id, 10)); err != nil {
			return err
		}
		return tx.SetAnalyticsState(ctx, key+":mix_v1", string(b))
	})
	if err == nil {
		m.cursor = next
	}
	return err
}
