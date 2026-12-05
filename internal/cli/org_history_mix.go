package cli

import (
	"context"
	"encoding/json"
	"errors"
	"sort"
	"strconv"

	gh "github.com/openclaw/gitcrawl/internal/github"
	"github.com/openclaw/gitcrawl/internal/store"
)

// Keep a fresh incremental turn in every four opportunities while unfinished
// history is available. Each group has its own stable round-robin resume point.
const orgBacklogShare = 3

type orgHistoryMixCursor struct {
	BacklogID    int64 `json:"backlog_id"`
	MaintainedID int64 `json:"maintained_id"`
	Slot         int   `json:"slot"`
}
type orgHistoryMix struct {
	cursor  orgHistoryMixCursor
	pending map[int64]bool
	order   []gh.OrgRepository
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
	var backlog, maintained []gh.OrgRepository
	for _, r := range rows {
		// Exact primary-key lookup of one scheduler record per enrolled repo. Do not
		// scan the prefix: it also contains per-thread member and debt records.
		raw, err := s.AnalyticsState(ctx, orgSliceKey(r))
		if err != nil {
			return nil, err
		}
		waiting := raw == ""
		if raw != "" {
			var checkpoint struct {
				Repo    gh.OrgRepository `json:"repository"`
				Through string           `json:"through"`
			}
			// A malformed scoped checkpoint stays on the ordinary repair/rotation path.
			waiting = json.Unmarshal([]byte(raw), &checkpoint) == nil && checkpoint.Repo == r && checkpoint.Through == ""
		}
		m.pending[r.ID] = waiting
		if waiting {
			backlog = append(backlog, r)
		} else {
			maintained = append(maintained, r)
		}
	}
	if len(backlog) == 0 || len(maintained) == 0 {
		return nil, nil
	}
	raw, err := s.AnalyticsState(ctx, key+":mix_v1")
	if err != nil {
		return nil, err
	}
	if raw != "" {
		if json.Unmarshal([]byte(raw), &m.cursor) != nil || m.cursor.Slot < 0 || m.cursor.Slot > orgBacklogShare || m.cursor.BacklogID < 0 || m.cursor.MaintainedID < 0 {
			return nil, errors.New("invalid organization dual rotation cursor")
		}
	}
	rotate := func(list []gh.OrgRepository, after int64) []gh.OrgRepository {
		ix := sort.Search(len(list), func(i int) bool { return list[i].ID > after })
		return append(list[ix:len(list):len(list)], list[:ix]...)
	}
	backlog = rotate(backlog, m.cursor.BacklogID)
	maintained = rotate(maintained, m.cursor.MaintainedID)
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
