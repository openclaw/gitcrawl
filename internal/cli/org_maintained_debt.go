package cli

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	gh "github.com/openclaw/gitcrawl/internal/github"
	"github.com/openclaw/gitcrawl/internal/store"
	"strconv"
	"strings"
	"time"
)

var errMaintainedDebtChanged = errors.New("maintained retry changed before reservation")

// This is a selection hint, never a new obligation. Both native checkpoints
// and the original named debt must still match before the normal reservation.
type orgMaintenanceDebt struct {
	repo                   gh.OrgRepository
	lane, number, attempts int
	key, value             string
	dueAt                  int64
	expected               finiteExpectedCheckpoint
}
type orgMaintenanceDebtKey struct{}

func selectMaintainedDebt(ctx context.Context, s *store.Store, r gh.OrgRepository, raw string, now time.Time) (*orgMaintenanceDebt, error) {
	var shape struct {
		Next  *int                             `json:"next"`
		Lanes []*struct{ Total, Members *int } `json:"lanes"`
	}
	if json.Unmarshal([]byte(raw), &shape) != nil || shape.Next == nil || len(shape.Lanes) != 2 {
		return nil, nil
	}
	for _, lane := range shape.Lanes {
		if lane == nil || lane.Total == nil || lane.Members == nil || *lane.Total < 0 || *lane.Members < 0 {
			return nil, nil
		}
	}
	var p orgSliceState
	if json.Unmarshal([]byte(raw), &p) != nil || p.Repo != r || p.Fixed != nil || p.Through == "" || p.Generation == "" || p.Next < 0 || p.Next > 1 || len(p.Lanes[0].Pending)+len(p.Lanes[1].Pending) != 0 {
		return nil, nil
	}
	generation, ge := time.Parse(time.RFC3339Nano, p.Generation)
	through, te := time.Parse(time.RFC3339Nano, p.Through)
	if ge != nil || te != nil || through.Before(generation) {
		return nil, nil
	}
	if p.PriorVerified != nil {
		if p.PriorVerified.Generation != p.Generation || p.PriorVerified.Through != p.Through {
			return nil, nil
		}
	} else {
		verified, e := s.ConfirmedOrgHistoryThrough(ctx, r.FullName, p.Through)
		if e != nil || !verified {
			return nil, e
		}
	}
	for step := 0; step < len(p.Lanes); step++ {
		i := (p.Next + step) % len(p.Lanes)
		if p.Lanes[i].Owed <= 0 {
			continue
		}
		prefix := p.debtPrefix(i)
		n, attempts, key, value, e := orgDueNamedDebtValue(ctx, s, prefix, now)
		if errors.Is(e, errOrgInvalidRetryObligation) {
			continue
		} // Keep corrupt optional rows on their ordinary repo-local path.
		if e != nil {
			return nil, e
		}
		if n == 0 {
			continue
		}
		stamp, suffix, sep := strings.Cut(value, ":")
		seconds, err := strconv.ParseInt(stamp, 10, 64)
		if key != prefix+strconv.Itoa(n) || !sep || err != nil || seconds < 0 || now.Unix() < seconds || fmt.Sprintf("%020d", seconds) != stamp || suffix != strconv.Itoa(attempts) {
			continue
		}
		shadow, e := s.AnalyticsState(ctx, orgFixedShadowKey(r.ID))
		if e != nil {
			return nil, e
		}
		if shadow != "" {
			var fixed orgFixedShadow
			if json.Unmarshal([]byte(shadow), &fixed) != nil || (fixed.Mode != "closed" && fixed.Mode != "suspended") {
				return nil, nil
			}
		}
		return &orgMaintenanceDebt{repo: r, dueAt: seconds, lane: i, number: n, attempts: attempts, key: key, value: value, expected: finiteExpectedCheckpoint{compat: raw, shadow: shadow}}, nil
	}
	return nil, nil
}

func (d *orgMaintenanceDebt) check(ctx context.Context, s *store.Store, r gh.OrgRepository) error {
	if d.repo != r || time.Now().Unix() < d.dueAt {
		return errMaintainedDebtChanged
	}
	if e := d.expected.check(ctx, s, r); e != nil {
		if errors.Is(e, errFiniteReservationChanged) {
			return errMaintainedDebtChanged
		}
		return e
	}
	v, e := s.AnalyticsState(ctx, d.key)
	if e != nil {
		return e
	}
	if v != d.value {
		return errMaintainedDebtChanged
	}
	return nil
}
