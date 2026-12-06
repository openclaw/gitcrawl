package cli

import (
	"context"
	"encoding/json"
	"errors"
	"strings"
	"time"

	gh "github.com/openclaw/gitcrawl/internal/github"
	"github.com/openclaw/gitcrawl/internal/store"
)

type finiteAcquisitionDeadlineKey struct{}

func (p orgSliceState) finiteScanWindow(now time.Time) (time.Time, bool) {
	if p.Scanned == "" {
		return time.Time{}, true
	}
	at, err := time.Parse(time.RFC3339Nano, p.Scanned)
	return at.Add(-time.Minute), err == nil && !now.Before(at.Add(time.Minute))
}

func (p orgSliceState) finitePageEligible(i int, now time.Time) bool {
	l := p.Lanes[i]
	_, fresh := p.finiteScanWindow(now)
	_, started := time.Parse(time.RFC3339Nano, p.Started)
	// Ordinary work opens each scan. A fixed hydrate page comes from its
	// sealed local roster and must never be replaced with a moving live page.
	return fresh && started == nil && !l.Done && !l.End && len(l.Pending) == 0 &&
		(l.Cursor != "" || p.Scanned != "") &&
		(p.Fixed == nil && p.Through == "" || p.Fixed != nil && p.Fixed.Phase == "catchup")
}

func (expected finiteExpectedCheckpoint) check(ctx context.Context, s *store.Store, r gh.OrgRepository) error {
	compat, err := s.AnalyticsState(ctx, orgSliceKey(r))
	if err != nil {
		return err
	}
	shadow, err := s.AnalyticsState(ctx, orgFixedShadowKey(r.ID))
	if err != nil {
		return err
	}
	if compat != expected.compat || shadow != expected.shadow {
		return errFiniteReservationChanged
	}
	return nil
}

// Read the original native checkpoint before asking the provider for its next
// page. Both the ordinary and fixed-frontier rows are compared again inside
// the transaction which publishes that page.
func (w *orgWatch) refillFinitePage(ctx context.Context, s *store.Store, c *gh.Client, pick finitePick, epoch uint64, phase *finitePhase) error {
	r, i := pick.repo, pick.lane
	var expected finiteExpectedCheckpoint
	var p orgSliceState
	phase.Stage = "page_checkpoint"
	ctx = context.WithValue(ctx, finiteTrySlot{}, true)
	err := w.dispatchExpansion(ctx, s, func() error {
		return w.finite.writer(ctx, func(bound context.Context) error {
			return s.WithTx(bound, func(tx *store.Store) error {
				current, err := orgSchedulerState(bound, tx, r)
				if err != nil {
					return err
				}
				if current != pick.checkpoint {
					return errFiniteReservationChanged
				}
				expected.compat, err = tx.AnalyticsState(bound, orgSliceKey(r))
				if err != nil {
					return err
				}
				expected.shadow, err = tx.AnalyticsState(bound, orgFixedShadowKey(r.ID))
				if err != nil {
					return err
				}
				operative, err := fixedShadowState(bound, tx, r)
				if err != nil {
					return errors.Join(errFiniteReservationChanged, err)
				}
				if operative == "" {
					operative = expected.compat
				}
				p = orgSliceState{}
				if json.Unmarshal([]byte(operative), &p) != nil || p.Repo != r || p.Generation == "" || !p.finitePageEligible(i, time.Now()) || p.Fixed != nil && p.Fixed.validate(p) != nil {
					return errFiniteReservationChanged
				}
				return nil
			})
		})
	})
	if err != nil {
		return err
	}
	phase.Stage = "page_discovery"
	owner, name, _ := strings.Cut(r.FullName, "/")
	since, _ := p.finiteScanWindow(time.Now())
	page, err := c.UpdatedNumbers(ctx, owner, name, orgKinds[i], p.Lanes[i].Cursor, since)
	if err != nil {
		return err
	}
	if err = p.setDiscoveryPage(i, page, since); err != nil {
		return err
	}
	phase.Stage = "page_confirmation"
	if err = c.ConfirmOrgRepository(ctx, r); err != nil {
		return err
	}
	checked := time.Now()
	p.Next = 1 - i
	p.Lanes[i].RetryTurn = true
	phase.Stage = "page_stage"
	err = w.dispatchExpansion(ctx, s, func() error {
		return w.finite.writer(ctx, func(bound context.Context) error {
			return w.commitFiniteEpoch(bound, r, epoch, func(commit context.Context) error {
				return s.WithTx(commit, func(tx *store.Store) error {
					if err := expected.check(commit, tx, r); err != nil {
						return err
					}
					if time.Since(checked) > 2*time.Second {
						return errFiniteReservationChanged
					}
					if !gh.FiniteReservationAllowed(commit) {
						return gh.ErrFiniteProviderUnavailable
					}
					trial := p.copyForFrontier()
					if err := trial.advance(commit, tx, i); err != nil {
						return err
					}
					if !gh.FiniteReservationAllowed(commit) {
						return gh.ErrFiniteProviderUnavailable
					}
					return nil
				})
			})
		})
	})
	if err == nil {
		phase.PageStaged, phase.Queued = true, len(page.Numbers)
	}
	return err
}
