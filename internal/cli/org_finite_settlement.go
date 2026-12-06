package cli

import (
	"context"
	"errors"
	"time"

	gh "github.com/openclaw/gitcrawl/internal/github"
	"github.com/openclaw/gitcrawl/internal/store"
)

var errFiniteReconfirm = errors.New("renew native confirmation before finite settlement")

// Both ordinary history entry points consult this repository's reservation
// under the expansion slot. It is acquired there before fetching and stays
// held through acknowledgement. Other repositories can keep using the
// provider while this owner uses the one native writer for a bounded commit.
func (w *orgWatch) settleReadyFinite(ctx context.Context, s *store.Store, r gh.OrgRepository, epoch uint64, acquisitionEnd time.Time, phase *finitePhase, owns func() bool, confirm func(context.Context) error, apply func(context.Context, func()) error) error {
	f := w.finite
	f.readyDemand.Add(1)
	defer f.readyDemand.Add(-1)
	phase.ReadyAt = time.Now()
	defer func() { phase.SettlementMS += time.Since(phase.ReadyAt).Milliseconds() }()
	f.readyOnce.Do(func() { f.readySlot = make(chan struct{}, 1) })
	phase.Stage = "waiting_for_writer"
	select {
	case f.readySlot <- struct{}{}:
	case <-ctx.Done():
		phase.WriterQueueMS += time.Since(phase.ReadyAt).Milliseconds()
		return ctx.Err()
	}
	phase.WriterQueueMS += time.Since(phase.ReadyAt).Milliseconds()
	defer func() { <-f.readySlot }()
	tick := time.NewTicker(60 * time.Millisecond)
	defer tick.Stop()
	wait := func() error {
		began := time.Now()
		var err error
		select {
		case <-ctx.Done():
			err = ctx.Err()
		case <-tick.C:
		}
		phase.WriterAdmissionWaitMS += time.Since(began).Milliseconds()
		return err
	}
	for {
		if err := ctx.Err(); err != nil {
			return err
		}
		if current, ok := w.finiteEpoch(r); !ok || current != epoch || owns == nil || !owns() {
			return errFiniteReservationChanged
		}
		phase.Stage = "waiting_for_writer"
		_, room := f.writerWindow(time.Now())
		stats := s.DB().Stats()
		if !room || stats.MaxOpenConnections > 0 && stats.InUse >= stats.MaxOpenConnections || !f.primary.TryRLock() {
			if err := wait(); err != nil {
				return err
			}
			continue
		}
		turn := f.primaryTurn.Load()
		f.primary.RUnlock()
		if err := w.expansionReady(ctx, s); err != nil {
			return err
		}
		phase.Confirmations++
		if err := confirm(ctx); err != nil {
			if errors.Is(err, errFiniteReconfirm) {
				continue
			}
			return err
		}
		phase.Stage = "apply_admission"
		started := false
		err := f.writer(ctx, func(bound context.Context) error {
			// A real primary turn takes precedence. If this is still our same
			// admission, proceed without an arbitrary wall-clock proof timeout.
			if f.primaryTurn.Load() != turn {
				return errFiniteReconfirm
			}
			if err := w.expansionReady(bound, s); err != nil {
				return err
			}
			w.retryMu.Lock()
			blocked := time.Now().Before(w.pendingRetry)
			w.retryMu.Unlock()
			if blocked {
				return errOrgCooldown
			}
			return w.commitFiniteEpoch(bound, r, epoch, func(commit context.Context) error {
				if !finiteMember(w.current, r) || !owns() {
					return errFiniteReservationChanged
				}
				return apply(commit, func() { started = true })
			})
		})
		if err == nil {
			phase.SettledAfterAcquisition = time.Now().After(acquisitionEnd)
			return nil
		}
		if ctx.Err() != nil {
			return ctx.Err()
		}
		if errors.Is(err, errFiniteReconfirm) || errors.Is(err, errFiniteSlotBusy) || !started && errors.Is(err, context.DeadlineExceeded) {
			if err := wait(); err != nil {
				return err
			}
			continue
		}
		return err
	}
}
