package cli

import (
	"context"
	"errors"
	gh "github.com/openclaw/gitcrawl/internal/github"
	"path/filepath"
	"sync/atomic"
	"testing"
	"time"
)

func TestFiniteReadyOwnerUsesExistingWriterOutsideUnrelatedHTTPAndRejectsWithdrawal(t *testing.T) {
	for _, mode := range []string{"unrelated", "withdrawal", "primary-handoff"} {
		t.Run(mode, func(t *testing.T) {
			s := sliceArchive(t, filepath.Join(t.TempDir(), "source.db"))
			defer s.Close()
			ctx, stop := context.WithTimeout(t.Context(), 6*time.Second)
			defer stop()
			r := sliceRepo
			w := &orgWatch{org: "example", orgID: 42, finite: &finiteHistory{desc: finiteDescriptor{Repositories: []gh.OrgRepository{r}}}}
			now := time.Now().UTC()
			grant := orgPublicSnapshot{OrgLogin: "example", OrgID: "42", Generation: "1", Complete: true, Observed: now.Format(time.RFC3339Nano), Expires: now.Add(time.Minute).Format(time.RFC3339Nano), Repositories: []orgGrant{{binding(r), "public", "public_org"}}}
			w.set(grant)
			epoch, _ := w.finiteEpoch(r)
			token := &finiteLease{}
			w.finite.busy.Store(r.ID, token)
			owns := func() bool { v, _ := w.finite.busy.Load(r.ID); return v == token }
			hold, release := make(chan struct{}), make(chan struct{})
			held := make(chan error, 1)
			go func() { held <- w.withExpansionSlot(ctx, func() error { close(hold); <-release; return nil }) }()
			<-hold
			defer func() { close(release); <-held }()
			phase := &finitePhase{}
			var writes atomic.Int32
			err := w.settleReadyFinite(ctx, s, r, epoch, now.Add(-time.Second), phase, owns, func(context.Context) error {
				if phase.Confirmations == 1 {
					switch mode {
					case "withdrawal":
						grant.Generation = "2"
						grant.Repositories = nil
						w.set(grant)
					case "primary-handoff":
						w.finite.primaryTurn.Add(1)
					}
				}
				return nil
			}, func(c context.Context, begin func()) error {
				end, ok := c.Deadline()
				if !ok || time.Until(end) > 4*time.Second {
					return errors.New("unbounded native writer")
				}
				begin()
				writes.Add(1)
				return nil
			})
			if mode == "withdrawal" {
				if !errors.Is(err, errFiniteReservationChanged) || writes.Load() != 0 {
					t.Fatal("withdrawn source wrote", err, writes.Load())
				}
				return
			}
			wanted := 1
			if mode == "primary-handoff" {
				wanted = 2
			}
			if err != nil || writes.Load() != 1 || phase.Confirmations != wanted || !phase.SettledAfterAcquisition {
				t.Fatal("required writer admission failed", err, *phase, writes.Load())
			}
		})
	}
}

func TestFiniteReadyFIFOProtectsPrimaryWithoutRepeatedConfirmations(t *testing.T) {
	s := sliceArchive(t, filepath.Join(t.TempDir(), "source.db"))
	defer s.Close()
	ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
	defer cancel()
	r := sliceRepo
	now := time.Now().UTC()
	w := &orgWatch{org: "example", orgID: 42, finite: &finiteHistory{desc: finiteDescriptor{Repositories: []gh.OrgRepository{r}}}}
	w.set(orgPublicSnapshot{OrgLogin: "example", OrgID: "42", Generation: "1", Complete: true, Observed: now.Format(time.RFC3339Nano), Expires: now.Add(time.Minute).Format(time.RFC3339Nano), Repositories: []orgGrant{{binding(r), "public", "public_org"}}})
	epoch, _ := w.finiteEpoch(r)
	w.finite.readyOnce.Do(func() { w.finite.readySlot = make(chan struct{}, 1) })
	w.finite.readySlot <- struct{}{}
	w.finite.primary.Lock()
	confirmed := make(chan struct{}, 8)
	phase := &finitePhase{}
	done := make(chan error, 1)
	go func() {
		done <- w.settleReadyFinite(ctx, s, r, epoch, now, phase, func() bool { return true }, func(context.Context) error { confirmed <- struct{}{}; return nil }, func(_ context.Context, begin func()) error { begin(); return nil })
	}()
	time.Sleep(120 * time.Millisecond)
	<-w.finite.readySlot
	select {
	case <-confirmed:
		w.finite.primary.Unlock()
		t.Fatal("spent on confirmation while primary held native writer")
	case <-time.After(130 * time.Millisecond):
	}
	w.finite.primary.Unlock()
	if err := <-done; err != nil || phase.Confirmations != 1 || phase.WriterQueueMS < 90 || phase.WriterAdmissionWaitMS < 90 {
		t.Fatal(err, *phase)
	}
}
