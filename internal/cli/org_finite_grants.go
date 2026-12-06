package cli

import (
	"context"
	gh "github.com/openclaw/gitcrawl/internal/github"
	"reflect"
	"strconv"
	"time"
)

func (f *finiteHistory) hasReservation(id int64) bool { _, ok := f.busy.Load(id); return ok }
func (w *orgWatch) finiteCurrent(snap orgPublicSnapshot, r gh.OrgRepository, now time.Time) (time.Time, bool) {
	observed, e := time.Parse(time.RFC3339Nano, snap.Observed)
	end, f := time.Parse(time.RFC3339Nano, snap.Expires)
	return end, e == nil && f == nil && snap.Complete && snap.OrgLogin == w.org && snap.OrgID == strconv.FormatInt(w.orgID, 10) && snap.Generation != "" && !observed.After(now) && end.After(now) && end.Sub(observed) <= orgFreshness && finiteMember(snap, r)
}

// Renewals may span network acquisition only when the two actual positive
// public authorities overlap at publication. Any denial, expiry gap or failed
// authority publication permanently invalidates the prior in-flight data.
func (w *orgWatch) transitionFiniteGrant(before, after orgPublicSnapshot, failed bool) {
	f := w.finite
	if f == nil {
		return
	}
	if f.epochs == nil {
		f.epochs = map[int64]uint64{}
	}
	now := time.Now()
	aGen, ap := strconv.ParseInt(before.Generation, 10, 64)
	bGen, bp := strconv.ParseInt(after.Generation, 10, 64)
	monotone := ap == nil && bp == nil && aGen > 0 && (bGen == aGen+1 || bGen == aGen && reflect.DeepEqual(before, after))
	for _, r := range f.desc.Repositories {
		_, was := w.finiteCurrent(before, r, now)
		_, is := w.finiteCurrent(after, r, now)
		a, _ := time.Parse(time.RFC3339Nano, before.Observed)
		b, _ := time.Parse(time.RFC3339Nano, after.Observed)
		if failed || !monotone || !was || !is || b.Before(a) {
			f.epochs[r.ID]++
			f.provider.ForgetBackingPages(r.ID, f.epochs[r.ID])
		}
	}
}
func (w *orgWatch) finiteEpoch(r gh.OrgRepository) (uint64, bool) {
	w.mu.RLock()
	defer w.mu.RUnlock()
	return w.finiteEpochLocked(r)
}

func (w *orgWatch) finiteEpochLocked(r gh.OrgRepository) (uint64, bool) {
	_, ok := w.finiteCurrent(w.current, r, time.Now())
	return w.finite.epochs[r.ID], ok && !w.publicationFailed
}
func (w *orgWatch) commitFiniteEpoch(ctx context.Context, r gh.OrgRepository, epoch uint64, save func(context.Context) error) error {
	w.mu.RLock()
	defer w.mu.RUnlock()
	end, ok := w.finiteCurrent(w.current, r, time.Now())
	if !ok || w.publicationFailed || w.finite.epochs[r.ID] != epoch {
		return errFiniteReservationChanged
	}
	bound, stop := context.WithDeadline(ctx, end)
	defer stop()
	return save(bound)
}

type finiteWithdrawalKey struct{}
type finiteWithdrawal struct {
	repo  gh.OrgRepository
	epoch uint64
}
