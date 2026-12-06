package cli

import (
	"context"
	"errors"
	gh "github.com/openclaw/gitcrawl/internal/github"
	"time"
)

// Only the local foreground cancellation can restart an already-claimed read.
// A joined server response, quota error, identity failure or unrelated failure
// must reach the existing failure and withdrawal path.
func onlyFinitePreemption(err error) bool {
	return finiteErrorLeaves(err, func(e error) bool { return e == gh.ErrFiniteProviderYield || e == context.Canceled })
}

func onlyLocalFiniteAdmission(err error) bool {
	if gh.IsOrgIdentityError(err) || gh.IsFiniteProviderCooldown(err) {
		return false
	}
	var provider *gh.RequestError
	if errors.As(err, &provider) {
		return false
	}
	return finiteErrorLeaves(err, func(e error) bool {
		return e == gh.ErrFiniteProviderYield || e == gh.ErrFiniteProviderUnavailable || e == gh.ErrFiniteExtraDeferred || e == errFiniteSlotBusy || e == context.Canceled
	})
}

func finiteErrorLeaves(err error, accept func(error) bool) bool {
	if err == nil {
		return false
	}
	if many, ok := err.(interface{ Unwrap() []error }); ok {
		reasons := many.Unwrap()
		for _, cause := range reasons {
			if !finiteErrorLeaves(cause, accept) {
				return false
			}
		}
		return len(reasons) > 0
	}
	if one := errors.Unwrap(err); one != nil {
		return finiteErrorLeaves(one, accept)
	}
	return accept(err)
}

func (l *finiteLease) retryPreemptedRead(ctx context.Context, err error) bool {
	if l == nil || !retryableFiniteRead(ctx, err) {
		return false
	}
	l.retryMu.Lock()
	defer l.retryMu.Unlock()
	phase, _ := ctx.Value(finitePhaseKey{}).(*finitePhase)
	end, ok := ctx.Deadline()
	if phase == nil || phase.RetriedReads >= 2 || !ok || time.Until(end) < 4*time.Second {
		return false
	}
	r := l.state.Repo
	held, _ := l.watch.finite.busy.Load(r.ID)
	epoch, positive := l.watch.finiteEpoch(r)
	if held != l || !positive || epoch != l.epoch {
		return false
	}
	// The next request uses its original permit. The transport rechecks
	// waiting foreground operations, credential identity, headroom and expiry.
	phase.RetriedReads++
	return true
}

func retryableFiniteRead(ctx context.Context, err error) bool {
	if err == nil || ctx.Err() != nil || !errors.Is(err, gh.ErrFiniteProviderYield) || !onlyFinitePreemption(err) {
		return false
	}
	var provider *gh.RequestError
	if gh.IsOrgIdentityError(err) || gh.IsRateLimited(err) || gh.IsFiniteProviderCooldown(err) || errors.As(err, &provider) || !gh.FiniteReservationAllowed(ctx) {
		return false
	}
	return true
}
