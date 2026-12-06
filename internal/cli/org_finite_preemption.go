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
	if err == nil {
		return false
	}
	if many, ok := err.(interface{ Unwrap() []error }); ok {
		for _, cause := range many.Unwrap() {
			if !onlyFinitePreemption(cause) {
				return false
			}
		}
		return len(many.Unwrap()) > 0
	}
	if one := errors.Unwrap(err); one != nil {
		return onlyFinitePreemption(one)
	}
	return err == gh.ErrFiniteProviderYield || err == context.Canceled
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
