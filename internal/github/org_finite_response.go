package github

import (
	"context"
	"errors"
	"io"
	"net/http"
	"strconv"
	"sync"
	"time"
)

type finiteResponseBody struct {
	io.ReadCloser
	once   sync.Once
	finish func()
	ctx    context.Context
}

func (b *finiteResponseBody) Read(dst []byte) (int, error) {
	n, e := b.ReadCloser.Read(dst)
	if e != nil {
		if !errors.Is(e, io.EOF) {
			if special := finiteInterruption(b.ctx, e); special != nil {
				e = errors.Join(e, special)
			}
		}
		b.once.Do(b.finish)
	}
	return n, e
}
func (b *finiteResponseBody) Close() error { e := b.ReadCloser.Close(); b.once.Do(b.finish); return e }
func finiteInterruption(ctx context.Context, e error) error {
	if e == nil {
		return nil
	}
	if _, low := ctx.Value(finitePermitKey{}).(*finitePermit); !low {
		return nil
	}
	cause := context.Cause(ctx)
	if errors.Is(cause, ErrFiniteProviderYield) || errors.Is(cause, ErrFiniteProviderUnavailable) || IsFiniteProviderCooldown(cause) {
		return cause
	}
	return nil
}
func finiteLocalDeferral(ctx context.Context, e error) bool {
	if IsFiniteProviderCooldown(e) && !errors.Is(e, errOrgIdentity) {
		return true
	}
	if _, low := ctx.Value(finitePermitKey{}).(*finitePermit); !low {
		return false
	}
	if errors.Is(e, errOrgIdentity) {
		return false
	}
	var provider *RequestError
	if errors.As(e, &provider) {
		return false
	}
	var retry *finiteProviderRetry
	var reserve *RateLimitReserveError
	return errors.Is(e, ErrFiniteProviderYield) || errors.Is(e, ErrFiniteProviderUnavailable) || errors.As(e, &retry) || errors.As(e, &reserve) || errors.Is(e, context.DeadlineExceeded) || errors.Is(e, context.Canceled)
}

type finiteBalanceKey struct {
	scope    [32]byte
	resource string
}

func (o *OrgFiniteProvider) observeLower(scope [32]byte, q RateLimitSnapshot, now time.Time) {
	if q.Limit <= 0 || q.Remaining < 0 || q.Remaining > q.Limit || !q.ResetAt.After(now) {
		return
	}
	if o.lower == nil {
		o.lower = map[finiteBalanceKey]RateLimitSnapshot{}
	}
	key := finiteBalanceKey{scope, q.Resource}
	if o.lowerRevisions == nil {
		o.lowerRevisions = map[finiteBalanceKey]uint64{}
	}
	o.lowerRevisions[key]++
	old := o.lower[key]
	if old.ResetAt.After(now) {
		q.Remaining = min(q.Remaining, old.Remaining)
		q.Limit = max(q.Limit, old.Limit)
		if old.ResetAt.After(q.ResetAt) || q.ResetAt.Sub(old.ResetAt) > time.Minute {
			q.ResetAt = old.ResetAt
		}
	}
	o.lower[key] = q
}
func observeFiniteREST(resp *http.Response, resource string) {
	if resource != "core" || resp == nil || resp.Request == nil || resp.StatusCode < 200 || resp.StatusCode >= 300 {
		return
	}
	ctx := resp.Request.Context()
	o, _ := ctx.Value(finiteOwnerKey{}).(*OrgFiniteProvider)
	v, _ := ctx.Value(finiteSpendKey{}).(*finiteSpend)
	if o == nil || v == nil || resp.Header.Get("X-RateLimit-Resource") != "core" {
		return
	}
	lim, a := strconv.Atoi(resp.Header.Get("X-RateLimit-Limit"))
	remain, b := strconv.Atoi(resp.Header.Get("X-RateLimit-Remaining"))
	reset, c := strconv.ParseInt(resp.Header.Get("X-RateLimit-Reset"), 10, 64)
	if a != nil || b != nil || c != nil {
		return
	}
	o.mu.Lock()
	q := RateLimitSnapshot{Resource: "core", Limit: lim, Remaining: remain, ResetAt: time.Unix(reset, 0)}
	o.observeLower(v.scope, q, time.Now())
	o.seal(resp, v.scope, q)
	o.mu.Unlock()
}

// A saturating debit loses part of its signed deficit. Keep every earlier
// reservation from refunding against that clamped guard.
func (o *OrgFiniteProvider) debitLower(key finiteBalanceKey, q RateLimitSnapshot, n int) {
	if n > q.Remaining {
		if o.lowerRevisions == nil {
			o.lowerRevisions = map[finiteBalanceKey]uint64{}
		}
		o.lowerRevisions[key]++
	}
	q.Remaining = max(0, q.Remaining-n)
	o.lower[key] = q
}
