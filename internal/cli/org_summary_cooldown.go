package cli

import (
	"context"
	"errors"
	"github.com/openclaw/gitcrawl/internal/openai"
	"strings"
	"time"
)

func (o *nativeSummaryOwner) cooldownKey() string {
	return "org_native_summary_cooldown_v1:" + strings.SplitN(o.profile.Policy.Repository, "/", 2)[0]
}
func (o *nativeSummaryOwner) cooldown(ctx context.Context) error {
	key := o.cooldownKey()
	until, e := orgNotBefore(ctx, o.source, key)
	if e != nil {
		return e
	}
	if w, ok := ctx.Value(nativeLiveModelKey{}).(*orgWatch); ok {
		w.summaryRetryMu.Lock()
		held := w.summaryRetryUntil
		w.summaryRetryMu.Unlock()
		if held.After(until) {
			if e = o.source.SaveNativeProviderCooldown(ctx, key, held); e != nil {
				return e
			}
			until = held
		}
	}
	if time.Now().Before(until) {
		return errors.New("native summary provider cooldown is active")
	}
	return nil
}
func (o *nativeSummaryOwner) holdProvider(ctx context.Context, cause error) time.Time {
	var api *openai.APIError
	wait := time.Minute
	if errors.As(cause, &api) && api.RetryAfter > 0 {
		wait = api.RetryAfter
	}
	until := time.Now().UTC().Add(wait)
	if w, ok := ctx.Value(nativeLiveModelKey{}).(*orgWatch); ok {
		w.summaryRetryMu.Lock()
		if w.summaryRetryUntil.After(until) {
			until = w.summaryRetryUntil
		}
		w.summaryRetryUntil = until
		w.summaryRetryMu.Unlock()
	}
	save, stop := context.WithTimeout(context.WithoutCancel(ctx), time.Second)
	defer stop()
	_ = o.source.SaveNativeProviderCooldown(save, o.cooldownKey(), until)
	return until
}
