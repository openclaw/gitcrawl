package github

import "context"

type finiteReadRetryKey struct{}

// The existing finite source owner supplies a bounded decision for its active
// durable reservation. Other provider callers retain ordinary retry behavior.
func WithFiniteReadRetry(ctx context.Context, retry func(context.Context, error) bool) context.Context {
	return context.WithValue(ctx, finiteReadRetryKey{}, retry)
}

func retryFiniteRead(ctx context.Context, err error) bool {
	wanted, _ := ctx.Value(finiteReadRetryKey{}).(func(context.Context, error) bool)
	return err != nil && wanted != nil && wanted(ctx, err)
}
