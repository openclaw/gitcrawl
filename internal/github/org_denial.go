package github

import (
	"context"
	"errors"
)

var errMissingOrgItem = errors.New("organization item unavailable")

type orgDenialKey struct{}

// WithOrgDenialHandler binds the primary poll's shared admission fence. A
// scoped fetch signals it before control (and receipt writing) returns to the
// syncer. The original provider error remains intact for the rejecting item.
func WithOrgDenialHandler(ctx context.Context, denied func(error)) context.Context {
	return context.WithValue(ctx, orgDenialKey{}, denied)
}

func ReportOrgDenial(ctx context.Context, err error) {
	if denied, ok := ctx.Value(orgDenialKey{}).(func(error)); ok && IsOrgIdentityError(err) {
		denied(err)
	}
}

// Only explicit null under an already validated public root is a missing
// item. An omitted alias, malformed child or contradictory binding still
// follows the ordinary fail-closed identity checks.
func orgMissingItem(r map[string]any, alias string, n int) error {
	if v, exists := r[alias]; exists && v == nil {
		return historyFailure("missing_item", n, nil, errMissingOrgItem)
	}
	return nil
}
