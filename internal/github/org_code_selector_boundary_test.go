package github

import (
	"context"
	"errors"
	"fmt"
	"testing"
	"time"
)

func TestOrgCodeCurrentAuthorityAtDeadline(t *testing.T) {
	t.Run("denied_before_admit", func(t *testing.T) {
		f := newCodeFix(t)
		ctx, cancel := context.WithDeadline(f.ctx(), time.Now().Add(-time.Second))
		defer cancel()
		checks := 0
		ctx = WithOrgCodeGrant(ctx, func(context.Context, OrgRepository) error { checks++; return errors.New(orgSecret) })
		b, err := f.client().OrgCodeBlob(ctx, codeRepo, codeBlob, 6)
		if b != nil || err != ErrOrgCodeGrant || checks != 1 || len(f.paths) != 0 {
			t.Fatalf("expired clock hid current grant: %v, checks=%d, paths=%d", err, checks, len(f.paths))
		}
	})
	t.Run("selector_during_quota_preflight", func(t *testing.T) {
		f := newCodeFix(t)
		ctx, cancel := context.WithTimeout(f.ctx(), 250*time.Millisecond)
		defer cancel()
		c := f.client()
		selections := 0
		c.tokenProvider = func(ctx context.Context) (string, error) {
			selections++
			if selections == 1 {
				return f.token, nil
			}
			<-ctx.Done()
			return "", fmt.Errorf("%s: %w", orgSecret, errors.Join(ctx.Err(), ErrOrgCodeGrant))
		}
		b, err := c.OrgCodeBlob(ctx, codeRepo, codeBlob, 6)
		if b != nil || err != ErrOrgCodeGrant || selections != 2 || len(f.paths) != 0 {
			t.Fatalf("preflight lost current selector failure: %v, calls=%d, paths=%d", err, selections, len(f.paths))
		}
	})
}
