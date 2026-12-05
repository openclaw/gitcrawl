package github

import (
	"context"
	"errors"
	"fmt"
	"io"
	"net/http"
	"strings"
	"testing"
	"time"
)

type peerBody func([]byte) (int, error)

func (b peerBody) Read(p []byte) (int, error) { return b(p) }

// Drive the real guarded client, including HTTP and request-stage wrappers.
// The fixture is the last transport; no socket or credential is involved.
func TestOrgCodeDeadlineClassification(t *testing.T) {
	for _, tc := range []struct {
		site, mode string
		want       error
	}{
		{"transport", "pure", context.DeadlineExceeded}, {"transport", "joined_pure", context.DeadlineExceeded},
		{"transport", "joined", io.ErrUnexpectedEOF}, {"transport", "unrelated", io.ErrUnexpectedEOF}, {"transport", "early", nil}, {"transport", "canceled", context.Canceled},
		{"body", "pure", context.DeadlineExceeded}, {"body", "joined", io.ErrUnexpectedEOF},
		{"grant", "pure", context.DeadlineExceeded}, {"grant", "joined", ErrOrgCodeGrant}, {"grant", "unrelated", ErrOrgCodeGrant},
		{"token", "pure", context.DeadlineExceeded}, {"token", "joined", ErrOrgCodeGrant}, {"inner_token", "joined", ErrOrgCodeGrant},
	} {
		t.Run(tc.site+"/"+tc.mode, func(t *testing.T) {
			t.Parallel()
			f := newCodeFix(t)
			c := f.client()
			ctx, cancel := context.WithTimeout(f.ctx(), 500*time.Millisecond)
			defer cancel()
			hit := 0
			fail := func(ctx context.Context) error {
				hit++
				if tc.mode == "early" {
					return context.DeadlineExceeded
				}
				if tc.mode == "canceled" {
					cancel()
				}
				<-ctx.Done()
				var cause error = ctx.Err()
				switch tc.mode {
				case "joined":
					cause = errors.Join(fmt.Errorf("%s: %w", orgSecret, io.ErrUnexpectedEOF), cause)
				case "joined_pure":
					cause = errors.Join(cause, cause)
				case "unrelated":
					cause = io.ErrUnexpectedEOF
				}
				return fmt.Errorf("%s: %w", orgSecret, cause)
			}
			switch tc.site {
			case "body", "transport":
				base := c.httpClient.Transport
				c.httpClient.Transport = appTestTransportFunc(func(r *http.Request) (*http.Response, error) {
					if !strings.Contains(r.URL.Path, "/git/blobs/") {
						return base.RoundTrip(r)
					}
					if tc.site == "transport" {
						return nil, fail(r.Context())
					}
					resp, e := base.RoundTrip(r)
					if e == nil {
						resp.Body.Close()
						resp.Body = io.NopCloser(peerBody(func([]byte) (int, error) { return 0, fail(r.Context()) }))
					}
					return resp, e
				})
			case "grant":
				ctx = WithOrgCodeGrant(ctx, func(c context.Context, r OrgRepository) error { return fail(c) })
			case "token", "inner_token":
				calls := 0
				c.tokenProvider = func(c context.Context) (string, error) {
					calls++
					if tc.site == "inner_token" && calls < 3 {
						return f.token, nil
					}
					return "", fail(c)
				}
			}
			b, e := c.OrgCodeBlob(ctx, codeRepo, codeBlob, 6)
			if hit != 1 || b != nil || e == nil || strings.Contains(e.Error(), orgSecret) || strings.Contains(e.Error(), "https://") {
				t.Fatal("unreached, leaked, or released data")
			}
			if tc.want != nil && e != tc.want || tc.want == nil && (ctx.Err() != nil || errors.Is(e, context.DeadlineExceeded)) {
				t.Fatalf("unexpected sanitized class %T %v, want %v", e, e, tc.want)
			}
		})
	}
}
