package github

import (
	"context"
	"errors"
	"io"
	"net/http"
	"strings"
	"testing"
	"time"
)

// Other completed authority boundaries use the same order: consume clean EOF
// at expiry, classify a denial or scheduling failure, never release positive data.
func TestOrgCodeCompletedAuthorityNeighbors(t *testing.T) {
	for _, mode := range []string{"head_private", "head_transferred", "head_valid", "http_404", "http_cooldown", "confirmation_cap"} {
		t.Run(mode, func(t *testing.T) {
			t.Parallel()
			f := newCodeFix(t)
			c := f.client()
			head := strings.HasPrefix(mode, "head_")
			base := c.httpClient.Transport
			gate := false
			last := 0
			f.on = func(p string, o *orgResponse) {
				switch {
				case p == "head" && mode == "head_private":
					o.body = strings.ReplaceAll(o.body, "PUBLIC", "PRIVATE")
				case p == "head" && mode == "head_transferred":
					o.body = strings.Replace(o.body, `"databaseId":10}`, `"databaseId":11}`, 1)
				case p == codeRepoPath && mode == "http_404":
					o.status = 404
				case p == codeRepoPath && mode == "http_cooldown":
					o.status = 403
					o.headers.Set("Retry-After", "600")
				case p == codeRepoPath && mode == "confirmation_cap":
					o.body += strings.Repeat(" ", 256<<10)
				}
			}
			c.httpClient.Transport = appTestTransportFunc(func(req *http.Request) (*http.Response, error) {
				resp, e := base.RoundTrip(req)
				if e != nil {
					return nil, e
				}
				p := f.paths[len(f.paths)-1]
				if head && p != "head" || !head && p != codeRepoPath {
					return resp, nil
				}
				inner := resp.Body
				seen := 0
				bound := 256 << 10
				resp.Body = io.NopCloser(peerBody(func(buf []byte) (int, error) {
					n, e := inner.Read(buf)
					seen += n
					if mode == "confirmation_cap" && seen > bound || e == io.EOF {
						if !gate {
							if req.Context().Err() != nil {
								t.Fatal("body was not already complete or over cap before expiry")
							}
							<-req.Context().Done()
							gate = true
							last = len(f.paths)
						}
					}
					return n, e
				}))
				return resp, nil
			})
			ctx, stop := context.WithTimeout(f.ctx(), 500*time.Millisecond)
			defer stop()
			var err error
			if head {
				var h OrgCodeHead
				h, err = c.OrgCodeHead(ctx, codeRepo)
				if h != (OrgCodeHead{}) {
					t.Fatal("released head")
				}
			} else {
				var b []byte
				b, err = c.OrgCodeBlob(ctx, codeRepo, codeBlob, 6)
				if b != nil {
					t.Fatal("released bytes")
				}
			}
			if !gate || last != len(f.paths) || err == nil {
				t.Fatal("unexpected dispatch/response", gate, f.paths, err)
			}
			switch mode {
			case "head_valid":
				if err != context.DeadlineExceeded {
					t.Fatal(err)
				}
			case "http_cooldown":
				if OrgRetryAt(err, time.Now()).Before(time.Now().Add(9*time.Minute)) || IsOrgIdentityError(err) {
					t.Fatal(err)
				}
			case "confirmation_cap":
				if !errors.Is(err, errOrgCodeObject) {
					t.Fatal(err)
				}
			default:
				if !IsOrgIdentityError(err) {
					t.Fatal(err)
				}
			}
		})
	}
}
