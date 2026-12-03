package cli

import (
	"context"
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"path/filepath"
	"strings"
	"testing"

	gh "github.com/openclaw/gitcrawl/internal/github"
)

// Exercise the primary worker, including REST confirmation, quota probes,
// scoped GraphQL rejection, durable syncer receipts, and analyticsNumbers joins.
func TestOrgPrimaryRetryDenial(t *testing.T) {
	for _, operation := range []string{"graphql_history", "review_state"} {
		for _, tc := range []struct {
			code, path string
			root       bool
		}{
			{"FORBIDDEN", `["repository"]`, true},
			{"NOT_FOUND", `["repository"]`, true},
			{"NOT_FOUND", `["repository","n0"]`, false},
		} {
			t.Run(operation+"/"+tc.code+tc.path, func(t *testing.T) {
				dir := t.TempDir()
				db := filepath.Join(dir, "archive.db")
				s := sliceArchive(t, db)
				defer s.Close()
				a := New()
				a.Stderr = io.Discard
				a.configPath = writeDoctorTestConfig(t, dir, db)
				f := &sliceFixture{t: t}
				original := http.DefaultTransport
				t.Cleanup(func() { http.DefaultTransport = original })
				content := 0
				http.DefaultTransport = orgCredentialTransport(func(req *http.Request) (*http.Response, error) {
					if req.URL.Path != "/graphql" {
						return f.RoundTrip(req)
					}
					var payload struct{ Query string }
					if err := json.NewDecoder(req.Body).Decode(&payload); err != nil {
						return nil, err
					}
					body := `{"data":{"rateLimit":{"cost":1,"remaining":19000,"limit":20000,"resetAt":"2099-01-01T00:00:00Z"}}}`
					if strings.Contains(payload.Query, "issueOrPullRequest") {
						content++
						if f.confirmations != 1 {
							return nil, fmt.Errorf("content without confirmation")
						}
						mixed := ""
						if tc.root {
							mixed = `{"type":"RATE_LIMITED","path":["rateLimit"],"message":"private-rate"},`
						}
						body = fmt.Sprintf(`{"data":{"repository":{"id":"private-id"}},"errors":[%s{"type":%q,"path":%s,"message":"private-prose"}]}`, mixed, tc.code, tc.path)
					}
					return &http.Response{StatusCode: 200, Request: req, Header: http.Header{}, Body: io.NopCloser(strings.NewReader(body))}, nil
				})
				provider := analyticsProvider(func(context.Context) (string, error) { return "ghs_fixture", nil })
				ctx := context.WithValue(t.Context(), orgCredentialKey{}, provider)
				c := gh.New(gh.Options{TokenProvider: provider, RateLimitReserve: analyticsCoreReserve})
				if err := c.ConfirmOrgPrimary(ctx, sliceRepo); err != nil {
					t.Fatal(err)
				}
				err := a.analyticsNumbers(gh.WithOrgRepository(ctx, sliceRepo), s, "example", "project", []int{8}, false, operation)
				if content != 1 || (err != nil) != tc.root || gh.IsOrgIdentityError(err) != tc.root || gh.IsRateLimited(err) != tc.root {
					t.Fatalf("content=%d, result=%v", content, err)
				}
				var text, evidence string
				if e := s.DB().QueryRow(`SELECT a.error_text,a.evidence_json FROM analytics_retries r JOIN analytics_fetch_attempts a ON a.id=r.last_attempt_id WHERE r.repository=? AND r.number=8 AND r.operation=? AND r.attempts=1 AND r.resolved_at IS NULL AND a.status='failed'`, sliceRepo.FullName, operation).Scan(&text, &evidence); e != nil {
					t.Fatal(e)
				}
				if strings.Contains(fmt.Sprint(err)+text+evidence, "private-") || !strings.Contains(evidence, `"path":`+tc.path) || !strings.Contains(evidence, `"type":"`+tc.code+`"`) || (tc.root && !strings.Contains(evidence, `"type":"RATE_LIMITED"`)) {
					t.Fatal("unsafe or incomplete failure receipt", text, evidence)
				}
			})
		}
	}
}
