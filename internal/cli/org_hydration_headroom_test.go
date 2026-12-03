package cli

import (
	"bytes"
	"context"
	"fmt"
	"io"
	"net/http"
	"path/filepath"
	"slices"
	"strconv"
	"strings"
	"testing"
	"time"

	gh "github.com/openclaw/gitcrawl/internal/github"
)

func TestOrgHydrationAtKnownFloor(t *testing.T) {
	for _, tc := range []struct {
		name          string
		coreHeaders   bool
		optimisticRaw bool
	}{{"missing core headers", false, false}, {"healthy core headers", true, false}, {"raw balance exceeds reserved balance", false, true}} {
		t.Run(tc.name, func(t *testing.T) {
			s := sliceArchive(t, filepath.Join(t.TempDir(), "archive.db"))
			defer s.Close()
			f := &sliceFixture{t: t}
			var calls []string
			reset := time.Now().UTC().Add(time.Hour).Truncate(time.Second)
			c := gh.New(gh.Options{TokenProvider: func(context.Context) (string, error) { return "ghs_fixture", nil }, HTTPClient: &http.Client{Transport: orgCredentialTransport(func(req *http.Request) (*http.Response, error) {
				call := req.URL.Path
				if call == "/graphql" {
					query, err := io.ReadAll(req.Body)
					if err != nil {
						t.Fatal(err)
					}
					req.Body = io.NopCloser(bytes.NewReader(query))
					switch {
					case bytes.Contains(query, []byte("orderBy:")):
						call = "discovery"
					case bytes.Contains(query, []byte("repository(")):
						call = "history"
					default:
						call = "quota"
					}
				}
				calls = append(calls, call)
				resp, err := f.RoundTrip(req)
				if err != nil {
					return resp, err
				}
				resp.Header.Set("Date", time.Now().UTC().Format(http.TimeFormat))
				resp.Header.Set("X-GitHub-Request-Id", fmt.Sprintf("AAAA:B:0:0:%X", len(calls)))
				if req.URL.Path == "/graphql" {
					raw, err := io.ReadAll(resp.Body)
					resp.Body.Close()
					if err != nil {
						t.Fatal(err)
					}
					rawReset := reset
					if tc.optimisticRaw && call == "discovery" {
						// The history guard retains the probe boundary and its
						// reservation, even when content reports an early refill.
						rawReset = reset.Add(time.Hour)
					}
					body := strings.ReplaceAll(string(raw), "2099-01-01T00:00:00Z", rawReset.Format(time.RFC3339))
					remaining := "10001"
					if (call == "discovery" || f.confirmations >= 2) && !tc.optimisticRaw {
						remaining = "10000"
					}
					resp.Body = io.NopCloser(strings.NewReader(strings.ReplaceAll(body, `"remaining":19000`, `"remaining":`+remaining)))
				} else if call == "/repos/example/project" && tc.coreHeaders {
					resp.Header.Set("X-RateLimit-Resource", "core")
					resp.Header.Set("X-RateLimit-Limit", "20000")
					resp.Header.Set("X-RateLimit-Remaining", strconv.Itoa(19000-f.confirmations))
					resp.Header.Set("X-RateLimit-Reset", strconv.FormatInt(reset.Unix(), 10))
				}
				return resp, nil
			})}}).OrgExpansionClient()
			if err := New().orgSlice(t.Context(), s, c, sliceRepo); err != nil {
				t.Fatal(err)
			}
			if _, _, ok := c.OrgExpansionHeadroom(time.Now()); ok != tc.coreHeaders {
				t.Fatalf("combined headroom available=%v, core headers present=%v", ok, tc.coreHeaders)
			}
			lane := productiveSliceState(t, s).Lanes[0]
			want := []string{"/rate_limit", "/repos/example/project", "quota", "discovery", "/rate_limit", "/repos/example/project"}
			if !slices.Equal(calls, want) || len(f.history) != 0 || !slices.Equal(lane.Pending, []int{1, 2, 3, 4, 5}) || lane.Total != 6 || lane.Cursor != "more" || lane.Members != 0 || lane.Owed != 0 || sliceCount(t, s, "SELECT count(*) FROM analytics_collection_state WHERE name LIKE 'org_watch_debt_v1:%'") != 0 || sliceCount(t, s, "SELECT count(*) FROM threads") != 0 {
				t.Fatalf("calls=%v, lane=%+v, history=%v", calls, lane, f.history)
			}
		})
	}
}
