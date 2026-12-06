package cli

import (
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	gh "github.com/openclaw/gitcrawl/internal/github"
	"github.com/openclaw/gitcrawl/internal/store"
	"io"
	"net/http"
	"path/filepath"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"
)

func TestFiniteSchedulerStartsTwoBaseAndTwoFundedDistinctPreparations(t *testing.T) {
	s := sliceArchive(t, filepath.Join(t.TempDir(), "owner.db"))
	defer s.Close()
	ctx, stop := context.WithTimeout(t.Context(), 8*time.Second)
	defer stop()
	ctx = gh.WithOrgID(ctx, 42)
	ctx, provider := gh.WithOrgFiniteProvider(ctx, nil)
	repos := make([]gh.OrgRepository, 6)
	seen := map[string]bool{}
	var mu sync.Mutex
	var ids atomic.Int32
	allFour := make(chan struct{})
	tr := orgCredentialTransport(func(req *http.Request) (*http.Response, error) {
		var obj any
		lim := map[string]any{"limit": 20000, "remaining": 19000, "reset": time.Now().Add(time.Hour).Unix()}
		switch req.URL.Path {
		case "/rate_limit":
			obj = map[string]any{"resources": map[string]any{"core": lim, "graphql": lim}}
		case "/graphql":
			obj = map[string]any{"data": map[string]any{"rateLimit": map[string]any{"cost": 1, "remaining": 19000, "limit": 20000, "resetAt": "2099-01-01T00:00:00Z"}}}
		default:
			name := strings.TrimPrefix(req.URL.Path, "/repos/")
			if !strings.HasPrefix(name, "example/peer") {
				return nil, fmt.Errorf("unexpected unrelated request %s", req.URL.Path)
			}
			mu.Lock()
			first := !seen[name]
			seen[name] = true
			if first && len(seen) == 4 {
				close(allFour)
			}
			mu.Unlock()
			<-req.Context().Done()
			return nil, req.Context().Err()
		}
		head := http.Header{}
		head.Set("Date", time.Now().UTC().Format(http.TimeFormat))
		head.Set("X-GitHub-Request-Id", fmt.Sprintf("AAAA:B:0:0:%X", ids.Add(1)))
		raw, _ := json.Marshal(obj)
		return &http.Response{Request: req, StatusCode: 200, Header: head, Body: io.NopCloser(bytes.NewReader(raw))}, nil
	})
	client := gh.New(gh.Options{HTTPClient: &http.Client{Transport: tr}, TokenProvider: func(context.Context) (string, error) { return "ghs_fixture", nil }})
	w := &orgWatch{org: "example", orgID: 42, expansion: client.OrgExpansionClient(), finite: &finiteHistory{provider: provider, key: "finite_fixture", next: map[int64]time.Time{}}}
	now := time.Now().UTC()
	grant := orgPublicSnapshot{OrgLogin: "example", OrgID: "42", Generation: "1", Complete: true, Observed: now.Format(time.RFC3339Nano), Expires: now.Add(4 * time.Minute).Format(time.RFC3339Nano)}
	for i := range repos {
		r := gh.OrgRepository{ID: int64(i + 1), NodeID: fmt.Sprintf("R_%d", i+1), FullName: fmt.Sprintf("example/peer%d", i+1)}
		repos[i] = r
		grant.Repositories = append(grant.Repositories, orgGrant{binding(r), "public", "public_org"})
		p := orgNewSlice(r, sliceOld)
		p.Lanes[0] = orgSliceLane{Pending: []int{1}, Total: 10 * (i + 1)}
		if e := s.WithTx(ctx, func(tx *store.Store) error { return p.save(ctx, tx) }); e != nil {
			t.Fatal(e)
		}
	}
	w.finite.desc = finiteDescriptor{Repositories: repos}
	w.set(grant)
	if _, ok, e := provider.FreshPermit(ctx, w.expansion, func() bool { return true }); e != nil || !ok {
		t.Fatal("fixture failed to establish genuine starting observations", e)
	}
	worker, cancel := context.WithCancel(ctx)
	defer cancel()
	done := make(chan struct{})
	app := New()
	var output bytes.Buffer
	app.Stderr = &output
	go func() { defer close(done); app.runFiniteHistory(worker, s, w, client) }()
	select {
	case <-allFour:
	case <-ctx.Done():
		cancel()
		<-done
		t.Fatalf("four distinct funded preparations did not start: %s", output.String())
	}
	cancel()
	<-done
	counts := map[bool]int{}
	large := int64(0)
	for _, line := range strings.Split(strings.TrimSpace(output.String()), "\n") {
		var r struct {
			Event   string `json:"event"`
			Extra   bool   `json:"additional_preparation"`
			Largest bool   `json:"largest_frontier_priority"`
			Repo    int64  `json:"repository_id"`
		}
		if json.Unmarshal([]byte(line), &r) == nil && r.Event == "native_finite_history" {
			counts[r.Extra]++
			if r.Largest {
				large = r.Repo
			}
		}
	}
	if len(seen) != 4 || large != 6 || counts[false] != 2 || counts[true] != 2 {
		t.Fatal("wrong actual slots/priority", seen, large, counts, output.String())
	}
}
