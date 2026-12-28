package acquireapi

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"strings"
	"testing"
	"time"

	"github.com/openclaw/crawlkit/remote"
	"github.com/openclaw/gitcrawl/internal/github"
)

func TestEncodedPageRetriesCheckedBytes(t *testing.T) {
	f, client, close := newFixtureAPI(t)
	defer close()
	f.drop = 1
	req := PageRequest{
		RunID: "run", ID: "step-2", ExpectedRevision: f.state.Revision,
		Checkpoint: json.RawMessage(`{"offset":1}`),
		Commits:    &CommitPage{RawJSON: "<message>\n雪"},
	}
	want, err := json.Marshal(req)
	if err != nil {
		t.Fatal(err)
	}
	page, err := encodePage(req)
	if err != nil {
		t.Fatal(err)
	}
	req.Commits.RawJSON = "changed after sizing"
	receipt, err := page.commit(t.Context(), client)
	if err != nil || !receipt.Replayed {
		t.Fatalf("replay: %+v, %v", receipt, err)
	}
	f.waitForDroppedACK()
	if f.requests != 2 || !bytes.Equal(f.pages[req.ID], want) {
		t.Fatalf("unexpected page after %d requests", f.requests)
	}
}

func TestPageLimitsBeforeSubmission(t *testing.T) {
	f, client, close := newFixtureAPI(t)
	defer close()
	req := PageRequest{RunID: "run", ID: "step-2", ExpectedRevision: f.state.Revision, Commits: &CommitPage{RawJSON: "<>&\n雪"}}
	data, err := json.Marshal(req)
	if err != nil {
		t.Fatal(err)
	}
	req.Commits.RawJSON += strings.Repeat("x", MaxPageBytes-len(data))
	page, err := encodePage(req)
	if err != nil || len(page.body) != MaxPageBytes {
		t.Fatalf("exact limit: %d bytes, %v", len(page.body), err)
	}
	if _, err = page.commit(t.Context(), client); err != nil {
		t.Fatal(err)
	}
	req.Commits.RawJSON += "x"
	if _, err = client.Commit(t.Context(), req); !errors.Is(err, errPageTooLarge) {
		t.Fatalf("one byte over: %v", err)
	}
	req.Commits = nil
	req.Checkpoint = json.RawMessage("{")
	if _, err = encodePage(req); err == nil || errors.Is(err, errPageTooLarge) {
		t.Fatalf("invalid checkpoint: %v", err)
	}
	if _, err = client.Commit(t.Context(), req); err == nil || err.Error() != "page exceeds 4 MiB" {
		t.Fatalf("client error for invalid checkpoint: %v", err)
	}
	req.Changes = make([]remote.Change, 501)
	if _, err = client.Commit(t.Context(), req); !errors.Is(err, errTooManyChanges) {
		t.Fatalf("too many changes: %v", err)
	}
	f.mu.Lock()
	defer f.mu.Unlock()
	if f.requests != 1 || len(f.pages[req.ID]) != MaxPageBytes {
		t.Fatalf("requests %d, page bytes %d", f.requests, len(f.pages[req.ID]))
	}
}

type rejectingParentAPI struct {
	*Client
	attempts []int
}

func (a *rejectingParentAPI) Commit(_ context.Context, r PageRequest) (Receipt, error) {
	a.attempts = append(a.attempts, len(r.Changes))
	return Receipt{}, errPageTooLarge
}

func TestRunParentsNeverSplitsAfterSubmission(t *testing.T) {
	f, client, _, close := parentFixture(t)
	defer close()
	api := &rejectingParentAPI{Client: client}
	ctx, cancel := runContext()
	defer cancel()
	_, err := RunParents(ctx, api, &parentProvider{body: "text"}, parentOptions(3))
	if !errors.Is(err, errPageTooLarge) || len(api.attempts) != 1 || api.attempts[0] != 3 || len(f.pages) != 0 {
		t.Fatalf("attempts %v, pages %d, error %v", api.attempts, len(f.pages), err)
	}
}

type payloadCommitProvider struct {
	emptyCommitProvider
	raw json.RawMessage
}

func (p *payloadCommitProvider) ReadCommit(context.Context, github.CommitQuery, github.Reporter) (github.CommitRead, error) {
	return github.CommitRead{RawJSON: p.raw, Terminal: true}, nil
}

func (*payloadCommitProvider) ReadCommitAttribution(context.Context, string, string, string, github.Reporter) (github.CommitAttributionRead, error) {
	return github.CommitAttributionRead{RawJSON: json.RawMessage("{}"), Terminal: true}, nil
}

func TestRunCommitsChecksEncodedLimitBeforeSubmission(t *testing.T) {
	f, client, _, close := parentFixture(t)
	defer close()
	provider := &payloadCommitProvider{raw: json.RawMessage(`{"id":"R1","oid":"abc","message":"` + strings.Repeat("<", MaxPageBytes/6+1) + `"}`)}
	opts := CommitOptions{Repository: "example/project", Since: f.state.CompletedThrough.Add(-time.Hour), MaxPages: 1}
	ctx, cancel := runContext()
	defer cancel()
	_, err := RunCommits(ctx, client, provider, opts)
	if err == nil || err.Error() != "encoded commit page exceeds 4 MiB; no progress recorded" {
		t.Fatalf("unexpected error: %v", err)
	}
	f.mu.Lock()
	defer f.mu.Unlock()
	if len(f.pages) != 0 {
		t.Fatal("sent an oversized commit page")
	}
}

func BenchmarkLocalAcquisition(b *testing.B) {
	for _, tc := range []struct {
		mode           string
		n, size, pages int
	}{
		{"commit", 1, 64, 1},
		{"commit", 1, 64 << 10, 1},
		{"commit", 1, 1 << 20, 1},
		{"parents", 50, 128, 1},
		{"parents", 20, 32768, 1},
		{"parents", 2, 1100000, 2},
	} {
		b.Run(fmt.Sprintf("%s-%d-%d", tc.mode, tc.n, tc.size), func(b *testing.B) {
			f, c, _, close := parentFixture(b)
			defer close()
			base := f.state
			opt := parentOptions(tc.n)
			cfg := CommitOptions{Repository: "example/project", Since: base.CompletedThrough.Add(-time.Hour), MaxPages: 1}
			text := strings.Repeat("x", tc.size)
			raw, err := json.Marshal(map[string]string{"id": "R1", "oid": strings.Repeat("a", 40), "message": text})
			if err != nil {
				b.Fatal(err)
			}
			p := &payloadCommitProvider{raw: raw}
			pp := &parentProvider{body: text}
			ctx, cancel := context.WithTimeout(b.Context(), 4*time.Minute)
			defer cancel()
			b.ReportAllocs()
			for b.Loop() {
				f.mu.Lock()
				f.state = base
				clear(f.pages)
				clear(f.receipts)
				f.changes = nil
				f.horizons = nil
				f.mu.Unlock()
				pp.batches = nil
				var res Result
				if tc.mode == "commit" {
					res, err = RunCommits(ctx, c, p, cfg)
				} else {
					res, err = RunParents(ctx, c, pp, opt)
				}
				if err != nil || !res.Complete {
					b.Fatal(err, res)
				}
				f.mu.Lock()
				n := len(f.pages)
				f.mu.Unlock()
				if n != tc.pages {
					b.Fatalf("got %d pages, want %d", n, tc.pages)
				}
			}
		})
	}
}
