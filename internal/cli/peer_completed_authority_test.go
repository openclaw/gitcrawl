//go:build darwin || linux

package cli

import (
	"context"
	"encoding/json"
	"io"
	"net/http"
	"strconv"
	"strings"
	"testing"
	"time"

	gh "github.com/openclaw/gitcrawl/internal/github"
	"github.com/openclaw/gitcrawl/internal/store"
)

// Return every byte while the request is live. Withhold only the clean EOF
// until the real engine deadline: neither a truncated body nor a read error.
// In afterParse mode even EOF is delivered live: deferred Close in rest() runs
// after bounded syntax validation but before public() can inspect identity.
type deadlineEOF struct {
	*strings.Reader
	ctx        context.Context
	t          *testing.T
	ended      bool
	afterParse bool
}

func (b *deadlineEOF) Read(p []byte) (int, error) {
	n, e := b.Reader.Read(p)
	if e == io.EOF && !b.afterParse {
		b.expire()
	}
	return n, e
}
func (b *deadlineEOF) Close() error {
	if b.afterParse {
		b.expire()
	}
	return nil
}
func (b *deadlineEOF) expire() {
	if b.ended {
		return
	}
	if b.Len() != 0 || b.ctx.Err() != nil {
		b.t.Fatal("deadline before complete body")
	}
	<-b.ctx.Done()
	if b.ctx.Err() != context.DeadlineExceeded {
		b.t.Fatal(b.ctx.Err())
	}
	b.ended = true
}
func TestPeerCompletedAuthorityAtDeadline(t *testing.T) {
	for _, mode := range []string{"pre_private", "post_transfer", "post_mismatch", "post_parsed_private", "post_parsed_valid", "object_url", "entry_url", "pre_valid", "object_valid", "post_valid"} {
		t.Run(mode, func(t *testing.T) {
			t.Parallel()
			f := newOwnerCode(t, true)
			f.head = f.revision("main", "a", map[string]string{"a": "first"})
			treeKey := "trees:" + f.head.Tree
			cursor := "org_code_last_id_v1:example"
			dispatchPut(t, f.s, cursor, strconv.FormatInt(sliceRepo.ID, 10))
			var gate *deadlineEOF
			serial := 0
			var priorProgress string
			transport := orgCredentialTransport(func(r *http.Request) (*http.Response, error) {
				resp, err := f.RoundTrip(r)
				if err != nil || gate != nil {
					return resp, err
				}
				confirm := r.URL.Path == "/repositories/22"
				tree := strings.Contains(r.URL.Path, "/git/trees/")
				if !(confirm && (strings.HasPrefix(mode, "pre_") && f.calls["confirm:peer"] == 1 || strings.HasPrefix(mode, "post_") && f.calls["confirm:peer"] == 2) || tree && (strings.HasPrefix(mode, "object_") || mode == "entry_url")) {
					return resp, nil
				}
				raw, e := io.ReadAll(resp.Body)
				resp.Body.Close()
				if e != nil {
					t.Fatal(e)
				}
				var m map[string]any
				if e = json.Unmarshal(raw, &m); e != nil {
					t.Fatal(e)
				}
				switch mode {
				case "pre_private", "post_parsed_private":
					m["private"], m["visibility"] = true, "private"
				case "post_transfer":
					m["owner"] = map[string]any{"id": 43, "login": "other", "type": "Organization"}
					m["full_name"] = "other/peer"
				case "post_mismatch":
					m["node_id"] = "R_different"
				case "object_url":
					m["url"] = "https://api.github.com/repos/other/peer/git/trees/" + f.head.Tree
				case "entry_url":
					m["tree"].([]any)[0].(map[string]any)["url"] = "https://api.github.com/repos/other/peer/git/blobs/" + ownerCodeOID("blob", []byte("first"))
				}
				raw, e = json.Marshal(m)
				if e != nil {
					t.Fatal(e)
				}
				gate = &deadlineEOF{Reader: strings.NewReader(string(raw)), ctx: r.Context(), t: t, afterParse: strings.Contains(mode, "_parsed_")}
				serial = f.serial
				priorProgress = f.state("org_code_progress_v1:22")
				if priorProgress == "" || f.state(cursor) != "22" {
					t.Fatal("fixture did not enter selected staging turn")
				}
				resp.Body = gate
				return resp, nil
			})
			f.w.expansion = gh.New(gh.Options{RateLimitReserve: analyticsCoreReserve, TokenProvider: func(context.Context) (string, error) { return f.token, nil }, HTTPClient: &http.Client{Transport: transport}}).OrgExpansionClient()
			f.app.orgCodeIdle(gh.WithOrgID(t.Context(), 42), f.s, f.w, []gh.OrgRepository{pollPeer, sliceRepo}, time.Now().Add(time.Minute))
			valid := strings.HasSuffix(mode, "_valid")
			if gate == nil || !gate.ended || f.state(ownerPeerReceipt) != "" || f.state(store.OrgCodeUnbornPrefix+"22") != "" || f.progress().Status != "staging" || f.state("org_code_progress_v1:22") != priorProgress || sliceCount(t, f.s, "select count(*) from code_documents") != 0 || sliceCount(t, f.s, "select count(*) from code_snapshots") != 0 {
				t.Fatal("bad partial state", f.log.String())
			}
			wantTree, wantConfirm := 1, 1
			if strings.HasPrefix(mode, "pre_") {
				wantTree = 0
			}
			if strings.HasPrefix(mode, "post_") {
				wantConfirm = 2
			}
			if f.calls[treeKey] != wantTree || f.calls["confirm:peer"] != wantConfirm || f.calls["blobs:"+ownerCodeOID("blob", []byte("first"))] != 0 {
				t.Fatal("dispatched after expiration", f.calls)
			}
			var snap orgPublicSnapshot
			if e := json.Unmarshal([]byte(f.state("org_watch_public_v1:example")), &snap); e != nil {
				t.Fatal(e)
			}
			persisted := false
			for _, g := range snap.Repositories {
				if g.orgBinding == binding(pollPeer) {
					persisted = true
				}
			}
			if persisted != valid || f.w.allowActor(pollPeer.NodeID, pollPeer.FullName) != valid || !f.w.allowActor(sliceRepo.NodeID, sliceRepo.FullName) {
				t.Fatalf("completed authority lost: persisted=%v calls=%v log=%s", persisted, f.calls, &f.log)
			}
			if valid {
				if f.calls["head:"+sliceRepo.FullName] != 1 || f.state(store.OrgCodeUnbornPrefix+"17") == "" || f.state(cursor) != "17" {
					t.Fatal("pure deadline did not yield", f.calls)
				}
			} else if f.serial != serial || f.calls["head:"+sliceRepo.FullName] != 0 || f.state(store.OrgCodeUnbornPrefix+"17") != "" || f.state(cursor) != "22" || !strings.Contains(f.log.String(), `"outcome":"incomplete"`) {
				t.Fatal("denial advanced dispatch/publication", f.calls, f.log.String())
			}
		})
	}
}

func TestOrgCodeSelectorTimeoutProvenance(t *testing.T) {
	for _, kind := range []string{"injected_sentinel", "command_helper"} {
		t.Run(kind, func(t *testing.T) {
			t.Parallel()
			var fetch analyticsProvider = func(ctx context.Context) (string, error) { <-ctx.Done(); return "", ctx.Err() }
			want := error(context.DeadlineExceeded)
			if kind == "command_helper" {
				var e error
				fetch, e = githubTokenProvider(tokenCommandFixture(t, "exec /bin/sleep 30"))
				if e != nil {
					t.Fatal(e)
				}
				want = gh.ErrOrgCodeGrant
			}
			selects := 0
			cached := cachedAnalyticsProvider(fetch, true, time.Now)
			wire := 0
			c := gh.New(gh.Options{RateLimitReserve: analyticsCoreReserve, TokenProvider: func(ctx context.Context) (string, error) { selects++; return cached(ctx) }, HTTPClient: &http.Client{Transport: orgCredentialTransport(func(*http.Request) (*http.Response, error) { wire++; t.Fatal("unexpected request"); return nil, nil })}}).OrgExpansionClient()
			ctx, cancel := context.WithTimeout(gh.WithOrgCodeGrant(gh.WithOrgID(t.Context(), 42), func(context.Context, gh.OrgRepository) error { return nil }), 400*time.Millisecond)
			defer cancel()
			h, e := c.OrgCodeHead(ctx, pollPeer)
			if h != (gh.OrgCodeHead{}) || e != want || ctx.Err() != context.DeadlineExceeded || selects != 1 || wire != 0 {
				t.Fatalf("err=%v want=%v selections=%d requests=%d", e, want, selects, wire)
			}
		})
	}
}
