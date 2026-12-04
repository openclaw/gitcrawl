//go:build darwin || linux

package cli

import (
	"bytes"
	"context"
	"crypto/sha1"
	"encoding/base64"
	"encoding/hex"
	"encoding/json"
	"fmt"
	"io"
	"maps"
	"net/http"
	"slices"
	"strings"
	"testing"
	"time"

	gh "github.com/openclaw/gitcrawl/internal/github"
	"github.com/openclaw/gitcrawl/internal/store"
)

// Only the transport and clock-driven refresh eligibility are simulated. Use the
// actual owner grant, selected slot, quota clients, SQLite cache and archive.
type ownerCodeFixture struct {
	*dispatchPollFixture
	app      *App
	trees    map[string][]map[string]any
	blobs    map[string]string
	calls    map[string]int
	serial   int
	head     gh.OrgCodeHead
	token    string
	hook     func(string)
	throttle string
}

func newOwnerCode(t *testing.T, seedPeer bool) *ownerCodeFixture {
	t.Helper()
	f := &ownerCodeFixture{dispatchPollFixture: newDispatchPoll(t, 0), app: New(), trees: map[string][]map[string]any{}, blobs: map[string]string{}, calls: map[string]int{}, token: "ghs_fixture"}
	f.app.Stderr = &f.log
	f.c = gh.New(gh.Options{RateLimitReserve: analyticsCoreReserve, TokenProvider: func(context.Context) (string, error) { return f.token, nil }, HTTPClient: &http.Client{Transport: f}})
	f.w.codeRoot = t.TempDir()
	if seedPeer {
		raw, _ := json.Marshal(ownerCodeMeta(pollPeer))
		if _, err := f.s.UpsertRepository(t.Context(), store.Repository{Owner: "example", Name: "peer", FullName: pollPeer.FullName, GitHubRepoID: "22", RawJSON: string(raw)}); err != nil {
			t.Fatal(err)
		}
	}
	return f
}
func ownerCodeMeta(r gh.OrgRepository) map[string]any {
	return map[string]any{"id": r.ID, "node_id": r.NodeID, "full_name": r.FullName, "private": false, "visibility": "public", "owner": map[string]any{"id": 42, "login": "example", "type": "Organization"}}
}
func ownerCodeOID(kind string, b []byte) string {
	h := sha1.New()
	fmt.Fprintf(h, "%s %d\x00", kind, len(b))
	h.Write(b)
	return hex.EncodeToString(h.Sum(nil))
}
func (f *ownerCodeFixture) revision(branch, commit string, files map[string]string) gh.OrgCodeHead {
	var tree bytes.Buffer
	entries := []map[string]any{}
	for _, name := range slices.Sorted(maps.Keys(files)) {
		v := files[name]
		sha := ownerCodeOID("blob", []byte(v))
		f.blobs[sha] = v
		oid, _ := hex.DecodeString(sha)
		fmt.Fprintf(&tree, "100644 %s\x00", name)
		tree.Write(oid)
		entries = append(entries, map[string]any{"mode": "100644", "type": "blob", "sha": sha, "size": len(v), "path": name})
	}
	sha := ownerCodeOID("tree", tree.Bytes())
	f.trees[sha] = entries
	return gh.OrgCodeHead{Branch: branch, Commit: strings.Repeat(commit, 40), Tree: sha}
}
func (f *ownerCodeFixture) RoundTrip(req *http.Request) (*http.Response, error) {
	f.t.Helper()
	if req.URL.Host != "api.github.com" || req.URL.Scheme != "https" || req.Header.Get("Authorization") != "Bearer "+f.token {
		return nil, fmt.Errorf("unexpected fixture transport authority")
	}
	f.serial++
	var body any
	var key string
	if req.URL.Path == "/graphql" {
		raw, err := io.ReadAll(req.Body)
		if err != nil {
			return nil, err
		}
		req.Body = io.NopCloser(bytes.NewReader(raw))
		var q struct {
			Query     string
			Variables map[string]any
		}
		if err = json.Unmarshal(raw, &q); err != nil {
			return nil, err
		}
		if strings.Contains(q.Query, "defaultBranchRef") {
			r := pollPeer
			h := f.head
			if q.Variables["id"] == sliceRepo.NodeID {
				r = sliceRepo
				h = gh.OrgCodeHead{Empty: true}
			} else if q.Variables["id"] != pollPeer.NodeID {
				return nil, fmt.Errorf("unexpected default head binding")
			}
			key = "head:" + r.FullName
			f.record(key)
			if r == pollPeer {
				h = f.head
			} // hook may move the ref during revalidation
			root := map[string]any{"__typename": "Repository", "id": r.NodeID, "databaseId": r.ID, "nameWithOwner": r.FullName, "isPrivate": false, "visibility": "PUBLIC", "owner": map[string]any{"__typename": "Organization", "login": "example", "databaseId": 42}, "isEmpty": h.Empty, "defaultBranchRef": nil}
			if !h.Empty {
				root["defaultBranchRef"] = map[string]any{"name": h.Branch, "prefix": "refs/heads/", "target": map[string]any{"__typename": "Commit", "oid": h.Commit, "tree": map[string]any{"oid": h.Tree}}}
			}
			body = map[string]any{"data": map[string]any{"repository": root, "rateLimit": map[string]any{"cost": 1, "limit": 20000, "remaining": 19000, "resetAt": "2099-01-01T00:00:00Z"}}}
		}
	} else if req.URL.Path == "/repositories/22" {
		key = "confirm:peer"
		f.record(key)
		body = ownerCodeMeta(pollPeer)
	} else if suffix, ok := strings.CutPrefix(req.URL.Path, "/repositories/22/git/"); ok {
		kind, sha, _ := strings.Cut(suffix, "/")
		key = kind + ":" + sha
		f.record(key)
		obj := map[string]any{"url": "https://api.github.com/repos/example/peer/git/" + suffix, "sha": sha}
		switch kind {
		case "trees":
			v, ok := f.trees[sha]
			if !ok {
				return nil, fmt.Errorf("unknown fixture tree")
			}
			obj["truncated"], obj["tree"] = false, v
		case "blobs":
			v, ok := f.blobs[sha]
			if !ok {
				return nil, fmt.Errorf("unknown fixture blob")
			}
			obj["content"], obj["size"], obj["encoding"] = base64.StdEncoding.EncodeToString([]byte(v)), len(v), "base64"
		default:
			return nil, fmt.Errorf("unknown fixture operation")
		}
		body = obj
	}
	var resp *http.Response
	if body == nil {
		var err error
		resp, err = f.dispatchPollFixture.RoundTrip(req)
		if err != nil {
			return nil, err
		}
	} else {
		b, err := json.Marshal(body)
		if err != nil {
			return nil, err
		}
		resp = &http.Response{Request: req, StatusCode: 200, Header: http.Header{}, Body: io.NopCloser(bytes.NewReader(b))}
	}
	resp.Header.Set("Date", time.Now().UTC().Format(http.TimeFormat))
	resp.Header.Set("X-GitHub-Request-Id", fmt.Sprintf("A:B:C:D:%X", f.serial))
	if key != "" && key == f.throttle {
		resp.Header.Set("Retry-After", "600")
	}
	return resp, nil
}
func (f *ownerCodeFixture) record(key string) {
	f.t.Helper()
	if len(f.w.expansionSlot) != 1 {
		f.t.Fatalf("code operation %s outside the selected expansion slot", key)
	}
	f.calls[key]++
	if f.hook != nil {
		f.hook(key)
	}
}
func (f *ownerCodeFixture) pollBefore(due time.Time) error {
	f.log.Reset()
	return f.app.orgPollBefore(f.t.Context(), f.s, f.c, f.w, "example", "project", due)
}
func (f *ownerCodeFixture) step() (string, error) {
	ctx := gh.WithOrgID(f.t.Context(), 42)
	if f.w.expansion == nil {
		f.w.expansion = f.c.OrgExpansionClient()
	}
	var status string
	err := f.w.runSelected(ctx, ctx, f.s, pollPeer, func(bound context.Context) error {
		var e error
		status, e = f.app.orgCodeStep(bound, f.s, f.w, pollPeer)
		return e
	})
	return status, err
}
func (f *ownerCodeFixture) progress() orgCodeProgress {
	f.t.Helper()
	var p orgCodeProgress
	if err := json.Unmarshal([]byte(f.state("org_code_progress_v1:22")), &p); err != nil {
		f.t.Fatal(err)
	}
	return p
}
func (f *ownerCodeFixture) due() {
	f.t.Helper()
	p := f.progress()
	p.NextCheck = time.Now().Add(-time.Second)
	v, err := json.Marshal(p)
	if err != nil {
		f.t.Fatal(err)
	}
	dispatchPut(f.t, f.s, "org_code_progress_v1:22", string(v))
}
