//go:build darwin || linux

package cli

import (
	"context"
	"crypto/sha256"
	"encoding/json"
	"errors"
	"fmt"
	"maps"
	"slices"
	"strings"
	"testing"
	"time"

	gh "github.com/openclaw/gitcrawl/internal/github"
	"github.com/openclaw/gitcrawl/internal/store"
)

const ownerPeerReceipt = store.OrgCodeManifestPrefix + "22"

func (f *ownerCodeFixture) accepted(h gh.OrgCodeHead, files map[string]string, since time.Time) store.OrgCodeReceipt {
	f.t.Helper()
	var got store.OrgCodeReceipt
	if err := json.Unmarshal([]byte(f.state(ownerPeerReceipt)), &got); err != nil {
		f.t.Fatalf("absent/invalid accepted receipt: %v; log: %s", err, &f.log)
	}
	observed, e := time.Parse(time.RFC3339Nano, got.SourceTime)
	accepted, e2 := time.Parse(time.RFC3339Nano, got.AcceptedAt)
	status := "complete"
	if len(files) == 0 {
		status = "complete_empty"
	}
	if e != nil || e2 != nil || observed.Before(since) || accepted.Before(observed) || accepted.After(time.Now()) || got.FullName != pollPeer.FullName || got.GitHubRepoID != "22" || got.NodeID != pollPeer.NodeID || got.GrantGeneration == "" || got.Branch != h.Branch || got.Tree != h.Tree || got.Commit != h.Commit || got.Status != status || got.FilesIndexed != len(files) {
		f.t.Fatalf("incorrect authority, head, observation or completeness: %+v", got)
	}
	snap, err := f.s.LatestCodeSnapshot(f.t.Context(), got.RepoID)
	if err != nil || snap.ID != got.SnapshotID || snap.GitSHA != h.Commit || snap.WorktreeDirty || snap.FileCount != len(files) {
		f.t.Fatalf("snapshot %+v err=%v", snap, err)
	}
	rows, err := f.s.DB().QueryContext(f.t.Context(), `SELECT path,text_content,content_hash,byte_size,snapshot_id FROM code_documents WHERE repo_id=?`, got.RepoID)
	if err != nil {
		f.t.Fatal(err)
	}
	defer rows.Close()
	seen := map[string]string{}
	var total int64
	for rows.Next() {
		var path, text, sum string
		var n, id int64
		if err = rows.Scan(&path, &text, &sum, &n, &id); err != nil {
			f.t.Fatal(err)
		}
		if id != snap.ID || n != int64(len(text)) || sum != fmt.Sprintf("%x", sha256.Sum256([]byte(text))) {
			f.t.Fatalf("wrong bytes/digest/generation for %s", path)
		}
		if _, dup := seen[path]; dup {
			f.t.Fatalf("duplicate %s", path)
		}
		seen[path] = text
		total += n
	}
	if err := rows.Err(); err != nil {
		f.t.Fatal(err)
	}
	if !maps.Equal(files, seen) || total != got.BytesIndexed {
		f.t.Fatalf("members: %v, want %v (%d bytes, receipt %d)", seen, files, total, got.BytesIndexed)
	}
	return got
}
func (f *ownerCodeFixture) expectStep(want string) {
	f.t.Helper()
	status, err := f.step()
	if err != nil || status != want {
		f.t.Fatalf("step=%q err=%v, want %q", status, err, want)
	}
}
func TestOrgCodeOwnerOrdinaryPollAndIncremental(t *testing.T) {
	f := newOwnerCode(t, true)
	first := map[string]string{"before.go": "package renamed\n", "remove.md": "old\n"}
	f.head = f.revision("release/v1", "1", first)
	start := time.Now()
	if err := f.pollBefore(start.Add(time.Minute)); err != nil {
		t.Fatal(err)
	}
	before := f.accepted(f.head, first, start)
	log := f.log.String()
	primary, history, code := strings.Index(log, `"github_update_complete"`), strings.Index(log, `"org_watch_expansion_cycle"`), strings.Index(log, `"org_code_turn"`)
	if primary < 0 || history <= primary || code <= history || !slices.Equal(f.peerRequests, []string{"confirm", "discover", "confirm"}) || f.state("org_watch_last_id_v1:example") != "22" {
		t.Fatalf("primary/history wave did not finish before code: requests=%v %s", f.peerRequests, log)
	}
	prevCalls := maps.Clone(f.calls)
	f.expectStep("not_due")
	if !maps.Equal(f.calls, prevCalls) {
		t.Fatal("not-due code contacted provider")
	}
	f.due()
	f.expectStep("unchanged")
	prevCalls["head:"+pollPeer.FullName]++
	if !maps.Equal(f.calls, prevCalls) || f.accepted(f.head, first, start) != before {
		t.Fatal("unchanged revision refetched objects or rewrote the published receipt")
	}
	next := map[string]string{"after.go": first["before.go"], "added.md": "new\n"}
	f.head = f.revision("trunk", "2", next)
	start = time.Now()
	f.due()
	f.expectStep("accepted")
	after := f.accepted(f.head, next, start)
	if before.SnapshotID == after.SnapshotID || before.ManifestSHA256 == after.ManifestSHA256 || !ownerCodeAfterTime(after.SourceTime, before.SourceTime) {
		t.Fatalf("replacement generation not distinguishable: %+v", after)
	}
	for _, text := range []string{first["before.go"], first["remove.md"], next["added.md"]} {
		if n := f.calls["blobs:"+ownerCodeOID("blob", []byte(text))]; n != 1 {
			t.Fatalf("blob fetches=%d for %q; renamed content must be reused", n, text)
		}
	}
}
func ownerCodeAfterTime(a, b string) bool {
	t, _ := time.Parse(time.RFC3339Nano, a)
	u, _ := time.Parse(time.RFC3339Nano, b)
	return t.After(u)
}
func TestOrgCodeOwnerNoDispatch(t *testing.T) {
	for _, tc := range []struct {
		name    string
		enabled bool
		window  time.Duration
		history bool
	}{{"no deadline", true, 0, true}, {"inside primary margin", true, orgPrimaryMargin, false}, {"no explicit code flag", false, time.Minute, true}} {
		t.Run(tc.name, func(t *testing.T) {
			f := newOwnerCode(t, false)
			if !tc.enabled {
				f.w.codeRoot = ""
			}
			var due time.Time
			if tc.window > 0 {
				due = time.Now().Add(tc.window)
			}
			if err := f.pollBefore(due); err != nil {
				t.Fatal(err)
			}
			if len(f.calls) != 0 || f.state("org_code_last_id_v1:example") != "" || f.state(ownerPeerReceipt) != "" || strings.Contains(f.log.String(), `"org_code_turn"`) {
				t.Fatal("code dispatched despite admission gate", f.calls, &f.log)
			}
			if (f.state(orgSliceKey(pollPeer)) != "") != tc.history || !strings.Contains(f.log.String(), `"github_update_complete"`) {
				t.Fatal("ordinary history or primary cadence changed", &f.log)
			}
		})
	}
}
func TestOrgCodeOwnerRevalidatesAndKeepsPublishedRows(t *testing.T) {
	for _, event := range []string{"branch moved", "grant withdrawn", "credential switched", "provider cooldown"} {
		t.Run(event, func(t *testing.T) {
			f := newOwnerCode(t, true)
			old := map[string]string{"known.txt": "known\n"}
			oldHead := f.revision("main", "1", old)
			f.head = oldHead
			start := time.Now()
			f.expectStep("accepted")
			before := f.accepted(oldHead, old, start)
			f.due()
			candidate := map[string]string{"transient.txt": "not accepted\n"}
			f.head = f.revision("main", "2", candidate)
			later := f.revision("trunk", "3", map[string]string{"other.md": "later\n"})
			key := "blobs:" + ownerCodeOID("blob", []byte(candidate["transient.txt"]))
			f.hook = func(p string) {
				if p != key {
					return
				}
				switch event {
				case "branch moved":
					f.head = later
				case "grant withdrawn":
					if e := f.w.revoke(t.Context(), f.s, pollPeer); e != nil {
						t.Fatal(e)
					}
				case "credential switched":
					f.token = "ghs_other_fixture"
				case "provider cooldown":
					f.throttle = p
				}
			}
			status, err := f.step()
			if f.calls[key] != 1 {
				t.Fatalf("did not reach mid-step transition: %s %v", status, err)
			}
			switch event {
			case "branch moved":
				if err != nil || status != "staging" || f.progress().Head != later {
					t.Fatalf("moving ref not checkpointed: %q %v", status, err)
				}
			case "grant withdrawn", "credential switched":
				if status != "incomplete" || !errors.Is(err, gh.ErrOrgCodeGrant) {
					t.Fatalf("unguarded transition: %q %v", status, err)
				}
				if event == "grant withdrawn" && f.w.allowActor(pollPeer.NodeID, pollPeer.FullName) {
					t.Fatal("grant still present")
				}
			case "provider cooldown":
				if status != "incomplete" || !errors.Is(err, errOrgCooldown) {
					t.Fatalf("wrong throttle state: %q %v", status, err)
				}
				until, e := orgNotBefore(t.Context(), f.s, "org_watch_expansion_not_before_v1:example")
				if e != nil || !until.After(time.Now()) {
					t.Fatal("no shared cooldown", until, e)
				}
				calls := f.serial
				if e = f.pollBefore(time.Now().Add(time.Minute)); !errors.Is(e, errOrgCooldown) || !strings.Contains(f.log.String(), `"github_update_complete"`) || f.state(orgSliceKey(pollPeer)) != "" || f.calls[key] != 1 || calls >= f.serial {
					t.Fatalf("cooldown did not preserve primary and block expansion: %v %s", e, &f.log)
				}
			}
			if f.accepted(oldHead, old, start) != before {
				t.Fatal("failed candidate changed accepted rows")
			}
		})
	}
}

// Start without a preloaded REST repository record: a discovered peer with no
// issues or PRs still has code. Let ordinary history create its local binding.
func TestOrgCodeOwnerNewPeerWithoutIssues(t *testing.T) {
	f := newOwnerCode(t, false)
	files := map[string]string{"README.md": "source only\n"}
	f.head = f.revision("main", "4", files)
	start := time.Now()
	for n := 0; n < 4 && f.state(ownerPeerReceipt) == ""; n++ {
		if err := f.pollBefore(time.Now().Add(time.Minute)); err != nil {
			t.Fatal(err)
		}
	}
	f.accepted(f.head, files, start)
}

func TestOrgCodeOwnerSerialSlotAndBoundedResumption(t *testing.T) {
	f := newOwnerCode(t, true)
	ctx := gh.WithOrgID(t.Context(), 42)
	f.w.expansion = f.c.OrgExpansionClient()
	files := map[string]string{"a.txt": "a", "b.txt": "b", "c.txt": "c", "d.txt": "d", "e.txt": "e"}
	f.head = f.revision("release", "a", files)
	start := time.Now()
	run := func(ctx context.Context) {
		f.app.orgCodeIdle(ctx, f.s, f.w, []gh.OrgRepository{pollPeer}, time.Now().Add(time.Minute))
	}
	// Model an actor/history owner occupying the real shared slot. The code turn
	// must expire without even contacting the quota endpoint.
	if err := f.w.withExpansionSlot(ctx, func() error {
		short, cancel := context.WithTimeout(ctx, 100*time.Millisecond)
		defer cancel()
		run(short)
		return nil
	}); err != nil {
		t.Fatal(err)
	}
	if f.serial != 0 || f.state(ownerPeerReceipt) != "" {
		t.Fatal("code ran concurrently with existing expansion owner")
	}
	run(ctx)
	if f.progress().Status != "staging" || f.state(ownerPeerReceipt) != "" || sliceCount(t, f.s, `select count(*) from code_documents`) != 0 {
		t.Fatal("partial tree published before the request budget resumed")
	}
	run(ctx)
	f.accepted(f.head, files, start)
}

func TestOrgCodeOwnerUnbornIsNotEmptyTreeOrFailedHead(t *testing.T) {
	f := newOwnerCode(t, true)
	f.head = gh.OrgCodeHead{Empty: true}
	f.expectStep("empty_repository")
	var marker store.OrgCodeUnborn
	if err := json.Unmarshal([]byte(f.state(store.OrgCodeUnbornPrefix+"22")), &marker); err != nil || marker.Status != "unborn" || marker.FullName != pollPeer.FullName || f.state(ownerPeerReceipt) != "" || sliceCount(t, f.s, `select count(*) from code_snapshots`) != 0 {
		t.Fatalf("unborn observation fabricated a snapshot: %+v %v", marker, err)
	}
	f.due()
	f.head = gh.OrgCodeHead{}
	if status, err := f.step(); status != "head_unavailable" || err == nil || f.state(ownerPeerReceipt) != "" {
		t.Fatalf("invalid default head treated as content: %s %v", status, err)
	}
	start := time.Now()
	empty := map[string]string{}
	f.head = f.revision("main", "5", empty)
	f.expectStep("accepted")
	f.accepted(f.head, empty, start)
	if f.state(store.OrgCodeUnbornPrefix+"22") != "" {
		t.Fatal("new commit retained obsolete unborn marker")
	}
}
