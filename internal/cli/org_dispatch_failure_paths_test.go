//go:build darwin || linux

package cli

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"reflect"
	"strings"
	"testing"
	"time"

	"github.com/openclaw/gitcrawl/internal/config"
	gh "github.com/openclaw/gitcrawl/internal/github"
	"github.com/openclaw/gitcrawl/internal/store"
)

const dispatchPublic = "org_watch_public_v1:example"
const dispatchBindings = "org_watch_bindings_v1:example"

func dispatchArchive(t *testing.T) *store.Store {
	t.Helper()
	s := sliceArchive(t, filepath.Join(t.TempDir(), "archive.db"))
	t.Cleanup(func() {
		if err := s.Close(); err != nil {
			t.Error(err)
		}
	})
	return s
}

func dispatchWatch(t *testing.T, s *store.Store) *orgWatch {
	t.Helper()
	w := &orgWatch{org: "example", orgID: 123}
	prepareTestGrantFence(t, w, s)
	return w
}

func dispatchGrant(at time.Time) orgPublicSnapshot {
	return orgPublicSnapshot{Complete: true, Observed: at.UTC().Format(time.RFC3339Nano), Expires: at.Add(orgFreshness).UTC().Format(time.RFC3339Nano), Repositories: []orgGrant{{binding(sliceRepo), "public", "installation"}}}
}

func dispatchState(t *testing.T, s *store.Store, key string) string {
	t.Helper()
	v, err := s.AnalyticsState(t.Context(), key)
	if err != nil {
		t.Fatal(err)
	}
	return v
}

func dispatchPut(t *testing.T, s *store.Store, key, value string) {
	t.Helper()
	if err := s.SetAnalyticsState(t.Context(), key, value); err != nil {
		t.Fatal(err)
	}
}

func assertDispatchDenied(t *testing.T, w *orgWatch, previous string) {
	t.Helper()
	if w.actorGeneration() != "" || w.allowActor(sliceRepo.NodeID, sliceRepo.FullName) {
		t.Fatal("read side retained a positive grant")
	}
	if err := w.actorCommit(t.Context(), previous, func(context.Context) error { t.Fatal("stale actor admitted"); return nil }); err == nil {
		t.Fatal("actor commit was not rejected")
	}
}

// A failed bootstrap must roll back the pin, not just the final snapshot. Refuse
// to advance foreign, corrupt, missing or exhausted generation counters.
func TestOrgDispatchInvalidPrior(t *testing.T) {
	for _, tc := range []struct{ name, raw, want string }{
		{"corrupt-json", "{", "prior organization grant authority"},
		{"foreign-schema", `{"schema":"wrong","org_id":"123","generation":"1"}`, "prior organization grant authority"},
		{"foreign-org", `{"schema":"gitcrawl.org-public-grants.v1","org_id":"321","generation":"1"}`, "prior organization grant authority"},
	} {
		t.Run(tc.name, func(t *testing.T) { t.Parallel(); checkInvalidDispatchPrior(t, tc.raw, tc.want) })
	}
	for _, g := range []string{"", "broken", "0", "-1", "9223372036854775807", "9223372036854775808"} {
		t.Run("generation="+g, func(t *testing.T) {
			t.Parallel()
			checkInvalidDispatchPrior(t, fmt.Sprintf(`{"schema":"gitcrawl.org-public-grants.v1","org_id":"123","generation":%q}`, g), "prior organization generation")
		})
	}
}

func checkInvalidDispatchPrior(t *testing.T, raw, want string) {
	t.Helper()
	s := dispatchArchive(t)
	w := dispatchWatch(t, s)
	dispatchPut(t, s, dispatchPublic, raw)
	if err := w.publishAuthority(t.Context(), s, dispatchGrant(time.Now()), `[]`); err == nil || !strings.Contains(err.Error(), want) {
		t.Fatalf("expected %q; got %v", want, err)
	}
	if dispatchState(t, s, dispatchPublic) != raw || dispatchState(t, s, orgDispatchPinKey) != "" || dispatchState(t, s, dispatchBindings) != "" || w.pinEstablished {
		t.Fatal("failed publication changed authority")
	}
	assertDispatchDenied(t, w, "1")
}

func TestOrgDispatchEnrollmentRejectsInvalidPins(t *testing.T) {
	s := dispatchArchive(t)
	id, err := orgArchiveIdentity(s.Path())
	if err != nil {
		t.Fatal(err)
	}
	pin := orgAuthorityPin{orgFencePin{orgFenceContract, "1", "2"}, id}
	for _, tc := range []struct {
		name  string
		alter func(*orgAuthorityPin)
	}{
		{"malformed", nil}, {"wrong-archive", func(p *orgAuthorityPin) { p.ArchiveIdentity = "elsewhere" }}, {"old-contract", func(p *orgAuthorityPin) { p.Contract = "old" }}, {"missing-device", func(p *orgAuthorityPin) { p.Dev = "" }}, {"missing-inode", func(p *orgAuthorityPin) { p.Ino = "" }},
	} {
		t.Run(tc.name, func(t *testing.T) {
			v := pin
			raw := "{"
			if tc.alter != nil {
				tc.alter(&v)
				b, e := json.Marshal(v)
				if e != nil {
					t.Fatal(e)
				}
				raw = string(b)
			}
			dispatchPut(t, s, orgDispatchPinKey, raw)
			w := orgWatch{}
			if e := w.prepareReleaseFence(t.Context(), s); e == nil || !strings.Contains(e.Error(), "invalid archive dispatch fence pin") {
				t.Fatal("bad stored pin accepted", e)
			}
			if _, e := os.Stat(s.Path() + orgFenceSuffix); !errors.Is(e, os.ErrNotExist) {
				t.Fatal("created lock for rejected enrollment", e)
			}
			if got := dispatchState(t, s, orgDispatchPinKey); got != raw {
				t.Fatal("rewrote malformed pin", got)
			}
		})
	}
	canceled, cancel := context.WithCancel(t.Context())
	cancel()
	if e := new(orgWatch).prepareReleaseFence(canceled, s); !errors.Is(e, context.Canceled) {
		t.Fatal("canceled enrollment", e)
	}
}

// Re-read the enrollment inside the write transaction, not from the writer's
// memory. Even a previously granted repository must stop admitting actors.
func TestOrgDispatchChangedEnrollment(t *testing.T) {
	for _, kind := range []string{"missing-pin", "changed-pin", "changed-archive-identity"} {
		t.Run(kind, func(t *testing.T) {
			t.Parallel()
			s := dispatchArchive(t)
			w := dispatchWatch(t, s)
			v := dispatchGrant(time.Now())
			if e := w.storeSnapshot(t.Context(), s, v); e != nil {
				t.Fatal(e)
			}
			before := dispatchState(t, s, dispatchPublic)
			p := dispatchState(t, s, orgDispatchPinKey)
			want := "fence changed during publication"
			switch kind {
			case "missing-pin":
				if _, e := s.DB().Exec(`DELETE FROM analytics_collection_state WHERE name=?`, orgDispatchPinKey); e != nil {
					t.Fatal(e)
				}
				p = ""
			case "changed-pin":
				p = "corrupt"
				dispatchPut(t, s, orgDispatchPinKey, p)
			default:
				w.archiveIdentity = "different enrolled archive"
				want = "archive identity changed before grant commit"
			}
			if e := w.publishAuthority(t.Context(), s, v, `[]`); e == nil || !strings.Contains(e.Error(), want) {
				t.Fatal(e)
			}
			if dispatchState(t, s, dispatchPublic) != before || dispatchState(t, s, dispatchBindings) != "" || dispatchState(t, s, orgDispatchPinKey) != p {
				t.Fatal("changed enrollment overwritten")
			}
			assertDispatchDenied(t, w, "1")
		})
	}
}

func TestOrgDispatchStorageRollback(t *testing.T) {
	for _, key := range []string{orgDispatchPinKey, dispatchBindings, dispatchPublic} {
		t.Run(key, func(t *testing.T) {
			t.Parallel()
			s := dispatchArchive(t)
			w := dispatchWatch(t, s)
			q := fmt.Sprintf(`CREATE TRIGGER reject BEFORE INSERT ON analytics_collection_state WHEN NEW.name='%s' BEGIN SELECT RAISE(ABORT,'fixture refused write'); END`, key)
			if _, e := s.DB().Exec(q); e != nil {
				t.Fatal(e)
			}
			if e := w.publishAuthority(t.Context(), s, dispatchGrant(time.Now()), `[]`); e == nil || !strings.Contains(e.Error(), "fixture refused write") {
				t.Fatal(e)
			}
			for _, k := range []string{orgDispatchPinKey, dispatchBindings, dispatchPublic} {
				if v := dispatchState(t, s, k); v != "" {
					t.Fatalf("leaked %s = %s", k, v)
				}
			}
			if w.pinEstablished {
				t.Fatal("uncommitted enrollment became current")
			}
			assertDispatchDenied(t, w, "1")
		})
	}
}

func TestOrgDispatchReplayAndRenewal(t *testing.T) {
	t.Parallel()
	ctx := t.Context()
	s := dispatchArchive(t)
	w := dispatchWatch(t, s)
	at := time.Now()
	v := dispatchGrant(at)
	if e := w.storeSnapshot(ctx, s, v); e != nil {
		t.Fatal(e)
	}
	before := dispatchState(t, s, dispatchPublic)
	if e := w.storeSnapshot(ctx, s, v); e != nil || dispatchState(t, s, dispatchPublic) != before {
		t.Fatal("exact replay mutated authority", e)
	}
	// An extended lease cannot bypass the fence. A canceled renewal poisons
	// cached admission without extending the last durable grant.
	canceled, cancel := context.WithCancel(ctx)
	cancel()
	renewal := dispatchGrant(time.Now())
	if e := w.storeSnapshot(canceled, s, renewal); !errors.Is(e, context.Canceled) || dispatchState(t, s, dispatchPublic) != before {
		t.Fatal("canceled renewal", e)
	}
	assertDispatchDenied(t, w, "1")
	if e := w.storeSnapshot(ctx, s, renewal); e != nil || w.actorGeneration() != "2" || !w.allowActor(sliceRepo.NodeID, sliceRepo.FullName) {
		t.Fatal("renewal did not recover authority", e)
	}
	// Even an exact no-op must revalidate the fence and invalidate actor reads.
	lock := s.Path() + orgFenceSuffix
	if e := os.Rename(lock, lock+".enrolled"); e != nil {
		t.Fatal(e)
	}
	if e := os.WriteFile(lock, nil, 0600); e != nil {
		t.Fatal(e)
	}
	before = dispatchState(t, s, dispatchPublic)
	if e := w.storeSnapshot(ctx, s, renewal); e == nil || dispatchState(t, s, dispatchPublic) != before {
		t.Fatal("replay trusted replacement lock", e)
	}
	assertDispatchDenied(t, w, "2")
}

func TestOrgDispatchExpiredDiscovery(t *testing.T) {
	for _, kind := range []string{"invalid-observed", "invalid-expiry", "future-observation", "expired", "oversize-lease"} {
		t.Run(kind, func(t *testing.T) {
			t.Parallel()
			s := dispatchArchive(t)
			w := dispatchWatch(t, s)
			now := time.Now()
			v := dispatchGrant(now)
			switch kind {
			case "invalid-observed":
				v.Observed = "?"
			case "invalid-expiry":
				v.Expires = "?"
			case "future-observation":
				v = dispatchGrant(now.Add(time.Hour))
			case "expired":
				v = dispatchGrant(now.Add(-orgFreshness))
			case "oversize-lease":
				v.Expires = now.Add(orgFreshness + time.Second).UTC().Format(time.RFC3339Nano)
			}
			if e := w.storeSnapshot(t.Context(), s, v); e == nil || !strings.Contains(e.Error(), "inventory expired") {
				t.Fatal("invalid lease not rejected", e)
			}
			var denied orgPublicSnapshot
			if e := json.Unmarshal([]byte(dispatchState(t, s, dispatchPublic)), &denied); e != nil {
				t.Fatal(e)
			}
			if denied.Complete || denied.Generation != "1" || denied.Expires != denied.Observed || len(denied.Repositories) != 0 || !reflect.DeepEqual(w.current, denied) {
				t.Fatalf("expired discovery left authority: %+v", denied)
			}
			assertDispatchDenied(t, w, "1")
		})
	}
}

func TestOrgDispatchDenialRestart(t *testing.T) {
	t.Parallel()
	ctx := t.Context()
	s := dispatchArchive(t)
	w := dispatchWatch(t, s)
	stamp := time.Now().UTC()
	denied := orgPublicSnapshot{Observed: stamp.Format(time.RFC3339Nano), Expires: stamp.Format(time.RFC3339Nano), Repositories: []orgGrant{}}
	if e := w.storeSnapshot(ctx, s, denied); e != nil {
		t.Fatal(e)
	}
	before := dispatchState(t, s, dispatchPublic)
	denied.Observed = stamp.Add(time.Second).Format(time.RFC3339Nano)
	denied.Expires = denied.Observed
	if e := w.storeSnapshot(ctx, s, denied); e != nil || dispatchState(t, s, dispatchPublic) != before {
		t.Fatal("redundant denial advanced generation", e)
	}
	if e := w.fence.Close(); e != nil {
		t.Fatal(e)
	}
	fresh := dispatchWatch(t, s)
	assertDispatchDenied(t, fresh, "1")
	if !fresh.pinEstablished || fresh.fence.Pin() != w.fence.Pin() {
		t.Fatal("did not reuse enrolled fence")
	}
	if e := fresh.storeSnapshot(ctx, s, dispatchGrant(time.Now())); e != nil || fresh.actorGeneration() != "2" || !fresh.allowActor(sliceRepo.NodeID, sliceRepo.FullName) {
		t.Fatal("fresh positive census did not recover", e)
	}
	if e := fresh.actorCommit(ctx, "1", func(context.Context) error { t.Fatal("replayed pre-restart generation"); return nil }); e == nil {
		t.Fatal("stale generation accepted")
	}
}

// Simulate suspended or regressed clocks within one transaction, without
// replacing a package clock or changing the timer for other tests.
func TestOrgDispatchCommitClockFailure(t *testing.T) {
	s := dispatchArchive(t)
	sentinel := errors.New("elapsed clock unavailable")
	for _, kind := range []string{"missing-budget", "clock-error", "regression", "deadline", "cancellation"} {
		t.Run(kind, func(t *testing.T) {
			ctx, cancel := context.WithCancel(t.Context())
			defer cancel()
			n := 10 * time.Second
			var clockErr error
			bound := ctx
			if kind != "missing-budget" {
				bound = withOrgCommitBudget(ctx, n, time.Second, func() (time.Duration, error) { return n, clockErr })
			}
			entered := false
			e := withOrgAuthorityTx(bound, s, func(tx *store.Store) error {
				entered = true
				if e := tx.SetAnalyticsState(ctx, "clock-test", "grant"); e != nil {
					return e
				}
				switch kind {
				case "clock-error":
					clockErr = sentinel
				case "regression":
					n--
				case "deadline":
					n += time.Second
				case "cancellation":
					cancel()
				}
				return nil
			})
			if e == nil || entered != (kind != "missing-budget") {
				t.Fatal("wrong authorization", entered, e)
			}
			switch kind {
			case "missing-budget":
				if !strings.Contains(e.Error(), "missing organization commit deadline") {
					t.Fatal(e)
				}
			case "regression":
				if !strings.Contains(e.Error(), "clock regressed") {
					t.Fatal(e)
				}
			case "deadline":
				if !errors.Is(e, context.DeadlineExceeded) {
					t.Fatal(e)
				}
			case "clock-error":
				if !errors.Is(e, sentinel) {
					t.Fatal(e)
				}
			case "cancellation":
				if !errors.Is(e, context.Canceled) {
					t.Fatal(e)
				}
			}
			if got := dispatchState(t, s, "clock-test"); got != "" {
				t.Fatalf("committed after %s: %q", kind, got)
			}
		})
	}
}

// A quota rejection with partial data can only publish a denial. A new
// process must honor the persisted cooldown without even invoking discovery.
func TestOrgDispatchGrantsOnlyCooldownReplay(t *testing.T) {
	// Honor a private test TMPDIR unless it is inside a portable checkout.
	if _, portable, err := portableStoreRoot(t.Context(), filepath.Join(os.TempDir(), "archive.db")); err != nil {
		t.Fatal(err)
	} else if portable {
		t.Setenv("TMPDIR", "")
	}
	ctx := t.Context()
	s := dispatchArchive(t)
	cfg := config.Config{DBPath: s.Path()}
	app := New()
	app.format = FormatJSON
	var out bytes.Buffer
	app.Stdout = &out
	if _, e := s.UpsertRepository(ctx, store.Repository{Owner: "example", Name: "project", FullName: sliceRepo.FullName, GitHubRepoID: "10", RawJSON: `{"node_id":"R10"}`}); e != nil {
		t.Fatal(e)
	}
	key := "org_watch_census_not_before_v1:example"
	until := time.Now().UTC().Add(time.Hour)
	reason := &gh.RateLimitReserveError{RateLimit: gh.RateLimitSnapshot{ResetAt: until}}
	calls := 0
	census := func(context.Context, config.Config, *orgWatch) ([]gh.OrgRepository, map[int64]bool, error) {
		calls++
		return []gh.OrgRepository{sliceRepo}, nil, reason
	}
	for i, want := range []string{"quota", "organization census rate-limit wait", "cannot parse"} {
		if i == 2 {
			dispatchPut(t, s, key, "unparseable")
		}
		w := &orgWatch{org: "example", orgID: 123, primary: sliceRepo.FullName}
		err := app.runOrgGrantsOnly(ctx, cfg, w, census)
		if i == 0 {
			if !errors.Is(err, reason) || dispatchState(t, s, key) != until.Format(time.RFC3339Nano) {
				t.Fatal("lost quota receipt", err)
			}
		} else if err == nil || !strings.Contains(err.Error(), want) {
			t.Fatal("unexpected refusal", err)
		}
		var v orgPublicSnapshot
		if e := json.Unmarshal([]byte(dispatchState(t, s, dispatchPublic)), &v); e != nil {
			t.Fatal(e)
		}
		if v.Generation != fmt.Sprint(i+1) || v.Complete || len(v.Repositories) != 0 || v.Observed != v.Expires || calls != 1 || out.Len() != 0 {
			t.Fatalf("denial %d: snapshot=%+v calls=%d stdout=%s", i, v, calls, &out)
		}
	}
}

// Verify identity before even bootstrapping the lock. Readers whose backing
// archive disappeared or whose qualification callback fails cannot publish.
func TestOrgDispatchQualificationLosesIdentity(t *testing.T) {
	ctx := t.Context()
	s := dispatchArchive(t)
	w := &orgWatch{org: "example", primary: sliceRepo.FullName}
	if _, e := s.UpsertRepository(ctx, store.Repository{Owner: "example", Name: "project", FullName: sliceRepo.FullName, GitHubRepoID: "10", RawJSON: `{"node_id":"R10"}`}); e != nil {
		t.Fatal(e)
	}
	changed := errors.New("archive was moved")
	if e := w.prepareOrgGrantFence(ctx, s.Path(), func() error { return changed }); !errors.Is(e, changed) {
		t.Fatal(e)
	}
	if _, e := os.Stat(s.Path() + orgFenceSuffix); !errors.Is(e, os.ErrNotExist) {
		t.Fatal("pre-qualification created fence", e)
	}
	if e := w.storeSnapshot(ctx, s, dispatchGrant(time.Now())); e == nil || !strings.Contains(e.Error(), "requires archive dispatch fence") {
		t.Fatal("unqualified writer admitted", e)
	}
	if dispatchState(t, s, dispatchPublic) != "" {
		t.Fatal("unqualified writer published")
	}
}

// An existing writer still holds valid descriptors after the parent or lock
// name changes. Validation must inspect the namespace the *reader* will open.
func TestOrgDispatchReaderPathRevalidation(t *testing.T) {
	for _, kind := range []string{"directory-replaced", "dir-became-writable", "lock-disappeared", "archive-disappeared", "unsafe-directory-alias"} {
		t.Run(kind, func(t *testing.T) {
			root := t.TempDir()
			dir := filepath.Join(root, "source")
			if err := os.Mkdir(dir, 0700); err != nil {
				t.Fatal(err)
			}
			archive := filepath.Join(dir, "archive.db")
			if err := os.WriteFile(archive, nil, 0600); err != nil {
				t.Fatal(err)
			}
			f := testFence(t, archive)
			var err error
			switch kind {
			case "directory-replaced":
				if err = os.Rename(dir, dir+".old"); err == nil {
					err = os.Mkdir(dir, 0700)
				}
			case "dir-became-writable":
				err = os.Chmod(dir, 0777)
			case "lock-disappeared":
				err = os.Rename(archive+orgFenceSuffix, archive+".retired-lock")
			case "archive-disappeared":
				err = os.Rename(archive, archive+".retired")
			case "unsafe-directory-alias":
				if err = os.Rename(dir, dir+".old"); err == nil {
					err = os.Symlink("./source.old", dir)
				}
			}
			if err != nil {
				t.Fatal(err)
			}
			if err = f.Validate(); err == nil {
				t.Fatal("stale reader path still valid")
			}
			if _, e := os.Stat(archive + orgFenceSuffix); kind == "lock-disappeared" && !errors.Is(e, os.ErrNotExist) {
				t.Fatal("revalidation recreated lock", e)
			}
		})
	}
}
