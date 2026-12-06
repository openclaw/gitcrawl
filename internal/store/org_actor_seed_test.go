package store

import (
	"context"
	"encoding/json"
	"errors"
	"path/filepath"
	"testing"
	"time"
)

func TestOrgActorSeedReconcilesChangedAndRepairedSourcesAndRecoversDiscontinuities(t *testing.T) {
	s := splitMirrorFixture(t)
	ctx := t.Context()
	if _, err := s.EnableChangeContract(ctx, ChangeContractEnableOptions{Version: ChangeContractVersionHistory}); err != nil {
		t.Fatal(err)
	}
	exec := func(q string) {
		t.Helper()
		if _, err := s.DB().ExecContext(ctx, q); err != nil {
			t.Fatal(err)
		}
	}
	seed := func(want string) {
		t.Helper()
		mode, err := s.SeedOrgWatchActors(ctx, true)
		if err != nil || mode != want {
			t.Fatalf("expected %s, got %s: %v", want, mode, err)
		}
	}
	has := func(id string) bool {
		t.Helper()
		var v bool
		if e := s.DB().QueryRowContext(ctx, "select exists(select 1 from analytics_pending_nodes where kind='profile' and node_id=?)", id).Scan(&v); e != nil {
			t.Fatal(e)
		}
		return v
	}
	exec(`update threads set raw_json='{"user":{"node_id":"actor-first"}}' where id=1`)
	seed("full")
	if !has("actor-first") {
		t.Fatal("initial historical profile missing")
	}
	seed("journal")
	exec(`update threads set raw_json='{"user":{"node_id":"actor-edited"}}' where id=1;
	insert into comments(id,thread_id,github_id,comment_type,body,raw_json) values(8,1,'80','issue_comment','body','{"user":{"node_id":"actor-comment"}}');
	insert into actor_identity_evidence(node_id,actor_node_id,observed_at,raw_json)values('repair','actor-repair','now','{}');`)
	exec(`insert into comments(id,thread_id,github_id,comment_type,body,raw_json) values(9,1,'81','issue_comment','body','{"node_id":"actorless-parent","user":null}')`)
	seed("journal")
	var parent bool
	if e := s.DB().QueryRowContext(ctx, "select exists(select 1 from analytics_pending_nodes where kind='identity' and node_id='actorless-parent')").Scan(&parent); e != nil || !parent {
		t.Fatal("missing current actorless parent", e)
	}
	for _, id := range []string{"actor-first", "actor-edited", "actor-comment", "actor-repair"} {
		if !has(id) {
			t.Fatal(id)
		}
	}
	exec(`update actor_identity_evidence set actor_node_id='actor-corrected' where node_id='repair';update comments set raw_json='{"user":{"node_id":"actor-new-comment"}}' where id=8`)
	seed("journal")
	if !has("actor-corrected") || !has("actor-new-comment") {
		t.Fatal("corrected source was missed")
	}
	// Replace an old, unjournaled queue row with a different node at the
	// exact same rowid. Counts and maximum rowid both still match.
	exec(`update analytics_pending_nodes set node_id='direct-replacement' where kind='profile' and node_id='actor-edited'`)
	seed("full")
	if !has("actor-edited") {
		t.Fatal("unchanged source did not repair lost queue member")
	}
	seed("journal")
	// A hole inside an otherwise present sequence requires full recovery.
	exec(`update threads set raw_json='{"user":{"node_id":"actor-gap"}}' where id=1;delete from change_contract_log where seq=(select max(seq)from change_contract_log)`)
	seed("full")
	if !has("actor-gap") {
		t.Fatal("journal-gap recovery skipped source")
	}
	seed("journal")
	exec(`insert into thread_exclusions(repository,number,kind,original_thread_id,github_id,excluded_at,reason,plan_id) values('fixture/repo',234,'issue',0,'unused','now','owner_requested','fixture'); insert into thread_excluded_nodes(node_id,repository,number)values('unrelated-node','fixture/repo',234)`)
	seed("full")
	if _, err := s.BumpChangeContractGeneration(ctx, "actor-seed-test", time.Now()); err != nil {
		t.Fatal(err)
	}
	seed("full")
	seed("journal")
	exec(`create table actor_seed_cookie_fixture(x)`)
	seed("full")
	if mode, e := s.SeedOrgWatchActors(ctx, false); e != nil || mode != "full" {
		t.Fatal("new seed mode did not establish its own coverage", mode, e)
	}
	if mode, e := s.SeedOrgWatchActors(ctx, false); e != nil || mode != "journal" {
		t.Fatal("profile-only watch did not resume", mode, e)
	}
	seed("full")
	var cursor orgWatchActorSeed
	raw, _ := s.AnalyticsState(ctx, orgWatchActorSeedKey)
	if json.Unmarshal([]byte(raw), &cursor) != nil || cursor.QueueHash == "" {
		t.Fatal("missing recovery checkpoint")
	}
	cancelled, cancel := context.WithCancel(ctx)
	cancel()
	if _, err := s.SeedOrgWatchActors(cancelled, true); !errors.Is(err, context.Canceled) {
		t.Fatal("cancellation", err)
	}
	if after, _ := s.AnalyticsState(ctx, orgWatchActorSeedKey); after != raw {
		t.Fatal("interrupted seed changed checkpoint")
	}
}

func TestOrgActorSeedUnjournaledArchiveKeepsOrdinaryFullRecovery(t *testing.T) {
	s, err := Open(t.Context(), filepath.Join(t.TempDir(), "plain.db"))
	if err != nil {
		t.Fatal(err)
	}
	defer s.Close()
	for i := 0; i < 2; i++ {
		mode, err := s.SeedOrgWatchActors(t.Context(), true)
		if err != nil || mode != "full" {
			t.Fatal(mode, err)
		}
		value, err := s.AnalyticsState(t.Context(), orgWatchActorSeedKey)
		if err != nil || value != "" {
			t.Fatal(value, err)
		}
	}
}
