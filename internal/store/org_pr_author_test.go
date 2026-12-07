package store

import (
	"encoding/json"
	"fmt"
	"strings"
	"testing"
	"time"
)

func TestPRAuthorWitnessesUseGrantedParentAndJournal(t *testing.T) {
	s := splitMirrorFixture(t)
	ctx := t.Context()
	if _, err := s.EnableChangeContract(ctx, ChangeContractEnableOptions{Version: 4}); err != nil {
		t.Fatal(err)
	}
	exec := func(q string, args ...any) {
		t.Helper()
		if _, err := s.DB().ExecContext(ctx, q, args...); err != nil {
			t.Fatal(err)
		}
	}
	run := func() {
		t.Helper()
		if _, err := s.AdvancePRAuthorWitnesses(ctx, "openclaw", 252820863); err != nil {
			t.Fatal(err)
		}
	}
	get := func(key string) string {
		t.Helper()
		v, err := s.AnalyticsState(ctx, key)
		if err != nil {
			t.Fatal(err)
		}
		return v
	}
	const key = "org_pr_author_identity_v1:100:1"
	now := time.Now().UTC().Truncate(time.Second)
	obs := now.Format(time.RFC3339Nano)
	exp := now.Add(5 * time.Minute).Format(time.RFC3339Nano)
	grant := fmt.Sprintf(`{"schema":"gitcrawl.org-public-grants.v1","org_id":"252820863","org_login":"openclaw","complete":true,"generation":"3","observed_at":%q,"expires_at":%q,"repositories":[{"github_repo_id":"100","node_id":"R_repo","full_name":"openclaw/repo","visibility":"public","membership":"public_org"}]}`, obs, exp)
	raw := `{"id":"PR_test","__typename":"PullRequest","author":{"id":"U_kgDOEmxAmg","__typename":"User","login":"roboclaw-bot"}}`
	exec(`update repositories set owner='openclaw',full_name='openclaw/repo',raw_json='{"id":100,"node_id":"R_repo","full_name":"openclaw/repo","name":"repo","owner":{"id":252820863,"login":"openclaw","type":"Organization"},"private":false,"visibility":"public"}' where id=1;update threads set author_login='roboclaw-bot',author_type='User',raw_json='{"node_id":"PR_test","user":{"login":"roboclaw-bot"}}' where id=1`)
	if err := s.SetAnalyticsState(ctx, "org_watch_public_v1:openclaw", grant); err != nil {
		t.Fatal(err)
	}
	run()
	if get(key) != "" {
		t.Fatal("invented missing identity")
	}
	put := func() {
		exec(`insert or replace into actor_identity_evidence(node_id,actor_node_id,login,actor_type,observed_at,raw_json)values('PR_test','U_kgDOEmxAmg','roboclaw-bot','User','2020-12-01T01:02:03Z',?)`, raw)
	}
	put()
	exec(`create temporary trigger reject_pr_author_change before insert on change_contract_log when new.row_key='org_pr_author_identity_v1:100:1' begin select raise(abort,'private fixture interruption');end`)
	if _, err := s.AdvancePRAuthorWitnesses(ctx, "openclaw", 252820863); err == nil || get(key) != "" {
		t.Fatal("journal rejection left a partial witness")
	}
	exec(`drop trigger reject_pr_author_change`)
	run()
	var w prAuthorWitness
	if err := json.Unmarshal([]byte(get(key)), &w); err != nil || w != (prAuthorWitness{"100", "1", "PR_test", "U_kgDOEmxAmg", "roboclaw-bot", "User", "2020-12-01T01:02:03Z"}) {
		t.Fatalf("incorrect parent witness: %+v %v", w, err)
	}
	witnessVersion := func() int64 {
		var n int64
		if err := s.DB().QueryRow(`select coalesce(max(seq),0) from change_contract_log where table_id=50 and row_key=?`, key).Scan(&n); err != nil {
			t.Fatal(err)
		}
		return n
	}
	seq := witnessVersion()
	if seq <= 0 {
		t.Fatal("witness did not enter the normal source journal")
	}
	run()
	if witnessVersion() != seq {
		t.Fatal("unchanged identity was republished")
	}
	exec(`delete from analytics_collection_state where name='org_watch_public_v1:openclaw'`)
	run()
	if get(key) != "" {
		t.Fatal("deleted grant left a public witness")
	}
	for _, g := range []string{strings.Replace(grant, "public_org", "private", 1), strings.Replace(grant, "R_repo", "R_another", 1), strings.Replace(grant, exp, "2001-01-01T00:00:00Z", 1), strings.Replace(grant, "252820863", "999999", 1), strings.Replace(grant, exp, now.Add(time.Hour).Format(time.RFC3339Nano), 1)} {
		if err := s.SetAnalyticsState(ctx, "org_watch_public_v1:openclaw", g); err != nil {
			t.Fatal(err)
		}
		run()
		if get(key) != "" {
			t.Fatal("withdrawn repository exposed")
		}
	}
	if err := s.SetAnalyticsState(ctx, "org_watch_public_v1:openclaw", grant); err != nil {
		t.Fatal(err)
	}
	run()
	if get(key) == "" {
		t.Fatal("readmitted parent missing")
	}
	exec(`update actor_identity_evidence set raw_json=replace(raw_json,'PR_test','PR_other')`)
	run()
	if get(key) != "" {
		t.Fatal("identity from another PR accepted")
	}
	put()
	run()
	exec(`update threads set raw_json='{"node_id":"PR_test","user":{"node_id":"other"}}' where id=1`)
	run()
	if get(key) != "" || get(prAuthorTrack+"1") != "" {
		t.Fatal("supplement overrode direct native identity")
	}
	exec(`update threads set raw_json='{"node_id":"PR_test"}' where id=1`)
	run()
	if get(key) == "" {
		t.Fatal("changed parent was not consumed from journal")
	}
	exec(`delete from threads where id=1`)
	run()
	if get(key) != "" || get(prAuthorTrack+"1") != "" {
		t.Fatal("deleted parent retained")
	}
}
