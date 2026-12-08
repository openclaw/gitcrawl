package store

import (
	"encoding/json"
	"fmt"
	"strings"
	"testing"
	"time"
)

func TestOrgCoverageWitnessPublishesEffectiveClockAndRevokes(t *testing.T) {
	ctx := t.Context()
	s := splitMirrorFixture(t)
	if _, err := s.EnableChangeContract(ctx, ChangeContractEnableOptions{Version: 4}); err != nil {
		t.Fatal(err)
	}
	exec := func(query string, args ...any) {
		t.Helper()
		if _, err := s.DB().ExecContext(ctx, query, args...); err != nil {
			t.Fatal(err)
		}
	}
	const key = "org_repo_coverage_v1:100"
	read := func() string {
		t.Helper()
		raw, err := s.AnalyticsState(ctx, key)
		if err != nil {
			t.Fatal(err)
		}
		return raw
	}
	publish := func(gen string) error {
		live := ""
		if gen != "" {
			var err error
			live, err = s.AnalyticsState(ctx, "org_watch_public_v1:openclaw")
			if err != nil {
				return err
			}
			if gen != "3" {
				live = strings.Replace(live, `"generation":"3"`, `"generation":"`+gen+`"`, 1)
			}
		}
		_, _, err := s.AdvanceOrgCoverageWitnesses(ctx, "openclaw", 252820863, live, "", 16)
		return err
	}
	run := func(gen string) {
		t.Helper()
		if err := publish(gen); err != nil {
			t.Fatal(err)
		}
	}
	now := time.Now().UTC().Truncate(time.Second)
	date := func(d time.Duration) string { return now.Add(d).Format(time.RFC3339Nano) }
	baseThrough, baseAt := date(-3*time.Hour), date(-2*time.Hour)
	through, observed := date(-2*time.Minute), date(-time.Minute)
	const meta = `{"id":100,"node_id":"R_repo","full_name":"openclaw/repo","name":"repo","owner":{"id":252820863,"login":"openclaw","type":"Organization"},"private":false,"visibility":"public"}`
	grant := fmt.Sprintf(`{"schema":"gitcrawl.org-public-grants.v1","org_id":"252820863","org_login":"openclaw","complete":true,"generation":"3","observed_at":%q,"expires_at":%q,"repositories":[{"github_repo_id":"100","node_id":"R_repo","full_name":"openclaw/repo","visibility":"public","membership":"public_org"}]}`, date(-30*time.Second), date(4*time.Minute))
	exec(`update repositories set owner='openclaw',full_name='openclaw/repo',raw_json=? where id=1`, meta)
	exec(`insert into analytics_coverage(repository,through,issues,pull_requests,complete,observed_at)values('openclaw/repo',?,2,3,1,?)`, baseThrough, baseAt)
	if err := s.SetAnalyticsState(ctx, "org_watch_public_v1:openclaw", grant); err != nil {
		t.Fatal(err)
	}
	run("3")
	check := func(th, at string, complete bool) {
		t.Helper()
		var got repoCoverageWitness
		err := json.Unmarshal([]byte(read()), &got)
		want := repoCoverageWitness{"100", "R_repo", "1", "openclaw/repo", th, at, baseAt, baseThrough, complete}
		if err != nil || got != want {
			t.Fatalf("witness %+v, want %+v: %v", got, want, err)
		}
	}
	check(baseThrough, baseAt, true)
	exec(`insert into analytics_coverage_checks(repository,coverage,observed_at,through)values('openclaw/repo','analytics_coverage',?,?)`, observed, through)
	run("3")
	check(through, observed, true)
	ops := func() string {
		t.Helper()
		var ops string
		if err := s.DB().QueryRow(`select group_concat(op,',') from (select op from change_contract_log where table_id=50 and row_key=? order by seq)`, key).Scan(&ops); err != nil {
			t.Fatal(err)
		}
		return ops
	}
	run("3")
	if ops() != "1,2" {
		t.Fatal("unstable or missing ordinary journal ops", ops())
	}
	exec(`update analytics_coverage set complete=0 where repository='openclaw/repo'`)
	run("3")
	check(through, observed, false)
	run("")
	if read() != "" || ops() != "1,2,2,3" {
		t.Fatal("withdrawal failed", ops())
	}
	run("3")
	check(through, observed, false)
	exec(`update repositories set raw_json=? where id=1`, strings.Replace(meta, `"private":false`, `"private":true`, 1))
	run("3")
	if read() != "" {
		t.Fatal("private repo retained witness")
	}
	exec(`update repositories set raw_json=? where id=1`, meta)
	run("99")
	if read() != "" {
		t.Fatal("mismatched live generation published")
	}
	run("3")
	check(through, observed, false)
	// A failed witness event cannot advance the serving row without its journal entry.
	before := read()
	exec(`update analytics_coverage_checks set through=? where repository='openclaw/repo'`, date(-90*time.Second))
	exec(`create temporary trigger reject_coverage before insert on change_contract_log when new.row_key='org_repo_coverage_v1:100' begin select raise(abort,'fixture');end`)
	if err := publish("3"); err == nil || read() != before {
		t.Fatal("journal failure did not roll back")
	}
	exec(`drop trigger reject_coverage`)
	run("3")
	check(date(-90*time.Second), observed, false)
	// A missing provider node on both sides must never qualify merely by equality.
	blank := strings.Replace(grant, "R_repo", "", 1)
	exec(`update repositories set raw_json=json_remove(raw_json,'$.node_id') where id=1`)
	if err := s.SetAnalyticsState(ctx, "org_watch_public_v1:openclaw", blank); err != nil {
		t.Fatal(err)
	}
	run("3")
	if read() != "" {
		t.Fatal("missing node binding published")
	}
	exec(`update repositories set raw_json=? where id=1`, meta)
	if err := s.SetAnalyticsState(ctx, "org_watch_public_v1:openclaw", grant); err != nil {
		t.Fatal(err)
	}
	run("3")
	check(date(-90*time.Second), observed, false)
	// One-row pages must progress across an invalid base and an independent
	// older withdrawn key even when the live grant changes between visits.
	exec(`update analytics_coverage set complete='broken' where repository='openclaw/repo'`)
	if err := s.SetAnalyticsState(ctx, repoCoveragePrefix+"999", "old"); err != nil {
		t.Fatal(err)
	}
	next, more, err := s.AdvanceOrgCoverageWitnesses(ctx, "openclaw", 252820863, grant, "", 1)
	if err != nil || !more || next != key || read() != "" {
		t.Fatal("invalid base blocked bounded withdrawal", next, more, err)
	}
	_, more, err = s.AdvanceOrgCoverageWitnesses(ctx, "openclaw", 252820863, grant, next, 1)
	stale, e := s.AnalyticsState(ctx, repoCoveragePrefix+"999")
	if err != nil || e != nil || more || stale != "" {
		t.Fatal("withdrawal did not resume", err, e)
	}
	exec(`update analytics_coverage set complete=0 where repository='openclaw/repo'`)
	run("3")
	check(date(-90*time.Second), observed, false)
	// Equal epochs/generation do not bless a different repository list.
	changed := strings.Replace(grant, "R_repo", "R_other", 1)
	_, _, err = s.AdvanceOrgCoverageWitnesses(ctx, "openclaw", 252820863, changed, "", 16)
	if err != nil || read() != "" {
		t.Fatal("mismatched live member bound", err)
	}
	run("3")
	exec(`delete from analytics_coverage where repository='openclaw/repo'`)
	run("3")
	if read() != "" {
		t.Fatal("deleted base retained witness")
	}
}
