package github

import (
	"testing"
	"time"
)

func TestPrimaryAndCompetingOwnerDurationsDoNotBecomePeerCredit(t *testing.T) {
	t0 := time.Unix(100, 0)
	a := &OrgHistoryActivity{start: t0, last: t0, sampled: true, ready: true, reason: "outside_primary_safe_window", phase: "primary_collection", primaryHTTP: 1, values: map[string]time.Duration{}, counts: map[string]int64{}}
	a.advance(t0.Add(time.Second))
	a.primaryHTTP = 0
	a.ownerForTest()
	a.advance(t0.Add(3 * time.Second))
	if a.values["primary_provider"] != time.Second || a.values["provider"] != 0 || a.values["closed_with_pending_and_primary_http"] != time.Second || a.values["other_owner_actors"] != 2*time.Second || a.values["externally_clear_idle_slot_free_verified_headroom"] != 0 {
		t.Fatal(a.values)
	}
}
func (a *OrgHistoryActivity) ownerForTest() { a.eligible = true; a.other = true; a.holder = "actors" }
