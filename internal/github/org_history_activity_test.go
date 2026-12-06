package github

import (
	"testing"
	"time"
)

func TestOrgHistoryActivityChargesOverlapAndSampledIdleSeparately(t *testing.T) {
	start := time.Unix(123456, 0)
	m := &OrgHistoryActivity{start: start, last: start, values: map[string]time.Duration{}, counts: map[string]int64{}}
	m.sampled = true
	m.ready = true
	m.eligible = true
	m.funded = true
	m.phase = "awaiting_poll"
	m.stop = "poll_allowance"
	m.advance(start.Add(time.Second))
	m.provider, m.content, m.active = 2, 1, 2
	m.peerWire = map[int64]int{1: 1, 2: 1}
	m.peerContent = map[int64]int{1: 1}
	m.advance(start.Add(3 * time.Second))
	m.apply = 1
	m.advance(start.Add(4 * time.Second))
	m.provider, m.content = 0, 0
	m.peerWire = nil
	m.peerContent = nil
	m.advance(start.Add(6 * time.Second))
	m.apply, m.active = 0, 0
	m.eligible = false
	m.reason = "outside_primary_safe_window"
	m.advance(start.Add(7 * time.Second))
	if m.values["cross_repository_provider_overlap"] != 3*time.Second || m.values["multiple_provider_waits"] != 3*time.Second || m.values["wall"] != 7*time.Second || m.values["provider"] != 3*time.Second || m.values["content_provider"] != 3*time.Second || m.values["native_apply_or_ack"] != 3*time.Second || m.values["provider_and_native_write"] != time.Second || m.values["externally_clear_pending_no_provider_or_write"] != time.Second || m.values["externally_clear_idle_after_poll_allowance"] != time.Second || m.values["pending_no_provider_outside_primary_safe_window"] != time.Second {
		t.Fatal(m.values)
	}
}
