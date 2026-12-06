package store

import (
	"encoding/json"
	"testing"
	"time"
)

func TestEnrolledClusterClockUsesGenuinelyLaterDiscovery(t *testing.T) {
	s, now, _ := availabilityFixture(t)
	ctx := t.Context()
	repo := "openclaw/openclaw"
	later := now.Add(-time.Millisecond).UTC().Format(time.RFC3339Nano)
	if e := s.RecordAnalyticsAttempt(ctx, AnalyticsAttempt{Repository: repo, Operation: "discover_issues", StartedAt: later, FinishedAt: later, Status: "success", Evidence: json.RawMessage(`{}`)}); e != nil {
		t.Fatal(e)
	}
	at, e := s.clusterRecordedClock(ctx, repo)
	if e != nil || at.Format(time.RFC3339Nano) != later {
		t.Fatal(at, later, e)
	}
	a, e := s.ReadClusterAvailability(ctx, repo, at)
	if e != nil || !a.Scope.ProviderComplete || a.Scope.SourceAsOf.ObservedAt == later {
		t.Fatal("could not classify the genuine collection tuple", a.Scope, e)
	}
	bad := now.UTC().Format(time.RFC3339Nano)
	if e = s.RecordAnalyticsAttempt(ctx, AnalyticsAttempt{Repository: repo, Operation: "discover_pullRequests", StartedAt: bad, FinishedAt: bad, Status: "failed", ErrorClass: "cancelled", Evidence: json.RawMessage(`{}`)}); e != nil {
		t.Fatal(e)
	}
	at, e = s.clusterRecordedClock(ctx, repo)
	if e != nil {
		t.Fatal(e)
	}
	if _, e = s.ReadClusterAvailability(ctx, repo, at); e == nil {
		t.Fatal("failed latest discovery became positive")
	}
	if e = s.SetAnalyticsState(ctx, "org_watch_slice_v1:42", `{"repository":{"ID":42,"NodeID":"R_FIXTURE","FullName":"openclaw/openclaw"},"through":"source-peer-checkpoint"}`); e != nil {
		t.Fatal(e)
	}
	at, e = s.clusterRecordedClock(ctx, repo)
	if e != nil || at.Format(time.RFC3339Nano) != a.Scope.SourceAsOf.ObservedAt {
		t.Fatal("peer source was restamped from an unrelated failing discovery", at, e)
	}

}
