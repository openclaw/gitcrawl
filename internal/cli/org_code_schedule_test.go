package cli

import (
	gh "github.com/openclaw/gitcrawl/internal/github"
	"testing"
	"time"
)

func TestOrgCodeSchedulePreservesPrimaryAndRotation(t *testing.T) {
	now := time.Now()
	for _, due := range []time.Time{{}, now, now.Add(orgPrimaryMargin + orgMinTurnWindow - time.Millisecond)} {
		if _, ok := orgCodeWindow(now, due); ok {
			t.Fatal("no code window", due)
		}
	}
	for _, delta := range []time.Duration{orgPrimaryMargin + orgMinTurnWindow, orgPrimaryMargin + 10*time.Second, 3 * time.Minute} {
		due := now.Add(delta)
		end, ok := orgCodeWindow(now, due)
		if !ok || end.After(due.Add(-orgPrimaryMargin)) || end.After(now.Add(orgCodeMaxIdle)) {
			t.Fatalf("unsafe code window %s %v", end, ok)
		}
	}
	in := []gh.OrgRepository{{ID: 30, NodeID: "c", FullName: "org/c"}, {ID: 10, NodeID: "a", FullName: "org/a"}, {ID: 20, NodeID: "b", FullName: "org/b"}}
	got, err := orgCodeOrder(in, 10)
	if err != nil || len(got) != 3 || got[0].ID != 20 || got[1].ID != 30 || got[2].ID != 10 || in[0].ID != 30 {
		t.Fatal(got, err)
	}
	got, err = orgCodeOrder(in, 31)
	if err != nil || got[0].ID != 10 {
		t.Fatal(got, err)
	}
	if _, err = orgCodeOrder(append(in, in[0]), 0); err == nil {
		t.Fatal("duplicate stable ID must fail closed")
	}
}
