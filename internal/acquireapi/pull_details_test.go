package acquireapi

import "testing"

func TestPullDetailCheckpointRequiresEnoughPagesForCounts(t *testing.T) {
	v := pullDetailVersion{FileCount: 100, CommitCount: 2}
	cp := pullDetailCheckpoint{ID: "fixture", Position: 3, Family: "complete", FileCount: 100, CommitCount: 2}
	if validPullDetailCheckpoint(cp, cp.ID, v, 1) {
		t.Fatal("accepted a seal before enough pages to hold the reported counts")
	}
	cp.Position = 103
	if !validPullDetailCheckpoint(cp, cp.ID, v, 1) {
		t.Fatal("rejected a seal after enough pages")
	}
}
