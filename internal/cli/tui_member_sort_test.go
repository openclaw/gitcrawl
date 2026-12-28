package cli

import (
	"fmt"
	"slices"
	"testing"

	"github.com/openclaw/gitcrawl/internal/store"
)

func TestTUIMemberSortPreservesTiesAndSelection(t *testing.T) {
	m := clusterBrowserModel{}
	m.detail.Members = []store.ClusterMemberDetail{
		{Thread: store.Thread{ID: 1, Number: 20, Kind: "issue", State: "open", Title: "Bravo", UpdatedAtGitHub: "2026-01-02T00:00:00Z"}},
		{Thread: store.Thread{ID: 2, Number: 10, Kind: "pull_request", State: "open", Title: "alpha", UpdatedAtGitHub: "2026-01-02T01:00:00+01:00"}},
		{Thread: store.Thread{ID: 3, Number: 30, Kind: "wiki", State: "open", Title: "ALPHA", UpdatedAtGitHub: "invalid"}},
		{Thread: store.Thread{ID: 4, Number: 40, Kind: "discussion", State: "open", Title: "Delta"}},
		{Thread: store.Thread{ID: 5, Number: 1, Kind: "issue", State: "closed", Title: "Closed"}},
	}
	m.memberRows = []memberRow{{selectable: true, member: m.detail.Members[2]}}
	m.memberIndex = 0
	for _, tt := range []struct {
		mode tuiMemberSort
		want []string
	}{
		{memberSortRecent, []string{"1", "2", "3", "4"}},
		{memberSortOldest, []string{"3", "4", "1", "2"}},
		{memberSortTitle, []string{"2", "3", "1", "4"}},
		{memberSortNumber, []string{"2", "1", "3", "4"}},
		{memberSortState, []string{"2", "1", "3", "4"}},
		{memberSortKind, []string{"ISSUES (1)", "1", "PULL REQUESTS (1)", "2", "OTHER (2)", "4", "3"}},
	} {
		m.memberSort = tt.mode
		m.sortMembers()
		var got []string
		for _, row := range m.memberRows {
			if row.selectable {
				got = append(got, fmt.Sprint(row.member.Thread.ID))
			} else {
				got = append(got, row.label)
			}
		}
		if !slices.Equal(got, tt.want) {
			t.Fatalf("%s rows = %q, want %q", tt.mode, got, tt.want)
		}
		if selected, ok := m.selectedMember(); !ok || selected.Thread.ID != 3 {
			t.Fatalf("%s selection = %d, ok = %v", tt.mode, selected.Thread.ID, ok)
		}
	}
	m.showClosed = true
	m.memberSort = memberSortState
	m.sortMembers()
	if len(m.memberRows) != 5 || m.memberRows[4].member.Thread.ID != 5 {
		t.Fatal("closed issue should follow every open member despite its lower number")
	}
	m.memberIndex = 4
	m.showClosed = false
	m.memberSort = memberSortKind
	m.sortMembers()
	if selected, ok := m.selectedMember(); !ok || selected.Thread.ID != 1 {
		t.Fatal("hiding the selected issue should select the first member after the header")
	}
	for i, member := range m.detail.Members {
		if member.Thread.ID != int64(i+1) {
			t.Fatalf("source member %d moved", i)
		}
	}
}

func BenchmarkTUIMemberSort(b *testing.B) {
	for _, mode := range []tuiMemberSort{memberSortKind, memberSortRecent, memberSortTitle} {
		for _, n := range []int{1, 20, 200} {
			b.Run(fmt.Sprintf("%s/%d", mode, n), func(b *testing.B) {
				m := clusterBrowserModel{memberSort: mode}
				m.detail.Members = make([]store.ClusterMemberDetail, n)
				for i := range m.detail.Members {
					j := i * 7919 % n
					kind := "issue"
					if i%3 == 0 {
						kind = "pull_request"
					}
					m.detail.Members[i].Thread = store.Thread{
						ID: int64(i + 1), Number: j + 1, Kind: kind, State: "open",
						Title:           fmt.Sprintf("Change %04d", j),
						UpdatedAtGitHub: fmt.Sprintf("2026-01-01T12:%02d:%02dZ", j/60, j%60),
					}
				}
				b.ReportAllocs()
				for b.Loop() {
					m.sortMembers()
				}
			})
		}
	}
}
