package store

import (
	"path/filepath"
	"slices"
	"testing"
)

func TestFiniteExclusionPageMaintainsOrderDuplicatesAndEmpty(t *testing.T) {
	s, e := Open(t.Context(), filepath.Join(t.TempDir(), "scope.db"))
	if e != nil {
		t.Fatal(e)
	}
	defer s.Close()
	if _, e = s.DB().Exec(`insert into thread_exclusions(repository,number,kind,original_thread_id,github_id,excluded_at,reason,plan_id)values('fixture/repo',8,'issue',0,'8','now','owner_requested','held')`); e != nil {
		t.Fatal(e)
	}
	nums := []int{19, 8, 4, 4, 8, -3, 0}
	kept, e := s.FilterExcludedNumbers(t.Context(), "FiXtUrE/RePo", nums)
	if e != nil || !slices.Equal(kept, []int{19, 4, 4, -3, 0}) {
		t.Fatal(kept, e)
	}
	empty, e := s.FilterExcludedNumbers(t.Context(), "fixture/repo", nil)
	if e != nil || empty == nil || len(empty) > 0 {
		t.Fatal(empty, e)
	}
}
