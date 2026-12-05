package cli

import (
	"context"
	"encoding/json"
	"path/filepath"
	"strconv"
	"testing"
	"time"

	gh "github.com/openclaw/gitcrawl/internal/github"
	"github.com/openclaw/gitcrawl/internal/store"
)

func TestOrgHistoryMixResumesBothGroups(t *testing.T) {
	ctx := t.Context()
	path := filepath.Join(t.TempDir(), "mix.db")
	s, err := store.Open(ctx, path)
	if err != nil {
		t.Fatal(err)
	}
	defer func() { s.Close() }()
	var rows []gh.OrgRepository
	const key = "org_watch_last_id_v1:fixture"
	for n := int64(1); n <= 20; n++ {
		r := gh.OrgRepository{ID: n, NodeID: "N" + strconv.FormatInt(n, 10), FullName: "fixture/r" + strconv.FormatInt(n, 10)}
		rows = append(rows, r)
		st := orgSliceState{Repo: r, Generation: "fixture"}
		if n <= 12 {
			st.Through = "2026-12-01T00:00:00Z"
		}
		raw, _ := json.Marshal(st)
		if e := s.SetAnalyticsState(ctx, orgSliceKey(r), string(raw)); e != nil {
			t.Fatal(e)
		}
	}
	var last int64
	want := []int64{13, 14, 15, 1, 16, 17, 18, 2, 19, 20, 13, 3, 14, 15, 16, 4}
	for index, id := range want {
		if index == 8 {
			if err := s.Close(); err != nil {
				t.Fatal(err)
			}
			s, err = store.Open(ctx, path)
			if err != nil {
				t.Fatal(err)
			}
		}
		m, err := planOrgHistoryMix(ctx, s, key, rows, last)
		if err != nil || m == nil {
			t.Fatal(err)
		}
		if got := m.order[0].ID; got != id {
			t.Fatalf("after %d: got %d want %d", last, got, id)
		}
		if err := m.mark(ctx, s, key, id); err != nil {
			t.Fatal(err)
		}
		raw, _ := s.AnalyticsState(ctx, key)
		if raw != strconv.FormatInt(id, 10) {
			t.Fatal("old cursor diverged", raw)
		}
		last = id
	}
	m, _ := planOrgHistoryMix(ctx, s, key, rows, last)
	before, _ := s.AnalyticsState(ctx, key+":mix_v1")
	cancel, stop := context.WithCancel(ctx)
	stop()
	if err := m.mark(cancel, s, key, 19); err == nil {
		t.Fatal("canceled cursor advanced")
	}
	after, _ := s.AnalyticsState(ctx, key+":mix_v1")
	if before != after {
		t.Fatal("partial mark")
	}
	if _, err := s.DB().Exec("delete from analytics_collection_state where name=? or name=?", key, key+":mix_v1"); err != nil {
		t.Fatal(err)
	}
	// A single poll still uses exactly the old rotation with no extra batch hint.
	calls := 0
	stats, err := (orgPace{start: time.Now()}).turns(ctx, s, key, rows, func(ctx context.Context, r gh.OrgRepository) error {
		calls++
		hint, _ := ctx.Value(orgHistoryBatchKey{}).(*orgHistoryAttempt)
		if r.ID != int64(calls) || hint == nil || hint.wide {
			t.Fatal("single-poll changed", r.ID, calls)
		}
		return nil
	})
	if err != nil || calls != orgSlicesPerPoll || stats.backlogTurns != 0 || stats.widerTurns != 0 {
		t.Fatal(stats, calls, err)
	}
}

func TestOrgWideReservationChecksActualDeadline(t *testing.T) {
	for _, tc := range []struct {
		name      string
		remaining time.Duration
		want      int
	}{{"funded window", 20 * time.Second, 8}, {"shorter grant", 5 * time.Second, 4}, {"expired", time.Millisecond, 0}} {
		t.Run(tc.name, func(t *testing.T) {
			s := sliceArchive(t, filepath.Join(t.TempDir(), "reserve.db"))
			defer s.Close()
			now := time.Now().UTC()
			p := orgNewSlice(sliceRepo, now.Format(time.RFC3339Nano))
			p.Lanes[0].Pending = []int{1, 2, 3, 4, 5, 6, 7, 8}
			ctx, stop := context.WithTimeout(context.WithValue(t.Context(), orgHistoryBatchKey{}, &orgHistoryAttempt{wide: true}), tc.remaining)
			defer stop()
			_, numbers, err := p.reserve(ctx, s, 0, 0, 0, now)
			if tc.want == 0 {
				if err == nil {
					t.Fatal("expired reservation committed")
				}
				return
			}
			if err != nil || len(numbers) != tc.want {
				t.Fatal(numbers, err)
			}
		})
	}
}
func TestOrgStoppedWindowSkipsMixClassification(t *testing.T) {
	ctx := t.Context()
	s, err := store.Open(ctx, filepath.Join(t.TempDir(), "due.db"))
	if err != nil {
		t.Fatal(err)
	}
	defer s.Close()
	var rows []gh.OrgRepository
	for n := 1; n <= 20; n++ {
		rows = append(rows, gh.OrgRepository{ID: int64(n)})
	}
	// Place a deliberately malformed optional cursor behind the stop. A current
	// producer with primary work already due must not reach classification.
	for i, r := range rows {
		p := orgSliceState{Repo: r}
		if i%2 != 0 {
			p.Through = "t"
		}
		b, _ := json.Marshal(p)
		if err := s.SetAnalyticsState(ctx, orgSliceKey(r), string(b)); err != nil {
			t.Fatal(err)
		}
	}
	if err := s.SetAnalyticsState(ctx, "k:mix_v1", "malformed"); err != nil {
		t.Fatal(err)
	}
	p := orgPace{start: time.Now(), due: time.Now()}
	stats, err := p.turns(ctx, s, "k", rows, func(context.Context, gh.OrgRepository) error { t.Fatal("unexpected dispatch"); return nil })
	if err != nil || stats.stop != "primary_due" {
		t.Fatal(stats, err)
	}
}
