package cli

import (
	"context"
	"errors"
	"net/http"
	"path/filepath"
	"reflect"
	"testing"
	"time"

	gh "github.com/openclaw/gitcrawl/internal/github"
	"github.com/openclaw/gitcrawl/internal/store"
)

func abundantOrgPoints(time.Time) (int, int, bool) { return 9000, 9000, true }

func TestOrgPaceSimulatedUtilization(t *testing.T) {
	poll := time.Date(2026, 12, 1, 12, 0, 0, 0, time.UTC)
	// Ten seconds of flagship work, 5s per ready repository, one owner.
	p := orgPace{start: poll.Add(10 * time.Second), due: poll.Add(analyticsPollInterval)}
	for _, tc := range []struct {
		name      string
		core, gql int
		ok        bool
		want      int
	}{{"missing", 0, 0, false, 5}, {"floor", 9000, 0, true, 0}, {"limited_core", 64, 9000, true, 5}, {"ample_both", 9000, 9000, true, 18}} {
		t.Run(tc.name, func(t *testing.T) {
			p.headroom = func(time.Time) (int, int, bool) { return tc.core, tc.gql, tc.ok }
			now := p.start
			turns := 0
			for ; turns < 100; turns++ {
				d, stop := p.next(now, turns, false)
				if stop != "" {
					break
				}
				if d.After(p.due.Add(-orgPrimaryMargin)) || d.After(now.Add(orgSliceBudget)) {
					t.Fatal("overlong deadline", d)
				}
				now = now.Add(5 * time.Second)
				if now.After(d) {
					t.Fatal("test overspent its window")
				}
			}
			if turns != tc.want {
				t.Fatalf("got %d turns; expected %d", turns, tc.want)
			}
			t.Logf("%d turns, %v expansion, %v before flagship due", turns, now.Sub(p.start), p.due.Sub(now))
		})
	}
	// Stale headroom cannot entitle a previously admitted extra turn to another.
	p.headroom = func(time.Time) (int, int, bool) { return 0, 0, false }
	if _, stop := p.next(p.start.Add(26*time.Second), 1, false); stop != "window" {
		t.Fatal(stop)
	}
	p.headroom = abundantOrgPoints
	if _, stop := p.next(p.due.Add(-orgPrimaryMargin-3*time.Second), 0, false); stop != "primary_due" {
		t.Fatal(stop)
	}
}

func TestOrgPaceCheckpointedProductiveRotation(t *testing.T) {
	ctx := t.Context()
	s, e := store.Open(ctx, filepath.Join(t.TempDir(), "fixture.db"))
	if e != nil {
		t.Fatal(e)
	}
	defer s.Close()
	p := orgPace{start: time.Now(), due: time.Now().Add(analyticsPollInterval), headroom: abundantOrgPoints}
	rows := []gh.OrgRepository{{ID: 1}, {ID: 4}, {ID: 9}, {ID: 11}}
	visits := []int64{}
	poison := errors.New("isolated failure")
	n := 4
	stats, e := p.turns(ctx, s, "turn", rows, func(step context.Context, r gh.OrgRepository) error {
		visits = append(visits, r.ID)
		switch r.ID {
		case 4:
			return poison
		case 9:
			return nil
		case 11:
			if len(visits) > 4 {
				return nil
			}
		}
		state := orgNewSlice(r, "fixture")
		if r.ID == 1 {
			n--
			state.Lanes[0].Pending = make([]int, n)
		} else {
			state.Lanes[0].Pending = []int{1}
		}
		return state.save(step, s)
	})
	if !errors.Is(e, poison) || !reflect.DeepEqual(visits, []int64{1, 4, 9, 11, 1, 11, 1, 1}) || stats.turns != len(visits) {
		t.Fatal(stats, e, visits)
	}
	// Error and 429 do not form retry circuits; a restart begins at the durable successor.
	visits = nil
	limit := &gh.RequestError{Status: http.StatusTooManyRequests, Headers: http.Header{"Retry-After": {"120"}}}
	stats, e = p.turns(ctx, s, "turn", rows, func(_ context.Context, r gh.OrgRepository) error { visits = append(visits, r.ID); return limit })
	if !errors.Is(e, limit) || stats.stop != "cooldown" || !reflect.DeepEqual(visits, []int64{4}) {
		t.Fatal(stats, e, visits)
	}
}

func TestOrgPaceSinglePollLeavesSuccessorForNextWave(t *testing.T) {
	ctx := t.Context()
	s := sliceArchive(t, filepath.Join(t.TempDir(), "fixture.db"))
	defer s.Close()
	rows := []gh.OrgRepository{{ID: 1}, {ID: 4}, {ID: 9}}
	visits := []int64{}
	p := orgPace{start: time.Now().Add(-orgSliceBudget + orgMinTurnWindow + time.Second)}
	stats, err := p.turns(ctx, s, "turn", rows, func(step context.Context, r gh.OrgRepository) error {
		visits = append(visits, r.ID)
		d, _ := step.Deadline()
		time.Sleep(time.Until(d.Add(-orgHydrationStartWindow + 100*time.Millisecond)))
		return nil
	})
	if err != nil || stats.stop != "window" || stats.turns != 1 || !reflect.DeepEqual(visits, []int64{1}) {
		t.Fatalf("short tail consumed turns: %+v, %v, %v", stats, visits, err)
	}
	visits = nil
	err = orgTurns(ctx, s, "turn", rows, func(_ context.Context, r gh.OrgRepository) error {
		visits = append(visits, r.ID)
		return nil
	})
	if err != nil || !reflect.DeepEqual(visits, []int64{4, 9, 1}) {
		t.Fatalf("next wave did not start at deferred successor: %v, %v", visits, err)
	}
}

func TestOrgPaceBusyActorDoesNotHoldFlagship(t *testing.T) {
	ctx := t.Context()
	s, e := store.Open(ctx, filepath.Join(t.TempDir(), "fixture.db"))
	if e != nil {
		t.Fatal(e)
	}
	defer s.Close()
	w := new(orgWatch)
	entered, release := make(chan struct{}), make(chan struct{})
	done := make(chan error, 1)
	go func() { done <- w.dispatchExpansion(ctx, s, func() error { close(entered); <-release; return nil }) }()
	defer func() {
		close(release)
		if e := <-done; e != nil {
			t.Error(e)
		}
	}()
	select {
	case <-entered:
	case <-time.After(2 * time.Second):
		t.Fatal("actor not admitted")
	}
	step, cancel := context.WithTimeout(ctx, 20*time.Millisecond)
	defer cancel()
	historyDone := make(chan error, 1)
	go func() {
		historyDone <- w.dispatchExpansion(step, s, func() error { return errors.New("expired history sent") })
	}()
	select {
	case e := <-historyDone:
		if !errors.Is(e, context.DeadlineExceeded) {
			t.Fatal(e)
		}
	case <-time.After(time.Second):
		t.Fatal("history waiting behind an actor past its deadline")
	}
}
