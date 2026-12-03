package cli

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"net/http"
	"path/filepath"
	"slices"
	"testing"
	"time"

	gh "github.com/openclaw/gitcrawl/internal/github"
	"github.com/openclaw/gitcrawl/internal/store"
)

func productiveSliceState(t *testing.T, s *store.Store) orgSliceState {
	t.Helper()
	raw, err := s.AnalyticsState(t.Context(), orgSliceKey(sliceRepo))
	if err != nil {
		t.Fatal(err)
	}
	var state orgSliceState
	if err := json.Unmarshal([]byte(raw), &state); err != nil {
		t.Fatal(err)
	}
	return state
}

func TestOrgProductiveFirstTurn(t *testing.T) {
	path := filepath.Join(t.TempDir(), "archive.db")
	s := sliceArchive(t, path)
	f := &sliceFixture{t: t}
	err := New().orgSlice(t.Context(), s, f.client(), sliceRepo)
	s.Close()
	if err != nil {
		t.Fatal(err)
	}
	s = sliceArchive(t, path)
	defer s.Close()
	state := productiveSliceState(t, s)
	lane := state.Lanes[0]
	if f.confirmations != 3 || !slices.Equal(f.history, []int{1, 2, 3, 4}) || lane.Owed != 0 || lane.Members != 4 || lane.Cursor != "more" || !slices.Equal(lane.Pending, []int{5}) || state.Next != 1 || state.Through != "" {
		t.Fatalf("first turn: hydrated %v, checkpoint %+v", f.history, state)
	}
	if sliceCount(t, s, "SELECT count(*) FROM threads WHERE body='original'") != 4 || sliceCount(t, s, "SELECT count(*) FROM comments WHERE body='published'") != 4 || sliceCount(t, s, "SELECT count(*) FROM analytics_coverage") != 0 {
		t.Fatal("first turn did not persist native parents and children without certifying coverage")
	}
}

func TestOrgProductiveShortWindowResumesCheckpoint(t *testing.T) {
	path := filepath.Join(t.TempDir(), "archive.db")
	s := sliceArchive(t, path)
	f := &sliceFixture{t: t}
	a := New()
	ctx, cancel := context.WithTimeout(t.Context(), orgHydrationStartWindow/2)
	err := a.orgSlice(ctx, s, f.client(), sliceRepo)
	cancel()
	s.Close()
	if err != nil {
		t.Fatal(err)
	}
	s = sliceArchive(t, path)
	defer s.Close()
	lane := productiveSliceState(t, s).Lanes[0]
	if lane.Cursor != "more" || !slices.Equal(lane.Pending, []int{1, 2, 3, 4, 5}) || lane.Members != 0 || lane.Owed != 0 || len(f.history) != 0 || f.confirmations != 2 {
		t.Fatalf("short turn dispatched or lost the page: %+v, %v", lane, f.history)
	}
	if err := a.orgSlice(t.Context(), s, f.client(), sliceRepo); err != nil {
		t.Fatal(err)
	}
	f.reject = "discover" // Existing pending work must not repeat the discovery request.
	if err := a.orgSlice(t.Context(), s, f.client(), sliceRepo); err != nil {
		t.Fatal(err)
	}
	if !slices.Equal(f.history, []int{8, 1, 2, 3, 4}) || sliceCount(t, s, "SELECT count(*) FROM threads") != 5 {
		t.Fatalf("resume missed or repeated a parent: %v", f.history)
	}
}

// A resumed page has no fresh discovery proof. Make its pre-history identity
// check cross the start threshold without actually canceling the caller.
func TestOrgProductiveWindowShrinksDuringConfirmation(t *testing.T) {
	s := sliceArchive(t, filepath.Join(t.TempDir(), "archive.db"))
	defer s.Close()
	p := orgNewSlice(sliceRepo, time.Now().UTC().Format(time.RFC3339Nano))
	p.Lanes[0] = orgSliceLane{Cursor: "more", Pending: []int{1, 2, 3, 4, 5}, Total: 6}
	if err := p.save(t.Context(), s); err != nil {
		t.Fatal(err)
	}
	ctx, cancel := context.WithTimeout(t.Context(), orgHydrationStartWindow+time.Second)
	defer cancel()
	d, _ := ctx.Deadline()
	f := &sliceFixture{t: t}
	c := gh.New(gh.Options{TokenProvider: func(context.Context) (string, error) { return "ghs_fixture", nil }, HTTPClient: &http.Client{Transport: orgCredentialTransport(func(r *http.Request) (*http.Response, error) {
		if r.URL.Path == "/repos/example/project" {
			if !orgCanStartHydration(ctx) {
				t.Fatal("fixture did not enter confirmation with a usable window")
			}
			time.Sleep(time.Until(d.Add(-orgHydrationStartWindow + 100*time.Millisecond)))
		}
		return f.RoundTrip(r)
	})}})
	if err := New().orgSlice(ctx, s, c, sliceRepo); err != nil {
		t.Fatal(err)
	}
	state := productiveSliceState(t, s)
	lane := state.Lanes[0]
	if f.confirmations != 1 || len(f.history) != 0 || !slices.Equal(lane.Pending, p.Lanes[0].Pending) || lane.Owed != 0 || state.Next != p.Next || sliceCount(t, s, "SELECT count(*) FROM analytics_collection_state WHERE name LIKE 'org_watch_debt_v1:%'") != 0 {
		t.Fatalf("slow confirmation consumed pending work: %+v, history %v, confirmations %d", state, f.history, f.confirmations)
	}
}

func TestOrgProductiveBatchSkipsBackedOffParents(t *testing.T) {
	s := sliceArchive(t, filepath.Join(t.TempDir(), "archive.db"))
	defer s.Close()
	at := time.Now().UTC()
	p := orgNewSlice(sliceRepo, at.Format(time.RFC3339Nano))
	p.Lanes[0].Owed = 1
	if err := p.save(t.Context(), s); err != nil {
		t.Fatal(err)
	}
	key := orgDebtKey(sliceRepo, 0, 1)
	prior := fmt.Sprintf("%020d:3", at.Add(time.Hour).Unix())
	if err := s.SetAnalyticsState(t.Context(), key, prior); err != nil {
		t.Fatal(err)
	}
	f := &sliceFixture{t: t}
	if err := New().orgSliceAt(t.Context(), s, f.client(), sliceRepo, at); err != nil {
		t.Fatal(err)
	}
	lane := productiveSliceState(t, s).Lanes[0]
	if debt, err := s.AnalyticsState(t.Context(), key); err != nil || debt != prior || lane.Owed != 1 || lane.Members != 4 || len(lane.Pending) != 0 || !slices.Equal(f.history, []int{2, 3, 4, 5}) {
		t.Fatalf("prior debt=%q err=%v, lane=%+v, selection=%v", debt, err, lane, f.history)
	}
}

// Observe the committed selection at the actual history transport boundary,
// then interrupt before any native rows can be produced.
func TestOrgProductiveInterruptedDispatch(t *testing.T) {
	path := filepath.Join(t.TempDir(), "archive.db")
	s := sliceArchive(t, path)
	f := &sliceFixture{t: t}
	ctx, cancel := context.WithCancel(t.Context())
	defer cancel()
	interrupted := false
	c := gh.New(gh.Options{TokenProvider: func(context.Context) (string, error) { return "ghs_fixture", nil }, HTTPClient: &http.Client{Transport: orgCredentialTransport(func(r *http.Request) (*http.Response, error) {
		if r.URL.Path == "/graphql" && f.confirmations == 2 {
			lane := productiveSliceState(t, s).Lanes[0]
			if lane.Owed != 4 || lane.Members != 0 || lane.Cursor != "more" || !slices.Equal(lane.Pending, []int{5}) || sliceCount(t, s, "SELECT count(*) FROM analytics_collection_state WHERE name LIKE 'org_watch_debt_v1:%' AND value<>''") != 4 {
				t.Fatalf("history dispatched before durable reservation: %+v", lane)
			}
			interrupted = true
			cancel()
			return nil, ctx.Err()
		}
		return f.RoundTrip(r)
	})}})
	at := time.Now().UTC()
	a := New()
	err := a.orgSliceAt(ctx, s, c, sliceRepo, at)
	s.Close()
	if !interrupted || !errors.Is(err, context.Canceled) {
		t.Fatalf("failed to interrupt history: %v", err)
	}
	s = sliceArchive(t, path)
	defer s.Close()
	if sliceCount(t, s, "SELECT count(*) FROM threads") != 0 || productiveSliceState(t, s).Lanes[0].Owed != 4 {
		t.Fatal("interrupted batch was lost or counted as native success")
	}
	for range 2 {
		if err := a.orgSliceAt(t.Context(), s, f.client(), sliceRepo, at); err != nil {
			t.Fatal(err)
		}
	}
	if !slices.Equal(f.history, []int{8, 5}) || productiveSliceState(t, s).Lanes[0].Owed != 4 {
		t.Fatalf("restart retried backed-off parents or starved fresh work: %v", f.history)
	}
}
