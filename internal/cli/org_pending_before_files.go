package cli

import (
	"context"
	"encoding/json"
	"errors"
	"time"

	gh "github.com/openclaw/gitcrawl/internal/github"
	"github.com/openclaw/gitcrawl/internal/store"
)

type orgExpansionKindKey struct{}
type orgOwnerKind uint32

const (
	orgOwnerUnknown orgOwnerKind = iota
	orgOwnerHistory
	orgOwnerPair
	orgOwnerActors
	orgOwnerFiles
	orgOwnerStandingFile
	orgOwnerPublication
	orgOwnerModelMetadata
	orgOwnerCooldown
)

func (k orgOwnerKind) String() string {
	switch k {
	case orgOwnerHistory:
		return "history"
	case orgOwnerPair:
		return "paired_history"
	case orgOwnerActors:
		return "actors"
	case orgOwnerFiles:
		return "scheduled_file"
	case orgOwnerStandingFile:
		return "standing_file"
	case orgOwnerPublication:
		return "file_publication"
	case orgOwnerModelMetadata:
		return "model_source_metadata"
	case orgOwnerCooldown:
		return "cooldown"
	default:
		return "unclassified"
	}
}

type orgLocalCohortOnly struct{}

var errNotLocalCohort = errors.New("native cohort has a provider dependency")

func localCohortPhase(phase string) bool {
	switch phase {
	case "digest", "historical", "audit", "recorded", "finalize":
		return true
	}
	return false
}

// A local checkpoint is not a new network attempt. Leave whatever authentic
// quota observation the ordinary owner has at its original value and expiry.
// Recheck the actual operative checkpoint again inside orgSlice before doing
// work; a suspended or newly remote phase falls back to normal admission.
func (a *App) tryLocalCohortStep(ctx context.Context, s *store.Store, c *gh.Client, r gh.OrgRepository) (bool, error) {
	raw, e := s.AnalyticsState(ctx, orgFixedShadowKey(r.ID))
	if e != nil || raw == "" {
		return false, e
	}
	var saved orgFixedShadow
	if json.Unmarshal([]byte(raw), &saved) != nil {
		return false, errors.New("invalid native execution checkpoint")
	}
	if saved.Mode != "active" {
		return false, nil
	}
	var p orgSliceState
	if json.Unmarshal(saved.Checkpoint, &p) != nil || p.Repo != r || p.Fixed == nil {
		return false, errors.New("unbound native execution checkpoint")
	}
	if !localCohortPhase(p.Fixed.Phase) {
		return false, nil
	}
	note, _ := ctx.Value(orgHistoryBatchKey{}).(*orgHistoryAttempt)
	if note == nil {
		note = &orgHistoryAttempt{}
		ctx = context.WithValue(ctx, orgHistoryBatchKey{}, note)
	}
	before := note.fixedSteps
	e = a.orgSlice(context.WithValue(ctx, orgLocalCohortOnly{}, true), s, c, r)
	if errors.Is(e, errNotLocalCohort) {
		return false, nil
	}
	if e == nil && (note.fixedSteps == before || ctx.Err() != nil) {
		c.DiscardOrgContent()
	}
	return true, e
}
func (a *App) pendingBeforeOptionalFiles(ctx context.Context, s *store.Store, w *orgWatch, rows []gh.OrgRepository, due, fileEnd time.Time, used int) (orgPaceStats, error) {
	var none orgPaceStats
	start := time.Now()
	end := start.Add(orgWideStartWindow)
	// Keep a real file turn in the already selected window and never extend
	// the original primary cutoff, even when file preparation took longer.
	for _, ceiling := range []time.Time{fileEnd.Add(-orgMinTurnWindow), due.Add(-orgPrimaryMargin - orgMinTurnWindow)} {
		if ceiling.Before(end) {
			end = ceiling
		}
	}
	if due.IsZero() || end.Sub(start) < orgMinTurnWindow || used >= orgSlicesPerPoll || w.expansion == nil || w.expansion.OrgExpansionAtKnownFloor(start) {
		return none, nil
	}
	wave, stop := context.WithDeadline(ctx, end)
	defer stop()
	if e := w.expansionReady(wave, s); e != nil {
		return none, e
	}
	lookup, done := context.WithTimeout(wave, time.Second)
	_, pending, e := orgPendingSelections(lookup, s, rows)
	timeout := lookup.Err()
	done()
	if timeout != nil && ctx.Err() == nil {
		return none, nil
	}
	if e != nil || len(pending) == 0 {
		return none, e
	}
	pace := orgPace{start: start, due: due, priorTurns: used, remainingTurns: 1, headroom: w.expansion.OrgExpansionDecision}
	metered, meter := gh.WithOrgQuotaMeter(context.WithValue(wave, orgOnlyPendingLane{}, true))
	result, e := pace.turns(metered, s, "org_watch_last_id_v1:"+w.org, pending, func(step context.Context, r gh.OrgRepository) error {
		// This is an ordinary small visit, independent of bonus headroom.
		if attempt, _ := step.Value(orgHistoryBatchKey{}).(*orgHistoryAttempt); attempt != nil {
			attempt.wide = false
			attempt.quanta = 0
		}
		return a.orgSelectedTurn(ctx, step, s, w, r)
	})
	if a.Stderr != nil && result.turns > 0 {
		_ = json.NewEncoder(a.Stderr).Encode(map[string]any{"event": "native_pending_before_optional_files", "at": time.Now().UTC(), "turns": result.turns, "parents": result.hydrationParents, "applied": result.applied, "elapsed_ms": time.Since(start).Milliseconds(), "stop": result.stop, "quota": meter.Snapshot()})
	}
	return result, e
}
