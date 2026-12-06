package cli

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"strconv"
	"time"

	gh "github.com/openclaw/gitcrawl/internal/github"
	"github.com/openclaw/gitcrawl/internal/store"
)

type orgReleasedFrontierParent struct {
	NumberOnly                 bool
	ObservedAt                 string
	Repo                       gh.OrgRepository
	Number, Kind               int
	Node, Frontier, Generation string
	Attempts                   int
	NextTry                    int64
}

func (w orgReleasedFrontierParent) key() string {
	return fmt.Sprintf("org_history_excluded_wait_v1:%d:%d:%d", w.Repo.ID, w.Kind, w.Number)
}

type orgExplicitFrontierTarget struct{}

func (a *App) releasedFrontierSource(ctx context.Context, s *store.Store, c *gh.Client, p *orgSliceState, at time.Time) (bool, error) {
	r := p.Repo
	id := strconv.FormatInt(r.ID, 10)
	key, raw, e := s.DueReleasedFrontierKey(ctx, id, at.Unix())
	if e != nil || key == "" {
		return false, e
	}
	var w orgReleasedFrontierParent
	if json.Unmarshal([]byte(raw), &w) != nil || w.Repo != r || w.Kind < 0 || w.Kind > 1 || w.Number < 1 || (w.Node == "" && !w.NumberOnly) || w.key() != key {
		return false, errors.New("invalid released native frontier scope")
	}
	allowed := false
	var reserved string
	e = s.WithTx(ctx, func(tx *store.Store) error {
		allowed = false
		old, e := tx.AnalyticsState(ctx, key)
		if e != nil || old != raw {
			return e
		}
		fairKey := "org_history_release_ordinary_turn_v1:" + id
		turn, e := tx.AnalyticsState(ctx, fairKey)
		if e != nil {
			return e
		}
		if turn == "ordinary" {
			return tx.SetAnalyticsState(ctx, fairKey, "")
		}
		claim := w
		claim.NextTry = at.Add(time.Minute << min(w.Attempts, 6)).Unix()
		claim.Attempts = min(w.Attempts+1, 7)
		b, _ := json.Marshal(claim)
		reserved = string(b)
		if e = tx.SetAnalyticsState(ctx, key, reserved); e != nil {
			return e
		}
		if e = tx.SetAnalyticsState(ctx, fairKey, "ordinary"); e != nil {
			return e
		}
		allowed = true
		return nil
	})
	if e != nil || !allowed {
		return false, e
	}
	if e = c.ConfirmOrgRepository(ctx, r); e != nil {
		return true, e
	}
	if !orgCanStartHydration(ctx) || orgHydrationAtKnownFloor(c) {
		return true, ctx.Err()
	}
	owner, repo, _ := parseOwnerRepo(r.FullName)
	if !w.NumberOnly {
		ctx = context.WithValue(ctx, orgExplicitFrontierTarget{}, map[int]string{w.Number: w.Node})
	}
	if e = orgHydrate(ctx, s, c, r, owner, repo, w.Kind, []int{w.Number}); e != nil {
		if !frontierChanged(e, []int{w.Number}) {
			return true, e
		}
		if e = c.ConfirmOrgRepository(ctx, r); e != nil {
			return true, e
		}
		if p.Lanes[0].Owed+p.Lanes[1].Owed+len(p.Lanes[0].Pending)+len(p.Lanes[1].Pending) > 0 {
			return true, nil
		}
		return true, s.WithTx(ctx, func(tx *store.Store) error {
			trial := p.copyForFrontier()
			trial.Fixed = frontierStart(r, trial.Generation, at)
			if trial.Through != "" {
				trial.Fixed.ReplayFrom = trial.Through
			}
			raw, _ := json.Marshal(p)
			if e := tx.SetAnalyticsState(ctx, trial.Fixed.pkey("predecessor"), string(raw)); e != nil {
				return e
			}
			trial.PriorVerified = nil
			if e := orgUnverify(ctx, tx, r); e != nil {
				return e
			}
			return trial.save(ctx, tx)
		})
	}
	witnesses, _ := ctx.Value(orgPayloadWitnessKey{}).(*orgPayloadWitnesses)
	if witnesses == nil {
		return true, errors.New("missing release repair receipt")
	}
	payload, ok := witnesses.members[w.Number]
	if !ok || (!w.NumberOnly && payload.Node != w.Node) {
		return true, errors.New("released parent did not produce a complete native observation")
	}
	return true, s.WithTx(ctx, func(tx *store.Store) error {
		old, e := tx.AnalyticsState(ctx, key)
		if e != nil || old != reserved {
			return errors.New("released target scope changed")
		}
		local, e := tx.OrgWitnessThreadID(ctx, payload)
		if e != nil || local <= 0 {
			return errors.New("released native target is unavailable")
		}
		if e = tx.StoreOrgHistoryWitness(ctx, payload, p.Generation); e != nil {
			return e
		}
		if p.Fixed != nil && p.Fixed.Phase == "catchup" {
			trial := p.copyForFrontier()
			original, e := readFrontierMember(ctx, tx, trial.Fixed.key(w.Kind, w.Number))
			if e != nil {
				return e
			}
			if original.Attempt == trial.Fixed.Attempt && original.Compared && original.Outcome == "owner_excluded" && original.Member.Node == payload.Node {
				from, _ := json.Marshal(original)
				if e = tx.SetAnalyticsState(ctx, trial.Fixed.pkey("released_prior_policy")+fmt.Sprintf(":%d:%d:%d", trial.Fixed.Attempt, w.Kind, w.Number), string(from)); e != nil {
					return e
				}
				original.Outcome = "full_history_applied"
				original.OriginalAttempt = trial.Fixed.Attempt
				original.LocalThreadID = local
				original.PayloadHash = payload.PayloadSHA256
				original.VerifiedAt = payload.AppliedAt
				original.HistoricalEvidence = "released_full_history"
				if e = saveFrontierMember(ctx, tx, trial.Fixed.key(w.Kind, w.Number), original); e != nil {
					return e
				}
				trial.Fixed.Lanes[w.Kind].Excluded--
				trial.Fixed.Lanes[w.Kind].Accepted++
				if e = trial.save(ctx, tx); e != nil {
					return e
				}
			}
			if e = trial.Fixed.recordCatchupMember(ctx, tx, w.Kind, w.Number, payload, false); e != nil {
				return e
			}
		}

		f := orgFixedHistory{Scope: r, Generation: w.Generation, Identity: w.Frontier}
		data, _ := json.Marshal(map[string]any{"receipt": payload, "local_thread_id": local, "released": w})
		if e = tx.SetAnalyticsState(ctx, f.pkey("released")+fmt.Sprintf(":%d:%d", w.Kind, w.Number), string(data)); e != nil {
			return e
		}
		return tx.SetAnalyticsState(ctx, key, "")
	})
}
func (f *orgFixedHistory) reconcileReleased(ctx context.Context, tx *store.Store) (bool, error) {
	if f.WaitAfter == "done" {
		return true, nil
	}
	prefix := fmt.Sprintf("org_history_excluded_wait_v1:%d:", f.Scope.ID)
	rows, e := tx.OrgFrontierControlPage(ctx, prefix, f.WaitAfter, 128)
	if e != nil {
		return false, e
	}
	for _, row := range rows {
		f.WaitAfter = row.Key
		if row.Value == "" {
			continue
		}
		var w orgReleasedFrontierParent
		if json.Unmarshal([]byte(row.Value), &w) != nil || w.Repo != f.Scope || w.key() != row.Key || w.Kind < 0 || w.Kind > 1 {
			return false, errors.New("invalid retained release obligation")
		}
		m, e := readFrontierMember(ctx, tx, f.key(w.Kind, w.Number))
		if e != nil {
			return false, e
		}
		if m.Attempt == f.Attempt && m.Compared && (w.NumberOnly || m.Member.Node == w.Node) {
			continue
		}
		// A target created after this census cutoff is outside the fixed proof.
		observed, oe := time.Parse(time.RFC3339Nano, w.ObservedAt)
		cut, _ := time.Parse(time.RFC3339Nano, f.Cutoff)
		if (w.NumberOnly && (oe != nil || observed.After(cut))) || w.Frontier > f.Identity {
			continue
		}
		data, _ := json.Marshal(map[string]any{"old": w, "current_identity_frontier": f.Identity, "attempt": f.Attempt, "reason": "original_node_absent_from_both_current_observed_sets"})
		if e = tx.SetAnalyticsState(ctx, f.pkey("removed_release_obligation")+fmt.Sprintf(":%d:%d:%d", f.Attempt, w.Kind, w.Number), string(data)); e != nil {
			return false, e
		}
		if e = tx.SetAnalyticsState(ctx, row.Key, ""); e != nil {
			return false, e
		}
	}
	if len(rows) < 128 {
		f.WaitAfter = "done"
	}
	return f.WaitAfter == "done", nil
}
