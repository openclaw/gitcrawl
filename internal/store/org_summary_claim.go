package store

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"time"
)

var ErrOrgSummaryInFlight = errors.New("native summary input already submitted")

type summaryClaim struct {
	Epoch, Input, Token string
	Revision            int64
	Until               time.Time
}

func summaryClaimKey(p OrgSummaryProfile, n int) string {
	return fmt.Sprintf("org_native_summary_flight_v1:%d:%020d", p.Policy.RepoID, n)
}
func (s *Store) ClaimOrgSummary(ctx context.Context, p OrgSummaryProfile, target OrgSummarySelection, token string, force bool, auth InboxAuthorize) error {
	return s.WithTx(ctx, func(tx *Store) error {
		if _, e := tx.q().ExecContext(ctx, "update analytics_collection_state set value=value where 0"); e != nil {
			return e
		}
		cur, e := tx.selectOrgSummary(ctx, p, target.Task.Number, auth)
		if e != nil {
			return e
		}
		if cur.EnrollmentEpoch != target.EnrollmentEpoch || cur.Task.RevisionID != target.Task.RevisionID || cur.Task.InputHash != target.Task.InputHash || cur.Task.Text != target.Task.Text || (cur.Status != "ready" && !(force && cur.Status == "reused")) {
			return ErrInboxStale
		}
		key := summaryClaimKey(p, target.Task.Number)
		old, e := tx.AnalyticsState(ctx, key)
		if e != nil {
			return e
		}
		var prior summaryClaim
		if old != "" {
			if orgCodeDecode(old, &prior) != nil {
				return errors.New("invalid native in-flight summary receipt")
			}
			if prior.Epoch == cur.EnrollmentEpoch && time.Now().Before(prior.Until) {
				return ErrOrgSummaryInFlight
			}
		}
		b, e := json.Marshal(summaryClaim{cur.EnrollmentEpoch, cur.Task.InputHash, token, cur.Task.RevisionID, time.Now().UTC().Add(10 * time.Minute)})
		if e != nil {
			return e
		}
		return tx.SetAnalyticsState(ctx, key, string(b))
	})
}
func (s *Store) checkOrgSummaryClaim(ctx context.Context, p OrgSummaryProfile, j SummaryTask, epoch, token string) error {
	raw, e := s.AnalyticsState(ctx, summaryClaimKey(p, j.Number))
	if e != nil {
		return e
	}
	var v summaryClaim
	if orgCodeDecode(raw, &v) != nil || v.Epoch != epoch || v.Input != j.InputHash || v.Revision != j.RevisionID || v.Token != token {
		return ErrInboxStale
	}
	return nil
}
func (s *Store) ReleaseOrgSummaryClaim(ctx context.Context, p OrgSummaryProfile, n int, token string) error {
	_, e := s.q().ExecContext(ctx, "delete from analytics_collection_state where name=? and json_extract(value,'$.Token')=?", summaryClaimKey(p, n), token)
	return e
}
