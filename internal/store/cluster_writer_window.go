package store

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"strings"
	"time"
)

var ErrClusterWriterWindow = errors.New("waiting for the next native cluster publication window")

// Keep room for the live owner to resume its ordinary lease renewal. An
// isolated physical copy retains its own recorded source observation.
const clusterMaxWriterHold = 150 * time.Second
const clusterGrantReserve = 35 * time.Second

func (s *Store) clusterWriterWindow(ctx context.Context, want EnrolledClusterAdmission, signed bool) (time.Time, bool, error) {
	raw, e := s.AnalyticsState(ctx, "org_watch_dispatch_fence_v1")
	if e != nil {
		return time.Time{}, false, e
	}
	var binding struct {
		Archive string `json:"archive_identity"`
	}
	if raw != "" && (json.Unmarshal([]byte(raw), &binding) != nil || binding.Archive == "") {
		return time.Time{}, false, errors.New("invalid recorded native writer identity")
	}
	if !signed && (binding.Archive == "" || binding.Archive != want.CapturePhysical) {
		return time.Time{}, false, nil
	}
	if binding.Archive != want.CapturePhysical {
		return time.Time{}, false, errors.New("signed native writer physical identity changed")
	}
	en, e := s.inboxLoad(ctx, want.RepoID)
	if e != nil {
		return time.Time{}, true, e
	}
	p := en.Policy
	org, _, ok := strings.Cut(p.Repository, "/")
	if !ok {
		return time.Time{}, true, errors.New("invalid native writer repository")
	}
	now := time.Now().UTC()
	rec := OrgCodeReceipt{OrgLogin: org, OrgID: p.OrgID, RepoID: p.RepoID, GitHubRepoID: p.ProviderID, NodeID: p.NodeID, FullName: p.Repository, SourceTime: now.Format(time.RFC3339Nano)}
	_, expires, e := s.checkOrgCodeAuthority(ctx, rec, now)
	if e != nil {
		// An authentic positive observation may simply have aged while the
		// graph was computed. Wait for renewal outside the transaction.
		recorded, readErr := s.recordedClusterGrantTime(ctx, p)
		if readErr == nil {
			rec.SourceTime = recorded.Format(time.RFC3339Nano)
			_, oldEnd, oldErr := s.checkOrgCodeAuthority(ctx, rec, recorded)
			if oldErr == nil && !oldEnd.After(now) && s.currentNativeRepositoryAuthority(ctx, p, recorded) == nil {
				return time.Time{}, true, ErrClusterWriterWindow
			}
		}
		return time.Time{}, true, fmt.Errorf("current native writer grant: %w", e)
	}
	end := now.Add(clusterMaxWriterHold)
	if ceiling := expires.Add(-clusterGrantReserve); ceiling.Before(end) {
		end = ceiling
	}
	minimum := 5 * time.Second
	if len(want.Selected) > 1024 {
		minimum = 90 * time.Second
	}
	if end.Sub(now) < minimum {
		return time.Time{}, true, ErrClusterWriterWindow
	}
	return end, true, nil
}
