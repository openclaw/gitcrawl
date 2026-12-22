package syncer

import (
	"context"
	"errors"
	"fmt"
	"net/url"
	"sort"
	"strings"
	"time"

	"github.com/openclaw/gitcrawl/internal/documents"
	gh "github.com/openclaw/gitcrawl/internal/github"
	"github.com/openclaw/gitcrawl/internal/store"
)

type availabilityClient interface {
	ProbeIssue(context.Context, string, string, int, gh.Reporter) (map[string]any, error)
}

// Probe only after an unbounded complete REST listing. Absence is a reason to
// check, never evidence that a thread is closed or deleted.
func (s *Syncer) probeMissingIssues(ctx context.Context, options Options, repoID int64, repoRaw map[string]any, rows []map[string]any) error {
	client, ok := s.client.(availabilityClient)
	if !ok {
		return nil
	}
	probeOwner, probeRepo := options.Owner, options.Repo
	canonicalName, _ := repoRaw["full_name"].(string)
	if canonicalName != "" {
		owner, repo, valid := strings.Cut(canonicalName, "/")
		if !valid || owner == "" || repo == "" || strings.Contains(repo, "/") {
			return fmt.Errorf("invalid canonical repository name for availability probe")
		}
		probeOwner, probeRepo = owner, repo
	}
	known, err := s.store.AvailabilityCandidates(ctx, repoID)
	if err != nil {
		return err
	}
	lastSeen, err := s.store.AvailabilityLastSeen(ctx, repoID)
	if err != nil {
		return err
	}
	// Unobserved threads go first; oldest eligible observations rotate retries.
	sort.SliceStable(known, func(i, j int) bool { return lastSeen[known[i].Number].Before(lastSeen[known[j].Number]) })
	seen := map[int]bool{}
	for _, row := range rows {
		seen[intValue(row["number"])] = true
	}
	var failures []error
	for _, thread := range known {
		if seen[thread.Number] {
			continue
		}
		if observed := lastSeen[thread.Number]; !observed.IsZero() && s.now().Sub(observed) < 24*time.Hour {
			continue
		}
		excluded, err := s.store.ThreadExcluded(ctx, options.Owner+"/"+options.Repo, thread.Number)
		if err != nil {
			return err
		}
		if excluded {
			continue
		}
		row, probeErr := client.ProbeIssue(ctx, probeOwner, probeRepo, thread.Number, options.Reporter)
		if probeErr == nil {
			if err := requestedIssueIdentity(repoRaw, row, thread.Number); err != nil {
				return err
			}
			if jsonID(row["id"]) != thread.GitHubID {
				return fmt.Errorf("availability probe for #%d changed canonical GitHub identity", thread.Number)
			}
			if err := s.persistAvailabilityParent(ctx, repoID, row); err != nil {
				return err
			}
			continue
		}
		requestErr, ok := probeErr.(*gh.RequestError)
		if !ok {
			failures = append(failures, probeErr)
			var reserve *gh.RateLimitReserveError
			if errors.As(probeErr, &reserve) || gh.IsRateLimited(probeErr) || ctx.Err() != nil {
				return errors.Join(failures...)
			}
			continue
		}
		class, message := "", ""
		switch requestErr.Status {
		case 301:
			if canonicalName == "" {
				return fmt.Errorf("cannot classify availability redirect without canonical repository name")
			}
			location, err := url.Parse(requestErr.Headers.Get("Location"))
			if err != nil || location.String() == "" || location.User != nil || location.RawQuery != "" || location.Fragment != "" || (location.Scheme != "" && location.Scheme != "https" && location.Scheme != "http") {
				return fmt.Errorf("invalid availability redirect for #%d", thread.Number)
			}
			class, message = "transferred", location.String()
		case 410:
			class, message = "deleted", "GitHub returned 410 Gone"
		case 404:
			current, err := s.client.GetRepo(ctx, probeOwner, probeRepo, options.Reporter)
			if err != nil {
				return fmt.Errorf("confirm repository access after issue 404: %w", err)
			}
			if id := jsonID(current["id"]); id == "" || repoRaw != nil && id != jsonID(repoRaw["id"]) {
				return fmt.Errorf("cannot confirm repository identity after issue 404")
			}
			class, message = "unreadable", "GitHub returned 404; deletion is not established"
		default:
			failures = append(failures, probeErr)
			if requestErr.Status == 401 || gh.IsRateLimited(probeErr) || ctx.Err() != nil {
				return errors.Join(failures...)
			}
			continue
		}
		observed := s.now().Format(time.RFC3339Nano)
		_, err = s.store.RecordSyncAttemptFailure(ctx, store.SyncAttemptFailure{RepoID: repoID, ThreadID: thread.ID, Number: thread.Number, Operation: "availability", ErrorClass: class, ErrorMessage: message, FirstSeenAt: observed, LastSeenAt: observed})
		if err != nil {
			return err
		}
	}
	return errors.Join(failures...)
}

func (s *Syncer) persistAvailabilityParent(ctx context.Context, repoID int64, row map[string]any) error {
	return s.store.WithTx(ctx, func(st *store.Store) error {
		now := s.now().Format(time.RFC3339Nano)
		thread := MapIssueToThread(repoID, row, now)
		_, hasDraft := row["draft"]
		upsert, err := st.UpsertThreadObservation(ctx, thread, store.UpsertThreadOptions{
			IncompleteEvidence: true,
			PreserveDraft:      thread.Kind == "pull_request" && !hasDraft,
		})
		if err != nil {
			return err
		}
		if upsert.Applied {
			thread.ID = upsert.ID
			comments, err := st.ListComments(ctx, thread.ID)
			if err != nil {
				return err
			}
			files, err := st.PullRequestFiles(ctx, thread.ID)
			if err != nil {
				return err
			}
			commits, err := st.PullRequestCommits(ctx, thread.ID)
			if err != nil {
				return err
			}
			if _, err := st.UpsertDocument(ctx, documents.BuildWithContext(thread, comments, files, commits)); err != nil {
				return err
			}
			_, err = st.ResolveSyncAttemptFailures(ctx, repoID, thread.Number, now, "issue", "availability")
		}
		return err
	})
}
