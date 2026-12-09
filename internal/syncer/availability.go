package syncer

import (
	"context"
	"fmt"
	"net/url"
	"time"

	gh "github.com/openclaw/gitcrawl/internal/github"
	"github.com/openclaw/gitcrawl/internal/store"
)

type availabilityClient interface {
	ProbeIssue(context.Context, string, string, int, gh.Reporter) (map[string]any, error)
}

// Probe only after an unbounded complete REST listing. Absence is a reason to
// check, never evidence that a thread is closed or deleted.
func (s *Syncer) probeMissingIssues(ctx context.Context, options Options, repoID int64, repoRaw map[string]any, rows []map[string]any) ([]map[string]any, error) {
	client, ok := s.client.(availabilityClient)
	if !ok {
		return rows, nil
	}
	known, err := s.store.ListThreads(ctx, repoID, true)
	if err != nil {
		return nil, err
	}
	seen := map[int]bool{}
	for _, row := range rows {
		seen[intValue(row["number"])] = true
	}
	for _, thread := range known {
		if thread.State != "open" || seen[thread.Number] {
			continue
		}
		row, probeErr := client.ProbeIssue(ctx, options.Owner, options.Repo, thread.Number, options.Reporter)
		if probeErr == nil {
			if err := requestedIssueIdentity(repoRaw, row, thread.Number); err != nil {
				return nil, err
			}
			if jsonID(row["id"]) != thread.GitHubID {
				return nil, fmt.Errorf("availability probe for #%d changed canonical GitHub identity", thread.Number)
			}
			rows = append(rows, row)
			continue
		}
		requestErr, ok := probeErr.(*gh.RequestError)
		if !ok {
			return nil, probeErr
		}
		class, message := "", ""
		switch requestErr.Status {
		case 301:
			location, err := url.Parse(requestErr.Headers.Get("Location"))
			if err != nil || location.String() == "" || location.User != nil || location.RawQuery != "" || location.Fragment != "" || (location.Scheme != "" && location.Scheme != "https" && location.Scheme != "http") {
				return nil, fmt.Errorf("invalid availability redirect for #%d", thread.Number)
			}
			class, message = "transferred", location.String()
		case 410:
			class, message = "deleted", "GitHub returned 410 Gone"
		case 404:
			class, message = "unreadable", "GitHub returned 404; deletion is not established"
		default:
			return nil, probeErr
		}
		observed := s.now().Format(time.RFC3339Nano)
		_, err = s.store.RecordSyncAttemptFailure(ctx, store.SyncAttemptFailure{RepoID: repoID, ThreadID: thread.ID, Number: thread.Number, Operation: "availability", ErrorClass: class, ErrorMessage: message, FirstSeenAt: observed, LastSeenAt: observed})
		if err != nil {
			return nil, err
		}
	}
	return rows, nil
}
