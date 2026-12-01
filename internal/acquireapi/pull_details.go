package acquireapi

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"strings"
	"time"

	"github.com/openclaw/gitcrawl/internal/github"
	"github.com/openclaw/gitcrawl/internal/remotedelivery"
)

type pullDetailVersion struct {
	NodeID      string    `json:"nodeId"`
	Number      int       `json:"number"`
	UpdatedAt   time.Time `json:"updatedAt"`
	BaseOID     string    `json:"baseOid"`
	HeadOID     string    `json:"headOid"`
	FileCount   int       `json:"fileCount"`
	CommitCount int       `json:"commitCount"`
}

type pullDetailScope struct {
	Parent  LifecycleThread   `json:"parent"`
	Opening pullDetailVersion `json:"opening"`
}

type pullDetailPage struct {
	ID         string             `json:"id"`
	Scope      pullDetailScope    `json:"scope"`
	Family     string             `json:"family"`
	Cursor     string             `json:"cursor"`
	NextCursor string             `json:"nextCursor"`
	Rows       json.RawMessage    `json:"rows,omitempty"`
	Closing    *pullDetailVersion `json:"closing,omitempty"`
}

type pullDetailCheckpoint struct {
	ID          string `json:"id"`
	Position    int    `json:"position"`
	Family      string `json:"family"`
	Cursor      string `json:"cursor"`
	FileCount   int    `json:"fileCount"`
	CommitCount int    `json:"commitCount"`
	Replayed    bool   `json:"replayed"`
}

type PullDetailOptions struct {
	Repository      string
	Numbers         []int
	PageSize, Pages int
}

type PullDetailObservation struct {
	Number int    `json:"number"`
	ID     string `json:"observationId,omitempty"`
	Status string `json:"status"`
}

type PullDetailResult struct {
	Pages        int                     `json:"pages"`
	Complete     bool                    `json:"complete"`
	Observations []PullDetailObservation `json:"observations"`
}

type PullDetailProvider interface {
	GetRepo(context.Context, string, string, github.Reporter) (map[string]any, error)
	GetPull(context.Context, string, string, int, github.Reporter) (map[string]any, error)
	ReadRESTPage(context.Context, github.RESTPageRequest, github.Reporter) (github.RESTPage, error)
}

func (c *Client) pullDetailState(ctx context.Context, id string) (pullDetailCheckpoint, error) {
	var state pullDetailCheckpoint
	b, _ := json.Marshal(map[string]string{"id": id})
	err := c.request(ctx, "pull-detail-state", b, &state)
	return state, err
}

func (c *Client) commitPullDetail(ctx context.Context, page pullDetailPage, want pullDetailCheckpoint) (pullDetailCheckpoint, error) {
	var got pullDetailCheckpoint
	b, err := json.Marshal(page)
	if err != nil || len(b) > MaxPageBytes {
		return got, errors.New("PR detail page exceeds 4 MiB")
	}
	if err = c.commitRequest(ctx, "pull-detail-pages", b, &got); err != nil {
		return got, err
	}
	want.Replayed = got.Replayed
	if got != want {
		return got, errors.New("PR detail page acknowledgement differs from the submitted checkpoint")
	}
	return got, nil
}

func parsePullDetailVersion(raw map[string]any, parent LifecycleParent) (pullDetailVersion, error) {
	var row struct {
		NodeID    string    `json:"node_id"`
		Number    int       `json:"number"`
		UpdatedAt time.Time `json:"updated_at"`
		Base      struct {
			SHA string `json:"sha"`
		} `json:"base"`
		Head struct {
			SHA string `json:"sha"`
		} `json:"head"`
		Files   *int `json:"changed_files"`
		Commits *int `json:"commits"`
	}
	b, err := json.Marshal(raw)
	if err != nil || json.Unmarshal(b, &row) != nil || row.NodeID != parent.NodeID || row.Number != parent.Number ||
		row.UpdatedAt.IsZero() || row.UpdatedAt.Nanosecond()%1000 != 0 ||
		!validPullDetailOID(row.Base.SHA) || !validPullDetailOID(row.Head.SHA) || row.Files == nil || *row.Files < 0 || row.Commits == nil || *row.Commits < 0 {
		return pullDetailVersion{}, errors.New("GitHub PR identity, version or counts are unavailable")
	}
	return pullDetailVersion{NodeID: row.NodeID, Number: row.Number, UpdatedAt: row.UpdatedAt.UTC(), BaseOID: row.Base.SHA, HeadOID: row.Head.SHA, FileCount: *row.Files, CommitCount: *row.Commits}, nil
}

func validPullDetailOID(oid string) bool {
	if len(oid) != 40 || oid != strings.ToLower(oid) {
		return false
	}
	_, err := hex.DecodeString(oid)
	return err == nil
}

func pullDetailID(scope pullDetailScope, pageSize int) string {
	input, _ := json.Marshal(struct {
		Scope    pullDetailScope
		PageSize int
	}{scope, pageSize})
	sum := sha256.Sum256(input)
	return "gitcrawl-pr-detail-v1-" + hex.EncodeToString(sum[:])
}

func validPullDetailCheckpoint(cp pullDetailCheckpoint, id string, v pullDetailVersion, pageSize int) bool {
	if cp.ID != id || cp.Position < 0 || cp.Position > v.FileCount+v.CommitCount+3 ||
		cp.FileCount < 0 || cp.FileCount > v.FileCount || cp.CommitCount < 0 || cp.CommitCount > v.CommitCount || len(cp.Cursor) > 4096 {
		return false
	}
	if cp.Position == 0 {
		return cp.Family == "pull_file" && cp.Cursor == "" && cp.FileCount == 0 && cp.CommitCount == 0
	}
	files := (cp.FileCount + pageSize - 1) / pageSize
	commits := (cp.CommitCount + pageSize - 1) / pageSize
	both := max(1, files) + max(1, commits)
	switch cp.Family {
	case "pull_file":
		return cp.Cursor != "" && cp.CommitCount == 0 && files > 0 && cp.Position >= files
	case "pull_commit":
		return cp.FileCount == v.FileCount && (cp.Cursor != "") == (commits > 0) && cp.Position >= max(1, files)+commits
	case "verify":
		return cp.Position >= both && cp.Cursor == "" && cp.FileCount == v.FileCount && cp.CommitCount == v.CommitCount
	case "complete":
		return cp.Position > both && cp.Cursor == "" && cp.FileCount == v.FileCount && cp.CommitCount == v.CommitCount
	}
	return false
}

// RunPullDetails collects selected PRs at one retained parent snapshot. Server
// checkpoints drive resumption, including after a lost page acknowledgement.
func RunPullDetails(ctx context.Context, api *Client, provider PullDetailProvider, o PullDetailOptions) (PullDetailResult, error) {
	result := PullDetailResult{Observations: []PullDetailObservation{}}
	owner, repo, ok := strings.Cut(o.Repository, "/")
	if !ok || owner == "" || repo == "" || strings.Contains(repo, "/") || strings.HasPrefix(strings.ToLower(repo), "private-") ||
		o.PageSize < 1 || o.PageSize > 100 || o.Pages < 1 || o.Pages > 10000 || len(o.Numbers) < 1 || len(o.Numbers) > 500 {
		return result, errors.New("invalid bounded public PR detail selection")
	}
	if _, ok = ctx.Deadline(); !ok {
		return result, errors.New("PR detail acquisition requires a deadline")
	}
	source, err := api.lifecycleRepository(ctx, o.Repository)
	if err != nil {
		return result, err
	}
	parents, err := api.lifecycleParents(ctx, source, o.Numbers)
	if err != nil {
		return result, err
	}
	for _, parent := range parents {
		if parent.Kind != "pull_request" {
			return result, fmt.Errorf("retained thread #%d is not a pull request", parent.Number)
		}
	}
	metadata, err := provider.GetRepo(ctx, owner, repo, nil)
	if err != nil {
		return result, err
	}
	private, publicFlag := metadata["private"].(bool)
	if !publicFlag || private || source.githubID == "" || remotedelivery.AcquisitionRawID(metadata["id"]) != source.githubID {
		return result, errors.New("public GitHub repository does not match the admitted PostgreSQL source")
	}
	completed := 0
	for _, parent := range parents {
		if result.Pages == o.Pages {
			break
		}
		out, err := collectPullDetails(ctx, api, provider, owner, repo, parent, o, &result.Pages)
		result.Observations = append(result.Observations, out)
		if err != nil {
			return result, fmt.Errorf("PR #%d: %w", parent.Number, err)
		}
		if out.Status == "complete" {
			completed++
		}
	}
	result.Complete = completed == len(parents)
	return result, nil
}

func collectPullDetails(ctx context.Context, api *Client, provider PullDetailProvider, owner, repo string, parent LifecycleParent, o PullDetailOptions, written *int) (PullDetailObservation, error) {
	out := PullDetailObservation{Number: parent.Number, Status: "pending"}
	raw, err := provider.GetPull(ctx, owner, repo, parent.Number, nil)
	if err != nil {
		return out, err
	}
	opening, err := parsePullDetailVersion(raw, parent)
	if err != nil {
		return out, err
	}
	updated, err := time.Parse(time.RFC3339Nano, parent.UpdatedAt)
	if err != nil || !updated.Equal(opening.UpdatedAt) {
		out.Status = "awaiting_parent"
		return out, nil
	}
	if opening.FileCount > 3000 || opening.CommitCount > 250 {
		out.Status = "provider_limit"
		return out, nil
	}
	scope := pullDetailScope{Parent: parent.LifecycleThread, Opening: opening}
	out.ID = pullDetailID(scope, o.PageSize)
	cp, err := api.pullDetailState(ctx, out.ID)
	if err != nil {
		return out, err
	}
	if !validPullDetailCheckpoint(cp, out.ID, opening, o.PageSize) {
		return out, errors.New("invalid stored PR detail checkpoint")
	}
	for cp.Family != "complete" && *written < o.Pages {
		page := pullDetailPage{ID: out.ID, Scope: scope, Family: cp.Family, Cursor: cp.Cursor}
		next := cp
		next.Position++
		if cp.Family == "verify" {
			raw, err = provider.GetPull(ctx, owner, repo, parent.Number, nil)
			if err != nil {
				return out, err
			}
			closing, err := parsePullDetailVersion(raw, parent)
			if err != nil {
				return out, err
			}
			if closing != opening {
				out.Status = "version_changed"
				return out, nil
			}
			page.Closing = &closing
			next.Family = "complete"
		} else {
			observed, err := provider.ReadRESTPage(ctx, github.RESTPageRequest{Owner: owner, Repo: repo, Family: cp.Family, Number: parent.Number, PerPage: o.PageSize, Cursor: cp.Cursor}, nil)
			if err != nil {
				return out, err
			}
			if len(observed.Rows) > o.PageSize {
				return out, errors.New("GitHub PR detail page exceeds the selected page size")
			}
			page.Rows, err = json.Marshal(observed.Rows)
			if err != nil {
				return out, err
			}
			page.NextCursor = observed.NextCursor
			next.Cursor = observed.NextCursor
			if cp.Family == "pull_file" {
				next.FileCount += len(observed.Rows)
				if next.Cursor == "" {
					next.Family = "pull_commit"
				}
			} else {
				next.CommitCount += len(observed.Rows)
				if next.Cursor == "" {
					next.Family = "verify"
				}
			}
		}
		if !validPullDetailCheckpoint(next, out.ID, opening, o.PageSize) {
			return out, errors.New("GitHub PR detail counts do not match the opening version")
		}
		cp, err = api.commitPullDetail(ctx, page, next)
		if err != nil {
			return out, err
		}
		*written++
	}
	if cp.Family == "complete" {
		out.Status = "complete"
	}
	return out, nil
}
