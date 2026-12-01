package cli

import (
	"bytes"
	"cmp"
	"context"
	"crypto/sha256"
	"encoding/hex"
	"errors"
	"flag"
	"fmt"
	"io"
	"net/http"
	"slices"
	"strconv"
	"strings"
	"time"

	"github.com/openclaw/crawlkit/remote"
	"github.com/openclaw/gitcrawl/internal/config"
	"github.com/openclaw/gitcrawl/internal/documents"
	"github.com/openclaw/gitcrawl/internal/store"
)

const clusterInputBasis = "title_original"

var (
	errClusterInputRows  = errors.New("invalid native cluster input rows")
	errClusterInputBound = errors.New("cluster input read exceeded its row, request or response-byte bound")
)

type clusterInputMeasure struct {
	Repository          string   `json:"repository"`
	GitHubRepositoryID  string   `json:"github_repository_id"`
	InputArchive        string   `json:"input_archive,omitempty"`
	SnapshotID          string   `json:"snapshot_id"`
	Requests            int      `json:"requests"`
	ResponseBytes       int64    `json:"response_bytes"`
	Threads             int      `json:"threads"`
	Comments            int      `json:"comments"`
	UniqueInputs        int      `json:"unique_inputs"`
	UniqueInputBytes    int64    `json:"unique_input_bytes"`
	TruncatedInputs     int      `json:"truncated_inputs"`
	InputSHA256         string   `json:"input_sha256"`
	Basis               string   `json:"basis"`
	Model               string   `json:"model"`
	Dimensions          int      `json:"dimensions"`
	SourceCoverage      string   `json:"source_coverage"`
	UnavailableFamilies []string `json:"unavailable_families"`

	CommentObservations *clusterCommentObservationCounts `json:"comment_observations,omitempty"`
	PullDetails         *clusterPullDetailCoverage       `json:"pull_details,omitempty"`
	Candidate           *clusterGraphCandidate           `json:"candidate,omitempty"`
}

type clusterCommentObservationCounts struct {
	Current     int `json:"current"`
	Stale       int `json:"stale"`
	Unavailable int `json:"unavailable"`
}

func (a *App) runClusterInputs(ctx context.Context, command string, args []string) error {
	fs := flag.NewFlagSet("delivery "+command, flag.ContinueOnError)
	fs.SetOutput(io.Discard)
	repository := fs.String("repo", "", "explicit owner/repository")
	pin := fs.String("snapshot", "", "completed PostgreSQL publication pin")
	maxRows := fs.Int("max-rows", 0, "maximum total archive response rows")
	maxRequests := fs.Int("max-requests", 0, "maximum archive query requests")
	maxBytes := fs.Int64("max-bytes", 0, "maximum total response bytes")
	timeout := fs.Duration("timeout", 0, "positive operation deadline")
	verifyObservations := fs.Bool("verify-comment-observations", false, "verify retained comment observations for each selected open thread")
	detailsConfig := fs.String("pull-details-config", "", "config for the dedicated PostgreSQL PR details reader")
	var candidate *clusterCandidateOptions
	if command == "build-cluster-candidate" {
		candidate = clusterCandidateFlags(fs)
	}
	if err := fs.Parse(args); err != nil {
		if errors.Is(err, flag.ErrHelp) {
			return a.printCommandUsage("delivery")
		}
		return usageErr(fmt.Errorf("invalid %s flags", command))
	}
	if _, _, err := parseOwnerRepo(*repository); err != nil ||
		fs.NArg() != 0 || strings.TrimSpace(*pin) == "" || *maxRows <= 0 || *maxRequests <= 0 || *maxBytes <= 0 || *timeout <= 0 {
		return usageErr(fmt.Errorf("%s requires --repo, --snapshot and positive --max-rows, --max-requests, --max-bytes and --timeout", command))
	}
	cfg, _, err := a.loadConfigOrDefault()
	if err != nil {
		return err
	}
	ctx, cancel := context.WithTimeout(ctx, *timeout)
	defer cancel()
	bytesLeft := *maxBytes
	client, err := a.remoteClientWithResponseBudget(cfg, &bytesLeft)
	if err != nil {
		return err
	}
	a.applyCommandJSON(true)
	r := clusterInputReader{client: client, archive: cfg.Remote.Archive, pin: *pin, rowsLeft: *maxRows, requestsLeft: *maxRequests}
	out := clusterInputMeasure{
		SnapshotID: *pin, Basis: clusterInputBasis, Model: cfg.OpenAI.EmbedModel, Dimensions: cfg.OpenAI.EmbedDimensions,
		SourceCoverage: "unverified", UnavailableFamilies: []string{"pull_request_files", "pull_request_commits"},
	}
	if *verifyObservations {
		out.CommentObservations = &clusterCommentObservationCounts{}
		r.commentObservations = out.CommentObservations
	}
	if *detailsConfig != "" {
		detailConfig, err := config.Load(*detailsConfig)
		if err != nil {
			return err
		}
		if detailConfig.Remote.Archive != r.archive || detailConfig.Remote.Endpoint == cfg.Remote.Endpoint {
			return errors.New("PR detail reader must use a dedicated endpoint for the same archive")
		}
		detailClient, err := remoteClientWithResponseBudget(detailConfig, *detailsConfig, &bytesLeft)
		if err != nil {
			return err
		}
		r.pullDetails = &clusterPullDetailReader{client: detailClient, digest: sha256.New()}
		out.PullDetails = &r.pullDetails.coverage
	}
	if out.Model == "" || out.Dimensions <= 0 {
		return errors.New("cluster input measurement requires a configured embedding model and dimensions")
	}
	var graph *clusterCandidateBuilder
	if candidate != nil {
		graph, err = newClusterCandidateBuilder(*candidate, out.Model, out.Dimensions, &bytesLeft)
		if err != nil {
			return usageErr(err)
		}
		r.maxThreads = candidate.maxThreads
	}
	digest := sha256.New()
	unique := make(map[string]struct{})
	out.Repository, out.GitHubRepositoryID, err = r.read(ctx, *repository, out.Model, func(thread store.Thread, task store.EmbeddingTask) {
		fmt.Fprintf(digest, "%d:%s\n", task.ThreadID, task.ContentHash)
		out.Threads++
		if _, seen := unique[task.ContentHash]; !seen {
			unique[task.ContentHash] = struct{}{}
			out.UniqueInputBytes += int64(len(task.Text))
		}
		if task.TextTruncated {
			out.TruncatedInputs++
		}
		if graph != nil {
			graph.add(thread, task.ContentHash)
		}
	})
	if err != nil {
		return err
	}
	out.UniqueInputs = len(unique)
	out.InputSHA256 = hex.EncodeToString(digest.Sum(nil))
	out.Comments = r.comments
	if r.pullDetails != nil {
		out.PullDetails.SelectionSHA256 = hex.EncodeToString(r.pullDetails.digest.Sum(nil))
		if out.PullDetails.Unavailable == 0 {
			out.UnavailableFamilies = []string{}
		}
	}
	if graph != nil {
		out.InputArchive = r.archive
		out.Candidate, err = graph.build(ctx, &r, out.Repository, out.GitHubRepositoryID)
		if err != nil {
			return err
		}
	}
	out.Requests = *maxRequests - r.requestsLeft
	out.ResponseBytes = *maxBytes - bytesLeft
	return a.writeOutput("delivery", out, false)
}

type clusterInputReader struct {
	client       *remote.Client
	archive, pin string
	rowsLeft     int
	requestsLeft int
	comments     int
	maxThreads   int
	threadsRead  int

	commentObservations *clusterCommentObservationCounts
	pullDetails         *clusterPullDetailReader
}

func (r *clusterInputReader) pages(ctx context.Context, req remote.QueryRequest, consume func(remote.QueryResult) error) error {
	return r.readPages(ctx, r.client, req, consume)
}

func (r *clusterInputReader) readPages(ctx context.Context, client *remote.Client, req remote.QueryRequest, consume func(remote.QueryResult) error) error {
	req.SnapshotID = r.pin
	limit := req.Limit
	for {
		if r.requestsLeft == 0 {
			return errClusterInputBound
		}
		// Even with no row budget left, a required lookup can yield zero rows.
		req.Limit = max(1, min(500, r.rowsLeft))
		if limit > 0 {
			req.Limit = min(req.Limit, limit)
		}
		r.requestsLeft--
		page, err := client.Query(ctx, "gitcrawl", r.archive, req)
		if err != nil {
			if ctx.Err() != nil {
				return ctx.Err()
			}
			var failure *remote.Error
			if errors.As(err, &failure) {
				return fmt.Errorf("cluster input archive request failed (HTTP %d)", failure.Status)
			}
			if errors.Is(err, errClusterInputBound) {
				return errClusterInputBound
			}
			return errors.New("cluster input archive request failed")
		}
		if page.Stats.SnapshotID != r.pin || page.Stats.SchemaVersion != 1 {
			return errors.New("cluster input archive changed its publication pin or schema")
		}
		if len(page.Rows) > r.rowsLeft {
			return errClusterInputBound
		}
		next := page.Cursor
		if page.Stats.NextCursor != "" {
			if next != "" && next != page.Stats.NextCursor {
				return errClusterInputRows
			}
			next = page.Stats.NextCursor
		}
		if len(page.Rows) > req.Limit || next != "" && (next == req.Cursor || len(page.Rows) == 0) {
			return errClusterInputRows
		}
		r.rowsLeft -= len(page.Rows)
		if err := consume(page); err != nil {
			return err
		}
		if next == "" {
			return nil
		}
		req.Cursor = next
	}
}

func (r *clusterInputReader) repository(ctx context.Context, repository string) (int64, string, string, error) {
	var name, githubID string
	var repoID int64
	err := r.pages(ctx, remote.QueryRequest{Name: "gitcrawl.repositories.current"}, func(page remote.QueryResult) error {
		cells, err := clusterInputCells(page, "id", "full_name", "github_repo_id")
		if err != nil || len(cells) != 1 || page.Cursor != "" {
			return errClusterInputRows
		}
		var ok bool
		repoID, ok = clusterInputID(cells[0][0])
		name, _ = cells[0][1].(string)
		githubID, _ = cells[0][2].(string)
		if id, err := strconv.ParseUint(githubID, 10, 64); !ok || err != nil || id == 0 ||
			strconv.FormatUint(id, 10) != githubID || !strings.EqualFold(name, repository) {
			return errors.New("cluster input repository binding does not match")
		}
		return nil
	})
	return repoID, name, githubID, err
}

func (r *clusterInputReader) read(ctx context.Context, repository, model string, visit func(store.Thread, store.EmbeddingTask)) (string, string, error) {
	repoID, name, githubID, err := r.repository(ctx, repository)
	if err != nil {
		return "", "", err
	}
	lastNumber := 0
	seen := make(map[int64]bool)
	err = r.pages(ctx, remote.QueryRequest{Name: "gitcrawl.cluster-inputs.threads", Args: map[string]any{"repository": name}}, func(page remote.QueryResult) error {
		threads, err := remoteFullThreads(page)
		if err != nil {
			return errClusterInputRows
		}
		if r.maxThreads > 0 && len(threads) > r.maxThreads-r.threadsRead {
			return errClusterInputBound
		}
		r.threadsRead += len(threads)
		parents := make(map[int64][]clusterInputComment, len(threads))
		ids := make([]string, 0, len(threads))
		var pullIDs []int64
		for _, thread := range threads {
			if thread.RepoID != repoID || thread.Number <= lastNumber || seen[thread.ID] || thread.State != "open" ||
				thread.ClosedAtLocal != "" || thread.Kind != "issue" && thread.Kind != "pull_request" || strings.TrimSpace(thread.Title) == "" {
				return errClusterInputRows
			}
			lastNumber = thread.Number
			seen[thread.ID] = true
			parents[thread.ID] = nil
			ids = append(ids, strconv.FormatInt(thread.ID, 10))
			if r.pullDetails != nil && thread.Kind == "pull_request" {
				pullIDs = append(pullIDs, thread.ID)
			}
		}
		if len(ids) == 0 {
			return nil
		}
		if r.commentObservations != nil {
			if err := r.readCommentObservations(ctx, ids, parents); err != nil {
				return err
			}
		}
		if err := r.readComments(ctx, ids, parents); err != nil {
			return err
		}
		var observations map[int64]clusterPullDetailObservation
		if len(pullIDs) > 0 {
			observations, err = r.resolvePullDetails(ctx, page, pullIDs)
			if err != nil {
				return err
			}
		}
		for _, thread := range threads {
			if err := ctx.Err(); err != nil {
				return err
			}
			comments := parents[thread.ID]
			slices.SortFunc(comments, func(a, b clusterInputComment) int {
				if a.hasCreated != b.hasCreated {
					if a.hasCreated {
						return 1
					}
					return -1
				}
				if order := strings.Compare(a.comment.CreatedAtGitHub, b.comment.CreatedAtGitHub); order != 0 {
					return order
				}
				return cmp.Compare(a.comment.ID, b.comment.ID)
			})
			kept := make([]store.Comment, 0, len(comments))
			for _, c := range comments {
				kept = append(kept, c.comment)
			}
			var files []store.PullRequestFile
			var commits []store.PullRequestCommit
			if observation, ok := observations[thread.ID]; ok {
				files, commits, err = r.readPullDetailObservation(ctx, thread.ID, observation)
				if err != nil {
					return err
				}
			}
			doc := documents.BuildWithContext(thread, kept, files, commits)
			task, err := store.BuildEmbeddingTask(thread, doc, clusterInputBasis, model, "")
			if err != nil || task.ContentHash == "" {
				return errClusterInputRows
			}
			visit(thread, task)
		}
		return nil
	})
	return name, githubID, err
}

type clusterInputComment struct {
	comment    store.Comment
	hasCreated bool
}

func (r *clusterInputReader) readCommentObservations(ctx context.Context, ids []string, parents map[int64][]clusterInputComment) error {
	if len(ids) > r.rowsLeft {
		return errClusterInputBound
	}
	return r.pages(ctx, remote.QueryRequest{Name: "gitcrawl.cluster-inputs.comment-observations", Args: map[string]any{"threadIds": ids}}, func(page remote.QueryResult) error {
		cells, err := clusterInputCells(page, "thread_id", "comment_observation")
		if err != nil || len(cells) != len(ids) || page.Cursor != "" || page.Stats.NextCursor != "" ||
			page.Stats.ObservationOrder != "completed-publication/thread-id" {
			return errClusterInputRows
		}
		var lastID int64
		for _, row := range cells {
			id, valid := clusterInputID(row[0])
			_, requested := parents[id]
			if !valid || !requested || id <= lastID {
				return errClusterInputRows
			}
			lastID = id
			switch row[1] {
			case "current":
				r.commentObservations.Current++
			case "stale":
				r.commentObservations.Stale++
			case "unavailable":
				r.commentObservations.Unavailable++
			default:
				return errClusterInputRows
			}
		}
		return nil
	})
}

func (r *clusterInputReader) readComments(ctx context.Context, ids []string, parents map[int64][]clusterInputComment) error {
	seen := make(map[int64]bool)
	return r.pages(ctx, remote.QueryRequest{Name: "gitcrawl.cluster-inputs.comments", Args: map[string]any{"threadIds": ids}}, func(page remote.QueryResult) error {
		cells, err := clusterInputCells(page, "id", "thread_id", "body", "author_login", "is_bot", "created_at_gh", "deleted_at")
		if err != nil {
			return err
		}
		for _, row := range cells {
			id, idOK := clusterInputID(row[0])
			parent, parentOK := clusterInputID(row[1])
			body, bodyOK := row[2].(string)
			author, _ := row[3].(string)
			bot, botErr := strconv.ParseInt(clusterInputText(row[4]), 10, 64)
			created, hasCreated := row[5].(string)
			comments, selected := parents[parent]
			if !idOK || !parentOK || !bodyOK || botErr != nil || !selected || seen[id] {
				return errClusterInputRows
			}
			seen[id] = true
			r.comments++
			if bot != 0 || row[6] != nil {
				continue
			}
			parents[parent] = append(comments, clusterInputComment{
				comment: store.Comment{ID: id, Body: body, AuthorLogin: author, CreatedAtGitHub: created}, hasCreated: hasCreated,
			})
		}
		return nil
	})
}

func clusterInputCells(page remote.QueryResult, columns ...string) ([][]any, error) {
	positions := make(map[string]int, len(page.Columns))
	for i, column := range page.Columns {
		if _, exists := positions[column]; exists {
			return nil, errClusterInputRows
		}
		positions[column] = i
	}
	index := make([]int, len(columns))
	for i, column := range columns {
		position, ok := positions[column]
		if !ok {
			return nil, errClusterInputRows
		}
		index[i] = position
	}
	rows := make([][]any, 0, len(page.Rows))
	for _, row := range page.Rows {
		if len(row) != len(page.Columns) {
			return nil, errClusterInputRows
		}
		cells := make([]any, len(index))
		for i, position := range index {
			value := row[position]
			if _, ok := value.(string); value != nil && !ok {
				return nil, errClusterInputRows
			}
			cells[i] = value
		}
		rows = append(rows, cells)
	}
	return rows, nil
}

func clusterInputText(value any) string {
	s, _ := value.(string)
	return s
}

func clusterInputID(value any) (int64, bool) {
	text := clusterInputText(value)
	id, err := strconv.ParseInt(text, 10, 64)
	return id, err == nil && id > 0 && strconv.FormatInt(id, 10) == text
}

// The configured archive client owns authorization and redirect policy. Bound
// each response and charge its entire decoded HTTP body before JSON decoding.
type clusterInputTransport struct {
	base        http.RoundTripper
	left        *int64
	maxResponse int64
}

func clusterInputHTTPClient(original *http.Client, left *int64, maxResponse int64) *http.Client {
	client := http.Client{Timeout: 30 * time.Second}
	if original != nil {
		client = *original
	}
	transport := client.Transport
	if transport == nil {
		transport = http.DefaultTransport
	}
	client.Transport = clusterInputTransport{base: transport, left: left, maxResponse: maxResponse}
	return &client
}

func (t clusterInputTransport) RoundTrip(req *http.Request) (*http.Response, error) {
	limit := *t.left
	if t.maxResponse > 0 {
		limit = min(limit, t.maxResponse)
	}
	if limit <= 0 {
		return nil, errClusterInputBound
	}
	resp, err := t.base.RoundTrip(req)
	if err != nil {
		return nil, err
	}
	defer resp.Body.Close()
	if resp.ContentLength > limit {
		return nil, errClusterInputBound
	}
	bounded := &io.LimitedReader{R: resp.Body, N: limit}
	body, err := io.ReadAll(bounded)
	if err != nil {
		return nil, err
	}
	if bounded.N == 0 {
		var extra [1]byte
		if n, err := io.ReadFull(resp.Body, extra[:]); n != 0 {
			return nil, errClusterInputBound
		} else if err != io.EOF {
			return nil, err
		}
	}
	*t.left -= int64(len(body))
	resp.Body = io.NopCloser(bytes.NewReader(body))
	return resp, nil
}
