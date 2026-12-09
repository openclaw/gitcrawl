package github

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"net/url"
	"strconv"
	"strings"
	"sync"
	"time"
)

// Reporter receives synchronous request progress. A reporter used by a
// reserve-guarded client must not call back into that same Client.
type Reporter func(message string)

type Client struct {
	pageCacheDir         string
	forceRefresh         bool
	httpClient           *http.Client
	baseURL              string
	graphQLURL           string
	token                string
	tokenProvider        func(context.Context) (string, error)
	userAgent            string
	pageDelay            time.Duration
	rateLimit            RateLimitObserver
	reserve              *rateLimitReserve
	appQuota             *appQuota
	graphQLResponseLimit int64
	graphQLQuotaGuard    bool
	orgBalance           *orgObservedBalance
	orgExpansion         bool // fresh GraphQL observation at each expansion content dispatch
	graphQLRequestCost   int
}

type Options struct {
	// PageCacheDir enables disposable, credential-partitioned REST listing caches.
	PageCacheDir         string
	ForceRefresh         bool
	GraphQLResponseLimit int64
	GraphQLQuotaGuard    bool
	Token                string
	// TokenProvider exclusively selects credentials immediately before dispatch.
	TokenProvider func(context.Context) (string, error)
	BaseURL       string
	UserAgent     string
	HTTPClient    *http.Client
	PageDelay     time.Duration
	RateLimit     RateLimitObserver
	// RateLimitReserve preserves a best-effort observed floor for the shared
	// token. Unless GraphQLQuotaGuard uses explicit observed GraphQL quota,
	// guarded requests refresh /rate_limit before dispatch so other token
	// consumers are observed, but unrelated consumers cannot be locked between
	// that probe and dispatch.
	RateLimitReserve  int
	InitialRateLimits []RateLimitSnapshot
}

// RateLimitObserver receives synchronous quota snapshots. An observer used by
// a reserve-guarded client must not call back into that same Client.
type RateLimitObserver func(token string, snapshot RateLimitSnapshot)

type RateLimitSnapshot struct {
	Host      string
	Limit     int
	Remaining int
	ResetAt   time.Time
	Resource  string
}

type RateLimitReserveError struct {
	RateLimit RateLimitSnapshot
	Reserve   int
}

func (e *RateLimitReserveError) Error() string {
	return fmt.Sprintf(
		"github %s rate limit reserve %d reached with %d remaining",
		e.RateLimit.Resource,
		e.Reserve,
		e.RateLimit.Remaining,
	)
}

type rateLimitReserve struct {
	requestMu sync.Mutex
	mu        sync.Mutex
	reserve   int
	percent   int
	snapshots map[string]RateLimitSnapshot
	// GraphQL response evidence must survive REST snapshot replacement and
	// upward provider anomalies until the observed reset boundary has passed.
	graphqlObservedAt time.Time // advisory freshness only; never extends dispatch validity
	graphqlObserved   RateLimitSnapshot
	graphqlToken      string
}

type graphQLQuotaProbeKey struct{}
type graphQLRequestEstimateKey struct{}

func (r *rateLimitReserve) bindGraphQLToken(token string) {
	if r == nil {
		return
	}
	r.mu.Lock()
	defer r.mu.Unlock()
	if r.graphqlToken != token {
		r.graphqlObserved = RateLimitSnapshot{}
		r.graphqlObservedAt = time.Time{}
		r.graphqlToken = token
	}
}

func (r *rateLimitReserve) beforeObservedGraphQL(token string, cost int, budget *orgDispatchBudget) error {
	if r == nil {
		return requestFailureAt("dispatch_guard", "quota_guard_missing", fmt.Errorf("observed GraphQL quota guard required"))
	}
	r.mu.Lock()
	defer r.mu.Unlock()
	q := r.graphqlObserved
	if token != r.graphqlToken {
		return requestFailureAt("dispatch_guard", "credential_changed", fmt.Errorf("GraphQL credential changed; quota probe required"))
	}
	if q.Resource != "graphql" || !q.ResetAt.After(time.Now()) {
		return requestFailureAt("dispatch_guard", "quota_observation_stale", fmt.Errorf("fresh observed GraphQL quota required"))
	}
	floor, err := r.floor(q)
	if err != nil {
		return err
	}
	if q.Remaining-cost < floor {
		return &RateLimitReserveError{RateLimit: q, Reserve: floor}
	}
	r.graphqlObserved.Remaining -= cost
	if budget != nil && token != "" {
		budget.budget, budget.budgetAt = r.graphqlObserved, r.graphqlObservedAt
	}
	return nil
}

type rateLimitRequestLockKey struct{}

type rateLimitStatusExpiredError struct {
	RateLimit RateLimitSnapshot
}

func (e *rateLimitStatusExpiredError) Error() string {
	return fmt.Sprintf("github %s rate limit status expired at %s", e.RateLimit.Resource, e.RateLimit.ResetAt.Format(time.RFC3339))
}

type ListIssuesOptions struct {
	State         string
	Since         string
	Limit         int
	ExpectedTotal int
}

type ListWorkflowRunsOptions struct {
	Branch  string
	HeadSHA string
	Limit   int
}

type RequestError struct {
	Method  string
	URL     string
	Status  int
	Body    string
	Headers http.Header
}

func (e *RequestError) Error() string {
	if e.Body == "" {
		return fmt.Sprintf("github %s %s failed with status %d", e.Method, e.URL, e.Status)
	}
	return fmt.Sprintf("github %s %s failed with status %d: %s", e.Method, e.URL, e.Status, e.Body)
}

func New(options Options) *Client {
	baseURL := strings.TrimRight(options.BaseURL, "/")
	if baseURL == "" {
		baseURL = "https://api.github.com"
	}
	httpClient := options.HTTPClient
	if httpClient == nil {
		httpClient = &http.Client{Timeout: 30 * time.Second}
	}
	userAgent := options.UserAgent
	if userAgent == "" {
		userAgent = "gitcrawl"
	}
	client := &Client{
		pageCacheDir:         options.PageCacheDir,
		forceRefresh:         options.ForceRefresh,
		httpClient:           httpClient,
		baseURL:              baseURL,
		graphQLURL:           graphQLURLForBaseURL(baseURL),
		token:                options.Token,
		tokenProvider:        options.TokenProvider,
		userAgent:            userAgent,
		pageDelay:            options.PageDelay,
		graphQLResponseLimit: options.GraphQLResponseLimit,
		graphQLQuotaGuard:    options.GraphQLQuotaGuard,
		rateLimit:            options.RateLimit,
	}
	if options.RateLimitReserve > 0 {
		client.reserve = newRateLimitReserve(options.RateLimitReserve, options.InitialRateLimits)
	}
	return client
}

func newRateLimitReserve(reserve int, initial []RateLimitSnapshot) *rateLimitReserve {
	guard := &rateLimitReserve{
		reserve:   reserve,
		snapshots: make(map[string]RateLimitSnapshot, len(initial)),
	}
	guard.replace(initial)
	return guard
}

func (r *rateLimitReserve) beforeRequest(resource string, cost int) error {
	if r == nil || cost <= 0 {
		return nil
	}
	r.mu.Lock()
	defer r.mu.Unlock()
	snapshot, ok := r.snapshots[resource]
	if !ok {
		return requestFailureAt("dispatch_guard", "quota_snapshot_missing", fmt.Errorf("github %s rate limit status unavailable; cannot preserve reserve %d", resource, r.reserve))
	}
	if !snapshot.ResetAt.IsZero() && !time.Now().UTC().Before(snapshot.ResetAt) {
		return &rateLimitStatusExpiredError{RateLimit: snapshot}
	}
	floor, err := r.floor(snapshot)
	if err != nil {
		return err
	}
	if snapshot.Remaining-cost < floor {
		return &RateLimitReserveError{RateLimit: snapshot, Reserve: floor}
	}
	snapshot.Remaining -= cost
	r.snapshots[resource] = snapshot
	return nil
}

func (r *rateLimitReserve) floor(snapshot RateLimitSnapshot) (int, error) {
	if r.percent == 0 {
		return r.reserve, nil
	}
	if snapshot.Limit <= 0 || snapshot.Remaining < 0 || snapshot.Remaining > snapshot.Limit || !snapshot.ResetAt.After(time.Now()) {
		return 0, errors.New("fresh GitHub installation quota limit, remaining and reset required")
	}
	// Split the calculation so an oversized provider limit cannot wrap the floor.
	return max(r.reserve, (snapshot.Limit/100)*r.percent+(snapshot.Limit%100*r.percent+99)/100), nil
}

func (r *rateLimitReserve) observe(snapshot RateLimitSnapshot) {
	if r == nil || strings.TrimSpace(snapshot.Resource) == "" {
		return
	}
	r.mu.Lock()
	defer r.mu.Unlock()
	r.snapshots[snapshot.Resource] = snapshot
}

func (r *rateLimitReserve) observeGraphQL(snapshot RateLimitSnapshot, now time.Time) RateLimitSnapshot {
	if r == nil || snapshot.Remaining < 0 || !snapshot.ResetAt.After(now) {
		return snapshot
	}
	r.mu.Lock()
	defer r.mu.Unlock()
	previous := r.graphqlObserved
	nearbyLaterReset := !previous.ResetAt.IsZero() && snapshot.ResetAt.After(previous.ResetAt) && snapshot.ResetAt.Sub(previous.ResetAt) <= time.Minute
	if previous.ResetAt.After(now) || nearbyLaterReset {
		snapshot.Remaining = min(snapshot.Remaining, previous.Remaining)
		// A shifted reset timestamp before the prior boundary is not a new
		// window. Wait through both boundaries before accepting a refill.
		// An early sample of the next hourly window must not postpone the
		// current boundary by another hour. Only nearby reset jitter extends it.
		if previous.ResetAt.After(snapshot.ResetAt) || snapshot.ResetAt.Sub(previous.ResetAt) > time.Minute {
			snapshot.ResetAt = previous.ResetAt
		}
	}
	r.graphqlObserved = snapshot
	r.graphqlObservedAt = now
	return snapshot
}

func (r *rateLimitReserve) replace(snapshots []RateLimitSnapshot) {
	if r == nil {
		return
	}
	r.mu.Lock()
	defer r.mu.Unlock()
	r.snapshots = make(map[string]RateLimitSnapshot, len(snapshots))
	for _, snapshot := range snapshots {
		if strings.TrimSpace(snapshot.Resource) != "" {
			r.snapshots[snapshot.Resource] = snapshot
		}
	}
}

func (r *rateLimitReserve) snapshot(resource string) (RateLimitSnapshot, bool) {
	if r == nil {
		return RateLimitSnapshot{}, false
	}
	r.mu.Lock()
	defer r.mu.Unlock()
	snapshot, ok := r.snapshots[resource]
	return snapshot, ok
}

func (c *Client) GetRepo(ctx context.Context, owner, repo string, reporter Reporter) (map[string]any, error) {
	var out map[string]any
	if err := c.doJSON(ctx, http.MethodGet, fmt.Sprintf("/repos/%s/%s", pathEscape(owner), pathEscape(repo)), nil, reporter, &out); err != nil {
		return nil, err
	}
	if app, ok := c.httpClient.Transport.(*appReadTransport); ok {
		encoded, _ := json.Marshal(out)
		var repository appRepository
		id, _ := strconv.ParseInt(app.repositoryID, 10, 64)
		if json.Unmarshal(encoded, &repository) != nil || !repository.matches(AcquisitionApp{RepositoryID: id, Repository: strings.TrimPrefix(app.repositoryPath, "/repos/")}) {
			return nil, errors.New("public repository identity changed before acquisition")
		}
	}
	return out, nil
}

func (c *Client) GetRateLimits(ctx context.Context, reporter Reporter) ([]RateLimitSnapshot, error) {
	// A standalone quota read cannot carry an earlier content endorsement.
	// Nested REST admission probes use getRateLimits directly.
	c.DiscardOrgContent()
	snapshots, _, err := c.getRateLimits(ctx, reporter, nil)
	return snapshots, err
}

func (c *Client) getRateLimits(ctx context.Context, reporter Reporter, selectedToken *string) ([]RateLimitSnapshot, string, error) {
	if c.reserve != nil {
		lockedReserve, _ := ctx.Value(rateLimitRequestLockKey{}).(*rateLimitReserve)
		if lockedReserve != c.reserve {
			c.reserve.requestMu.Lock()
			defer c.reserve.requestMu.Unlock()
			ctx = context.WithValue(ctx, rateLimitRequestLockKey{}, c.reserve)
		}
	}
	var payload struct {
		Resources map[string]struct {
			Limit     int   `json:"limit"`
			Remaining int   `json:"remaining"`
			Reset     int64 `json:"reset"`
		} `json:"resources"`
	}
	resp, err := c.doWithToken(ctx, http.MethodGet, "/rate_limit", nil, reporter, selectedToken)
	if err != nil {
		return nil, "", err
	}
	defer resp.Body.Close()
	if err := json.NewDecoder(resp.Body).Decode(&payload); err != nil {
		return nil, "", requestFailureAt("rest_quota_decode", "", fmt.Errorf("decode github response: %w", err))
	}
	token := strings.TrimPrefix(resp.Request.Header.Get("Authorization"), "Bearer ")
	host := rateLimitHostForBaseURL(c.baseURL)
	out := make([]RateLimitSnapshot, 0, len(payload.Resources))
	for resource, value := range payload.Resources {
		snapshot := RateLimitSnapshot{
			Host:      host,
			Limit:     value.Limit,
			Remaining: value.Remaining,
			Resource:  resource,
		}
		if value.Reset > 0 {
			snapshot.ResetAt = time.Unix(value.Reset, 0).UTC()
		}
		out = append(out, snapshot)
	}
	c.reserve.replace(out)
	if c.rateLimit != nil {
		for _, snapshot := range out {
			if snapshot.Resource == "core" {
				c.rateLimit(token, snapshot)
				break
			}
		}
	}
	return out, token, nil
}

func (c *Client) GetIssue(ctx context.Context, owner, repo string, number int, reporter Reporter) (map[string]any, error) {
	var out map[string]any
	path := fmt.Sprintf("/repos/%s/%s/issues/%d", pathEscape(owner), pathEscape(repo), number)
	if err := c.doJSON(ctx, http.MethodGet, path, nil, reporter, &out); err != nil {
		return nil, err
	}
	return out, nil
}

func (c *Client) GetPull(ctx context.Context, owner, repo string, number int, reporter Reporter) (map[string]any, error) {
	var out map[string]any
	path := fmt.Sprintf("/repos/%s/%s/pulls/%d", pathEscape(owner), pathEscape(repo), number)
	if err := c.doJSON(ctx, http.MethodGet, path, nil, reporter, &out); err != nil {
		return nil, err
	}
	return out, nil
}

func (c *Client) ListRepositoryIssues(ctx context.Context, owner, repo string, options ListIssuesOptions, reporter Reporter) ([]map[string]any, error) {
	values := url.Values{}
	state := strings.TrimSpace(options.State)
	if state == "" {
		state = "open"
	}
	values.Set("state", state)
	values.Set("sort", "updated")
	values.Set("direction", "desc")
	values.Set("per_page", "100")
	if options.Since != "" {
		values.Set("since", options.Since)
	}
	path := fmt.Sprintf("/repos/%s/%s/issues?%s", pathEscape(owner), pathEscape(repo), values.Encode())
	return c.paginate(ctx, path, options.Limit, options.ExpectedTotal, reporter)
}

func (c *Client) ListIssueComments(ctx context.Context, owner, repo string, number int, reporter Reporter) ([]map[string]any, error) {
	path := fmt.Sprintf("/repos/%s/%s/issues/%d/comments?per_page=100", pathEscape(owner), pathEscape(repo), number)
	return c.paginate(ctx, path, 0, 0, reporter)
}

func (c *Client) ListPullReviews(ctx context.Context, owner, repo string, number int, reporter Reporter) ([]map[string]any, error) {
	path := fmt.Sprintf("/repos/%s/%s/pulls/%d/reviews?per_page=100", pathEscape(owner), pathEscape(repo), number)
	rows, err := c.paginate(ctx, path, 0, 0, reporter)
	if err != nil {
		return nil, err
	}
	return withoutPendingReviews(rows), nil
}

func (c *Client) ListPullReviewComments(ctx context.Context, owner, repo string, number int, reporter Reporter) ([]map[string]any, error) {
	path := fmt.Sprintf("/repos/%s/%s/pulls/%d/comments?per_page=100", pathEscape(owner), pathEscape(repo), number)
	return c.paginate(ctx, path, 0, 0, reporter)
}

func (c *Client) ListPullFiles(ctx context.Context, owner, repo string, number int, reporter Reporter) ([]map[string]any, error) {
	return c.listPullDetails(ctx, owner, repo, number, "pull_file", reporter)
}

func (c *Client) ListPullCommits(ctx context.Context, owner, repo string, number int, reporter Reporter) ([]map[string]any, error) {
	return c.listPullDetails(ctx, owner, repo, number, "pull_commit", reporter)
}

func (c *Client) listPullDetails(ctx context.Context, owner, repo string, number int, family string, reporter Reporter) ([]map[string]any, error) {
	path, query, err := (RESTPageRequest{Owner: owner, Repo: repo, Family: family, Number: number, PerPage: 100}).resource()
	if err != nil {
		return nil, err
	}
	return c.paginate(ctx, path+"?"+query.Encode(), 0, 0, reporter)
}

func (c *Client) ListCommitCheckRuns(ctx context.Context, owner, repo, ref string, reporter Reporter) ([]map[string]any, error) {
	path := fmt.Sprintf("/repos/%s/%s/commits/%s/check-runs?per_page=100", pathEscape(owner), pathEscape(repo), pathEscape(ref))
	return c.paginateEnvelope(ctx, path, 0, 0, "check_runs", reporter)
}

func (c *Client) ListWorkflowRuns(ctx context.Context, owner, repo string, options ListWorkflowRunsOptions, reporter Reporter) ([]map[string]any, error) {
	values := url.Values{}
	values.Set("per_page", "100")
	if options.Branch != "" {
		values.Set("branch", options.Branch)
	}
	if options.HeadSHA != "" {
		values.Set("head_sha", options.HeadSHA)
	}
	path := fmt.Sprintf("/repos/%s/%s/actions/runs?%s", pathEscape(owner), pathEscape(repo), values.Encode())
	return c.paginateEnvelope(ctx, path, options.Limit, 0, "workflow_runs", reporter)
}

func (c *Client) GetWorkflowRun(
	ctx context.Context,
	owner string,
	repo string,
	runID string,
	reporter Reporter,
) (map[string]any, error) {
	path := fmt.Sprintf(
		"/repos/%s/%s/actions/runs/%s",
		pathEscape(owner),
		pathEscape(repo),
		pathEscape(runID),
	)
	var run map[string]any
	if err := c.doJSON(ctx, http.MethodGet, path, nil, reporter, &run); err != nil {
		return nil, err
	}
	return run, nil
}

func (c *Client) paginate(ctx context.Context, firstPath string, limit int, expectedItems int, reporter Reporter) ([]map[string]any, error) {
	return c.paginatePages(ctx, firstPath, limit, expectedItems, reporter, func(resp *http.Response) ([]map[string]any, error) {
		var rows []map[string]any
		if err := decodeJSON(resp.Body, &rows); err != nil {
			return nil, fmt.Errorf("decode github page: %w", err)
		}
		return rows, nil
	})
}

func (c *Client) paginateEnvelope(ctx context.Context, firstPath string, limit int, expectedItems int, field string, reporter Reporter) ([]map[string]any, error) {
	return c.paginatePages(ctx, firstPath, limit, expectedItems, reporter, func(resp *http.Response) ([]map[string]any, error) {
		var payload map[string]json.RawMessage
		if err := json.NewDecoder(resp.Body).Decode(&payload); err != nil {
			return nil, fmt.Errorf("decode github page: %w", err)
		}
		raw, ok := payload[field]
		if !ok {
			return nil, fmt.Errorf("decode github page: missing %q", field)
		}
		var rows []map[string]any
		if err := decodeJSON(bytes.NewReader(raw), &rows); err != nil {
			return nil, fmt.Errorf("decode github page %q: %w", field, err)
		}
		return rows, nil
	})
}

func (c *Client) paginatePages(ctx context.Context, firstPath string, limit int, expectedItems int, reporter Reporter, decode func(*http.Response) ([]map[string]any, error)) ([]map[string]any, error) {
	var fixed *url.URL
	if _, app := c.httpClient.Transport.(*appReadTransport); app {
		var err error
		fixed, err = url.Parse(firstPath)
		if err != nil {
			return nil, err
		}
	}
	var out []map[string]any
	nextPath := firstPath
	visited := make(map[string]struct{})
	page := 0
	totalPages := 0
	if expectedItems > 0 {
		totalPages = (expectedItems + 99) / 100
	}
	for nextPath != "" {
		visited[nextPath] = struct{}{}
		page++
		resp, err := c.do(ctx, http.MethodGet, nextPath, nil, reporter)
		if err != nil {
			var oversized *octopoolResponseTooLargeError
			if errors.As(err, &oversized) {
				first, parseErr := url.Parse(firstPath)
				if parseErr == nil {
					query := first.Query()
					size, _ := strconv.Atoi(query.Get("per_page"))
					if size > 1 && size <= 100 && (query.Get("page") == "" || query.Get("page") == "1") {
						// Restart the original range: resizing a later page's offset
						// would skip or repeat rows. Discard this partial result and
						// follow the smaller pages' own Link chain down to size one.
						query.Set("per_page", strconv.Itoa(max(1, size/10)))
						first.RawQuery = query.Encode()
						return c.paginatePages(ctx, first.String(), limit, expectedItems, reporter, decode)
					}
				}
			}
			return nil, err
		}
		rows, err := decode(resp)
		if err != nil {
			_ = resp.Body.Close()
			return nil, err
		}
		_ = resp.Body.Close()
		if limit > 0 && len(out)+len(rows) > limit {
			rows = rows[:limit-len(out)]
		}
		out = append(out, rows...)
		linkHeader := resp.Header.Get("Link")
		if last := lastPage(linkHeader); last > totalPages {
			totalPages = last
		}
		if totalPages > 0 && page > totalPages {
			totalPages = page
		}
		if totalPages > 0 {
			reporter.Printf("[github] page %d/%d fetched count=%d accumulated=%d", page, totalPages, len(rows), len(out))
		} else {
			reporter.Printf("[github] page %d fetched count=%d accumulated=%d", page, len(rows), len(out))
		}
		if fixed != nil {
			nextPath, err = c.restPageNext(linkHeader, fixed.EscapedPath(), fixed.Query())
			if err != nil {
				return nil, err
			}
		} else {
			nextPath = nextPage(linkHeader, c.baseURL)
		}
		if limit > 0 && len(out) >= limit {
			break
		}
		if _, repeated := visited[nextPath]; repeated {
			return nil, fmt.Errorf("github pagination repeated next link")
		}
		if nextPath != "" && c.pageDelay > 0 {
			select {
			case <-ctx.Done():
				return nil, ctx.Err()
			case <-time.After(c.pageDelay):
			}
		}
	}
	return out, nil
}

func decodeJSON(reader io.Reader, out any) error {
	// Preserve provider IDs before untyped maps reach persistence.
	decoder := json.NewDecoder(reader)
	decoder.UseNumber()
	return decoder.Decode(out)
}

func (c *Client) doJSON(ctx context.Context, method, path string, body io.Reader, reporter Reporter, out any) error {
	resp, err := c.do(ctx, method, path, body, reporter)
	if err != nil {
		return err
	}
	defer resp.Body.Close()
	if err := decodeJSON(resp.Body, out); err != nil {
		return fmt.Errorf("decode github response: %w", err)
	}
	return nil
}

func (c *Client) do(ctx context.Context, method, path string, body io.Reader, reporter Reporter) (*http.Response, error) {
	return c.doWithToken(ctx, method, path, body, reporter, nil)
}

func (c *Client) doWithToken(ctx context.Context, method, path string, body io.Reader, reporter Reporter, selectedToken *string) (*http.Response, error) {
	var relayBudget *octopoolReadBudget
	if _, ok := c.httpClient.Transport.(*octopoolTransport); ok {
		relayBudget = &octopoolReadBudget{}
		ctx = context.WithValue(ctx, octopoolReadBudgetKey{}, relayBudget)
	}
	var bodyBytes []byte
	if body != nil {
		var err error
		bodyBytes, err = io.ReadAll(body)
		if err != nil {
			return nil, fmt.Errorf("read github request body: %w", err)
		}
	}
	bodyReader := func() io.Reader {
		if body == nil {
			return nil
		}
		return bytes.NewReader(bodyBytes)
	}
	fullURL := path
	if !isAbsoluteURL(path) {
		fullURL = c.baseURL + path
	}
	_, cost := c.requestRateLimit(method, fullURL)
	// Quota probes can recursively enter this method from doOnce. Keep their
	// existing policy separate from retries of read-only content requests.
	retryContent := method == http.MethodGet && body == nil && cost > 0
	maxAttempts := 2
	if retryContent {
		maxAttempts = 3
	}
	rateLimitRetried, contentRetries := false, 0
	cacheRetried := false
	for attempt := 1; ; attempt++ {
		resp, err := c.doOnce(ctx, method, path, bodyReader(), reporter, selectedToken)
		if err == nil {
			return resp, nil
		}
		if failure, ok := err.(*RequestError); ok && method == http.MethodGet && c.pageCacheDir != "" && failure.Status == http.StatusNotModified && !cacheRetried {
			cacheRetried = true
			ctx = context.WithValue(ctx, pageCacheRecoveryKey{}, true)
			continue
		}
		if c.orgExpansion || ctx.Value(orgWatchReadKey{}) != nil {
			return nil, err
		}
		if ctx.Err() != nil {
			return nil, err
		}
		if attempt >= maxAttempts || relayBudget != nil && relayBudget.posts >= 3 {
			return nil, err
		}
		wait, limited := rateLimitWait(err)
		if limited {
			// Expansion is scheduled by the archive owner, not a foreground retry.
			if c.orgExpansion || rateLimitRetried {
				return nil, err
			}
			rateLimitRetried = true
			// Preserve the existing rate-limit retry's token-selection policy.
			selectedToken = nil
			reporter.Printf("[github] rate-limit retry wait=%s", wait.Round(time.Second))
		} else {
			if !retryContent {
				return nil, err
			}
			var ok bool
			wait, ok = contentRetryWait(err, contentRetries)
			if !ok {
				return nil, err
			}
			if deadline, ok := ctx.Deadline(); ok && time.Until(deadline) <= wait {
				return nil, err
			}
			contentRetries++
			reporter.Printf("[github] transient content retry attempt=%d/3 wait=%s", attempt+1, wait)
		}
		timer := time.NewTimer(wait)
		select {
		case <-ctx.Done():
			timer.Stop()
			return nil, ctx.Err()
		case <-timer.C:
		}
	}
}

func contentRetryWait(err error, retries int) (time.Duration, bool) {
	const backoff = 250 * time.Millisecond
	if failure, ok := err.(*requestFailure); ok && failure.stage == "transport" &&
		errors.Is(failure.cause, errAppReadInterrupted) {
		// The next doOnce probes quota again before spending a second request.
		return backoff, retries == 0
	}
	// Do not unwrap: a nested HTTP failure from quota/token/origin preflight
	// is not evidence that the requested content GET was dispatched.
	failure, ok := err.(*RequestError)
	if !ok || failure.Method != http.MethodGet ||
		(failure.Status != 502 && failure.Status != 503 && failure.Status != 504) {
		return 0, false
	}
	wait := backoff * time.Duration(1<<retries)
	if hint := strings.TrimSpace(failure.Headers.Get("Retry-After")); hint != "" {
		var requested time.Duration
		if seconds, err := strconv.ParseUint(hint, 10, 64); err == nil {
			if seconds > 2 {
				return 0, false
			}
			requested = time.Duration(seconds) * time.Second
		} else if at, err := http.ParseTime(hint); err == nil {
			requested = time.Until(at)
		} else {
			return 0, false
		}
		if requested > 2*time.Second {
			return 0, false
		}
		if requested > wait {
			wait = requested
		}
	}
	return wait, true
}

func (c *Client) doOnce(ctx context.Context, method, path string, body io.Reader, reporter Reporter, selectedToken *string) (*http.Response, error) {
	fullURL := path
	if !isAbsoluteURL(path) {
		fullURL = c.baseURL + path
	}
	if c.tokenProvider != nil {
		target, targetErr := url.Parse(fullURL)
		origin, originErr := url.Parse(c.baseURL)
		if targetErr != nil || originErr != nil || target.User != nil || origin.Host == "" ||
			(target.Scheme != "https" && target.Scheme != "http") ||
			!strings.EqualFold(target.Scheme, origin.Scheme) || !strings.EqualFold(target.Host, origin.Host) {
			return nil, requestFailureAt("dispatch_guard", "origin_mismatch", errors.New("GitHub token provider requires the configured API origin"))
		}
	}
	resource, cost := c.requestRateLimit(method, fullURL)
	if c.appQuota != nil && c.graphQLQuotaGuard && resource == "graphql" {
		return nil, errors.New("shared GitHub App quota requires the REST quota endpoint")
	}
	var shared *appQuotaRequest
	if c.appQuota != nil && cost > 0 {
		var err error
		shared, err = c.appQuota.acquire(ctx, resource)
		if err != nil {
			return nil, err
		}
		defer func() {
			if shared != nil {
				shared.close()
			}
		}()
	}
	if c.reserve != nil {
		lockedReserve, _ := ctx.Value(rateLimitRequestLockKey{}).(*rateLimitReserve)
		if lockedReserve != c.reserve {
			c.reserve.requestMu.Lock()
			defer c.reserve.requestMu.Unlock()
			ctx = context.WithValue(ctx, rateLimitRequestLockKey{}, c.reserve)
		}
	}
	var probeToken string
	observedGraphQL := c.graphQLQuotaGuard && resource == "graphql"
	if c.reserve != nil && cost > 0 && !observedGraphQL {
		var err error
		_, probeToken, err = c.getRateLimits(ctx, reporter, nil)
		if err != nil {
			return nil, requestFailureAt("rest_preflight", "", fmt.Errorf("refresh GitHub rate limit status: %w", err))
		}
	}
	token := c.token
	if selectedToken != nil {
		token = *selectedToken
	} else {
		var err error
		token, err = c.requestToken(ctx)
		if err != nil {
			return nil, err
		}
	}
	if c.tokenProvider != nil && c.reserve != nil && cost > 0 && !observedGraphQL && token != probeToken {
		// A new token cannot spend the previous token's quota. Allow one new
		// probe, then reject further rotation before the protected request.
		_, probeToken, err := c.getRateLimits(ctx, reporter, &token)
		if err != nil {
			return nil, requestFailureAt("rest_preflight", "", fmt.Errorf("refresh GitHub rate limit status: %w", err))
		}
		token, err = c.requestToken(ctx)
		if err != nil {
			return nil, err
		}
		if token != probeToken {
			return nil, requestFailureAt("dispatch_guard", "credential_changed", errors.New("GitHub token changed during rate limit reservation"))
		}
	}
	var budget orgDispatchBudget
	if observedGraphQL {
		probe, _ := ctx.Value(graphQLQuotaProbeKey{}).(bool)
		if probe {
			c.reserve.bindGraphQLToken(token)
		} else if c.orgExpansion {
			// The REST graphql counter is not authoritative for analytics. Use
			// the same credential for the GraphQL probe and content admission,
			// inside this dispatch lock, on every page and retry.
			if err := c.refreshExpiredGraphQLQuota(ctx, token, cost, &budget); err != nil {
				return nil, requestFailureAt("graphql_quota_refresh", "", err)
			}
		} else if err := c.reserve.beforeObservedGraphQL(token, cost, nil); err != nil {
			return nil, err
		}
	} else if err := c.reserveAppQuota(resource, cost, shared); err != nil {
		var expired *rateLimitStatusExpiredError
		isExpired := errors.As(err, &expired)
		if isExpired && resource == "graphql" && shared == nil {
			if err := c.refreshExpiredGraphQLQuota(ctx, token, cost, nil); err != nil {
				return nil, requestFailureAt("graphql_quota_refresh", "", err)
			}
		} else if _, app := c.httpClient.Transport.(*appReadTransport); app && isExpired && (resource == "core" || shared != nil) {
			if err := c.refreshExpiredAppQuotaFromREST(ctx, reporter, token, resource, cost, shared); err != nil {
				return nil, err
			}
		} else {
			if c.tokenProvider != nil || !isExpired {
				return nil, requestFailureAt("dispatch_guard", "", err)
			}
			_, refreshErr := c.GetRateLimits(ctx, reporter)
			if refreshErr != nil {
				return nil, requestFailureAt("rest_preflight", "", fmt.Errorf("refresh GitHub rate limit status: %w", refreshErr))
			}
			if err := c.reserve.beforeRequest(resource, cost); err != nil {
				return nil, err
			}
		}
	}
	if resource == "graphql" && !observedGraphQL {
		c.reserve.bindGraphQLToken(token)
	}
	req, err := http.NewRequestWithContext(ctx, method, fullURL, body)
	if err != nil {
		return nil, err
	}
	req.Header.Set("Accept", "application/vnd.github+json")
	req.Header.Set("X-GitHub-Api-Version", "2022-11-28")
	req.Header.Set("User-Agent", c.userAgent)
	if body != nil {
		req.Header.Set("Content-Type", "application/json")
	}
	if token != "" {
		req.Header.Set("Authorization", "Bearer "+token)
	}
	cachePath, cached := c.cachedPageRequest(req)
	reporter.Printf("[github] request %s %s", method, path)
	req, attempt := c.orgQuotaDispatch(req, token, resource, cost, budget)
	resp, err := c.guardedHTTPClient().Do(req)
	if err != nil {
		if resp == nil {
			attempt.mark("unanswered")
		} else {
			attempt.mark("no_usable_response")
		}
		var oversized *octopoolResponseTooLargeError
		if errors.As(err, &oversized) {
			return nil, oversized
		}
		return nil, requestFailureAt("transport", "", fmt.Errorf("github request: %w", err))
	}
	switch {
	case resp.StatusCode < 200 || resp.StatusCode >= 300:
		attempt.mark("non_success_response")
	case resource == "core" && cost == 0:
		attempt.mark("quota_preflight_no_window")
	default:
		attempt.mark("response_without_window")
	}
	if resource == "core" && cost > 0 {
		attempt.coreResponse(resp)
	}
	responseResource, responseCost := c.requestRateLimit(resp.Request.Method, resp.Request.URL.String())
	responseToken := strings.TrimPrefix(resp.Request.Header.Get("Authorization"), "Bearer ")
	observed := responseCost > 0 && c.observeRateLimit(responseToken, resp.Header, responseResource)
	if responseCost > 0 && !observed {
		c.observeReservedRateLimit(responseToken, responseResource)
	}
	headerResource := strings.TrimSpace(resp.Header.Get("X-RateLimit-Resource"))
	if shared != nil && observed && responseResource == resource && (headerResource == "" || headerResource == resource) {
		snapshot, _ := c.reserve.snapshot(resource)
		if floor, err := c.reserve.floor(snapshot); err == nil {
			if err := shared.settle(snapshot, floor); err != nil {
				resp.Body.Close()
				return nil, fmt.Errorf("settle shared GitHub App quota: %w", err)
			}
		}
	}
	if resp.StatusCode == http.StatusNotModified && cached != nil {
		applyCachedPage(resp, cached)
	} else if resp.StatusCode == http.StatusOK {
		captureCachedPage(cachePath, resp)
	}
	if resp.StatusCode >= 200 && resp.StatusCode < 300 {
		if shared != nil && resource == "graphql" && shared.cost > 0 {
			if owner, ok := ctx.Value(appQuotaGraphQLRequestKey{}).(**appQuotaRequest); ok {
				// The GraphQL decoder closes the lease after reading the bounded response.
				*owner, shared = shared, nil
			}
		}
		return resp, nil
	}
	defer resp.Body.Close()
	data, _ := io.ReadAll(io.LimitReader(resp.Body, 4096))
	if _, scoped := orgRepository(ctx); scoped || c.orgExpansion || ctx.Value(orgWatchReadKey{}) != nil {
		// Provider prose and redirect/pagination headers can contain private names.
		safe := orgSchedulingHeaders(resp.Header)
		body := ""
		if strings.Contains(strings.ToLower(string(data)), "secondary rate limit") {
			body = "secondary rate limit"
		}
		return nil, &RequestError{Method: method, URL: "[organization watch]", Status: resp.StatusCode, Headers: safe, Body: body}
	}
	return nil, &RequestError{
		Method:  method,
		URL:     path,
		Status:  resp.StatusCode,
		Body:    strings.TrimSpace(string(data)),
		Headers: resp.Header,
	}
}

// refreshExpiredGraphQLQuota runs after an expired REST GraphQL snapshot.
// Dispatch holds requestMu; App initialization still owns the client exclusively.
// Only the authoritative quota probe can cross the stale boundary. Pin its
// credential and recheck the reserve before admitting content.
func (c *Client) refreshExpiredGraphQLQuota(ctx context.Context, token string, cost int, budget *orgDispatchBudget) error {
	quotaClient := *c
	quotaClient.tokenProvider = func(context.Context) (string, error) { return token, nil }
	probeCtx := ctx
	var probe orgPinnedProbe
	if budget != nil {
		probeCtx = context.WithValue(ctx, orgProbeCaptureKey{}, &probe)
	}
	_, observed, err := quotaClient.AnalyticsRateLimit(probeCtx)
	if err != nil {
		return err
	}
	if !observed.ResetAt.After(time.Now()) {
		return &rateLimitStatusExpiredError{RateLimit: observed}
	}
	if c.orgExpansion {
		// Invalid raw evidence must not be repaired by the rolling minimum.
		if _, err := c.reserve.floor(observed); err != nil {
			return err
		}
	}
	current, err := c.requestToken(ctx)
	if err != nil {
		return err
	}
	if current != token {
		return requestFailureAt("dispatch_guard", "credential_changed", errors.New("GitHub token changed during quota refresh"))
	}
	// A history session checked its estimate before entering transport, using
	// the prior observation. Recheck against the newly refreshed balance too.
	estimate, _ := ctx.Value(graphQLRequestEstimateKey{}).(int)
	if err := c.reserve.beforeObservedGraphQL(token, max(cost, estimate), budget); err != nil {
		return err
	}
	if budget != nil && probe.window.Limit == observed.Limit && probe.window.Remaining == observed.Remaining && probe.window.ResetAt.Equal(observed.ResetAt) {
		budget.probe = probe
	}
	return nil
}

func (c *Client) guardedHTTPClient() *http.Client {
	if c.reserve == nil && c.tokenProvider == nil {
		return c.httpClient
	}
	client := *c.httpClient
	checkRedirect := client.CheckRedirect
	client.CheckRedirect = func(req *http.Request, via []*http.Request) error {
		if c.tokenProvider != nil {
			return http.ErrUseLastResponse
		}
		if checkRedirect != nil {
			if err := checkRedirect(req, via); err != nil {
				return err
			}
		}
		return http.ErrUseLastResponse
	}
	return &client
}

func (c *Client) requestToken(ctx context.Context) (string, error) {
	if c.tokenProvider == nil {
		return c.token, nil
	}
	token, err := c.tokenProvider(ctx)
	if err != nil || token == "" {
		if ctx.Err() != nil {
			return "", ctx.Err()
		}
		return "", requestFailureAt("credential", "credential_provider_failed", errors.New("GitHub token provider failed"))
	}
	return token, nil
}

func (c *Client) requestRateLimit(method, fullURL string) (string, int) {
	if method == http.MethodPost && fullURL == c.graphQLURL {
		// The read-only GraphQL queries in this client each have a calculated cost of one point.
		return "graphql", max(1, c.graphQLRequestCost)
	}
	if method == http.MethodGet && fullURL == c.baseURL+"/rate_limit" {
		return "core", 0
	}
	return "core", 1
}

func isAbsoluteURL(value string) bool {
	return strings.HasPrefix(value, "https://") || strings.HasPrefix(value, "http://")
}

func graphQLURLForBaseURL(baseURL string) string {
	trimmed := strings.TrimRight(strings.TrimSpace(baseURL), "/")
	parsed, err := url.Parse(trimmed)
	if err != nil || parsed.Scheme == "" || parsed.Host == "" {
		return trimmed + "/graphql"
	}
	path := strings.TrimRight(parsed.Path, "/")
	if strings.HasSuffix(path, "/api/v3") {
		parsed.Path = strings.TrimSuffix(path, "/api/v3") + "/api/graphql"
	} else {
		parsed.Path = path + "/graphql"
	}
	parsed.RawQuery = ""
	parsed.Fragment = ""
	return parsed.String()
}

func (c *Client) observeRateLimit(token string, header http.Header, fallbackResource string) bool {
	remaining, err := strconv.Atoi(strings.TrimSpace(header.Get("X-RateLimit-Remaining")))
	if err != nil {
		return false
	}
	limit, _ := strconv.Atoi(strings.TrimSpace(header.Get("X-RateLimit-Limit")))
	var resetAt time.Time
	if raw := strings.TrimSpace(header.Get("X-RateLimit-Reset")); raw != "" {
		if secs, err := strconv.ParseInt(raw, 10, 64); err == nil {
			resetAt = time.Unix(secs, 0).UTC()
		}
	}
	resource := strings.TrimSpace(header.Get("X-RateLimit-Resource"))
	if resource == "" {
		resource = fallbackResource
	}
	snapshot := RateLimitSnapshot{
		Host:      rateLimitHostForBaseURL(c.baseURL),
		Limit:     limit,
		Remaining: remaining,
		ResetAt:   resetAt,
		Resource:  resource,
	}
	c.reserve.observe(snapshot)
	if c.rateLimit != nil {
		c.rateLimit(token, snapshot)
	}
	return true
}

func (c *Client) observeReservedRateLimit(token, resource string) {
	snapshot, ok := c.reserve.snapshot(resource)
	if !ok || c.rateLimit == nil {
		return
	}
	snapshot.Host = rateLimitHostForBaseURL(c.baseURL)
	c.rateLimit(token, snapshot)
}

func rateLimitHostForBaseURL(baseURL string) string {
	parsed, err := url.Parse(strings.TrimSpace(baseURL))
	if err != nil || parsed.Host == "" {
		return ""
	}
	if strings.EqualFold(parsed.Hostname(), "api.github.com") {
		return "github.com"
	}
	return parsed.Host
}

// maxRateLimitWait bounds GitHub Retry-After and X-RateLimit-Reset sleeps so a
// huge or malicious header cannot hang sync indefinitely.
const maxRateLimitWait = 5 * time.Minute

const secondaryRateLimitWait = time.Minute

func rateLimitWait(err error) (time.Duration, bool) {
	reqErr, ok := err.(*RequestError)
	if !ok {
		return 0, false
	}
	if reqErr.Status != http.StatusForbidden && reqErr.Status != http.StatusTooManyRequests {
		return 0, false
	}
	if v := strings.TrimSpace(reqErr.Headers.Get("Retry-After")); v != "" {
		if wait, ok := retryAfterWait(v); ok {
			return wait, true
		}
	}
	if reqErr.Headers.Get("X-RateLimit-Remaining") != "0" {
		// GitHub may report a secondary rate limit with primary quota remaining
		// and no Retry-After; its documented fallback is to wait one minute.
		if strings.Contains(strings.ToLower(reqErr.Body), "secondary rate limit") {
			return secondaryRateLimitWait, true
		}
		return 0, false
	}
	secs, err := strconv.ParseInt(strings.TrimSpace(reqErr.Headers.Get("X-RateLimit-Reset")), 10, 64)
	if err != nil {
		return 0, false
	}
	if wait := time.Until(time.Unix(secs, 0)); wait > 0 {
		return capRateLimitWait(wait), true
	}
	return time.Second, true
}

func retryAfterWait(value string) (time.Duration, bool) {
	seconds, err := strconv.ParseUint(value, 10, 64)
	if err != nil {
		if errors.Is(err, strconv.ErrRange) {
			return maxRateLimitWait, true
		}
		return 0, false
	}
	if seconds == 0 {
		return 0, false
	}
	if seconds >= uint64(maxRateLimitWait/time.Second) {
		return maxRateLimitWait, true
	}
	return time.Duration(seconds) * time.Second, true
}

func capRateLimitWait(wait time.Duration) time.Duration {
	if wait > maxRateLimitWait || wait < 0 {
		return maxRateLimitWait
	}
	return wait
}

func nextPage(linkHeader, baseURL string) string {
	for _, part := range strings.Split(linkHeader, ",") {
		sections := strings.Split(part, ";")
		if len(sections) < 2 {
			continue
		}
		if strings.TrimSpace(sections[1]) != `rel="next"` {
			continue
		}
		rawURL := strings.Trim(strings.TrimSpace(sections[0]), "<>")
		parsed, err := url.Parse(rawURL)
		if err != nil {
			return ""
		}
		return requestPathFromLink(parsed, baseURL)
	}
	return ""
}

func requestPathFromLink(parsed *url.URL, baseURL string) string {
	path := parsed.EscapedPath()
	base, err := url.Parse(strings.TrimRight(strings.TrimSpace(baseURL), "/"))
	if err == nil && parsed.Host != "" && strings.EqualFold(parsed.Host, base.Host) {
		basePath := strings.TrimRight(base.EscapedPath(), "/")
		if basePath != "" && (path == basePath || strings.HasPrefix(path, basePath+"/")) {
			path = strings.TrimPrefix(path, basePath)
			if path == "" {
				path = "/"
			}
		}
	}
	if parsed.RawQuery == "" {
		return path
	}
	return path + "?" + parsed.RawQuery
}

func lastPage(linkHeader string) int {
	for _, part := range strings.Split(linkHeader, ",") {
		sections := strings.Split(part, ";")
		if len(sections) < 2 {
			continue
		}
		if strings.TrimSpace(sections[1]) != `rel="last"` {
			continue
		}
		rawURL := strings.Trim(strings.TrimSpace(sections[0]), "<>")
		parsed, err := url.Parse(rawURL)
		if err != nil {
			return 0
		}
		page, _ := strconv.Atoi(parsed.Query().Get("page"))
		return page
	}
	return 0
}

func pathEscape(value string) string {
	return url.PathEscape(value)
}

func (r Reporter) Printf(format string, args ...any) {
	if r != nil {
		r(fmt.Sprintf(format, args...))
	}
}
