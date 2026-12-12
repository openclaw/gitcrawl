package github

import (
	"bytes"
	"encoding/base64"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net"
	"net/http"
	"net/url"
	"runtime"
	"strconv"
	"strings"
	"sync"
	"syscall"
	"time"
)

// NewOctopool uses the existing caller-token relay contract. The relay owns
// provider credentials and quota; this client never falls back to GitHub.
func NewOctopool(endpoint, pool, token, repository string) (*Client, error) {
	return newOctopool(endpoint, pool, token, repository, false)
}

func newOctopool(endpoint, pool, token, repository string, acquisition bool) (*Client, error) {
	if token == "" {
		return nil, errors.New("--octopool requires OCTOPOOL_TOKEN for the existing caller session")
	}
	if endpoint == "" {
		endpoint = "https://octopool.dev"
	}
	if pool == "" {
		pool = "maintainers"
	}
	u, err := url.Parse(endpoint)
	if err != nil || u.Host == "" || u.User != nil || u.RawQuery != "" || u.Fragment != "" || u.Opaque != "" {
		return nil, errors.New("OCTOPOOL_URL must be an HTTPS base URL without credentials, query or fragment")
	}
	loopback := u.Hostname() == "localhost" || net.ParseIP(u.Hostname()).IsLoopback()
	if u.Scheme != "https" && !(u.Scheme == "http" && loopback) {
		return nil, errors.New("OCTOPOOL_URL requires HTTPS; HTTP is supported only on loopback")
	}
	noRedirect := func(*http.Request, []*http.Request) error { return http.ErrUseLastResponse }
	path := "/v1/github/request"
	if acquisition {
		path = "/v1/github/acquisition-request"
	}
	transport := &octopoolTransport{
		endpoint: strings.TrimRight(u.String(), "/") + path,
		pool:     pool, token: token, repositoryPath: "/repos/" + repository,
		client: &http.Client{Timeout: 30 * time.Second, CheckRedirect: noRedirect}, acquisition: acquisition,
	}
	return New(Options{HTTPClient: &http.Client{
		Transport: transport, Timeout: 30 * time.Second, CheckRedirect: noRedirect,
	}}), nil
}

type octopoolTransport struct {
	endpoint, pool, token, repositoryPath string
	client                                *http.Client
	acquisition                           bool
	repositoryMu                          sync.RWMutex
	repositoryID                          string
}

type octopoolEnvelope struct {
	Status       int               `json:"status"`
	Headers      map[string]string `json:"headers"`
	Body         json.RawMessage   `json:"body"`
	BodyEncoding string            `json:"body_encoding"`
	Relay        struct {
		RouteKind string `json:"route_kind"`
		Cache     string `json:"cache"`
		StaleOK   bool   `json:"stale_ok"`
	} `json:"relay"`
	Identity struct {
		Kind string `json:"kind"`
	} `json:"identity"`
}

func (t *octopoolTransport) verifyAcquisitionReceipt(e octopoolEnvelope) error {
	if t.acquisition && (e.Identity.Kind != "github_app" || e.Relay.Cache != "bypass" || e.Relay.StaleOK) {
		return errors.New("Octopool guarded acquisition receipt is not an uncached GitHub App read")
	}
	return nil
}

type octopoolAcquisitionError struct {
	status   int
	code     string
	resource string
	resetAt  time.Time
}

func (e *octopoolAcquisitionError) Error() string {
	return fmt.Sprintf("Octopool guarded acquisition refused HTTP %d (%s)", e.status, e.code)
}

func readOctopoolAcquisitionError(response *http.Response, resource string) *octopoolAcquisitionError {
	err := &octopoolAcquisitionError{status: response.StatusCode, code: "acquisition_rejected"}
	if err.status == http.StatusNotFound {
		err.code = "acquisition_route_unavailable"
	}
	if err.status != http.StatusNotFound && err.status != http.StatusTooManyRequests && err.status != http.StatusServiceUnavailable {
		return err
	}
	const limit = 16 << 10
	var payload struct {
		Error struct {
			Code    string `json:"code"`
			Details struct {
				Resource string `json:"resource"`
				ResetAt  int64  `json:"reset_at"`
			} `json:"details"`
		} `json:"error"`
	}
	body, readErr := io.ReadAll(io.LimitReader(response.Body, limit+1))
	if readErr != nil || len(body) > limit || json.Unmarshal(body, &payload) != nil {
		return err
	}
	switch payload.Error.Code {
	case "pool_not_found":
		if err.status == http.StatusNotFound {
			err.code = payload.Error.Code
		}
	case "acquisition_quota_reserve":
		if err.status == http.StatusTooManyRequests {
			err.code = payload.Error.Code
			if details := payload.Error.Details; details.Resource == resource &&
				details.ResetAt > 0 && details.ResetAt <= 253402300799 { // Last RFC3339 second.
				err.resource, err.resetAt = resource, time.Unix(details.ResetAt, 0).UTC()
			}
		}
	case "acquisition_quota_unavailable", "acquisition_unavailable", "relay_overloaded":
		if err.status == http.StatusServiceUnavailable {
			err.code = payload.Error.Code
		}
	}
	return err
}

// Keep guarded REST receipts bound to the acquisition route the caller asked
// for. The normal relay serves additional routes and retains its own contract.
func octopoolAcquisitionRESTKind(path string) string {
	switch path {
	case "":
		return "repo_view"
	case "/issues":
		return "issue_list"
	}
	parts := strings.Split(strings.TrimPrefix(path, "/"), "/")
	if len(parts) < 2 || len(parts) > 3 {
		return ""
	}
	number, err := strconv.ParseInt(parts[1], 10, 64)
	if err != nil || number < 1 || strconv.FormatInt(number, 10) != parts[1] {
		return ""
	}
	route := parts[0]
	if len(parts) == 3 {
		route += "/" + parts[2]
	}
	switch route {
	case "issues":
		return "issue_view"
	case "issues/comments":
		return "issue_comments"
	case "pulls":
		return "pr_view"
	case "pulls/comments":
		return "pr_review_comments"
	case "pulls/reviews":
		return "pr_reviews"
	case "pulls/files":
		return "pr_files"
	case "pulls/commits":
		return "pr_commits"
	default:
		return ""
	}
}

type octopoolReadBudgetKey struct{}
type octopoolReadBudget struct {
	posts           int
	hadOtherFailure bool
}

// REST's outer content retry loop shares this allowance. Storage rejections,
// connection resets and 502s must not multiply the three-post budget. Callers admit only
// repository GETs or the internally constructed conversation GraphQL query.
func (t *octopoolTransport) read(request *http.Request, maxBodyBytes int64) (*http.Response, []byte, error) {
	ctx := request.Context()
	budget, _ := ctx.Value(octopoolReadBudgetKey{}).(*octopoolReadBudget)
	if budget == nil {
		budget = &octopoolReadBudget{}
	}
	for {
		if err := ctx.Err(); err != nil {
			return nil, nil, err
		}
		budget.posts++
		response, err := t.client.Do(request)
		if err != nil {
			if !everyErrorLeaf(err, isConnectionReset) {
				budget.hadOtherFailure = true
			}
			if !isConnectionReset(err) {
				return response, nil, err
			}
		} else if response.StatusCode == http.StatusOK {
			// Complete the bounded envelope read inside this same post budget.
			// Headers alone do not establish a successful relay response.
			body, readErr := io.ReadAll(io.LimitReader(response.Body, maxBodyBytes+1))
			response.Body.Close()
			if readErr == nil {
				budget.hadOtherFailure = true
				return response, body, nil
			}
			err = &octopoolBodyReadError{cause: readErr}
			if !everyErrorLeaf(readErr, isIncompleteResponse) {
				budget.hadOtherFailure = true
				return nil, nil, err
			}
		} else {
			budget.hadOtherFailure = true
			if response.StatusCode != http.StatusFailedDependency {
				return response, nil, nil
			}
			body, readErr := io.ReadAll(io.LimitReader(response.Body, (16<<10)+1))
			response.Body.Close()
			if readErr != nil {
				body = nil
			}
			response.Body = io.NopCloser(bytes.NewReader(body))
			if readErr != nil || octopoolRejectionReason(body) != "relay_storage_unavailable" {
				return response, nil, nil
			}
		}
		// A canceled request can race with a reset or incomplete body. Resolve
		// cancellation before deadline/budget exits preserve the transport error.
		if contextErr := ctx.Err(); contextErr != nil {
			return nil, nil, contextErr
		}
		if budget.posts >= 3 || request.GetBody == nil {
			if budget.posts >= 3 && request.GetBody != nil && !budget.hadOtherFailure && ctx.Err() == nil {
				return response, nil, &exhaustedOctopoolRead{cause: err}
			}
			return response, nil, err
		}
		wait := 250 * time.Millisecond * time.Duration(1<<(budget.posts-1))
		if deadline, ok := ctx.Deadline(); ok && time.Until(deadline) <= wait {
			return response, nil, err
		}
		timer := time.NewTimer(wait)
		select {
		case <-ctx.Done():
			timer.Stop()
			return nil, nil, ctx.Err()
		case <-timer.C:
		}
		request = request.Clone(ctx)
		request.Body, err = request.GetBody()
		if err != nil {
			return nil, nil, err
		}
	}
}

func isIncompleteResponse(err error) bool {
	return isConnectionReset(err) || errors.Is(err, io.ErrUnexpectedEOF)
}

// Keep the cause for retry classification; response diagnostics stay private.
type octopoolBodyReadError struct{ cause error }

func (e *octopoolBodyReadError) Error() string { return "read Octopool response failed" }
func (e *octopoolBodyReadError) Unwrap() error { return e.cause }

// Windows exposes socket resets as WSAECONNRESET rather than its synthetic
// syscall.ECONNRESET. Do not interpret that numeric errno on other platforms.
func isConnectionReset(err error) bool {
	return errors.Is(err, syscall.ECONNRESET) ||
		(runtime.GOOS == "windows" && errors.Is(err, syscall.Errno(10054)))
}

// Only the read owner can certify that all three admitted attempts failed with
// connection resets or incomplete response bodies. Arbitrary wrapped syscall
// errors do not grant job retries.
type exhaustedOctopoolRead struct{ cause error }

func (e *exhaustedOctopoolRead) Error() string {
	return "Octopool incomplete read retry budget exhausted"
}
func (e *exhaustedOctopoolRead) Unwrap() error { return e.cause }

// IsExhaustedOctopoolRead reports whether every substantive failure carries the
// read owner's exhausted-read certificate, including joined worker failures.
func IsExhaustedOctopoolRead(err error) bool {
	if _, ok := err.(*exhaustedOctopoolRead); ok {
		return true
	}
	if joined, ok := err.(interface{ Unwrap() []error }); ok {
		children := joined.Unwrap()
		if len(children) == 0 {
			return false
		}
		for _, child := range children {
			if !IsExhaustedOctopoolRead(child) {
				return false
			}
		}
		return true
	}
	if wrapped, ok := err.(interface{ Unwrap() error }); ok {
		return IsExhaustedOctopoolRead(wrapped.Unwrap())
	}
	return false
}

func everyErrorLeaf(err error, matches func(error) bool) bool {
	if joined, ok := err.(interface{ Unwrap() []error }); ok {
		children := joined.Unwrap()
		if len(children) == 0 {
			return false
		}
		for _, child := range children {
			if !everyErrorLeaf(child, matches) {
				return false
			}
		}
		return true
	}
	if wrapped, ok := err.(interface{ Unwrap() error }); ok {
		return everyErrorLeaf(wrapped.Unwrap(), matches)
	}
	return err != nil && matches(err)
}

// Retain the HTTP failure while allowing pagination to distinguish the relay's
// exact size rejection from other 424 responses or transport failures.
type octopoolResponseTooLargeError struct{ *RequestError }

func (e *octopoolResponseTooLargeError) Unwrap() error { return e.RequestError }

// Preserve transport classification without exposing private URLs or diagnostics.
type octopoolTransportError struct{ cause error }

func (e *octopoolTransportError) Unwrap() error { return e.cause }
func (e *octopoolTransportError) Error() string {
	return "Octopool relay request failed: " + transportFailureReason(e.cause) + "; no direct GitHub fallback"
}

func (t *octopoolTransport) RoundTrip(req *http.Request) (*http.Response, error) {
	path := req.URL.EscapedPath()
	t.repositoryMu.RLock()
	repositoryID := t.repositoryID
	t.repositoryMu.RUnlock()
	if repositoryID != "" {
		numericPath := "/repositories/" + repositoryID
		if path == numericPath || strings.HasPrefix(path, numericPath+"/") {
			path = t.repositoryPath + strings.TrimPrefix(path, numericPath)
		}
	}
	if req.Method != http.MethodGet || req.URL.Scheme != "https" || req.URL.Host != "api.github.com" || req.URL.User != nil ||
		(path != t.repositoryPath && !strings.HasPrefix(path, t.repositoryPath+"/")) {
		return nil, errors.New("Octopool sync supports only REST reads of the selected repository")
	}
	var acquisitionKind string
	if t.acquisition {
		acquisitionKind = octopoolAcquisitionRESTKind(strings.TrimPrefix(path, t.repositoryPath))
		if acquisitionKind == "" {
			return nil, errors.New("Octopool guarded acquisition does not support this REST path")
		}
	}
	payload, err := json.Marshal(struct {
		Pool    string            `json:"pool"`
		Method  string            `json:"method"`
		Path    string            `json:"path"`
		Query   url.Values        `json:"query"`
		Headers map[string]string `json:"headers"`
	}{t.pool, req.Method, path, req.URL.Query(), map[string]string{
		"accept": req.Header.Get("Accept"), "x-github-api-version": req.Header.Get("X-GitHub-Api-Version"),
		"cache-control": "max-age=0",
	}})
	if err != nil {
		return nil, err
	}
	relayRequest, err := http.NewRequestWithContext(req.Context(), http.MethodPost, t.endpoint, bytes.NewReader(payload))
	if err != nil {
		return nil, errors.New("invalid Octopool request")
	}
	relayRequest.Header.Set("Authorization", "Bearer "+t.token)
	relayRequest.Header.Set("Content-Type", "application/json")
	const maxEnvelopeBytes = 8 << 20
	response, data, err := t.read(relayRequest, maxEnvelopeBytes)
	if err != nil {
		return nil, &octopoolTransportError{cause: err}
	}
	defer response.Body.Close()
	if response.StatusCode != http.StatusOK {
		if t.acquisition {
			return nil, readOctopoolAcquisitionError(response, "core")
		}
		// Preserve status/backoff while exposing only known, content-free diagnostics.
		body, reason := octopoolRejection(response)
		if response.StatusCode == http.StatusFailedDependency && reason == "github_response_too_large" {
			return nil, &octopoolResponseTooLargeError{&RequestError{
				Method: req.Method, URL: req.URL.RequestURI(), Status: response.StatusCode,
				Body: string(body), Headers: response.Header,
			}}
		}
		return octopoolResponse(req, response.StatusCode, response.Header, body), nil
	}
	if len(data) > maxEnvelopeBytes {
		return nil, errors.New("Octopool response exceeds 8 MiB")
	}
	var envelope octopoolEnvelope
	if err := json.Unmarshal(data, &envelope); err != nil || envelope.Status < 200 || envelope.Status > 599 {
		return nil, errors.New("invalid Octopool response envelope")
	}
	if err := t.verifyAcquisitionReceipt(envelope); err != nil {
		return nil, err
	}
	if t.acquisition && envelope.Relay.RouteKind != acquisitionKind {
		return nil, errors.New("Octopool guarded acquisition receipt does not match the requested REST route")
	}
	if envelope.Relay.StaleOK || envelope.Relay.Cache == "stale" {
		return nil, errors.New("Octopool returned stale data; sync remains incomplete")
	}
	body, err := decodeOctopoolBody(envelope.Body, envelope.BodyEncoding)
	if err != nil {
		return nil, err
	}
	if path == t.repositoryPath && envelope.Status == http.StatusOK {
		var repository struct {
			ID json.Number `json:"id"`
		}
		decoder := json.NewDecoder(bytes.NewReader(body))
		decoder.UseNumber()
		if err := decoder.Decode(&repository); err != nil {
			return nil, errors.New("invalid Octopool repository identity")
		}
		id, err := strconv.ParseInt(string(repository.ID), 10, 64)
		if err != nil || id <= 0 {
			return nil, errors.New("invalid Octopool repository identity")
		}
		t.repositoryMu.Lock()
		if t.repositoryID != "" && t.repositoryID != string(repository.ID) {
			t.repositoryMu.Unlock()
			return nil, errors.New("Octopool repository identity changed")
		}
		t.repositoryID = string(repository.ID)
		t.repositoryMu.Unlock()
	}
	headers := make(http.Header)
	for key, value := range envelope.Headers {
		headers.Set(key, value)
	}
	return octopoolResponse(req, envelope.Status, headers, body), nil
}

// Only fixed fallback reason literals from Octopool's error contract may reach
// logs. Messages, request IDs, arbitrary details and future codes stay private.
func octopoolRejection(response *http.Response) ([]byte, string) {
	const generic = "Octopool relay rejected the request; no direct GitHub fallback"
	if response.StatusCode != http.StatusFailedDependency {
		return []byte(generic), ""
	}
	const limit = 16 << 10
	body, err := io.ReadAll(io.LimitReader(response.Body, limit+1))
	if err != nil || len(body) > limit {
		return []byte(generic), ""
	}
	if reason := octopoolRejectionReason(body); reason != "" {
		return []byte(generic + " (fallback_local: " + reason + ")"), reason
	}
	return []byte(generic), ""
}

func octopoolRejectionReason(body []byte) string {
	if len(body) > 16<<10 {
		return ""
	}
	var failure struct {
		Error struct {
			Code    string `json:"code"`
			Details struct {
				Reason string `json:"reason"`
			} `json:"details"`
		} `json:"error"`
	}
	if json.Unmarshal(body, &failure) != nil || failure.Error.Code != "fallback_local" {
		return ""
	}
	reason := failure.Error.Details.Reason
	switch reason {
	case "github_response_too_large", "identities_cooling_down", "logs_denied", "no_identity",
		"owner_denied", "relay_overloaded", "repo_not_public", "repo_public_check_failed",
		"route_denied", "search_denied", "relay_storage_unavailable", "github_identity_unauthorized",
		"github_rate_limited", "github_identity_depleted", "github_identity_forbidden",
		"github_app_repo_token_unavailable", "local_credentials_required", "web_only_unavailable",
		"pagination_exhausted":
		return reason
	default:
		return ""
	}
}

func decodeOctopoolBody(raw json.RawMessage, encoding string) ([]byte, error) {
	body := []byte(raw)
	var err error
	switch encoding {
	case "json":
		if len(body) == 0 {
			return nil, errors.New("Octopool JSON body is missing")
		}
	case "text", "base64":
		var text string
		if err := json.Unmarshal(raw, &text); err != nil {
			return nil, errors.New("invalid Octopool body encoding")
		}
		body = []byte(text)
		if encoding == "base64" {
			body, err = base64.StdEncoding.DecodeString(text)
			if err != nil {
				return nil, errors.New("invalid Octopool base64 body")
			}
		}
	default:
		return nil, errors.New("unsupported Octopool body encoding")
	}
	return body, nil
}

func octopoolResponse(req *http.Request, status int, headers http.Header, body []byte) *http.Response {
	kept := make(http.Header)
	for _, name := range []string{"Content-Type", "Link", "ETag", "Last-Modified", "Retry-After", "X-RateLimit-Limit", "X-RateLimit-Remaining", "X-RateLimit-Reset", "X-RateLimit-Resource", "X-GitHub-Request-Id"} {
		if value := headers.Get(name); value != "" {
			kept.Set(name, value)
		}
	}
	return &http.Response{StatusCode: status, Status: fmt.Sprintf("%d %s", status, http.StatusText(status)), Header: kept,
		Body: io.NopCloser(bytes.NewReader(body)), ContentLength: int64(len(body)), Request: req}
}
