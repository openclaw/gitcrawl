package github

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net"
	"net/http"
	"net/url"
	"regexp"
	"strconv"
	"strings"
	"time"
)

// OrgRepository contains only a public repository's provider identities. It is
// not a permanent authorization: confirm the same identity before acquisition.
type OrgRepository struct {
	ID               int64
	NodeID, FullName string
}

var (
	orgLogin       = regexp.MustCompile(`^[A-Za-z0-9]([A-Za-z0-9-]{0,37}[A-Za-z0-9])?$`)
	orgRepoName    = regexp.MustCompile(`^[A-Za-z0-9_.-]{1,100}$`)
	orgNodeID      = regexp.MustCompile(`^[A-Za-z0-9_+/=-]{1,255}$`)
	errOrgIdentity = errors.New("invalid GitHub installation repository identity or visibility")
	errOrgPage     = errors.New("inconsistent GitHub installation repository census")
)

func (r OrgRepository) valid() bool {
	owner, name, ok := strings.Cut(r.FullName, "/")
	return ok && orgLogin.MatchString(owner) && orgRepoName.MatchString(name) && name != "." && name != ".." && r.ID > 0 && orgNodeID.MatchString(r.NodeID)
}

type orgWatchReader struct {
	client *Client
	parent *rateLimitReserve
}

// Select one managed installation token for the entire traversal. Never let a
// retry or a page boundary silently switch installations. This endpoint does
// not take an org or installation ID; the helper owns the installation binding.
func (c *Client) orgWatchClient(ctx context.Context) (*orgWatchReader, error) {
	if c.baseURL != "https://api.github.com" || c.tokenProvider == nil {
		return nil, errors.New("organization watch requires a managed installation credential on api.github.com")
	}
	token, err := c.requestToken(ctx)
	if err != nil {
		return nil, err
	}
	if !strings.HasPrefix(token, "ghs_") || len(token) <= 4 || strings.ContainsAny(token, " \t\r\n\x00") {
		return nil, errors.New("organization watch requires a GitHub App installation token")
	}
	pinned := *c
	pinned.token = ""
	pinned.tokenProvider = func(context.Context) (string, error) { return token, nil }
	// Preserve any stricter configured floor. Every page and metadata read
	// reserves against a fresh /rate_limit observation for this exact token.
	floor := 1
	if c.reserve != nil {
		floor = max(floor, c.reserve.reserve)
	}
	pinned.reserve = newRateLimitReserve(floor, nil)
	pinned.reserve.orgHalfWindow = true
	if c.reserve != nil {
		pinned.reserve.orgConcurrentSiblings = c.reserve.orgConcurrentSiblings
	}
	return &orgWatchReader{client: &pinned, parent: c.reserve}, nil
}

// OrgCensus enumerates the current credential's installation, not the public
// org catalog. Non-public rows count towards pagination but are never returned.
// Any ambiguity invalidates the entire traversal; no partial list escapes.
func (c *Client) OrgCensus(ctx context.Context, org string) ([]OrgRepository, error) {
	if !orgLogin.MatchString(org) {
		return nil, errOrgIdentity
	}
	reader, err := c.orgWatchClient(ctx)
	if err != nil {
		return nil, err
	}
	return reader.readOrgCensus(ctx, org, nil)
}

func (reader *orgWatchReader) readOrgCensus(ctx context.Context, org string, veto func(OrgRepository)) ([]OrgRepository, error) {
	const path = "/installation/repositories"
	ctx, cancel := context.WithTimeout(ctx, 2*time.Minute)
	defer cancel()
	lastPage := 0
	seenIDs := map[int64]bool{}
	seenNodes := map[string]bool{}
	seenNames := map[string]bool{}
	out := []OrgRepository{}
	total := -1
	for page := 1; ; page++ {
		var body json.RawMessage
		step := catalogStep(ctx, "installation", 0, page)
		h, err := reader.read(step, fmt.Sprintf("%s?per_page=100&page=%d", path, page), &body)
		if err != nil {
			return nil, err
		}
		fields, err := orgObject(body)
		if err != nil {
			return nil, errOrgPage
		}
		var count *int
		var rows []json.RawMessage
		if json.Unmarshal(fields["total_count"], &count) != nil || count == nil || *count < 0 || (total >= 0 && *count != total) {
			return nil, errOrgPage
		}
		if json.Unmarshal(fields["repositories"], &rows) != nil || rows == nil || len(rows) > 100 {
			return nil, errOrgPage
		}
		total = *count
		for _, row := range rows {
			r, public, err := pinnedOrgRow(ctx, row, org, true)
			if err != nil {
				return nil, err
			}
			name := strings.ToLower(r.FullName)
			if seenIDs[r.ID] || seenNodes[r.NodeID] || seenNames[name] {
				return nil, errOrgPage
			}
			seenIDs[r.ID], seenNodes[r.NodeID], seenNames[name] = true, true, true
			if public {
				out = append(out, r)
			} else if veto != nil {
				veto(r)
			}
		}
		next, err := orgWatchNext(h.Values("Link"), page, &lastPage)
		if err != nil || len(seenIDs) > total || (lastPage != 0 && next != (page < lastPage)) {
			return nil, errOrgPage
		}
		if !next {
			if len(seenIDs) != total {
				return nil, errOrgPage
			}
			return out, nil
		}
		if len(rows) == 0 || len(seenIDs) >= total {
			return nil, errOrgPage
		}
	}
}

// Validate relations rather than following their URLs. In particular, never
// treat a malformed or contradictory next link as evidence of exhaustion.
func orgWatchNext(headers []string, page int, last *int) (bool, error) {
	seen := map[string]bool{}
	for _, header := range headers {
		for _, part := range strings.Split(header, ",") {
			ref, relation, ok := strings.Cut(part, ";")
			ref = strings.TrimSpace(ref)
			relation = strings.TrimSpace(relation)
			if !ok || len(ref) < 3 || ref[0] != '<' || ref[len(ref)-1] != '>' || seen[relation] {
				return false, errOrgPage
			}
			seen[relation] = true
			u, err := url.Parse(ref[1 : len(ref)-1])
			if err != nil || u.Scheme != "https" || u.Host != "api.github.com" || u.User != nil || u.Fragment != "" || u.EscapedPath() != "/installation/repositories" {
				return false, errOrgPage
			}
			q, err := url.ParseQuery(u.RawQuery)
			if err != nil || len(q) != 2 || len(q["per_page"]) != 1 || q.Get("per_page") != "100" || len(q["page"]) != 1 {
				return false, errOrgPage
			}
			p, err := strconv.Atoi(q.Get("page"))
			if err != nil || p <= 0 || strconv.Itoa(p) != q.Get("page") {
				return false, errOrgPage
			}
			switch relation {
			case `rel="next"`:
				if p != page+1 {
					return false, errOrgPage
				}
			case `rel="first"`:
				if p != 1 {
					return false, errOrgPage
				}
			case `rel="prev"`:
				if p != page-1 {
					return false, errOrgPage
				}
			case `rel="last"`:
				if p < page || (*last != 0 && p != *last) {
					return false, errOrgPage
				}
				*last = p
			default:
				return false, errOrgPage
			}
		}
	}
	return seen[`rel="next"`], nil
}

// OrgConfirmationInterruption identifies a cancelled read with no independent
// provider or identity denial. Returning only the context cause keeps transport
// details out of diagnostics and preserves retry/cancellation semantics.
func OrgConfirmationInterruption(err error) error {
	var interrupted error
	switch {
	case errors.Is(err, context.DeadlineExceeded):
		interrupted = context.DeadlineExceeded
	case errors.Is(err, context.Canceled):
		interrupted = context.Canceled
	default:
		// url.Error may return false when its Err wraps an OS/TLS timeout.
		// Inspect the underlying transport chain as well.
		for cause := err; cause != nil; cause = errors.Unwrap(cause) {
			if timeout, ok := cause.(net.Error); ok && timeout.Timeout() {
				interrupted = context.DeadlineExceeded
				break
			}
		}
		if interrupted == nil {
			return nil
		}
	}
	var response *RequestError
	if IsOrgIdentityError(err) || errors.As(err, &response) {
		return nil
	}
	return interrupted
}

// ConfirmOrgRepository checks the exact named repository again. Redirects,
// renames (including case-only changes), transfers and visibility changes are
// not aliases; none authorizes reading or persisting content.
func (c *Client) ConfirmOrgRepository(ctx context.Context, r OrgRepository) error {
	return c.confirmOrg(ctx, r, false)
}

// ConfirmOrgPrimary retains the primary owner’s quota reserve; public identity
// evidence is identical to expansion confirmation.
func (c *Client) ConfirmOrgPrimary(ctx context.Context, r OrgRepository) error {
	return c.confirmOrg(ctx, r, true)
}
func (c *Client) confirmOrg(ctx context.Context, r OrgRepository, primary bool) (err error) {
	defer func() {
		if err != nil && !finiteLocalDeferral(ctx, err) && OrgConfirmationInterruption(err) == nil {
			err = errors.Join(errOrgConfirmation, err)
		}
	}()
	if !r.valid() {
		return errOrgIdentity
	}
	reader, err := c.orgWatchClient(ctx)
	if err != nil {
		return err
	}
	if primary {
		if c.reserve == nil {
			return errors.New("primary quota guard unavailable")
		}
		reader.client.reserve = c.reserve
		reader.parent = nil
	}
	var body json.RawMessage
	if _, err = reader.read(ctx, "/repos/"+r.FullName, &body); err != nil {
		return err
	}
	owner, _, _ := strings.Cut(r.FullName, "/")
	got, public, err := pinnedOrgRow(ctx, body, owner, false)
	if err != nil || !public || got != r {
		return errOrgIdentity
	}
	return nil
}

// This marker also reaches nested /rate_limit preflights. It changes neither
// the pinned credential nor the primary client's admission floor.
type orgWatchReadKey struct{}

func orgSchedulingHeaders(raw http.Header) http.Header {
	safe := make(http.Header)
	for _, key := range []string{"Retry-After", "X-RateLimit-Reset", "X-RateLimit-Remaining"} {
		v := strings.Trim(raw.Get(key), " \t")
		if v != "" && strings.Trim(v, "0123456789") == "" {
			// ParseUint saturates on overflow; retain a safe, non-wrapping
			// upper bound rather than shortening a valid all-digit delay.
			n, _ := strconv.ParseUint(v, 10, 64)
			safe.Set(key, strconv.FormatUint(n, 10))
		} else if key == "Retry-After" {
			if d, e := http.ParseTime(v); e == nil {
				safe.Set(key, d.UTC().Format(http.TimeFormat))
			}
		}
	}
	return safe
}

func (r *orgWatchReader) read(ctx context.Context, path string, out *json.RawMessage) (http.Header, error) {
	// Don't retry a rejected census with a different token or surface provider
	// prose/headers/URLs (any of which can name private repositories).
	// Serialize the observation and dispatch with other readers using the
	// parent client, even though this reader enforces its own stricter floor.
	// This lineage uses the in-process request mutex, not a shared App lease.
	locked, _ := ctx.Value(rateLimitRequestLockKey{}).(*rateLimitReserve)
	if r.parent != nil && locked != r.parent {
		r.parent.requestMu.Lock()
		defer r.parent.requestMu.Unlock()
	}
	ctx = context.WithValue(ctx, orgWatchReadKey{}, true)
	resp, err := r.client.doOnce(ctx, http.MethodGet, path, nil, nil, nil)
	if err != nil {
		if finiteLocalDeferral(ctx, err) {
			return nil, err
		}
		var reserve *RateLimitReserveError
		if errors.As(err, &reserve) {
			return nil, reserve
		}
		var failure *RequestError
		if errors.As(err, &failure) {
			safe := &RequestError{Method: http.MethodGet, URL: "[organization watch]", Status: failure.Status, Headers: orgSchedulingHeaders(failure.Headers)}
			if wait, limited := orgLimitWait(failure); limited && safe.Headers.Get("Retry-After") == "" && safe.Headers.Get("X-RateLimit-Remaining") != "0" {
				safe.Headers.Set("Retry-After", strconv.Itoa(max(1, int(wait.Round(time.Second)/time.Second))))
			}
			return nil, safe
		}
		if ctx.Err() != nil {
			return nil, ctx.Err()
		}
		if interrupted := OrgConfirmationInterruption(err); interrupted != nil {
			return nil, interrupted
		}
		return nil, errors.New("GitHub organization watch request or quota preflight failed")
	}
	defer resp.Body.Close()
	if _, managed := r.client.httpClient.Transport.(orgCatalogTransport); managed && resp.StatusCode == http.StatusOK {
		if err := catalogSuccessLimit(resp.Header); err != nil {
			return nil, err
		}
	}
	if resp.StatusCode != http.StatusOK {
		return nil, errOrgPage
	}
	raw, err := io.ReadAll(io.LimitReader(resp.Body, publicOrgPageBytes+1))
	if len(raw) > publicOrgPageBytes {
		return nil, errOrgPage
	}
	if err != nil && finiteLocalDeferral(ctx, err) {
		return nil, err
	}
	if interrupted := OrgConfirmationInterruption(err); interrupted != nil {
		return nil, interrupted
	}
	if err != nil || !json.Valid(raw) {
		return nil, errOrgPage
	}
	*out = raw
	return resp.Header, nil
}

// GitHub may add fields, but do not let a duplicate member overwrite identity
// or visibility evidence (encoding/json normally accepts the last value).
func orgObject(raw json.RawMessage) (map[string]json.RawMessage, error) {
	d := json.NewDecoder(bytes.NewReader(raw))
	start, err := d.Token()
	if err != nil || start != json.Delim('{') {
		return nil, errOrgIdentity
	}
	m := map[string]json.RawMessage{}
	for d.More() {
		k, err := d.Token()
		if err != nil {
			return nil, errOrgIdentity
		}
		key, ok := k.(string)
		if !ok || m[key] != nil {
			return nil, errOrgIdentity
		}
		var v json.RawMessage
		if d.Decode(&v) != nil {
			return nil, errOrgIdentity
		}
		m[key] = v
	}
	end, err := d.Token()
	if err != nil || end != json.Delim('}') {
		return nil, errOrgIdentity
	}
	return m, nil
}

func orgWatchRow(raw json.RawMessage, org string) (OrgRepository, bool, error) {
	fields, err := orgObject(raw)
	if err != nil {
		return OrgRepository{}, false, err
	}
	var r OrgRepository
	var private *bool
	var visibility, login, kind string
	owner, err := orgObject(fields["owner"])
	if err != nil || json.Unmarshal(owner["login"], &login) != nil || json.Unmarshal(owner["type"], &kind) != nil ||
		kind != "Organization" || !orgLogin.MatchString(login) || !strings.EqualFold(login, org) {
		return OrgRepository{}, false, errOrgIdentity
	}
	if json.Unmarshal(fields["id"], &r.ID) != nil || json.Unmarshal(fields["node_id"], &r.NodeID) != nil ||
		json.Unmarshal(fields["full_name"], &r.FullName) != nil || !r.valid() {
		return OrgRepository{}, false, errOrgIdentity
	}
	fullOwner, shortName, _ := strings.Cut(r.FullName, "/")
	if v, ok := fields["name"]; ok {
		var name string
		if json.Unmarshal(v, &name) != nil || name != shortName {
			return OrgRepository{}, false, errOrgIdentity
		}
	}
	if !strings.EqualFold(fullOwner, login) || json.Unmarshal(fields["private"], &private) != nil ||
		private == nil || json.Unmarshal(fields["visibility"], &visibility) != nil {
		return OrgRepository{}, false, errOrgIdentity
	}
	switch visibility {
	case "public":
		if !*private {
			return r, true, nil
		}
	case "private":
		if *private {
			return r, false, nil
		}
	case "internal":
		return r, false, nil
	}
	return OrgRepository{}, false, errOrgIdentity
}

var errOrgGraphQLRateLimited = errors.New("organization GraphQL quota limited")

func orgLimitWait(r *RequestError) (time.Duration, bool) {
	if wait, ok := rateLimitWait(r); ok {
		return wait, true
	}
	if r.Status == http.StatusForbidden {
		if at, e := http.ParseTime(r.Headers.Get("Retry-After")); e == nil {
			return max(time.Second, time.Until(at)), true
		}
	}
	if r.Status == http.StatusTooManyRequests || r.Status == http.StatusForbidden && (r.Headers.Get("X-RateLimit-Remaining") == "0" || strings.Contains(strings.ToLower(r.Body), "secondary rate limit")) {
		return time.Minute, true
	}
	return 0, false
}

// IsRateLimited examines all joined failures: an earlier ordinary HTTP error
// must not hide a later quota rejection from the organization scheduler.
func IsRateLimited(err error) bool {
	if err == errOrgGraphQLRateLimited {
		return true
	}
	switch v := err.(type) {
	case *RequestError:
		_, ok := orgLimitWait(v)
		return ok
	case interface{ Unwrap() []error }:
		for _, child := range v.Unwrap() {
			if IsRateLimited(child) {
				return true
			}
		}
	case interface{ Unwrap() error }:
		return IsRateLimited(v.Unwrap())
	}
	return false
}

var errOrgConfirmation = errors.New("public repository confirmation unavailable")

// OrgCandidates returns only the non-conflicting public directory view, annotated
// with positive installation membership. Installation-only public observations
// cannot override absence in the newer complete public directory, and observed
// negative identities veto matches by *any* of the three provider identity fields.
func (c *Client) OrgCandidates(ctx context.Context, org string) (rows []OrgRepository, selected map[int64]bool, installedCount, catalogCount int, err error) {
	id, _ := ctx.Value(orgIDKey{}).(int64)
	if !orgLogin.MatchString(org) || id <= 0 {
		return nil, nil, 0, 0, errOrgIdentity
	}
	reader, e := c.orgWatchClient(ctx)
	if e != nil {
		return nil, nil, 0, 0, e
	}
	reader.bindCatalogTransport()
	blocked := orgDenySet{}
	installed, e := reader.readOrgCensus(ctx, org, blocked.add)
	if e != nil {
		return nil, nil, 0, 0, e
	}
	public, e := stablePublicOrgCensus(ctx, org, reader.catalogPage)
	if e != nil {
		return nil, nil, 0, 0, e
	}
	rows, selected = confirmedOrgCandidates(installed, public, blocked)
	return rows, selected, len(installed), len(public), nil
}

type orgDenySet map[string]bool

func (v orgDenySet) add(r OrgRepository) {
	v["i:"+strconv.FormatInt(r.ID, 10)] = true
	v["n:"+r.NodeID] = true
	v["s:"+strings.ToLower(r.FullName)] = true
}
func (v orgDenySet) has(r OrgRepository) bool {
	return v["i:"+strconv.FormatInt(r.ID, 10)] || v["n:"+r.NodeID] || v["s:"+strings.ToLower(r.FullName)]
}
func confirmedOrgCandidates(installed, public []OrgRepository, blocked orgDenySet) ([]OrgRepository, map[int64]bool) {
	seen := orgDenySet{}
	exact := map[OrgRepository]bool{}
	for _, r := range installed {
		seen.add(r)
		exact[r] = true
	}
	out := []OrgRepository{}
	selected := map[int64]bool{}
	for _, r := range public {
		if blocked.has(r) || seen.has(r) && !exact[r] {
			continue
		}
		out = append(out, r)
		if exact[r] {
			selected[r.ID] = true
		}
	}
	return out, selected
}
