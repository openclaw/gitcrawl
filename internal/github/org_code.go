package github

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"strings"
	"time"
	"unicode"
	"unicode/utf8"
)

// OrgCodeHead is an atomic default-ref observation, not a promise that a
// mutable ref still points at Commit at publication. Re-read it before sealing.
type OrgCodeHead struct {
	Branch, Commit, Tree string
	Empty                bool
}
type OrgCodeEntry struct {
	Name, Mode, Type, SHA string
	Size                  int64
}

type orgCodeGrantKey struct{}

// WithOrgCodeGrant installs the owner's read-only live admission check. It must
// check this exact repository, expiry, revocation and shared cooldown locally;
// it must not call back into the client. The caller owns the dispatch fence
// and serial expansion slot, including the final publication check.
func WithOrgCodeGrant(ctx context.Context, check func(context.Context, OrgRepository) error) context.Context {
	return context.WithValue(ctx, orgCodeGrantKey{}, check)
}

var errOrgCodeObject = errors.New("invalid or incomplete GitHub Git object")
var ErrOrgCodeGrant = errors.New("GitHub code acquisition grant unavailable")

// Match the observed cancellation, not just one branch of a joined error or
// another timeout with Is(DeadlineExceeded). HTTP and request-stage wrappers
// are expected. No error text from a wrapper may cross the boundary.
func onlyOrgCodeContext(err, ended error) bool {
	if ended == nil || err == nil {
		return false
	}
	if err == ended {
		return true
	}
	if j, ok := err.(interface{ Unwrap() []error }); ok {
		children := j.Unwrap()
		if len(children) == 0 {
			return false
		}
		for _, child := range children {
			if !onlyOrgCodeContext(child, ended) {
				return false
			}
		}
		return true
	}
	return onlyOrgCodeContext(errors.Unwrap(err), ended)
}

// Never return provider bodies, URLs or credential/helper error text.
func orgCodeError(ctx context.Context, err error) error {
	if err == nil {
		return nil
	}
	if errors.Is(err, ErrOrgCodeGrant) {
		return ErrOrgCodeGrant
	}
	if errors.Is(err, errOrgIdentity) {
		return errOrgIdentity
	}
	var q *RateLimitReserveError
	if errors.As(err, &q) {
		return q
	}
	var req *RequestError
	if errors.As(err, &req) {
		out := &RequestError{Method: req.Method, URL: "[organization code]", Status: req.Status, Headers: orgSchedulingHeaders(req.Headers)}
		if IsRateLimited(req) && !IsRateLimited(out) {
			out.Body = "secondary rate limit"
		}
		return out
	}
	if IsRateLimited(err) {
		return errOrgGraphQLRateLimited
	}
	if ended := ctx.Err(); onlyOrgCodeContext(err, ended) {
		return ended
	}
	if errors.Is(err, io.ErrUnexpectedEOF) {
		return io.ErrUnexpectedEOF
	}
	return errors.New("GitHub organization code request failed")
}

type orgCodeRead struct {
	client *Client
	ctx    context.Context
	repo   OrgRepository
	check  func(context.Context, OrgRepository) error
}

func (x orgCodeRead) admit() error {
	if err := x.check(x.ctx, x.repo); err != nil {
		if ended := x.ctx.Err(); onlyOrgCodeContext(err, ended) {
			return ended
		}
		return ErrOrgCodeGrant
	}
	return x.ctx.Err()
}

func (c *Client) codeRead(ctx context.Context, r OrgRepository) (orgCodeRead, error) {
	check, _ := ctx.Value(orgCodeGrantKey{}).(func(context.Context, OrgRepository) error)
	ownerID, _ := ctx.Value(orgIDKey{}).(int64)
	scope, pinned := orgRepository(ctx)
	if check == nil || ownerID <= 0 || !r.valid() || pinned && scope != r || !c.orgExpansion || c.tokenProvider == nil || c.baseURL != publicOrgOrigin || c.graphQLURL != publicOrgOrigin+"/graphql" {
		return orgCodeRead{}, ErrOrgCodeGrant
	}
	x := orgCodeRead{ctx: WithOrgRepository(ctx, r), repo: r, check: check}
	if err := x.admit(); err != nil {
		return x, err
	}
	token, err := c.requestToken(x.ctx)
	if err != nil {
		return x, err
	}
	if !strings.HasPrefix(token, "ghs_") || len(token) <= 4 || strings.ContainsAny(token, " \t\r\n\x00") {
		return x, ErrOrgCodeGrant
	}
	op := *c
	h := *c.httpClient
	base := h.Transport
	if base == nil {
		base = http.DefaultTransport
	}
	h.Jar = nil
	// A reused native GET connection may be transparently retried below the grant
	// boundary. Use one fresh HTTP/1 connection for each admitted exchange.
	if tr, ok := base.(*http.Transport); ok {
		tr = tr.Clone()
		tr.DisableKeepAlives = true
		tr.Protocols = new(http.Protocols)
		tr.Protocols.SetHTTP1(true)
		tr.TLSNextProto = nil
		if tr.TLSClientConfig != nil {
			tr.TLSClientConfig.NextProtos = []string{"http/1.1"}
		}
		base = tr
	}
	h.Transport = &orgCodeTransport{base: base, original: c, token: token, read: x, receipts: make(map[string]bool)}
	op.httpClient = &h
	op.graphQLResponseLimit = 64 << 10
	x.client = &op
	return x, nil
}

type orgCodeTransport struct {
	base     http.RoundTripper
	original *Client
	token    string
	read     orgCodeRead
	receipts map[string]bool // one serial operation, including both metadata confirmations
}

func (t *orgCodeTransport) RoundTrip(req *http.Request) (*http.Response, error) {
	if req.URL.Scheme != "https" || req.URL.Host != "api.github.com" || req.Header.Get("Authorization") != "Bearer "+t.token {
		return nil, ErrOrgCodeGrant
	}
	// Includes nested quota probes and every retry. A quota refresh may have
	// pinned a formerly valid token internally; ask the live selector again.
	current, err := t.original.requestToken(req.Context())
	if err != nil {
		return nil, err
	}
	if current != t.token {
		return nil, ErrOrgCodeGrant
	}
	if err = t.read.admit(); err != nil {
		return nil, err
	}
	req = req.Clone(req.Context())
	req.Header.Set("Cache-Control", "no-cache")
	resp, err := t.base.RoundTrip(req)
	if err != nil {
		return nil, err
	}
	if resp.Request != nil && (resp.Request.URL == nil || resp.Request.URL.String() != req.URL.String() || resp.Request.Method != req.Method) {
		resp.Body.Close()
		return nil, errOrgIdentity
	}
	resp.Request = req
	if resp.StatusCode >= 200 && resp.StatusCode < 300 {
		if resp.StatusCode != 200 {
			resp.Body.Close()
			return nil, errOrgCodeObject
		}
		if err := catalogSuccessLimit(resp.Header); err != nil {
			resp.Body.Close()
			return nil, err
		}
		o := catalogResponseObservation(OrgCatalogObservation{}, resp)
		// A repeated metadata response is not independent visibility evidence.
		// Immutable object content is verified by hash, not by receipt age.
		mutable := !strings.Contains(req.URL.Path, "/git/")
		now := time.Now()
		if mutable && (o.SuspectCache || o.RequestID == "" || t.receipts[o.RequestID] || o.Date.IsZero() || now.Sub(o.Date) > 15*time.Second || o.Date.After(now.Add(5*time.Second))) {
			resp.Body.Close()
			return nil, errOrgIdentity
		}
		if mutable {
			t.receipts[o.RequestID] = true
		}
	}
	if req.URL.Path == "/rate_limit" && resp.StatusCode == 200 { // bound the shared preflight decoder and reject ambiguous quota fields
		raw, err := orgCodeJSON(req.Context(), resp.Body, 64<<10)
		resp.Body.Close()
		if err != nil {
			return nil, err
		}
		// The shared decoder uses structs and accepts case variants. Require
		// canonical core quota fields without an alias that could overwrite them.
		if !orgCodeQuotaJSON(raw) {
			return nil, errOrgCodeObject
		}
		resp.Body = io.NopCloser(bytes.NewReader(raw))
	}
	return resp, nil
}

func orgCodeQuotaJSON(raw []byte) bool {
	root, err := orgObject(raw)
	if err != nil {
		return false
	}
	resources, err := orgObject(root["resources"])
	if err != nil {
		return false
	}
	core, err := orgObject(resources["core"])
	if err != nil {
		return false
	}
	for k := range root {
		if strings.EqualFold(k, "resources") && k != "resources" {
			return false
		}
	}
	for _, k := range []string{"limit", "remaining", "reset"} {
		if _, ok := orgCodeSize(core[k]); !ok {
			return false
		}
		for n := range core {
			if n != k && strings.EqualFold(n, k) {
				return false
			}
		}
	}
	return true
}

func orgCodeJSON(ctx context.Context, r io.Reader, limit int64) ([]byte, error) {
	raw, e := io.ReadAll(io.LimitReader(r, limit+1))
	if e != nil {
		return nil, orgCodeError(ctx, e)
	}
	if int64(len(raw)) > limit || !utf8.Valid(raw) {
		return nil, errOrgCodeObject
	}
	d := json.NewDecoder(bytes.NewReader(raw))
	d.UseNumber()
	if !orgBackingValue(d, 0) {
		return nil, errOrgCodeObject
	}
	if _, e = d.Token(); e != io.EOF {
		return nil, errOrgCodeObject
	}
	return raw, nil
}

const orgCodeHeadQuery = `query($id:ID!){ rateLimit {cost remaining limit used resetAt} repository:node(id:$id){ __typename ... on Repository { ` + orgRepositoryFields + ` owner {__typename login ... on Organization {databaseId}} isEmpty defaultBranchRef {prefix name target {__typename oid ... on Commit {tree {oid}}}} } } }`

func (c *Client) OrgCodeHead(ctx context.Context, r OrgRepository) (OrgCodeHead, error) {
	ctx, cancel := context.WithTimeout(ctx, 30*time.Second)
	defer cancel()
	x, err := c.codeRead(ctx, r)
	if err != nil {
		return OrgCodeHead{}, err
	}
	var data map[string]any
	if err = x.client.doGraphQL(x.ctx, orgCodeHeadQuery, map[string]any{"id": r.NodeID}, nil, &data); err != nil {
		return OrgCodeHead{}, orgCodeError(ctx, err)
	}
	root := historyMap(data["repository"])
	owner := historyMap(root["owner"])
	login, _, _ := strings.Cut(r.FullName, "/")
	id, ok := historyInt(owner["databaseId"])
	want, _ := ctx.Value(orgIDKey{}).(int64)
	if root["__typename"] != "Repository" || !matchesOrgRepository(r, root) || owner["__typename"] != "Organization" || owner["login"] != login || !ok || int64(id) != want {
		return OrgCodeHead{}, errOrgIdentity
	}
	empty, ok := root["isEmpty"].(bool)
	ref, exists := root["defaultBranchRef"]
	if !ok || !exists {
		return OrgCodeHead{}, errOrgCodeObject
	}
	if empty && ref == nil {
		if err = x.admit(); err != nil {
			return OrgCodeHead{}, err
		}
		return OrgCodeHead{Empty: true}, nil
	}
	b := historyMap(ref)
	target := historyMap(b["target"])
	h := OrgCodeHead{Branch: historyString(b["name"]), Commit: historyString(target["oid"]), Tree: historyString(historyMap(target["tree"])["oid"])}
	if empty || b["prefix"] != "refs/heads/" || !orgCodeBranch(h.Branch) || target["__typename"] != "Commit" || !orgCodeOID(h.Commit) || !orgCodeOID(h.Tree) || len(h.Commit) != len(h.Tree) {
		return OrgCodeHead{}, errOrgCodeObject
	}
	if err = x.admit(); err != nil {
		return OrgCodeHead{}, err
	}
	return h, nil
}

func orgCodeBranch(s string) bool {
	if s == "" || len(s) > 1024 || s == "@" || strings.HasSuffix(s, ".") || strings.Contains(s, "..") || strings.Contains(s, "@{") || strings.ContainsAny(s, " ~^:?*[\\") || strings.IndexFunc(s, unicode.IsControl) >= 0 {
		return false
	}
	for _, p := range strings.Split(s, "/") {
		if p == "" || strings.HasPrefix(p, ".") || strings.HasSuffix(p, ".lock") {
			return false
		}
	}
	return true
}

func (x orgCodeRead) rest(path string, limit int64) ([]byte, error) {
	resp, e := x.client.do(x.ctx, http.MethodGet, path, nil, nil)
	if e != nil {
		return nil, orgCodeError(x.ctx, e)
	}
	defer resp.Body.Close()
	// Only bounded, syntactically complete bytes reach the local validators.
	// Never let a clock erase negative evidence before they inspect it.
	return orgCodeJSON(x.ctx, resp.Body, limit)
}
func (x orgCodeRead) prefix() string { return fmt.Sprintf("/repositories/%d", x.repo.ID) }
func (x orgCodeRead) public() error {
	raw, err := x.rest(x.prefix(), 256<<10)
	if err != nil {
		var req *RequestError
		if errors.As(err, &req) && (req.Status == http.StatusNotFound || req.Status == http.StatusForbidden) && OrgRetryAt(err, time.Now()).IsZero() {
			return errors.Join(errOrgConfirmation, err)
		}
		return err
	}
	owner, _, _ := strings.Cut(x.repo.FullName, "/")
	got, public, err := pinnedOrgRow(x.ctx, raw, owner, false)
	if err != nil || !public || got != x.repo {
		return errOrgIdentity
	}
	return x.ctx.Err() // a completed positive confirmation has no authority after expiry
}

// REST Git objects do not echo visibility. Address only by immutable repository
// ID and object SHA, bracket with public owner/ID/name confirmations, require
// the object's canonical API URL and verify its Git digest before release.
// The caller walks only hashes reachable from the authenticated default head.
func (x orgCodeRead) object(kind, sha string, limit int64) (map[string]json.RawMessage, error) {
	if err := x.public(); err != nil {
		return nil, err
	}
	suffix := "/git/" + kind + "/" + sha
	raw, err := x.rest(x.prefix()+suffix, limit)
	if err != nil {
		return nil, err
	}
	m, err := orgObject(raw)
	if err != nil || orgCodeString(m["sha"]) != sha || orgCodeString(m["url"]) != publicOrgOrigin+"/repos/"+x.repo.FullName+suffix {
		return nil, errOrgIdentity
	}
	return m, nil
}
func orgCodeString(raw json.RawMessage) string {
	var s string
	if json.Unmarshal(raw, &s) != nil {
		return ""
	}
	return s
}

// Validate the complete local object (including tree-entry identity) before
// the trailing confirmation. Expired, otherwise valid objects cannot dispatch
// a confirmation, and no bytes escape without live visibility and grant.
func (x orgCodeRead) finishObject() error {
	if err := x.ctx.Err(); err != nil {
		return err
	}
	if err := x.public(); err != nil {
		return err
	}
	return x.admit()
}
