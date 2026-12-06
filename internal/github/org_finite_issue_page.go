package github

import (
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"slices"
	"strconv"
	"strings"
	"sync/atomic"
	"time"
	"unicode/utf8"
)

type orgIssueListWireKey struct{}
type orgIssueListRequest struct {
	path       string
	dispatched atomic.Int32
}

func issueListWire(r *http.Request) *orgIssueListRequest {
	if r == nil || r.Method != http.MethodGet {
		return nil
	}
	trace, _ := r.Context().Value(orgIssueListWireKey{}).(*orgIssueListRequest)
	if trace != nil && r.URL.Path == trace.path {
		return trace
	}
	return nil
}

type orgBackingPageScope struct {
	repo       OrgRepository
	org        int64
	epoch      uint64
	credential [32]byte
}
type orgBackingIssuePage struct {
	scope                orgBackingPageScope
	until                time.Time
	number, low, records int
	rows                 map[int]map[string]any
}
type orgCachedBackingRow struct {
	row  map[string]any
	page *orgBackingIssuePage
}

type orgIssuePagePlanKey struct{}
type orgIssuePagePlan struct {
	listClaimed atomic.Bool
	source      *Client
	numbers     []int
	owner       *OrgFiniteProvider
	scope       orgBackingPageScope
	until       time.Time
	number      int
	known       map[int]bool
	cached      map[int]orgCachedBackingRow
}
type orgBackingPageResult struct {
	elapsed                       time.Duration
	origins                       []*orgBackingIssuePage
	requests, records, candidates int
	sources                       []uint8
	newPage                       *orgBackingIssuePage
}

// Repository/credential/continuous public authority define cache ownership.
// The original authenticated balance expiry also limits in-memory reuse.
// All later hydration still checks the fresh GraphQL node and update time.
func (c *Client) WithFiniteBackingPageCandidates(ctx context.Context, epoch uint64, numbers, queued []int) context.Context {
	o, _ := ctx.Value(finiteOwnerKey{}).(*OrgFiniteProvider)
	p, _ := ctx.Value(finitePermitKey{}).(*finitePermit)
	repo, org, pinned := OrgHistoryPin(ctx)
	if c == nil || !c.orgExpansion || !pinned || !repo.valid() || org <= 0 || len(numbers) < 5 || len(numbers) > 16 || o == nil || o.retired.Load() || p == nil || p.probeOnly || p.allowed == nil || !p.allowed() {
		return ctx
	}
	known := make(map[int]bool, len(numbers)+len(queued))
	for _, ns := range [][]int{numbers, queued} {
		for _, n := range ns {
			if n < 1 {
				return ctx
			}
			known[n] = true
		}
	}
	if len(known) > 100 {
		return ctx
	}
	scope := orgBackingPageScope{repo, org, epoch, p.scope}
	plan := &orgIssuePagePlan{source: c, numbers: slices.Clone(numbers), owner: o, scope: scope, until: p.until, known: known, cached: map[int]orgCachedBackingRow{}}
	now := time.Now()
	o.pagesMu.Lock()
	if recorded, exists := o.pageEpochs[repo.ID]; exists && recorded != epoch {
		o.pagesMu.Unlock()
		return ctx
	}
	// Copy only references to immutable, acknowledged pages under the lock.
	pages := append([]*orgBackingIssuePage(nil), o.pages[repo.ID]...)
	o.pagesMu.Unlock()
	var anchor *orgBackingIssuePage
	tried := map[int]bool{}
	for _, page := range pages {
		if page.scope != scope || !page.until.After(now) {
			continue
		}
		anchor = page
		tried[page.number] = true
		for _, n := range numbers {
			if row := page.rows[n]; row != nil {
				plan.cached[n] = orgCachedBackingRow{row, page}
			}
		}
	}
	frequency := map[int]int{}
	for _, n := range numbers {
		if plan.cached[n].row != nil {
			continue
		}
		page := (n-1)/100 + 1
		if anchor != nil && anchor.low > 0 {
			if n < anchor.low {
				page = anchor.number - (anchor.low-n+99)/100
			} else {
				page = anchor.number + (n-anchor.low)/100
			}
			page = max(page, 1)
		}
		if !tried[page] {
			frequency[page]++
		}
	}
	// Hinting changes only the optional lookup. A sparse or missed page
	// never alters the selected source numbers, graph or fallback.
	best := 2
	for page, n := range frequency {
		if n > best || n == best && plan.number != 0 && page < plan.number {
			best = n
			plan.number = page
		}
	}
	if plan.number == 0 && len(plan.cached) == 0 {
		return ctx
	}
	return context.WithValue(ctx, orgIssuePagePlanKey{}, plan)
}

func (p *orgIssuePagePlan) authorized(ctx context.Context) bool {
	permit, _ := ctx.Value(finitePermitKey{}).(*finitePermit)
	owner, _ := ctx.Value(finiteOwnerKey{}).(*OrgFiniteProvider)
	r, org, pinned := OrgHistoryPin(ctx)
	if ctx.Err() != nil || !pinned || r != p.scope.repo || org != p.scope.org || owner != p.owner || owner.retired.Load() || permit == nil || permit.scope != p.scope.credential || permit.allowed == nil || !permit.allowed() || !time.Now().Before(p.until) {
		return false
	}
	owner.pagesMu.Lock()
	defer owner.pagesMu.Unlock()
	epoch, known := owner.pageEpochs[r.ID]
	return !owner.retired.Load() && ctx.Err() == nil && time.Now().Before(p.until) && (!known || epoch == p.scope.epoch)
}

func (p *orgIssuePagePlan) read(ctx context.Context, c *Client, numbers []int, rows []map[string]any) (orgBackingPageResult, error) {
	out := orgBackingPageResult{sources: make([]uint8, len(numbers)), origins: make([]*orgBackingIssuePage, len(numbers))}
	if !p.authorized(ctx) {
		return out, ErrFiniteProviderUnavailable
	}
	now := time.Now()
	for i, n := range numbers {
		if cached := p.cached[n]; cached.page != nil && cached.page.until.After(now) {
			rows[i] = cached.row
			out.sources[i] = 2
			out.origins[i] = cached.page
		}
	}

	if p.number == 0 || !p.listClaimed.CompareAndSwap(false, true) {
		return out, nil
	}
	trace := &orgIssueListRequest{path: "/repos/" + p.scope.repo.FullName + "/issues"}
	began := time.Now()
	page, err := c.readOrgBackingPage(context.WithValue(ctx, orgIssueListWireKey{}, trace), p)
	out.elapsed = time.Since(began)
	out.requests = int(trace.dispatched.Load())
	if err != nil || page == nil {
		return out, err
	}
	out.records = page.records
	out.candidates = len(page.rows)
	out.newPage = page
	for i, n := range numbers {
		if r := page.rows[n]; r != nil {
			rows[i] = r
			out.sources[i] = 1
			out.origins[i] = page
		}
	}
	return out, nil
}

func (c *Client) readOrgBackingPage(ctx context.Context, p *orgIssuePagePlan) (*orgBackingIssuePage, error) {
	r, org, ok := OrgHistoryPin(ctx)
	if !ok || r != p.scope.repo || org != p.scope.org {
		return nil, ErrFiniteProviderUnavailable
	}
	// Creation ordering supplies a page hint only. Each adopted identity
	// separately proves its number, URL, PR node and exact provider time.
	path := fmt.Sprintf("/repos/%s/issues?state=all&sort=created&direction=asc&per_page=100&page=%d", r.FullName, p.number)
	// Count only requests which reach the underlying HTTP transport, including
	// in the post-GraphQL normal fallback where no overlap wrapper is used.
	client := *c
	httpClient := *c.httpClient
	original := httpClient.Transport
	if original == nil {
		original = http.DefaultTransport
	}
	httpClient.Transport = orgIssueListCountingTransport{original}
	client.httpClient = &httpClient
	resp, e := client.do(ctx, http.MethodGet, path, nil, nil)
	if e != nil {
		return nil, e
	}
	defer resp.Body.Close()
	if resp.StatusCode != http.StatusOK {
		return nil, nil
	}
	const maxPageBytes = 16 << 20
	raw, e := io.ReadAll(io.LimitReader(resp.Body, maxPageBytes+1))
	if e != nil {
		return nil, e
	}
	if len(raw) > maxPageBytes || !utf8.Valid(raw) {
		return nil, nil
	}
	d := json.NewDecoder(bytes.NewReader(raw))
	d.UseNumber()
	tok, e := d.Token()
	if e != nil || tok != json.Delim('[') {
		return nil, nil
	}
	page := &orgBackingIssuePage{scope: p.scope, until: p.until, number: p.number, rows: map[int]map[string]any{}}
	seen := map[int]bool{}
	for d.More() {
		page.records++
		if page.records > 100 {
			return nil, nil
		}
		var one json.RawMessage
		if d.Decode(&one) != nil {
			return nil, nil
		}
		if len(one) > orgBackingBytes {
			continue
		}
		check := json.NewDecoder(bytes.NewReader(one))
		check.UseNumber()
		if !orgBackingValue(check, 0) {
			return nil, nil
		}
		var item map[string]any
		if decodeJSON(bytes.NewReader(one), &item) != nil {
			continue
		}
		number, isNumber := item["number"].(json.Number)
		if !isNumber {
			continue
		}
		n, e := strconv.Atoi(number.String())
		if e != nil || n <= 0 {
			continue
		}
		if seen[n] {
			delete(page.rows, n)
			continue
		}
		seen[n] = true
		if page.low == 0 || n < page.low {
			page.low = n
		}
		if !p.known[n] || item["pull_request"] == nil {
			continue
		}
		identity, err := orgBackingIdentity(item, r, n)
		if err == nil && identity["updated_at"] != nil {
			page.rows[n] = identity
		}
	}
	if tok, e = d.Token(); e != nil || tok != json.Delim(']') {
		return nil, nil
	}
	if _, e = d.Token(); e != io.EOF {
		return nil, nil
	}
	return page, nil
}

func (p OrgBackingPrefetch) IssueListSource(i int) (bool, bool) {
	if i < 0 || i >= len(p.pageSources) {
		return false, false
	}
	return p.pageSources[i] != 0, p.pageSources[i] == 2
}

// Revalidate the originating page at the actual GraphQL join. A previous
// reservation can have a shorter remaining lifetime than this acquisition.
func (p OrgBackingPrefetch) IssueListRowCurrent(ctx context.Context, i int) bool {
	return i >= 0 && i < len(p.pageOrigins) && p.pageOrigins[i] != nil && p.pagePlan != nil && p.pagePlan.authorized(ctx) && ctx.Err() == nil && p.pageOrigins[i].until.After(time.Now())
}

func (p OrgBackingPrefetch) RejectIssueListRow(i, n int) {
	if i < 0 || i >= len(p.pageOrigins) || p.pageOrigins[i] == nil {
		return
	}
	source := p.pageOrigins[i]
	rejected := source.rows[n]
	if source == p.pendingPage {
		delete(source.rows, n)
	}
	if p.pagePlan == nil {
		return
	}
	o := p.pagePlan.owner
	o.pagesMu.Lock()
	defer o.pagesMu.Unlock()
	for j, page := range o.pages[source.scope.repo.ID] {
		row := page.rows[n]
		if page.scope != source.scope || row == nil || rejected == nil || row["id"] != rejected["id"] || row["node_id"] != rejected["node_id"] || row["updated_at"] != rejected["updated_at"] {
			continue
		}
		clean := *page
		clean.rows = make(map[int]map[string]any, len(page.rows))
		for k, r := range page.rows {
			if k != n {
				clean.rows[k] = r
			}
		}
		o.pages[source.scope.repo.ID][j] = &clean
	}
}

func (p OrgBackingPrefetch) PageCandidateNumbers() []int {
	if p.pendingPage == nil {
		return nil
	}
	numbers := make([]int, 0, len(p.pendingPage.rows))
	for n := range p.pendingPage.rows {
		numbers = append(numbers, n)
	}
	return numbers
}

func (p OrgBackingPrefetch) AcceptIssuePage(ctx context.Context, kept []int) {
	page, plan := p.pendingPage, p.pagePlan
	if page == nil || plan == nil || len(page.rows) == 0 || !page.until.After(time.Now()) || plan.owner.retired.Load() {
		return
	}
	if page.scope != plan.scope || !plan.authorized(ctx) {
		return
	}
	// Drop source exclusions that arrived while the current graph was acquired.
	rows := make(map[int]map[string]any, len(kept))
	for _, n := range kept {
		if v := page.rows[n]; v != nil {
			rows[n] = v
		}
	}
	if len(rows) == 0 {
		return
	}
	certified := *page
	certified.rows = rows
	page = &certified
	o := plan.owner
	o.pagesMu.Lock()
	defer o.pagesMu.Unlock()
	if o.retired.Load() || !page.until.After(time.Now()) {
		return
	}
	if epoch, known := o.pageEpochs[page.scope.repo.ID]; known && epoch != page.scope.epoch {
		return
	}
	if o.pages == nil {
		o.pages = map[int64][]*orgBackingIssuePage{}
	}
	prior := o.pages[page.scope.repo.ID]
	keep := make([]*orgBackingIssuePage, 0, 2)
	for i := len(prior) - 1; i >= 0; i-- {
		x := prior[i]
		if x.scope == page.scope && x.number != page.number && x.until.After(time.Now()) {
			keep = append(keep, x)
			break
		}
	}
	o.pages[page.scope.repo.ID] = append(keep, page)
}

// An observed withdrawal, replacement or expiry gap invalidates all old
// candidates for this repository. Old-epoch plans also fail scope comparison.
func (o *OrgFiniteProvider) ForgetBackingPages(id int64, epoch uint64) {
	if o == nil {
		return
	}
	o.pagesMu.Lock()
	defer o.pagesMu.Unlock()
	if o.pageEpochs == nil {
		o.pageEpochs = map[int64]uint64{}
	}
	o.pageEpochs[id] = epoch
	delete(o.pages, id)
}

// Count real content RoundTrips after all ordinary source admission checks.
// This is per finite acquisition and includes any later individual fallback.
type OrgBackingLookupCounts struct{ detail, list, quota atomic.Int32 }

func (m *OrgBackingLookupCounts) Counts() (int, int, int) {
	return int(m.detail.Load()), int(m.list.Load()), int(m.quota.Load())
}

type orgBackingLookupTransport struct {
	base http.RoundTripper
	path string
	m    *OrgBackingLookupCounts
}

func (t orgBackingLookupTransport) RoundTrip(r *http.Request) (*http.Response, error) {
	if r.Method == http.MethodGet {
		switch {
		case r.URL.Path == t.path:
			t.m.list.Add(1)
		case strings.HasPrefix(r.URL.Path, t.path+"/"):
			if n, e := strconv.Atoi(strings.TrimPrefix(r.URL.Path, t.path+"/")); e == nil && n > 0 {
				t.m.detail.Add(1)
			}
		case r.URL.Path == "/rate_limit":
			t.m.quota.Add(1)
		}
	}
	return t.base.RoundTrip(r)
}
func (c *Client) CountFiniteBackingLookups(r OrgRepository) (*Client, *OrgBackingLookupCounts) {
	m := new(OrgBackingLookupCounts)
	next := *c
	h := *c.httpClient
	base := h.Transport
	if base == nil {
		base = http.DefaultTransport
	}
	h.Transport = orgBackingLookupTransport{base: base, path: "/repos/" + r.FullName + "/issues", m: m}
	next.httpClient = &h
	return &next, m
}

func (o *OrgFiniteProvider) PruneExpiredBackingPages(now time.Time) {
	if o == nil {
		return
	}
	o.pagesMu.Lock()
	defer o.pagesMu.Unlock()
	for id, pages := range o.pages {
		kept := pages[:0]
		for _, p := range pages {
			if p.until.After(now) {
				kept = append(kept, p)
			}
		}
		clear(pages[len(kept):])
		if len(kept) == 0 {
			delete(o.pages, id)
		} else {
			o.pages[id] = kept
		}
	}
}

type orgIssueListCountingTransport struct{ base http.RoundTripper }

func (t orgIssueListCountingTransport) RoundTrip(r *http.Request) (*http.Response, error) {
	if trace := issueListWire(r); trace != nil {
		trace.dispatched.Add(1)
	}
	return t.base.RoundTrip(r)
}

func (p *orgIssuePagePlan) matches(ctx context.Context, c *Client, owner, repo string, numbers []int) bool {
	r, org, ok := OrgHistoryPin(ctx)
	return ok && p.source == c && r == p.scope.repo && org == p.scope.org && r.FullName == owner+"/"+repo && slices.Equal(p.numbers, numbers)
}

// A declined speculative branch does not disable the actual backing resolver.
// GraphQL has already authenticated the selected parents at this point. The
// single optional REST list charges only its real core resource; every missing
// or expired identity still goes through the ordinary exact-detail path.
func (c *Client) ResolveFiniteBackingPage(ctx context.Context, owner, repo string, numbers []int, proof *OrgBackingPrefetch) error {
	p, _ := ctx.Value(orgIssuePagePlanKey{}).(*orgIssuePagePlan)
	if p == nil || proof.pagePlan != nil || len(proof.Rows) > 0 {
		return nil
	}
	if !p.matches(ctx, c, owner, repo, numbers) {
		return ErrFiniteProviderUnavailable
	}
	rows := make([]map[string]any, len(numbers))
	result, err := p.read(ctx, c, numbers, rows)
	proof.setPage(p, result, "after_graph")
	if err != nil && !optionalBackingFailure(err) {
		return err
	}
	proof.Rows = rows
	return nil
}

func (p *OrgBackingPrefetch) setPage(plan *orgIssuePagePlan, result orgBackingPageResult, phase string) {
	if plan == nil {
		return
	}
	p.PagePhase = phase
	p.PageDuration = result.elapsed
	p.PageRequests = result.requests
	p.PageRecords = result.records
	p.PageCandidates = result.candidates
	p.pageSources = result.sources
	p.pageOrigins = result.origins
	p.pendingPage = result.newPage
	p.pagePlan = plan
}
