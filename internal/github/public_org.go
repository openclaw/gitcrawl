package github

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"io"
	"net/http"
	"net/url"
	"slices"
	"strconv"
	"strings"
	"time"
)

const publicOrgOrigin = "https://api.github.com"
const publicOrgPageLimit = 100 // fail closed instead of truncating a large organization
const publicOrgPageBytes = 8 << 20

var errPublicOrg = errors.New("invalid or unstable GitHub public organization census")

// PublicOrgCensus discovers candidates, not acquisition authority. Never use
// the installation client, its transport (which can inject credentials), its
// cookie jar, environment proxies, or URLs supplied by the remote endpoint.
func (c *Client) PublicOrgCensus(ctx context.Context, org string) ([]OrgRepository, error) {
	if c.baseURL != publicOrgOrigin {
		return nil, errPublicOrg
	}
	tr := &http.Transport{ForceAttemptHTTP2: true, MaxResponseHeaderBytes: 64 << 10}
	defer tr.CloseIdleConnections()
	return publicOrgCensus(ctx, org, tr)
}

func publicOrgCensus(ctx context.Context, org string, tr http.RoundTripper) ([]OrgRepository, error) {
	h := &http.Client{Transport: tr, Timeout: 25 * time.Second, CheckRedirect: func(*http.Request, []*http.Request) error { return http.ErrUseLastResponse }}
	return stablePublicOrgCensus(ctx, org, func(ctx context.Context, path string) ([]json.RawMessage, http.Header, error) {
		req, err := http.NewRequestWithContext(ctx, http.MethodGet, publicOrgOrigin+path, nil)
		if err != nil {
			return nil, nil, errPublicOrg
		}
		req.Header.Set("Accept", "application/vnd.github+json")
		req.Header.Set("X-GitHub-Api-Version", "2022-11-28")
		req.Header.Set("User-Agent", "gitcrawl-public-organization-census")
		resp, err := h.Do(req)
		if err != nil {
			if ctx.Err() != nil {
				return nil, nil, ctx.Err()
			}
			return nil, nil, errors.New("GitHub public organization census request failed")
		}
		rows, err := publicOrgResponse(resp)
		return rows, resp.Header, err
	})
}

type publicOrgPage func(context.Context, string) ([]json.RawMessage, http.Header, error)

func stablePublicOrgCensus(ctx context.Context, org string, read publicOrgPage) ([]OrgRepository, error) {
	if !orgLogin.MatchString(org) {
		return nil, errPublicOrg
	}
	ctx, cancel := context.WithTimeout(ctx, 2*time.Minute)
	defer cancel()
	// GitHub's public catalog does not expose an installation total or a snapshot
	// cursor. Require two identical complete, deterministically ordered listings.
	var ownerID int64
	first, err := publicOrgPass(ctx, read, org, &ownerID, 1)
	if err != nil {
		return nil, err
	}
	second, err := publicOrgPass(ctx, read, org, &ownerID, 2)
	if err != nil {
		return nil, err
	}
	if !slices.Equal(first, second) {
		return nil, errPublicOrg
	}
	return second, nil
}

func publicOrgPass(ctx context.Context, read publicOrgPage, org string, ownerID *int64, pass int) ([]OrgRepository, error) {
	path := "/orgs/" + org + "/repos"
	ids, nodes, names := map[int64]bool{}, map[string]bool{}, map[string]bool{}
	out := []OrgRepository{}
	expectedNonempty := false
	terminalProbe := false
	lastPage := 0
	for page := 1; page <= publicOrgPageLimit; page++ {
		q := url.Values{"type": {"public"}, "sort": {"full_name"}, "direction": {"asc"}, "per_page": {"100"}, "page": {strconv.Itoa(page)}}
		rows, headers, err := read(catalogStep(ctx, "public_catalog", pass, page), path+"?"+q.Encode())
		if err != nil {
			return nil, err
		}
		if expectedNonempty && len(rows) == 0 || terminalProbe && len(rows) != 0 {
			return nil, errPublicOrg
		}
		for _, raw := range rows {
			r, public, err := pinnedOrgRow(ctx, raw, org, false)
			if err != nil || !public {
				return nil, errPublicOrg
			}
			fields, _ := orgObject(raw) // orgWatchRow validated both objects
			ownerFields, _ := orgObject(fields["owner"])
			var login, shortName string
			owner, repo, _ := strings.Cut(r.FullName, "/")
			if json.Unmarshal(ownerFields["login"], &login) != nil || owner != org || login != org {
				return nil, errPublicOrg
			}
			if v, ok := fields["name"]; ok && (json.Unmarshal(v, &shortName) != nil || shortName != repo) {
				return nil, errPublicOrg
			}
			if v, ok := ownerFields["id"]; ok {
				var id int64
				if json.Unmarshal(v, &id) != nil || id <= 0 || (*ownerID != 0 && *ownerID != id) {
					return nil, errPublicOrg
				}
				*ownerID = id
			}
			name := strings.ToLower(r.FullName)
			if ids[r.ID] || nodes[r.NodeID] || names[name] {
				return nil, errPublicOrg
			}
			ids[r.ID], nodes[r.NodeID], names[name] = true, true, true
			out = append(out, r)
		}
		next, err := publicOrgNext(headers.Values("Link"), path, *ownerID, q, page, &lastPage, terminalProbe)
		if err != nil || next && len(rows) == 0 || lastPage != 0 && next != (page < lastPage) {
			return nil, errPublicOrg
		}
		expectedNonempty = next
		terminalProbe = !next
		// A full page with no next link is not itself evidence of exhaustion;
		// request the next canonical offset, even for an exact multiple of 100.
		if !next && len(rows) < 100 {
			return out, nil
		}
	}
	return nil, errPublicOrg
}

func publicOrgResponse(resp *http.Response) ([]json.RawMessage, error) {
	defer resp.Body.Close()
	status := resp.StatusCode
	if status == http.StatusTooManyRequests || status == http.StatusForbidden || resp.Header.Get("Retry-After") != "" || resp.Header.Get("X-RateLimit-Remaining") == "0" {
		// No retries or provider prose. Preserve validated scheduling evidence,
		// including an absolute Retry-After or a successful final quota unit.
		if status == http.StatusOK {
			status = http.StatusTooManyRequests
		}
		h := make(http.Header)
		for _, key := range []string{"Retry-After", "X-RateLimit-Remaining", "X-RateLimit-Reset"} {
			if n, e := strconv.ParseUint(strings.TrimSpace(resp.Header.Get(key)), 10, 64); e == nil || errors.Is(e, strconv.ErrRange) {
				h.Set(key, strconv.FormatUint(n, 10))
			}
		}
		if h.Get("Retry-After") == "" {
			if until, e := http.ParseTime(resp.Header.Get("Retry-After")); e == nil {
				h.Set("Retry-After", until.UTC().Format(http.TimeFormat))
			} else if status == http.StatusTooManyRequests && h.Get("X-RateLimit-Reset") == "" {
				h.Set("Retry-After", "60")
			}
		}
		if status == http.StatusForbidden && h.Get("Retry-After") == "" && h.Get("X-RateLimit-Remaining") != "0" {
			// GitHub sometimes gives only this message for a secondary limit. Never
			// persist provider prose or treat a plain permission denial as throttling.
			prefix, _ := io.ReadAll(io.LimitReader(resp.Body, 4096))
			if strings.Contains(strings.ToLower(string(prefix)), "secondary rate limit") {
				h.Set("Retry-After", "60")
			}
		}
		return nil, &RequestError{Method: http.MethodGet, URL: "[public organization census]", Status: status, Headers: h}
	}
	if status != http.StatusOK {
		return nil, &RequestError{Method: http.MethodGet, URL: "[public organization census]", Status: status}
	}
	b, err := io.ReadAll(io.LimitReader(resp.Body, publicOrgPageBytes+1))
	if err != nil || len(b) > publicOrgPageBytes {
		return nil, errPublicOrg
	}
	return decodePublicOrgPage(b)
}

func decodePublicOrgPage(b []byte) ([]json.RawMessage, error) {
	// Enforce the row bound before allocating a slice proportional to an
	// untrusted (but byte-bounded) JSON array.
	d := json.NewDecoder(bytes.NewReader(b))
	begin, err := d.Token()
	if err != nil || begin != json.Delim('[') {
		return nil, errPublicOrg
	}
	rows := make([]json.RawMessage, 0, 100)
	for d.More() {
		var row json.RawMessage
		if len(rows) == 100 || d.Decode(&row) != nil {
			return nil, errPublicOrg
		}
		rows = append(rows, row)
	}
	end, err := d.Token()
	if err != nil || end != json.Delim(']') || d.Decode(new(json.RawMessage)) != io.EOF {
		return nil, errPublicOrg
	}
	return rows, nil
}

// Validate every advertised relation, but never follow its URL. GitHub may
// canonicalize an orgs/{login} link to organizations/{numeric owner ID}.
func publicOrgNext(headers []string, path string, id int64, q url.Values, page int, lastPage *int, terminalProbe bool) (bool, error) {
	seen := map[string]bool{}
	for _, header := range headers {
		for _, part := range strings.Split(header, ",") {
			target, relation, ok := strings.Cut(strings.TrimSpace(part), ";")
			target = strings.TrimSpace(target)
			relation = strings.TrimSpace(relation)
			if !ok || len(target) < 3 || target[0] != '<' || target[len(target)-1] != '>' || len(relation) < 6 || !strings.HasPrefix(relation, `rel="`) || !strings.HasSuffix(relation, `"`) {
				return false, errPublicOrg
			}
			rel := relation[5 : len(relation)-1]
			if seen[rel] {
				return false, errPublicOrg
			}
			seen[rel] = true
			u, err := url.Parse(target[1 : len(target)-1])
			if err != nil || u.Scheme != "https" || u.Host != "api.github.com" || u.User != nil || u.Fragment != "" || (u.EscapedPath() != path && (id <= 0 || u.EscapedPath() != "/organizations/"+strconv.FormatInt(id, 10)+"/repos")) {
				return false, errPublicOrg
			}
			actual, err := url.ParseQuery(u.RawQuery)
			if err != nil || len(actual) != len(q) {
				return false, errPublicOrg
			}
			for k := range q {
				if len(actual[k]) != 1 || k != "page" && actual.Get(k) != q.Get(k) {
					return false, errPublicOrg
				}
			}
			p, err := strconv.Atoi(actual.Get("page"))
			if err != nil || p < 1 || p > publicOrgPageLimit || strconv.Itoa(p) != actual.Get("page") {
				return false, errPublicOrg
			}
			switch rel {
			case "next":
				if p != page+1 {
					return false, errPublicOrg
				}
			case "prev":
				if p != page-1 {
					return false, errPublicOrg
				}
			case "first":
				if p != 1 {
					return false, errPublicOrg
				}
			case "last":
				// On the empty probe after a full final page, GitHub points
				// back to the previous (last populated) page.
				if (terminalProbe && p != page-1) || (!terminalProbe && p < page) || (*lastPage != 0 && *lastPage != p) {
					return false, errPublicOrg
				}
				*lastPage = p
			default:
				return false, errPublicOrg
			}
		}
	}
	return seen["next"], nil
}
