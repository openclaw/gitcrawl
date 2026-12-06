package github

import (
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"time"
	"unicode/utf8"
)

// One issue detail, not a page of issues. Bound the entire decoded HTTP body,
// including whitespace after the first value, before trusting any identity.
const orgBackingBytes = 1 << 20

// GetOrgBackingIssue is only for the scoped organization PR replay. The caller
// additionally binds the returned node ID to the admitted GraphQL PR before use.
func (c *Client) GetOrgBackingIssue(ctx context.Context, owner, repo string, number int, reporter Reporter) (map[string]any, error) {
	r, ok := orgRepository(ctx)
	if !ok || !r.valid() || r.FullName != owner+"/"+repo || number < 1 {
		return nil, errOrgIdentity
	}
	path := fmt.Sprintf("/repos/%s/issues/%d", r.FullName, number)
	resp, err := c.do(ctx, http.MethodGet, path, nil, reporter)
	if err != nil {
		return nil, err
	}
	defer resp.Body.Close()
	if resp.StatusCode != http.StatusOK {
		return nil, backingAssertion(number, "backing_http_status")
	}
	raw, err := io.ReadAll(io.LimitReader(resp.Body, orgBackingBytes+1))
	if err != nil {
		return nil, err
	}
	if len(raw) > orgBackingBytes || !utf8.Valid(raw) {
		return nil, backingAssertion(number, "backing_body_bounds_or_encoding")
	}
	d := json.NewDecoder(bytes.NewReader(raw))
	d.UseNumber()
	if !orgBackingValue(d, 0) {
		return nil, backingAssertion(number, "backing_json_shape")
	}
	if _, err := d.Token(); err != io.EOF {
		return nil, backingAssertion(number, "backing_trailing_json")
	}
	// Map lookup is case sensitive. Avoid struct decoding, which also matches
	// case-insensitive aliases, and require JSON numbers (not numeric strings).
	var issue map[string]any
	if decodeJSON(bytes.NewReader(raw), &issue) != nil {
		return nil, backingAssertion(number, "backing_object_shape")
	}
	return orgBackingIdentity(issue, r, number)
}

func orgBackingIdentity(issue map[string]any, r OrgRepository, number int) (map[string]any, error) {
	id, idOK := issue["id"].(json.Number)
	dbID, err := id.Int64()
	node, _ := issue["node_id"].(string)
	pull, _ := issue["pull_request"].(map[string]any)
	api := "https://api.github.com/repos/" + r.FullName
	switch {
	case !idOK || err != nil || dbID <= 0:
		return nil, backingAssertion(number, "backing_positive_id")
	case !orgNodeID.MatchString(node):
		return nil, backingAssertion(number, "backing_node_shape")
	case issue["number"] != json.Number(fmt.Sprint(number)):
		return nil, backingAssertion(number, "backing_parent_number")
	case issue["repository_url"] != api:
		return nil, backingAssertion(number, "backing_repository_url")
	case pull == nil:
		return nil, backingAssertion(number, "backing_pull_shape")
	case pull["url"] != fmt.Sprintf("%s/pulls/%d", api, number):
		return nil, backingAssertion(number, "backing_pull_url")
	}
	identity := map[string]any{"id": id, "number": number, "node_id": node, "repository_url": api, "pull_request": map[string]any{"url": pull["url"]}}
	// Preserve the optional provider timestamp for an overlapped identity;
	// ordinary post-GraphQL reads retain their established validation.
	if stamp, ok := issue["updated_at"].(string); ok {
		if _, e := time.Parse(time.RFC3339Nano, stamp); e == nil {
			identity["updated_at"] = stamp
		}
	}
	return identity, nil
}

// OrgBackingAssertion records only the requested number and the fixed failed
// check; callers never receive provider response text from this evidence.
type OrgBackingAssertion struct {
	Number int
	Field  string
	cause  error
}

func (e *OrgBackingAssertion) Error() string { return e.cause.Error() }
func (e *OrgBackingAssertion) Unwrap() error { return e.cause }
func backingAssertion(n int, field string) error {
	return &OrgBackingAssertion{n, field, errOrgIdentity}
}

// Walk even unknown objects and arrays: the ordinary decoder silently keeps
// the last of two names (including names equivalent after JSON unescaping).
func orgBackingValue(d *json.Decoder, depth int) bool {
	if depth > 64 {
		return false
	}
	tok, err := d.Token()
	if err != nil {
		return false
	}
	switch tok {
	case json.Delim('{'):
		seen := map[string]bool{}
		for d.More() {
			key, err := d.Token()
			name, ok := key.(string)
			if err != nil || !ok || seen[name] || !orgBackingValue(d, depth+1) {
				return false
			}
			seen[name] = true
		}
		end, err := d.Token()
		return err == nil && end == json.Delim('}')
	case json.Delim('['):
		for d.More() {
			if !orgBackingValue(d, depth+1) {
				return false
			}
		}
		end, err := d.Token()
		return err == nil && end == json.Delim(']')
	default:
		return tok != json.Delim('}') && tok != json.Delim(']')
	}
}
