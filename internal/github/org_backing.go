package github

import (
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"io"
	"net/http"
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
		return nil, errOrgIdentity
	}
	raw, err := io.ReadAll(io.LimitReader(resp.Body, orgBackingBytes+1))
	if err != nil {
		return nil, err
	}
	if len(raw) > orgBackingBytes || !utf8.Valid(raw) {
		return nil, errOrgIdentity
	}
	d := json.NewDecoder(bytes.NewReader(raw))
	d.UseNumber()
	if !orgBackingValue(d, 0) {
		return nil, errOrgIdentity
	}
	if _, err := d.Token(); err != io.EOF {
		return nil, errOrgIdentity
	}
	// Map lookup is case sensitive. Avoid struct decoding, which also matches
	// case-insensitive aliases, and require JSON numbers (not numeric strings).
	var issue map[string]any
	if decodeJSON(bytes.NewReader(raw), &issue) != nil {
		return nil, errOrgIdentity
	}
	id, idOK := issue["id"].(json.Number)
	dbID, err := id.Int64()
	node, _ := issue["node_id"].(string)
	pull, _ := issue["pull_request"].(map[string]any)
	api := "https://api.github.com/repos/" + r.FullName
	if !idOK || err != nil || dbID <= 0 || !orgNodeID.MatchString(node) || issue["number"] != json.Number(fmt.Sprint(number)) ||
		issue["repository_url"] != api || pull["url"] != fmt.Sprintf("%s/pulls/%d", api, number) {
		return nil, errOrgIdentity
	}
	return map[string]any{"id": id, "number": number, "node_id": node, "repository_url": api, "pull_request": map[string]any{"url": pull["url"]}}, nil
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
