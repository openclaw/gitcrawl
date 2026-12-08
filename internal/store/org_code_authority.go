package store

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"strconv"
	"strings"
	"time"
)

// Reject ambiguous security inputs instead of relying on encoding/json's
// last-key-wins (and case-insensitive key matching) semantics.
func orgCodeDecode(raw string, v any) error {
	d := json.NewDecoder(strings.NewReader(raw))
	d.UseNumber()
	var visit func(int) error
	visit = func(depth int) error {
		if depth > 100 {
			return errors.New("over-nested organization metadata")
		}
		t, err := d.Token()
		if err != nil {
			return err
		}
		delimiter, ok := t.(json.Delim)
		if !ok {
			return nil
		}
		switch delimiter {
		case '{':
			keys := map[string]bool{}
			for d.More() {
				k, err := d.Token()
				if err != nil {
					return err
				}
				key := strings.ToLower(k.(string))
				if keys[key] {
					return errors.New("ambiguous organization metadata key")
				}
				keys[key] = true
				if err = visit(depth + 1); err != nil {
					return err
				}
			}
		case '[':
			for d.More() {
				if err = visit(depth + 1); err != nil {
					return err
				}
			}
		default:
			return errors.New("invalid organization metadata")
		}
		_, err = d.Token()
		return err
	}
	if err := visit(0); err != nil {
		return err
	}
	if _, err := d.Token(); err != io.EOF {
		return errors.New("trailing organization metadata")
	}
	return json.Unmarshal([]byte(raw), v)
}

type orgCodeGrant struct {
	Schema       string `json:"schema"`
	Complete     bool   `json:"complete"`
	OrgID        string `json:"org_id"`
	OrgLogin     string `json:"org_login"`
	Generation   string `json:"generation"`
	Observed     string `json:"observed_at"`
	Expires      string `json:"expires_at"`
	Repositories []struct {
		ID         string `json:"github_repo_id"`
		Node       string `json:"node_id"`
		Name       string `json:"full_name"`
		Visibility string `json:"visibility"`
		Membership string `json:"membership"`
	} `json:"repositories"`
}

func (s *Store) checkOrgCodeAuthority(ctx context.Context, r OrgCodeReceipt, now time.Time) (string, time.Time, error) {
	raw, err := s.AnalyticsState(ctx, "org_watch_public_v1:"+r.OrgLogin)
	if err != nil {
		return "", time.Time{}, err
	}
	var grant orgCodeGrant
	if err = orgCodeDecode(raw, &grant); err != nil {
		return "", time.Time{}, fmt.Errorf("organization code grant: %w", err)
	}
	return s.checkOrgCodeGrant(ctx, r, now, &grant)
}

// The caller reads the durable grant in the same source transaction as the
// repository. A batch can reuse the parsed grant across its enrolled members.
func (s *Store) checkOrgCodeGrant(ctx context.Context, r OrgCodeReceipt, now time.Time, g *orgCodeGrant) (string, time.Time, error) {
	deny := func(err error) (string, time.Time, error) { return "", time.Time{}, err }
	denied := errors.New("organization code grant or local public binding not current")
	var err error
	observed, e1 := time.Parse(time.RFC3339Nano, g.Observed)
	expires, e2 := time.Parse(time.RFC3339Nano, g.Expires)
	source, e3 := time.Parse(time.RFC3339Nano, r.SourceTime)
	if !g.Complete || g.Schema != "gitcrawl.org-public-grants.v1" || g.OrgID != r.OrgID || g.OrgLogin != r.OrgLogin || !orgCodePositiveID(g.Generation) || e1 != nil || e2 != nil || e3 != nil || source.After(now) || observed.After(now) || !now.Before(expires) || expires.Sub(observed) > 5*time.Minute {
		return deny(denied)
	}
	matched := false
	for _, v := range g.Repositories {
		if v.ID != r.GitHubRepoID && v.Node != r.NodeID && !strings.EqualFold(v.Name, r.FullName) {
			continue
		}
		if matched || v.ID != r.GitHubRepoID || v.Node != r.NodeID || v.Name != r.FullName || v.Visibility != "public" || (v.Membership != "installation" && v.Membership != "public_org") {
			return deny(denied)
		}
		matched = true
	}
	if !matched {
		return deny(denied)
	}
	var owner, name, full, id, meta string
	if err = s.q().QueryRowContext(ctx, `SELECT owner,name,full_name,github_repo_id,raw_json FROM repositories WHERE id=?`, r.RepoID).Scan(&owner, &name, &full, &id, &meta); err != nil {
		return deny(err)
	}
	var m struct {
		ID         int64   `json:"id"`
		Node       string  `json:"node_id"`
		Full       string  `json:"full_name"`
		Name       *string `json:"name"`
		Private    *bool   `json:"private"`
		Visibility string  `json:"visibility"`
		Owner      struct {
			ID    int64  `json:"id"`
			Login string `json:"login"`
			Type  string `json:"type"`
		} `json:"owner"`
	}
	if err = orgCodeDecode(meta, &m); err != nil {
		return deny(err)
	}
	if owner != r.OrgLogin || owner+"/"+name != full || full != r.FullName || id != r.GitHubRepoID || strconv.FormatInt(m.ID, 10) != id || m.Full != full || m.Node != r.NodeID || m.Name != nil && *m.Name != name || m.Private == nil || *m.Private || m.Visibility != "public" || m.Owner.Type != "Organization" || m.Owner.Login != owner || strconv.FormatInt(m.Owner.ID, 10) != r.OrgID {
		return deny(denied)
	}
	var collision bool
	if err = s.q().QueryRowContext(ctx, `SELECT EXISTS(SELECT 1 FROM repositories WHERE id<>? AND (github_repo_id=? OR full_name=? COLLATE NOCASE OR CASE WHEN json_valid(raw_json) THEN json_extract(raw_json,'$.node_id') END=?))`, r.RepoID, id, full, r.NodeID).Scan(&collision); err != nil {
		return deny(err)
	}
	if collision {
		return deny(denied)
	}
	return g.Generation, expires, nil
}
