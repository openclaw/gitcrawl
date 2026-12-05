package github

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"net/http"
	"time"
)

func orgCodeComparison(r OrgRepository, base, head OrgCodeHead, raw []byte) (bool, error) {
	m, e := orgObject(raw)
	if e != nil || orgCodeString(m["url"]) != publicOrgOrigin+"/repos/"+r.FullName+"/compare/"+base.Commit+"..."+head.Commit {
		return false, errOrgIdentity
	}
	read := func(v json.RawMessage) (string, string, error) {
		obj, e := orgObject(v)
		if e != nil {
			return "", "", e
		}
		commit, e := orgObject(obj["commit"])
		if e != nil {
			return "", "", e
		}
		tree, e := orgObject(commit["tree"])
		if e != nil {
			return "", "", e
		}
		sha := orgCodeString(obj["sha"])
		tr := orgCodeString(tree["sha"])
		if !orgCodeOID(sha) || !orgCodeOID(tr) || len(sha) != len(tr) || orgCodeString(obj["url"]) != publicOrgOrigin+"/repos/"+r.FullName+"/commits/"+sha || orgCodeString(tree["url"]) != publicOrgOrigin+"/repos/"+r.FullName+"/git/trees/"+tr {
			return "", "", errOrgIdentity
		}
		return sha, tr, nil
	}
	b, bt, e := read(m["base_commit"])
	if e != nil || b != base.Commit || bt != base.Tree {
		return false, errOrgIdentity
	}
	merge, mt, e := read(m["merge_base_commit"])
	if e != nil {
		return false, e
	}
	a, ok := orgCodeSize(m["ahead_by"])
	behind, bok := orgCodeSize(m["behind_by"])
	total, tok := orgCodeSize(m["total_commits"])
	if !ok || !bok || !tok {
		return false, errOrgCodeObject
	}
	switch orgCodeString(m["status"]) {
	case "ahead":
		if a <= 0 || total != a || behind != 0 || merge != base.Commit || mt != base.Tree {
			return false, errOrgCodeObject
		}
		return true, nil
	case "behind":
		if a != 0 || behind == 0 || total != 0 || merge != head.Commit || mt != head.Tree {
			return false, errOrgCodeObject
		}
		return false, nil
	case "diverged":
		if a == 0 || behind == 0 || total != a || merge == head.Commit || merge == base.Commit {
			return false, errOrgCodeObject
		}
		return false, nil
	default:
		return false, errOrgCodeObject
	}
}

// Confirm that the earlier commit and its exact tree are on the freshly
// observed default branch. Page two omits the potentially large files list.
// Both immutable refs are in the request and canonical response URL.
func (c *Client) OrgCodeAncestor(ctx context.Context, r OrgRepository, base, head OrgCodeHead) (bool, error) {
	if base.Empty || head.Empty || base.Branch == "" || base.Branch != head.Branch || !orgCodeOID(base.Commit) || !orgCodeOID(base.Tree) || !orgCodeOID(head.Commit) || !orgCodeOID(head.Tree) || len(base.Commit) != len(head.Commit) || base.Commit == head.Commit {
		return false, nil
	}
	x, e := c.codeRead(ctx, r)
	if e != nil {
		return false, orgCodeError(ctx, e)
	}
	if e = x.public(); e != nil {
		return false, e
	}
	path := fmt.Sprintf("%s/compare/%s...%s?per_page=1&page=2", x.prefix(), base.Commit, head.Commit)
	raw, e := x.rest(path, 2<<20)
	if e != nil {
		var request *RequestError
		if errors.As(e, &request) && (request.Status == http.StatusNotFound || request.Status == http.StatusUnprocessableEntity || request.Status == http.StatusConflict) && !IsRateLimited(e) && OrgRetryAt(e, time.Now()).IsZero() {
			// A removed or unrelated commit cannot authorize an old tree. A fresh
			// positive repo check lets the ordinary current head advance instead.
			return false, x.finishObject()
		}
		return false, e
	}
	yes, e := orgCodeComparison(r, base, head, raw)
	if e != nil {
		return false, e
	}
	if e = x.finishObject(); e != nil {
		return false, e
	}
	return yes, nil
}
