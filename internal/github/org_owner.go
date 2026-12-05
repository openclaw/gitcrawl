package github

import (
	"context"
	"encoding/json"
	"errors"
	"strings"
)

type orgIDKey struct{}

// WithOrgID pins current membership to the operator's numeric organization,
// not a potentially recycled login. Public and installation inventories and
// direct repository confirmation must all validate the same owner.
func WithOrgID(ctx context.Context, id int64) context.Context {
	return context.WithValue(ctx, orgIDKey{}, id)
}

// OrgHistoryPin exists only for organization-scoped history with an explicit
// numeric owner pin. Ordinary unscoped history keeps its existing projection.
func OrgHistoryPin(ctx context.Context) (OrgRepository, int64, bool) {
	r, scoped := orgRepository(ctx)
	id, pinned := ctx.Value(orgIDKey{}).(int64)
	return r, id, scoped && pinned
}

func pinnedOrgRow(ctx context.Context, raw json.RawMessage, org string, foreignOK bool) (OrgRepository, bool, error) {
	id, pinned := ctx.Value(orgIDKey{}).(int64)
	if !pinned {
		return orgWatchRow(raw, org)
	}
	f, e := orgObject(raw)
	if e != nil {
		return OrgRepository{}, false, e
	}
	owner, e := orgObject(f["owner"])
	if e != nil {
		return OrgRepository{}, false, e
	}
	var login, kind string
	var providerID int64
	if id <= 0 || json.Unmarshal(owner["id"], &providerID) != nil || providerID <= 0 || json.Unmarshal(owner["login"], &login) != nil || !orgLogin.MatchString(login) || json.Unmarshal(owner["type"], &kind) != nil {
		return OrgRepository{}, false, errOrgIdentity
	}
	if providerID == id && login == org && kind == "Organization" {
		return orgWatchRow(raw, org)
	}
	if !foreignOK || providerID == id || strings.EqualFold(login, org) || (kind != "Organization" && kind != "User") {
		return OrgRepository{}, false, errOrgIdentity
	}
	// A valid row for a different installation owner participates only in census
	// consistency checks. Never return it to consumers, even if public.
	var r OrgRepository
	if json.Unmarshal(f["id"], &r.ID) != nil || json.Unmarshal(f["node_id"], &r.NodeID) != nil || json.Unmarshal(f["full_name"], &r.FullName) != nil || !r.valid() || !strings.HasPrefix(r.FullName, login+"/") {
		return OrgRepository{}, false, errOrgIdentity
	}
	return r, false, nil
}

func IsOrgIdentityError(err error) bool {
	return errors.Is(err, errOrgIdentity) || errors.Is(err, errOrgConfirmation)
}
