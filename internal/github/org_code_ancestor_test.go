package github

import (
	"encoding/json"
	"strings"
	"testing"
)

func TestOrgCodeAncestorRequiresExactCommitTreeOwnerAndRelationship(t *testing.T) {
	r := OrgRepository{ID: 22, NodeID: "R22", FullName: "fixture/peer"}
	old := OrgCodeHead{Branch: "main", Commit: strings.Repeat("a", 40), Tree: strings.Repeat("b", 40)}
	fresh := OrgCodeHead{Branch: "main", Commit: strings.Repeat("c", 40), Tree: strings.Repeat("d", 40)}
	obj := func(oid, tree string) map[string]any {
		return map[string]any{"url": publicOrgOrigin + "/repos/" + r.FullName + "/commits/" + oid, "sha": oid, "commit": map[string]any{"tree": map[string]any{"sha": tree, "url": publicOrgOrigin + "/repos/" + r.FullName + "/git/trees/" + tree}}}
	}
	base := func() map[string]any {
		return map[string]any{"url": publicOrgOrigin + "/repos/" + r.FullName + "/compare/" + old.Commit + "..." + fresh.Commit, "base_commit": obj(old.Commit, old.Tree), "merge_base_commit": obj(old.Commit, old.Tree), "status": "ahead", "ahead_by": 1, "behind_by": 0, "total_commits": 1}
	}
	check := func(m map[string]any, yes bool, wantErr bool) {
		t.Helper()
		raw, _ := json.Marshal(m)
		ok, e := orgCodeComparison(r, old, fresh, raw)
		if ok != yes || (e != nil) != wantErr {
			t.Fatal("relationship", ok, e)
		}
	}
	check(base(), true, false)
	m := base()
	m["merge_base_commit"] = obj(fresh.Commit, fresh.Tree)
	check(m, false, true)
	m = base()
	m["base_commit"] = obj(old.Commit, fresh.Tree)
	check(m, false, true)
	m = base()
	m["url"] = publicOrgOrigin + "/repos/other/peer/compare/" + old.Commit + "..." + fresh.Commit
	check(m, false, true)
	m = base()
	m["status"] = "diverged"
	m["behind_by"] = 2
	m["merge_base_commit"] = obj(fresh.Commit, fresh.Tree)
	check(m, false, true)
	m["merge_base_commit"] = obj(strings.Repeat("e", 40), strings.Repeat("f", 40))
	check(m, false, false)
}
