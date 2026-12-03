package github

import (
	"strings"
	"testing"
)

func TestPinnedOrgOwnerDoesNotProjectForeignInstallation(t *testing.T) {
	ctx := WithOrgID(t.Context(), 123)
	row := strings.Replace(orgRow, `"type":"Organization"`, `"type":"Organization","id":123`, 1)
	if got, public, e := pinnedOrgRow(ctx, []byte(row), "Example", true); e != nil || !public || got != orgExpected {
		t.Fatal("lost genuine grant", e)
	}
	foreign := strings.NewReplacer(`"id":123`, `"id":345`, `Example`, `Foreign`, `"Organization"`, `"User"`).Replace(row)
	if _, pub, e := pinnedOrgRow(ctx, []byte(foreign), "Example", true); e != nil || pub {
		t.Fatal("foreign owner scope leaked or blocked complete installation census", e)
	}
	if _, _, e := pinnedOrgRow(ctx, []byte(foreign), "Example", false); e == nil {
		t.Fatal("foreign direct confirmation accepted")
	}
	for _, bad := range []string{strings.Replace(row, `"id":123`, `"id":124`, 1), strings.ReplaceAll(row, "Example", "example"), orgRow} {
		if _, _, e := pinnedOrgRow(ctx, []byte(bad), "Example", true); e == nil {
			t.Fatal("unbound owner accepted")
		}
	}
}
func TestCatalogVetoesEarlierPositiveAndHonorsPrivateNegative(t *testing.T) {
	a := OrgRepository{1, "R1", "org/a"}
	b := OrgRepository{2, "R2", "org/b"}
	c := OrgRepository{3, "R3", "org/c"}
	d := OrgRepository{4, "R4", "org/d"}
	veto := orgDenySet{}
	veto.add(b)
	rows, m := confirmedOrgCandidates([]OrgRepository{a, c}, []OrgRepository{b, c, d}, veto)
	if len(rows) != 2 || rows[0] != c || rows[1] != d || !m[c.ID] || m[d.ID] {
		t.Fatal("negative public evidence lost", rows, m)
	}
	recycled := a
	recycled.NodeID = "Rx"
	rows, _ = confirmedOrgCandidates([]OrgRepository{a}, []OrgRepository{recycled}, veto)
	if len(rows) != 0 {
		t.Fatal("recycled identity accepted")
	}
}
