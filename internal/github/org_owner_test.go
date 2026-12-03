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
