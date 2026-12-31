package store

import (
	"context"
	"database/sql"
	"errors"
	"fmt"
	"github.com/openclaw/gitcrawl/internal/orgcode"
	"testing"
	"time"
)

func pageTestSource(rows []orgcode.Member) OrgCodeReadPage {
	return func(ctx context.Context, after string, n int, add func(orgcode.Member) error) error {
		for _, v := range rows {
			if v.Path <= after {
				continue
			}
			if n == 0 {
				break
			}
			if e := add(v); e != nil {
				return e
			}
			n--
		}
		return ctx.Err()
	}
}
func TestOrgCodePagesAtomicPromotionAndIntegrity(t *testing.T) {
	s, p, _ := codeTestSetup(t)
	ctx := t.Context()
	if _, e := s.EnableRecordEfficiency(ctx, time.Now().UTC().Format(time.RFC3339Nano)); e != nil {
		t.Fatal(e)
	}
	if _, e := s.EnableChangeContract(ctx, ChangeContractEnableOptions{Version: 4}); e != nil {
		t.Fatal(e)
	}
	if e := s.EnableOrgCodePaging(ctx); e != nil {
		t.Fatal(e)
	}
	var members []orgcode.Member
	for n := 0; n < orgCodePageRows+5; n++ {
		members = append(members, codeTestMember(fmt.Sprintf("source/%04d.go", n), fmt.Sprintf("member number %d", n)))
	}
	p = codeTestSeal(p, members...)
	read := pageTestSource(members)
	first, e := s.StageOrgCodePage(ctx, p, read)
	if e != nil || first.Ready || first.Files != orgCodePageRows {
		t.Fatal("first page", first, e)
	}
	if _, e = s.LatestCodeSnapshot(ctx, p.LocalRepoID); !errors.Is(e, sql.ErrNoRows) {
		t.Fatal("partial snapshot visible", e)
	}
	if hits, e := s.SearchCodeDocuments(ctx, p.LocalRepoID, "member", 1); e != nil || len(hits) != 0 {
		t.Fatal("partial content visible", hits, e)
	}
	for _, q := range []string{"update code_documents set text_content='forged'", "delete from code_documents", "update code_documents set repo_id=repo_id+40", "delete from code_snapshots", "update analytics_collection_state set value='{}' where name glob 'org_code_page_v1:*'"} {
		if _, e = s.DB().Exec(q); e == nil {
			t.Fatal("unfenced stage mutation permitted", q)
		}
	}
	if _, e = s.ReplaceCodeSnapshot(ctx, CodeSnapshot{RepoID: p.LocalRepoID, GitSHA: "other"}, nil); e == nil {
		t.Fatal("foreign writer replaced active stage")
	}
	if _, e = s.PromoteOrgCodePage(ctx, p); e == nil {
		t.Fatal("partial page promoted")
	}
	last, e := s.StageOrgCodePage(ctx, p, read)
	if e != nil || !last.Ready || last.Files != len(members) {
		t.Fatal("final page", last, e)
	}
	accepted, e := s.PromoteOrgCodePage(ctx, p)
	if e != nil {
		t.Fatal(e)
	}
	codeTestPersisted(t, s, accepted)
	if _, e = s.DB().Exec("update code_documents set byte_size=byte_size+1"); e == nil {
		t.Fatal("sealed member mutable")
	}
	raw, e := s.StageOrgCodePage(ctx, p, read)
	if e != nil || !raw.Published {
		t.Fatal("idempotent replay", raw, e)
	}
	p2 := codeTestNext(p)
	one := []orgcode.Member{codeTestMember("changed.go", "second generation")}
	p2 = codeTestSeal(p2, one...)
	x, e := s.StageOrgCodePage(ctx, p2, pageTestSource(one))
	if e != nil || !x.Ready {
		t.Fatal(x, e)
	}
	old, e := s.LatestCodeSnapshot(ctx, p.LocalRepoID)
	if e != nil || old.ID != accepted.SnapshotID {
		t.Fatal("prior version lost before switch", e)
	}
	p2.SourceTime = p.SourceTime
	if _, e = s.PromoteOrgCodePage(ctx, p2); e == nil {
		t.Fatal("equal-clock different head promoted")
	}
	p2.SourceTime = p.SourceTime.Add(time.Second)
	next, e := s.PromoteOrgCodePage(ctx, p2)
	if e != nil {
		t.Fatal(e)
	}
	codeTestPersisted(t, s, next)
	if _, e = s.DB().Exec("update analytics_collection_state set value='{}' where name glob 'org_code_paged_seal_v1:*'"); e == nil {
		t.Fatal("unguarded seal rewrite")
	}
	manifestKey := OrgCodeManifestPrefix + p.Manifest.Head.RepoID
	manifest, e := s.AnalyticsState(ctx, manifestKey)
	if e != nil {
		t.Fatal(e)
	}
	if e = s.SetAnalyticsState(ctx, manifestKey, fmt.Sprintf(`{"snapshot_id":%d}`, accepted.SnapshotID)); e != nil {
		t.Fatal(e)
	}
	if _, e = s.PruneRetiredCodePage(ctx, p.LocalRepoID); e == nil {
		t.Fatal("retirement removed an accepted pointer")
	}
	if e = s.SetAnalyticsState(ctx, manifestKey, manifest); e != nil {
		t.Fatal(e)
	}
	stageKey := orgCodePageKey + p.Manifest.Head.RepoID
	if e = s.withOrgCodePageTx(ctx, p.LocalRepoID, func(tx *Store, _ int64) error {
		return tx.SetAnalyticsState(ctx, stageKey, fmt.Sprintf(`{"RepoID":%d,"Snapshot":%d}`, p.LocalRepoID, accepted.SnapshotID))
	}); e != nil {
		t.Fatal(e)
	}
	if _, e = s.PruneRetiredCodePage(ctx, p.LocalRepoID); e == nil {
		t.Fatal("retirement removed an in-progress pointer")
	}
	if e = s.withOrgCodePageTx(ctx, p.LocalRepoID, func(tx *Store, _ int64) error {
		_, err := tx.q().ExecContext(ctx, "delete from analytics_collection_state where name=?", stageKey)
		return err
	}); e != nil {
		t.Fatal(e)
	}
	if e = s.PauseOrgCodePaging(ctx); e != nil {
		t.Fatal(e)
	}
	if _, e = s.PruneRetiredCodePage(ctx, p.LocalRepoID); e == nil {
		t.Fatal("retirement ignored the transactional paging pause")
	}
	var retained int
	if e = s.DB().QueryRow("select count(*) from code_documents where snapshot_id=?", accepted.SnapshotID).Scan(&retained); e != nil || retained != len(members) {
		t.Fatal("paused retirement changed the predecessor", retained, e)
	}
	if e = s.EnableOrgCodePaging(ctx); e != nil {
		t.Fatal(e)
	}
	for n := 0; n < 6; n++ {
		done, e := s.PruneRetiredCodePage(ctx, p.LocalRepoID)
		if e != nil {
			t.Fatal(e)
		}
		if done {
			break
		}
	}
	var leftovers int
	if e = s.DB().QueryRow("select count(*) from code_snapshots where source_root=?", OrgCodeRetiredRoot).Scan(&leftovers); e != nil || leftovers != 0 {
		t.Fatal("retirement did not converge", leftovers, e)
	}
}

func pagerTestArm(t *testing.T, s *Store) {
	t.Helper()
	ctx := t.Context()
	if _, e := s.EnableRecordEfficiency(ctx, time.Now().UTC().Format(time.RFC3339Nano)); e != nil {
		t.Fatal(e)
	}
	if _, e := s.EnableChangeContract(ctx, ChangeContractEnableOptions{Version: 4}); e != nil {
		t.Fatal(e)
	}
	if e := s.EnableOrgCodePaging(ctx); e != nil {
		t.Fatal(e)
	}
}

func TestOrgCodePagesWithdrawPauseRebuildAndUnborn(t *testing.T) {
	s, p, grant := codeTestSetup(t)
	ctx := t.Context()
	if e := s.PauseOrgCodePaging(ctx); e != nil {
		t.Fatal(e)
	}
	if mode, e := s.AnalyticsState(ctx, OrgCodePagingMode); e != nil || mode != "" {
		t.Fatal("initial pause created mode", mode, e)
	}
	pagerTestArm(t, s)
	members := []orgcode.Member{codeTestMember("fresh.go", "authentic")}
	p = codeTestSeal(p, members...)
	// Withdraw after immutable cache reading but before the sole archive commit.
	during := func(c context.Context, after string, n int, add func(orgcode.Member) error) error {
		if err := pageTestSource(members)(c, after, n, add); err != nil {
			return err
		}
		return s.SetAnalyticsState(ctx, "org_watch_public_v1:org", "{}")
	}
	if _, e := s.StageOrgCodePage(ctx, p, during); e == nil {
		t.Fatal("withdrawn page published")
	}
	if err := s.SetAnalyticsState(ctx, "org_watch_public_v1:org", grant); err != nil {
		t.Fatal(err)
	}
	read := pageTestSource(members)
	x, e := s.StageOrgCodePage(ctx, p, read)
	if e != nil || !x.Ready {
		t.Fatal(x, e)
	}
	if e = s.PauseOrgCodePaging(ctx); e != nil {
		t.Fatal(e)
	}
	if _, e = s.PromoteOrgCodePage(ctx, p); e == nil {
		t.Fatal("paused publisher promoted")
	}
	if e = s.EnableOrgCodePaging(ctx); e != nil {
		t.Fatal(e)
	}
	one, e := s.PromoteOrgCodePage(ctx, p)
	if e != nil {
		t.Fatal(e)
	}
	var guardSQL string
	name := orgCodeGuardPrefix + "code_documents_update"
	if e = s.DB().QueryRow("select sql from sqlite_schema where name=?", name).Scan(&guardSQL); e != nil {
		t.Fatal(e)
	}
	if _, e = s.DB().Exec("drop trigger " + name); e != nil {
		t.Fatal(e)
	}
	if _, e = s.DB().Exec("update code_documents set text_content='different' where snapshot_id=?", one.SnapshotID); e != nil {
		t.Fatal(e)
	}
	if _, e = s.DB().Exec(guardSQL); e != nil {
		t.Fatal(e)
	}
	if _, e = s.LatestCodeSnapshot(ctx, p.LocalRepoID); !errors.Is(e, ErrOrgCodeFileSealStale) {
		t.Fatal("stale latest accepted", e)
	}
	if found, e := s.SearchCodeDocuments(ctx, p.LocalRepoID, "different", 1); !errors.Is(e, ErrOrgCodeFileSealStale) || len(found) != 0 {
		t.Fatal("stale content served", e)
	}
	x, e = s.StageOrgCodePage(ctx, p, read)
	if e != nil || !x.Ready || x.Published {
		t.Fatal("same head was not rebuilt", x, e)
	}
	two, e := s.PromoteOrgCodePage(ctx, p)
	if e != nil || two.SnapshotID == one.SnapshotID {
		t.Fatal("requalification failed", e)
	}
	found, e := s.SearchCodeDocuments(ctx, p.LocalRepoID, "authentic", 1)
	if e != nil || len(found) != 1 {
		t.Fatal("clean source content not restored", len(found), e)
	}
	if _, e = s.DB().Exec("create table unrelated_source_test(x)"); e != nil {
		t.Fatal(e)
	}
	x, e = s.StageOrgCodePage(ctx, p, read)
	if e != nil || !x.Ready || x.Published {
		t.Fatal("unrelated DDL accepted without verification", x, e)
	}
	three, e := s.PromoteOrgCodePage(ctx, p)
	if e != nil || three.SnapshotID == two.SnapshotID {
		t.Fatal("could not requalify benign DDL", e)
	}

	if _, e = s.EnableChangeContract(ctx, ChangeContractEnableOptions{Version: 3}); e == nil {
		t.Fatal("paging survived an incompatible journal downgrade")
	}
	if _, e = s.DisableChangeContract(ctx); e == nil {
		t.Fatal("journal disabled on a paged source")
	}
	gate := orgCodeGuardPrefix + "state_delete"
	if e = s.DB().QueryRow("select sql from sqlite_schema where name=?", gate).Scan(&guardSQL); e != nil {
		t.Fatal(e)
	}
	if _, e = s.DB().Exec("drop trigger " + gate); e != nil {
		t.Fatal(e)
	}
	if _, e = s.DB().Exec("delete from analytics_collection_state where name=?", fmt.Sprintf("%s%d", orgCodeSealPrefix, three.SnapshotID)); e != nil {
		t.Fatal(e)
	}
	if _, e = s.DB().Exec(guardSQL); e != nil {
		t.Fatal(e)
	}
	if _, e = s.LatestCodeSnapshot(ctx, p.LocalRepoID); !errors.Is(e, ErrOrgCodeFileSealStale) {
		t.Fatal("missing paged seal read as legacy", e)
	}
	x, e = s.StageOrgCodePage(ctx, p, read)
	if e != nil || !x.Ready || x.Published {
		t.Fatal("missing seal not rebuilt", x, e)
	}
	if _, e = s.PromoteOrgCodePage(ctx, p); e != nil {
		t.Fatal(e)
	}
	before := p.SourceTime
	if e = s.PublishOrgCodeUnborn(ctx, p.OrgLogin, p.OrgID, p.LocalRepoID, p.Manifest.Head.RepoID, p.Manifest.Head.NodeID, p.Manifest.Head.FullName, before.Add(time.Second)); e != nil {
		t.Fatal(e)
	}
	if _, e = s.LatestCodeSnapshot(ctx, p.LocalRepoID); !errors.Is(e, sql.ErrNoRows) {
		t.Fatal("retired-only repo visible", e)
	}
	for n := 0; n < 10; n++ {
		done, err := s.PruneRetiredCodePage(ctx, p.LocalRepoID)
		if err != nil {
			t.Fatal(err)
		}
		if done {
			break
		}
	}
	var leftovers int
	if e = s.DB().QueryRow("select count(*) from code_snapshots where repo_id=?", p.LocalRepoID).Scan(&leftovers); e != nil || leftovers != 0 {
		t.Fatal("retirement leaked", leftovers, e)
	}
	if _, e = s.DB().Exec("drop trigger change_contract_code_documents_insert"); e != nil {
		t.Fatal(e)
	}
	if _, e = s.StageOrgCodePage(ctx, p, read); e == nil {
		t.Fatal("missing v4 journal hook admitted stage")
	}
	if e = s.EnableOrgCodePaging(ctx); e == nil {
		t.Fatal("missing v4 journal hook admitted activation")
	}
}

func TestOrgCodePagesMoveEnrolledCookieOnSameConnection(t *testing.T) {
	ctx, cancel := context.WithTimeout(t.Context(), 4*time.Second)
	defer cancel()
	s := openTestStore(t, ctx)
	defer s.Close()
	if _, e := s.EnableRecordEfficiency(ctx, time.Now().UTC().Format(time.RFC3339Nano)); e != nil {
		t.Fatal(e)
	}
	if _, e := s.EnableChangeContract(ctx, ChangeContractEnableOptions{Version: 4}); e != nil {
		t.Fatal(e)
	}
	id, _ := inboxTestGrant(t, func() *Store { return s })
	p := InboxPolicy{OrgID: "7", RepoID: id, ProviderID: "22", NodeID: "R22", Repository: "fixture/peer", Basis: "title_original", Model: "fixture", Dimensions: 2}
	auth := func(context.Context, *Store, InboxPolicy) error { return nil }
	if e := s.EnrollEmbeddingInbox(ctx, p, auth); e != nil {
		t.Fatal(e)
	}
	before, e := s.inboxLoad(ctx, id)
	if e != nil {
		t.Fatal(e)
	}
	if e = s.EnableOrgCodePaging(ctx); e != nil {
		t.Fatal(e)
	}
	after, e := s.inboxLoad(ctx, id)
	if e != nil {
		t.Fatal(e)
	}
	if after.Cookie != before.Cookie+int64(len(orgCodeGuards())) {
		t.Fatal("unexpected schema step", before.Cookie, after.Cookie)
	}
	after.Cookie = before.Cookie
	if after != before {
		t.Fatal("schema step changed enrolled cursor or grant")
	}
}
