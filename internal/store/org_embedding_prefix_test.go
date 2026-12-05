package store

import (
	"context"
	"fmt"
	"strings"
	"testing"
	"time"
)

func TestV4InputProofResumesWithoutArtificialRowsOrBytes(t *testing.T) {
	ctx, stop := context.WithTimeout(t.Context(), 18*time.Second)
	defer stop()
	s := openTestStore(t, ctx)
	defer s.Close()
	if _, e := s.EnableRecordEfficiency(ctx, time.Now().UTC().Format(time.RFC3339Nano)); e != nil {
		t.Fatal(e)
	}
	if _, e := s.EnableChangeContract(ctx, ChangeContractEnableOptions{Version: 4}); e != nil {
		t.Fatal(e)
	}
	rid, _ := inboxTestGrant(t, func() *Store { return s })
	p := InboxPolicy{OrgID: "7", RepoID: rid, ProviderID: "22", NodeID: "R22", Repository: "fixture/peer", Basis: "title_original", Model: "fixture", Dimensions: 2}
	auth := func(context.Context, *Store, InboxPolicy) error { return nil }
	if e := s.EnrollEmbeddingInbox(ctx, p, auth); e != nil {
		t.Fatal(e)
	}
	if e := s.EnableOrgCodePaging(ctx); e != nil {
		t.Fatal(e)
	}
	if e := s.EnableOrgInputProof(ctx); e != nil {
		t.Fatal(e)
	}
	en, e := s.inboxLoad(ctx, rid)
	if e != nil {
		t.Fatal(e)
	}
	th := Thread{RepoID: rid, Number: 4, GitHubID: "4", Title: "fixture", Body: "first", Kind: "issue", State: "open", LabelsJSON: "[]", AssigneesJSON: "[]", RawJSON: `{"node_id":"Parent4"}`}
	th.ID, e = s.UpsertThread(ctx, th)
	if e != nil {
		t.Fatal(e)
	}
	var comments []Comment
	for i := 0; i < 140; i++ {
		b := fmt.Sprintf("source%d", i)
		c := Comment{ThreadID: th.ID, GitHubID: fmt.Sprint(100 + i), CommentType: "issue_comment", AuthorLogin: "dev", Body: b, CreatedAtGitHub: "2026-07-12T00:00:00Z", RawJSON: fmt.Sprintf(`{"node_id":"Comment%d","created_at":"2026-07-12T00:00:00Z"}`, i)}
		c.ID, e = s.UpsertComment(ctx, c)
		if e != nil {
			t.Fatal(e)
		}
		comments = append(comments, c)
	}
	doc := BuildNativeDocument(th, comments, nil, nil)
	if _, e = s.UpsertDocument(ctx, doc); e != nil {
		t.Fatal(e)
	}
	job := InboxJob{RepoID: rid, ThreadID: th.ID, Number: 4, Kind: "issue", ProviderThreadID: "4", Version: "v-one"}
	step := func() (EmbeddingTask, string) {
		t.Helper()
		var task EmbeddingTask
		var status string
		if e := s.WithTx(ctx, func(tx *Store) error { var e error; task, status, e = tx.sourceProofInput(ctx, en, job); return e }); e != nil {
			t.Fatal(e)
		}
		return task, status
	}
	_, status := step()
	if status != "preparing" {
		t.Fatal("first page", status)
	}
	if _, e = s.DB().Exec("insert into thread_exclusions values('other/removed',66,'issue',6,'6','now','owner_requested','fixture');insert into thread_excluded_nodes values('Comment5','other/removed',66)"); e != nil {
		t.Fatal(e)
	}
	_, status = step()
	if status != "waiting" {
		t.Fatal("old-page exclusion not honored", status)
	}
	if _, e = s.DB().Exec("delete from thread_excluded_nodes where node_id='Comment5'"); e != nil {
		t.Fatal(e)
	}
	var task EmbeddingTask
	for i := 0; i < 12; i++ {
		task, status = step()
		if status != "preparing" {
			break
		}
	}
	want, _, _ := embeddingTextForBasisWithMeta(p.Basis, th.Title, th.Body, doc.RawText, doc.DedupeText, "")
	if status != "ready" || task.Text != want || task.ContentHash != embeddingContentHash(p.Basis, p.Model, want) {
		t.Fatal("paged proof failed", status, len(task.Text), len(want))
	}
	th.Body = strings.Repeat("a🌊b \t", 13000)
	th.ID, e = s.UpsertThread(ctx, th)
	if e != nil {
		t.Fatal(e)
	}
	doc = BuildNativeDocument(th, comments, nil, nil)
	if _, e = s.UpsertDocument(ctx, doc); e != nil {
		t.Fatal(e)
	}
	job.Version = "v-two"
	for _, basis := range []string{"title_original", "dedupe_text"} {
		en.Policy.Basis = basis
		task, status = step()
		want, _, _ := embeddingTextForBasisWithMeta(basis, th.Title, th.Body, doc.RawText, doc.DedupeText, "")
		if status != "ready" || task.Text != want || len(task.Text) > MaxEmbeddingTextBytes {
			t.Fatal("large source canonical prefix differs", basis, status, len(task.Text), len(want))
		}
	}
}
func TestV4EnableFilePagingAfterInputProof(t *testing.T) {
	ctx := t.Context()
	s := openTestStore(t, ctx)
	defer s.Close()
	if _, err := s.EnableRecordEfficiency(ctx, time.Now().UTC().Format(time.RFC3339Nano)); err != nil {
		t.Fatal(err)
	}
	if _, err := s.EnableChangeContract(ctx, ChangeContractEnableOptions{Version: 4}); err != nil {
		t.Fatal(err)
	}
	rid, _ := inboxTestGrant(t, func() *Store { return s })
	p := InboxPolicy{OrgID: "7", RepoID: rid, ProviderID: "22", NodeID: "R22", Repository: "fixture/peer", Basis: "title_original", Model: "fixture", Dimensions: 2}
	if err := s.EnrollEmbeddingInbox(ctx, p, func(context.Context, *Store, InboxPolicy) error { return nil }); err != nil {
		t.Fatal(err)
	}
	if err := s.EnableOrgInputProof(ctx); err != nil {
		t.Fatal(err)
	}
	if err := s.EnableOrgCodePaging(ctx); err != nil {
		t.Fatal(err)
	}
	if err := s.EnableOrgInputProof(ctx); err != nil {
		t.Fatal(err)
	}
}

func TestV4LargeLabelProofUsesBoundedDatabasePieces(t *testing.T) {
	ctx := t.Context()
	s := openTestStore(t, ctx)
	defer s.Close()
	rid, _ := inboxTestGrant(t, func() *Store { return s })
	val := strings.Repeat("test", 3100)
	for i, raw := range []string{strings.Repeat("x", 12000), fmt.Sprintf(`%q`, val)} {
		th := Thread{RepoID: rid, Number: 100 + i, GitHubID: fmt.Sprint(100 + i), Kind: "issue", State: "open", Title: "t", LabelsJSON: raw, AssigneesJSON: "[]"}
		id, err := s.UpsertThread(ctx, th)
		if err != nil {
			t.Fatal(err)
		}
		st := sourceInputProof{Phase: 2}
		m := sourcePrefixMatch{state: &st, basis: "title_original"}
		if err = s.emitProofLabelStep(ctx, &m, id); err != nil || m.bad || st.Phase != 3 {
			t.Fatal("invalid labels", st.Phase, err)
		}
	}
	for idx, labels := range []string{fmt.Sprintf(`[%q,%q]`, "first", val), fmt.Sprintf(`[{"name":"first"},{"name":%q}]`, val)} {
		th := Thread{RepoID: rid, Number: idx + 17, GitHubID: fmt.Sprint(idx + 17), Kind: "issue", State: "open", Title: "t", LabelsJSON: labels, AssigneesJSON: "[]"}
		id, e := s.UpsertThread(ctx, th)
		if e != nil {
			t.Fatal(e)
		}
		for _, basis := range []string{"title_original", "dedupe_text"} {
			src := "Labels: first, " + val
			if basis == "dedupe_text" {
				src = "first " + val
			}
			target := capStringByRunesAndBytes(src, MaxEmbeddingTextRunes, MaxEmbeddingTextBytes)
			state := sourceInputProof{Phase: 2}
			m := sourcePrefixMatch{state: &state, target: target, basis: basis}
			for i := 0; i < 5 && !m.complete() && !m.bad; i++ {
				if e = s.emitProofLabelStep(ctx, &m, id); e != nil {
					t.Fatal(e)
				}
			}
			if m.bad || !m.complete() {
				t.Fatal(basis, idx, state, m.bad)
			}
		}
	}
}
func TestNativePrefixProjectionTrimAndUTF8(t *testing.T) {
	for _, basis := range []string{"title_original", "dedupe_text"} {
		for _, s := range []string{"  value  ", "\u00a0x\u00a0 y   z \u202f", strings.Repeat("x", 6998) + "🌊 tail", strings.Repeat("w", 6000) + "  x", "n\x00  Foo\tEnd"} {
			normalized := strings.TrimSpace(s)
			if basis == "dedupe_text" {
				normalized = normalizeDedupe(s)
			}
			target := capStringByRunesAndBytes(normalized, MaxEmbeddingTextRunes, MaxEmbeddingTextBytes)
			p := sourceInputProof{}
			m := sourcePrefixMatch{&p, target, basis, false}
			for _, r := range s {
				m.emit(string(r))
			}
			if !m.validEnd() {
				t.Fatal(basis, len(target), p.Bytes, p.LastNonSpace)
			}
		}
	}
}
