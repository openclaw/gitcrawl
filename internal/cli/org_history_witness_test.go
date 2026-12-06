package cli

import (
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"path/filepath"
	"strings"
	"testing"
	"time"

	gh "github.com/openclaw/gitcrawl/internal/github"
	"github.com/openclaw/gitcrawl/internal/store"
)

type witnessFixture struct{ *sliceFixture }

func (f witnessFixture) RoundTrip(req *http.Request) (*http.Response, error) {
	resp, e := f.sliceFixture.RoundTrip(req)
	if e != nil || req.URL.Path != "/repos/example/project" {
		return resp, e
	}
	defer resp.Body.Close()
	var repo map[string]any
	if e = json.NewDecoder(resp.Body).Decode(&repo); e != nil {
		return nil, e
	}
	repo["owner"].(map[string]any)["id"] = 42
	b, e := json.Marshal(repo)
	resp.Body = io.NopCloser(bytes.NewReader(b))
	return resp, e
}
func TestOrgHistoryFullPayloadWitness(t *testing.T) {
	ctx := gh.WithOrgID(t.Context(), 42)
	st := sliceArchive(t, filepath.Join(t.TempDir(), "fixture.db"))
	defer st.Close()
	if _, e := st.EnableRecordEfficiency(ctx, sliceOld); e != nil {
		t.Fatal(e)
	}
	f := witnessFixture{&sliceFixture{t: t}}
	c := gh.New(gh.Options{TokenProvider: func(context.Context) (string, error) { return "ghs_fixture", nil }, HTTPClient: &http.Client{Transport: f}})
	app := New()
	step := func(t0 time.Time) {
		t.Helper()
		if e := app.orgSliceAt(ctx, st, c, sliceRepo, t0); e != nil {
			t.Fatal(e)
		}
	}
	now := time.Now().UTC()
	for i := 0; i < 12 && sliceCount(t, st, "select count(*) from analytics_coverage where complete=1") == 0; i++ {
		step(now)
	}
	load := func(kind string, n int) store.OrgHistoryWitness {
		t.Helper()
		raw, e := st.AnalyticsState(ctx, fmt.Sprintf("org_history_payload_witness_v1:%d:%s:%d", sliceRepo.ID, kind, n))
		if e != nil {
			t.Fatal(e)
		}
		var w store.OrgHistoryWitness
		if e = json.Unmarshal([]byte(raw), &w); e != nil {
			t.Fatal(kind, n, e)
		}
		return w
	}
	initial := load("issue", 1)
	pull := load("pull_request", 8)
	for _, w := range []store.OrgHistoryWitness{initial, pull} {
		if w.Generation == "" || len(w.PayloadSHA256) != 64 || w.LocalThreadID < 1 || w.RepositoryID != sliceRepo.ID || w.RepositoryNode != sliceRepo.NodeID || w.FetchBegan > w.AppliedAt || w.Created != sliceOld {
			t.Fatalf("invalid bound witness: %+v", w)
		}
	}
	if sliceCount(t, st, "select count(*) from analytics_collection_state where name glob 'org_history_payload_witness_v1:*'") != 7 {
		t.Fatal("full initial witnesses missing")
	}
	f.updated = true
	f.editAt = now.Add(time.Minute)
	for range 3 {
		step(now.Add(time.Minute))
	}
	changed := load("issue", 1)
	if changed.PayloadSHA256 == initial.PayloadSHA256 || changed.LocalThreadID != initial.LocalThreadID || load("pull_request", 8) != pull {
		t.Fatal("edited payload or unchanged peer witness incorrect")
	}
	wrongID := changed
	wrongID.LocalThreadID++
	if id, e := st.OrgWitnessThreadID(ctx, wrongID); id != 0 || e != nil {
		t.Fatal("another local row accepted", id, e)
	}
	wrong := changed
	wrong.Node = "I_replaced"
	if id, e := st.OrgWitnessThreadID(ctx, wrong); id != 0 || e != nil {
		t.Fatal("replacement accepted", id, e)
	}
	if _, e := st.DB().Exec("delete from threads where id=?", changed.LocalThreadID); e != nil {
		t.Fatal(e)
	}
	if id, e := st.OrgWitnessThreadID(ctx, changed); id != 0 || e != nil {
		t.Fatal("purged witness accepted", id, e)
	}
}
func TestOrgHistoryWitnessHashIncludesChildren(t *testing.T) {
	item := gh.HistoryItem{Thread: map[string]any{"node_id": "I_1", "created_at": sliceOld}, Comments: []map[string]any{{"body": "before"}}}
	w := orgPayloadWitnesses{}
	snapshot := func() string {
		t.Helper()
		if err := w.record(sliceRepo, 0, []int{1}, gh.HistoryBatch{Items: []gh.HistoryItem{item}}, time.Now(), time.Now()); err != nil {
			t.Fatal(err)
		}
		return w.members[1].PayloadSHA256
	}
	a := snapshot()
	if snapshot() != a {
		t.Fatal("unchanged source hash changed")
	}
	item.Comments[0]["body"] = "after"
	if snapshot() == a {
		t.Fatal("child edit retained prior fingerprint")
	}
	raw, _ := json.Marshal(w.members[1])
	if strings.Contains(string(raw), "before") || strings.Contains(string(raw), "after") {
		t.Fatal("witness retained corpus text")
	}
}

func TestOrgWitnessOptionalMetadataDoesNotBlockAcquisition(t *testing.T) {
	now := time.Now()
	valid := gh.HistoryItem{Thread: map[string]any{"node_id": "I_1", "created_at": sliceOld}}
	missing := gh.HistoryItem{Thread: map[string]any{"node_id": "I_2"}}
	for _, x := range []struct {
		end   time.Time
		count int
	}{{now.Add(time.Second), 1}, {now.Add(-time.Second), 0}} {
		w := orgPayloadWitnesses{}
		if e := w.record(sliceRepo, 0, []int{1, 2}, gh.HistoryBatch{Items: []gh.HistoryItem{valid, missing}}, now, x.end); e != nil || len(w.members) != x.count {
			t.Fatal(e, w.members)
		}
	}
}
