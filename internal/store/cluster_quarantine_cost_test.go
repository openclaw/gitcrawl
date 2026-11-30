package store

import (
	"context"
	"database/sql"
	"fmt"
	"testing"
)

// Match the six original proof projections, including unselected groups, a
// second repository, duplicate/missing IDs, blobs, NULLs, and multiple batches.
func quarantineCostFixture(t testing.TB, groups, events int) (*Store, []int64) {
	t.Helper()
	db, err := sql.Open("sqlite", ":memory:")
	if err != nil {
		t.Fatal(err)
	}
	db.SetMaxOpenConns(1)
	t.Cleanup(func() { db.Close() })
	_, err = db.Exec(`CREATE TABLE cluster_groups(id INTEGER PRIMARY KEY,repo_id INTEGER NOT NULL,status TEXT);CREATE INDEX cg_repo_status ON cluster_groups(repo_id,status);
 CREATE TABLE cluster_memberships(cluster_id INTEGER,thread_id INTEGER,state TEXT);
 CREATE TABLE cluster_overrides(cluster_id INTEGER,id INTEGER,payload BLOB);
 CREATE TABLE cluster_closures(cluster_id INTEGER,reason TEXT);
 CREATE TABLE cluster_aliases(cluster_id INTEGER,alias_slug TEXT);
 CREATE TABLE cluster_events(id INTEGER PRIMARY KEY,cluster_id INTEGER,created_at TEXT,payload_json TEXT);
 CREATE INDEX ce_cluster_created ON cluster_events(cluster_id,created_at);`)
	if err != nil {
		t.Fatal(err)
	}
	_, err = db.Exec(`WITH RECURSIVE n(i) AS (VALUES(1) UNION ALL SELECT i+1 FROM n WHERE i<?) INSERT INTO cluster_groups SELECT i,1+(i%7=0),'active' FROM n`, groups)
	if err != nil {
		t.Fatal(err)
	}
	_, err = db.Exec(`WITH RECURSIVE n(i) AS (VALUES(1) UNION ALL SELECT i+1 FROM n WHERE i<?) INSERT INTO cluster_events SELECT i,1+27*(i%?),printf('%08d',i%37),'<&synthetic>' FROM n`, events, groups/27)
	if err != nil {
		t.Fatal(err)
	}
	_, err = db.Exec(`INSERT INTO cluster_memberships VALUES (1,3,'removed'),(28,1,'active'); INSERT INTO cluster_overrides VALUES(1,2,X'001fff'),(28,3,NULL); INSERT INTO cluster_closures VALUES (1,NULL); INSERT INTO cluster_aliases VALUES(1,'<&alias');`)
	if err != nil {
		t.Fatal(err)
	}
	ids := []int64{}
	for i := 1; i <= groups; i += 27 {
		ids = append(ids, int64(i))
	}
	ids = append(ids, 1, int64(groups+2))
	return &Store{db: db}, ids
}

func TestQuarantineDigestChunkAndRepositoryParity(t *testing.T) {
	s, ids := quarantineCostFixture(t, 8500, 2500)
	hash, err := s.ClusterQuarantineRowHash(context.Background(), 1, ids)
	if err != nil {
		t.Fatal(err)
	}
	const expected = "54a751b23c2de68cab1c8230f3e6a967a3cf3fc3d98edabd694265400500c298"
	if hash != expected {
		t.Fatalf("legacy proof digest: got %s want %s", hash, expected)
	}
	if _, err = s.db.Exec(`UPDATE cluster_events SET payload_json='changed' WHERE cluster_id=1`); err != nil {
		t.Fatal(err)
	}
	h, err := s.ClusterQuarantineRowHash(context.Background(), 1, ids)
	if err != nil || h == hash {
		t.Fatal("selected evidence mutation not detected", err)
	}
}

func BenchmarkQuarantineHistoryProof(b *testing.B) {
	s, ids := quarantineCostFixture(b, 28000, 150000)
	b.ReportAllocs()
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		if _, e := s.ClusterQuarantineRowHash(context.Background(), 1, ids); e != nil {
			b.Fatal(fmt.Errorf("proof: %w", e))
		}
	}
}
