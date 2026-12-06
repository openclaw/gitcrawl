package cli

import (
	"crypto/sha256"
	"encoding/json"
	"fmt"
	"github.com/openclaw/gitcrawl/internal/store"
	"reflect"
	"testing"
)

func TestEnrolledClusterConvergesExactScoresAfterChangedAddedAndRemovedInputs(t *testing.T) {
	opts := clusterBuildOptions{Threshold: .77, MinSize: 1, MaxClusterSize: 12, Fanout: 4, CrossKindThreshold: .9}
	threads := map[int64]store.Thread{}
	values := []store.ThreadVector{}
	packed := map[int64]string{}
	for i := int64(1); i <= 340; i++ {
		threads[i] = store.Thread{ID: i, RepoID: 1, Number: int(i), Kind: "issue", Title: fmt.Sprintf("same topic %d", i%5)}
		v := []float64{float64(i % 17), float64(i % 5), 1}
		b, _ := json.Marshal(v)
		packed[i] = fmt.Sprintf("%x", sha256.Sum256(b))
		values = append(values, store.ThreadVector{ThreadID: i, Vector: v})
	}
	cache := &clusterSimilarityCache{repoID: 1}
	compare := func(bounded bool) {
		t.Helper()
		got, edges, e := buildClusterInputsWithScores(1, "org/repo", values, threads, opts, cache, packed, bounded)
		if e != nil {
			t.Fatal(e)
		}
		want, n, e := buildQualifiedClusterInputs(1, "org/repo", values, threads, opts)
		if e != nil || edges != n || !reflect.DeepEqual(got, want) {
			t.Fatal("incremental result differs from full ordinary graph", edges, n, e)
		}
	}
	compare(false)
	if cache.reusedPairs != 0 || cache.recomputedPairs != 340*339/2 {
		t.Fatal(cache)
	}
	delete(threads, 1)
	delete(packed, 1)
	values = values[1:]
	values[0].Vector = []float64{0, -1, 0}
	packed[2] = fmt.Sprintf("%x", sha256.Sum256([]byte("changed")))
	changed := threads[3]
	changed.Title = "different subject"
	changed.Kind = "pull_request"
	threads[3] = changed
	ref := threads[4]
	ref.Body = "References #80"
	threads[4] = ref
	threads[400] = store.Thread{ID: 400, RepoID: 1, Number: 400, Kind: "issue", Title: "new topic"}
	values = append(values, store.ThreadVector{ThreadID: 400, Vector: []float64{1, 2, 3}})
	packed[400] = fmt.Sprintf("%x", sha256.Sum256([]byte("new")))
	compare(true)
	if cache.reusedPairs != 337*336/2 || cache.recomputedPairs != 340*339/2-337*336/2 {
		t.Fatal("incorrect changed pair accounting", cache.reusedPairs, cache.recomputedPairs)
	}
	compare(true)
	if cache.recomputedPairs != 0 {
		t.Fatal("unchanged graph rescored pairs", cache.recomputedPairs)
	}
}

func TestClusterConvergencePinsOwnerAcrossLargeInputRetries(t *testing.T) {
	saved := store.EnrolledClusterAdmission{CapturePhysical: "A", CapturePolicy: "P", SourceSHA256: "S", InputSHA256: "first"}
	p := &clusterConvergence{}
	if e := p.bind(saved); e != nil {
		t.Fatal(e)
	}
	p.outsideAttempts = 1
	next := saved
	next.InputSHA256 = "second"
	if e := p.bind(next); e != nil {
		t.Fatal(e)
	}
	for _, change := range []func(*store.EnrolledClusterAdmission){func(v *store.EnrolledClusterAdmission) { v.CapturePolicy = "changed" }, func(v *store.EnrolledClusterAdmission) { v.CapturePhysical = "replacement" }, func(v *store.EnrolledClusterAdmission) { v.SourceSHA256 = "new enrollment" }} {
		altered := next
		change(&altered)
		if p.bind(altered) == nil {
			t.Fatal("outside retry accepted different owner", altered)
		}
	}
}
