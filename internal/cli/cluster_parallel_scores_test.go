package cli

import (
	"fmt"
	clusterer "github.com/openclaw/gitcrawl/internal/cluster"
	"github.com/openclaw/gitcrawl/internal/store"
	"reflect"
	"testing"
)

func TestQualifiedClusterParallelScoresAreExact(t *testing.T) {
	nodes := []clusterer.Node{}
	vs := map[int64][]float64{}
	threads := map[int64]store.Thread{}
	for i := int64(1); i <= 280; i++ {
		id := i * 3
		title := fmt.Sprintf("known cluster %d", i%7)
		kind := "issue"
		if i%3 == 0 {
			kind = "pull_request"
		}
		nodes = append(nodes, clusterer.Node{ThreadID: id, Number: int(i), Title: title})
		vs[id] = []float64{float64(i % 3), float64(i % 5), float64(i % 7), 1}
		threads[id] = store.Thread{ID: id, Number: int(i), Kind: kind, Title: title}
	}
	options := clusterBuildOptions{Threshold: .8, CrossKindThreshold: .93}
	one := scoreClusterEdgesWithWorkers(nodes, threads, vs, options, 1)
	four := scoreClusterEdgesWithWorkers(nodes, threads, vs, options, 4)
	if len(one) == 0 || !reflect.DeepEqual(one, four) {
		t.Fatal("parallel exact graph differs", len(one), len(four))
	}
}
