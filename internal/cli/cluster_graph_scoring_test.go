package cli

import (
	"math"
	"strings"
	"testing"

	clusterer "github.com/openclaw/gitcrawl/internal/cluster"
	"github.com/openclaw/gitcrawl/internal/store"
	"github.com/openclaw/gitcrawl/internal/vector"
)

func TestPreparedClusterEdgesMatchOriginal(t *testing.T) {
	nodes, threads, vectors := clusterBenchmarkData(96)
	vectors[1] = []float64{math.NaN()}
	vectors[2] = nil
	vectors[3] = []float64{0}
	vectors[4] = []float64{1, 2}
	vectors[5] = []float64{math.MaxFloat64, math.MaxFloat64}
	vectors[6] = []float64{math.SmallestNonzeroFloat64, math.SmallestNonzeroFloat64}
	var maxDeviation float64
	for _, threshold := range []float64{-1, 0, 0.3, 0.9, 1} {
		opts := clusterBuildOptions{Threshold: threshold, CrossKindThreshold: defaultCrossKindMinScore}
		got, err := scoreClusterEdges(t.Context(), nodes, threads, vectors, opts)
		if err != nil {
			t.Fatal(err)
		}
		want := originalClusterEdges(nodes, threads, vectors, opts)
		if len(got) != len(want) {
			t.Fatalf("threshold %g: %d edges want %d", threshold, len(got), len(want))
		}
		for pair, expected := range want {
			actual, ok := got[pair]
			deviation := math.Abs(actual.Score - expected.Score)
			maxDeviation = max(maxDeviation, deviation)
			if !ok || actual.LeftThreadID != expected.LeftThreadID || actual.RightThreadID != expected.RightThreadID || !(deviation <= 1e-12) {
				t.Fatalf("threshold %g pair %s: %+v want %+v", threshold, pair, actual, expected)
			}
		}
	}
	t.Logf("max cluster-edge score deviation: %.17g", maxDeviation)
}

func originalClusterEdges(nodes []clusterer.Node, threads map[int64]store.Thread, vectorByThreadID map[int64][]float64, options clusterBuildOptions) map[string]clusterer.Edge {
	candidateByPair := map[string]clusterer.Edge{}
	for left := 0; left < len(nodes); left++ {
		for right := left + 1; right < len(nodes); right++ {
			leftID := nodes[left].ThreadID
			rightID := nodes[right].ThreadID
			score := vector.Cosine(vectorByThreadID[leftID], vectorByThreadID[rightID])
			if score < options.Threshold {
				continue
			}
			if score < highConfidenceEdgeScore && titleTokenOverlap(threads[leftID].Title, threads[rightID].Title) < weakEdgeMinTitleOverlap {
				continue
			}
			if threads[leftID].Kind != threads[rightID].Kind && score < options.CrossKindThreshold {
				continue
			}
			upsertClusterEdge(candidateByPair, leftID, rightID, score, 0)
		}
	}
	return candidateByPair
}

func TestClusterCandidateBoundsDenseEdges(t *testing.T) {
	for _, tc := range []struct {
		name   string
		title  string
		vector []float64
	}{
		{name: "semantic", title: "follows #11", vector: []float64{1, 0}},
		{name: "references", title: "follows #11 and #22", vector: []float64{0, 1}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			threads := map[int64]store.Thread{
				1: {Number: 11}, 2: {Number: 22}, 3: {Number: 33, Title: tc.title},
			}
			vectors := []store.ThreadVector{
				{ThreadID: 1, Vector: []float64{1, 0}},
				{ThreadID: 2, Vector: []float64{1, 0}},
				{ThreadID: 3, Vector: tc.vector},
			}
			options := clusterBuildOptions{Threshold: defaultClusterThreshold, MaxCandidateEdges: 3}
			if _, edges, err := buildClusterGraph(t.Context(), 1, "owner/repo", threads, vectors, options); err != nil || edges != 3 {
				t.Fatalf("at limit: edges = %d, err = %v", edges, err)
			}
			options.MaxCandidateEdges = 2
			groups, edges, err := buildClusterGraph(t.Context(), 1, "owner/repo", threads, vectors, options)
			if err == nil || !strings.Contains(err.Error(), "limit of 2 qualifying edges") || groups != nil || edges != 0 {
				t.Fatalf("above limit: groups = %v, edges = %d, err = %v", groups, edges, err)
			}
		})
	}
}
