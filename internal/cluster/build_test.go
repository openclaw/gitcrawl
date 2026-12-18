package cluster

import (
	"reflect"
	"slices"
	"testing"
)

func TestBuildConnectedComponents(t *testing.T) {
	clusters := BuildWithOptions([]Node{
		{ThreadID: 1, Number: 10},
		{ThreadID: 2, Number: 11},
		{ThreadID: 3, Number: 1},
	}, []Edge{
		{LeftThreadID: 1, RightThreadID: 2, Score: 0.9},
	}, Options{})
	if len(clusters) != 2 {
		t.Fatalf("clusters: got %d want 2", len(clusters))
	}
	if len(clusters[0].Members) != 2 {
		t.Fatalf("first cluster members: %#v", clusters[0].Members)
	}
	if clusters[0].RepresentativeThreadID != 1 {
		t.Fatalf("representative: got %d want 1", clusters[0].RepresentativeThreadID)
	}
}

func TestBuildWithOptionsKeepsStrongBoundedComponents(t *testing.T) {
	clusters := BuildWithOptions([]Node{
		{ThreadID: 1, Number: 10},
		{ThreadID: 2, Number: 11},
		{ThreadID: 3, Number: 12},
		{ThreadID: 4, Number: 13},
		{ThreadID: 5, Number: 14},
		{ThreadID: 6, Number: 15},
	}, []Edge{
		{LeftThreadID: 1, RightThreadID: 2, Score: 0.95},
		{LeftThreadID: 2, RightThreadID: 3, Score: 0.94},
		{LeftThreadID: 3, RightThreadID: 4, Score: 0.82},
		{LeftThreadID: 4, RightThreadID: 5, Score: 0.81},
		{LeftThreadID: 5, RightThreadID: 6, Score: 0.80},
	}, Options{MaxSize: 3})
	if len(clusters) != 2 {
		t.Fatalf("clusters: got %d want 2: %#v", len(clusters), clusters)
	}
	if got := clusters[0].Members; len(got) != 3 || got[0] != 1 || got[1] != 2 || got[2] != 3 {
		t.Fatalf("first cluster members: %#v", got)
	}
	if got := clusters[1].Members; len(got) != 3 || got[0] != 4 || got[1] != 5 || got[2] != 6 {
		t.Fatalf("second cluster members: %#v", got)
	}
}

func TestBuildIgnoresEdgesWithMissingEndpoints(t *testing.T) {
	nodes := []Node{
		{ThreadID: 1, Number: 10},
		{ThreadID: 2, Number: 11},
	}
	edges := []Edge{
		{LeftThreadID: 1, RightThreadID: 99, Score: 0.99},
		{LeftThreadID: 99, RightThreadID: 2, Score: 0.99},
	}
	for name, clusters := range map[string][]Cluster{
		"unbounded": BuildWithOptions(nodes, edges, Options{}),
		"bounded":   BuildWithOptions(nodes, edges, Options{MaxSize: 2}),
	} {
		if len(clusters) != 2 {
			t.Fatalf("%s clusters: got %d want 2: %#v", name, len(clusters), clusters)
		}
		for _, cluster := range clusters {
			if len(cluster.Members) != 1 {
				t.Fatalf("%s cluster should not merge through absent endpoint: %#v", name, clusters)
			}
		}
	}
}

func TestUnionFindAndRepresentativeTieBranches(t *testing.T) {
	uf := newUnionFind()
	uf.union(1, 2, 0)
	uf.union(1, 2, 0)
	uf.union(3, 1, 0)
	if root := uf.find(2); root == 0 {
		t.Fatalf("root = %d", root)
	}
	if !uf.union(1, 2, 2) {
		t.Fatal("same bounded root should be accepted")
	}
	if uf.union(1, 4, 1) {
		t.Fatal("oversized bounded union should be rejected")
	}
	nodes := map[int64]Node{
		1: {ThreadID: 1, Number: 10},
		2: {ThreadID: 2, Number: 5},
		3: {ThreadID: 3, Number: 5},
	}
	edges := map[int64]int{1: 1, 2: 1, 3: 1}
	if !betterRepresentative(2, 1, edges, nodes) {
		t.Fatal("lower issue number should win representative tie")
	}
	if !betterRepresentative(2, 3, edges, nodes) {
		t.Fatal("lower thread id should win exact representative tie")
	}
}

func TestBuildBoundedKeepsAcceptedEdgesWithoutChangingInput(t *testing.T) {
	nodes := []Node{{ThreadID: 1}, {ThreadID: 2}, {ThreadID: 3}, {ThreadID: 4}, {ThreadID: 5}}
	edges := []Edge{
		{LeftThreadID: 4, RightThreadID: 5, Score: 0.6},
		{LeftThreadID: 1, RightThreadID: 4, Score: 0.7},
		{LeftThreadID: 2, RightThreadID: 3, Score: 0.8},
		{LeftThreadID: 1, RightThreadID: 2, Score: 0.9},
	}
	before := slices.Clone(edges)
	got := BuildWithOptions(nodes, edges, Options{MaxSize: 3})
	want := []Cluster{
		{RepresentativeThreadID: 2, Members: []int64{1, 2, 3}},
		{RepresentativeThreadID: 4, Members: []int64{4, 5}},
	}
	if !reflect.DeepEqual(got, want) {
		t.Fatalf("clusters: got %#v want %#v", got, want)
	}
	if !slices.Equal(edges, before) {
		t.Fatalf("input changed: got %#v want %#v", edges, before)
	}
}

func BenchmarkBuildBounded(b *testing.B) {
	nodes := make([]Node, 4096)
	edges := make([]Edge, 0, len(nodes)*8)
	for i := range nodes {
		nodes[i].ThreadID = int64(i + 1)
		for j := 1; j <= 8; j++ {
			edges = append(edges, Edge{
				LeftThreadID:  int64(i + 1),
				RightThreadID: int64((i+j)%len(nodes) + 1),
				Score:         1 / float64(j),
			})
		}
	}
	b.ReportAllocs()
	for b.Loop() {
		BuildWithOptions(nodes, edges, Options{MaxSize: 32})
	}
}
