package cli

import (
	"context"
	"errors"
	clusterer "github.com/openclaw/gitcrawl/internal/cluster"
	"github.com/openclaw/gitcrawl/internal/store"
	"maps"
	"runtime"
	"time"
)

var errClusterRefreshOutsideWriter = errors.New("large source change requires another cluster read snapshot")

type clusterScoreBinding struct{ packed, title, kind string }
type clusterSimilarityCache struct {
	bindings                     map[int64]clusterScoreBinding
	scores                       map[string]clusterer.Edge
	options                      clusterBuildOptions
	repoID                       int64
	reusedPairs, recomputedPairs int64
}

func (c *clusterSimilarityCache) score(nodes []clusterer.Node, threads map[int64]store.Thread, vectors map[int64][]float64, options clusterBuildOptions, packed map[int64]string, bounded bool) (map[string]clusterer.Edge, error) {
	binding := make(map[int64]clusterScoreBinding, len(nodes))
	unchanged := map[int64]bool{}
	for _, node := range nodes {
		t := threads[node.ThreadID]
		hash := packed[t.ID]
		if len(hash) != 64 || t.ID != node.ThreadID || t.RepoID != c.repoID {
			return nil, errors.New("unbound enrolled cluster score input")
		}
		key := clusterScoreBinding{hash, t.Title, t.Kind}
		binding[t.ID] = key
		if prior, ok := c.bindings[t.ID]; ok && prior == key && c.options == options {
			unchanged[t.ID] = true
		}
	}
	pairs := func(n int) int64 { return int64(n) * int64(n-1) / 2 }
	reused := pairs(len(unchanged))
	toScore := pairs(len(nodes)) - reused
	// Large replacements return to a read snapshot for their pair work. Only
	// a small change set may join the final native writer transaction.
	if bounded && toScore > max(100000, int64(len(nodes))*32) {
		return nil, errClusterRefreshOutsideWriter
	}
	workers := 1
	if len(nodes) >= 256 {
		workers = min(8, runtime.GOMAXPROCS(0), len(nodes))
	}
	scored := map[string]clusterer.Edge{}
	if toScore > 0 {
		scored = scoreChangedClusterPairs(nodes, threads, vectors, options, workers, unchanged)
	}
	for key, e := range c.scores {
		if unchanged[e.LeftThreadID] && unchanged[e.RightThreadID] {
			scored[key] = e
		}
	}
	c.bindings, c.options, c.scores = binding, options, scored
	c.reusedPairs, c.recomputedPairs = reused, toScore
	// References and fanout are rebuilt for the entire new membership. They
	// are not part of the cache of independently evaluated similarities.
	return maps.Clone(scored), nil
}

type clusterConvergenceKey struct{}
type clusterConvergence struct {
	scores                   clusterSimilarityCache
	outsideAttempts          int
	physical, policy, source string
}

// Collection may have committed new inputs while their ordinary model worker
// is still settling the matching vectors. Wait outside the writer and keep
// the completed similarity scores available to the same command.
func publishAfterNativeInputsSettle(ctx context.Context, run func() (store.EnrolledClusterPublished, error)) (store.EnrolledClusterPublished, error) {
	start := time.Now()
	for {
		result, e := run()
		if !errors.Is(e, store.ErrUnreadyClusterVector) && !errors.Is(e, store.ErrClusterWriterWindow) {
			return result, e
		}
		if time.Since(start) >= 5*time.Minute {
			return result, e
		}
		timer := time.NewTimer(3 * time.Second)
		select {
		case <-ctx.Done():
			timer.Stop()
			return store.EnrolledClusterPublished{}, ctx.Err()
		case <-timer.C:
		}
	}
}

func (p *clusterConvergence) bind(admission store.EnrolledClusterAdmission) error {
	if admission.CapturePhysical == "" || admission.CapturePolicy == "" || admission.SourceSHA256 == "" {
		return errors.New("unbound native cluster convergence source")
	}
	if p.physical == "" {
		p.physical, p.policy, p.source = admission.CapturePhysical, admission.CapturePolicy, admission.SourceSHA256
		return nil
	}
	if p.physical != admission.CapturePhysical || p.policy != admission.CapturePolicy || p.source != admission.SourceSHA256 {
		return errors.New("native cluster owner changed between score snapshots")
	}
	return nil
}
