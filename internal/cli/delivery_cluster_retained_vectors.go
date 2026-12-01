package cli

import (
	"bytes"
	"context"
	"encoding/binary"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"math"
	"net/http"
	"slices"

	"github.com/openclaw/gitcrawl/internal/store"
)

type clusterCacheVector struct {
	Hash string `json:"content_hash"`
	Raw  []byte `json:"vector_f64le"`
}

func appendClusterVector(dst []byte, values []float64) []byte {
	for _, value := range values {
		dst = binary.LittleEndian.AppendUint64(dst, math.Float64bits(value))
	}
	return dst
}

func (g *clusterCandidateBuilder) retainedVectors(ctx context.Context, repository, githubID string, r *clusterInputReader, vectors map[string][]float64) ([]string, error) {
	refs := make([]store.RetainedClusterVectorRef, 0, len(g.order))
	for _, id := range g.order {
		hash := g.hashes[id]
		if _, found := vectors[hash]; !found {
			thread := g.threads[id]
			refs = append(refs, store.RetainedClusterVectorRef{Number: thread.Number, Kind: thread.Kind, Hash: hash})
		}
	}
	if len(refs) == 0 {
		return nil, nil
	}
	var imported []string
	err := store.WalkRetainedClusterVectors(ctx, g.retainedDB, repository, githubID, g.key.Basis, g.key.Provider, g.key.Model, g.key.Dimensions, refs, func(hash string, values []float64) error {
		if len(values) != g.key.Dimensions {
			return errors.New("invalid retained vector dimensions")
		}
		nonzero := false
		for _, x := range values {
			if math.IsNaN(x) || math.IsInf(x, 0) {
				return errors.New("invalid retained vector value")
			}
			nonzero = nonzero || x != 0
		}
		if !nonzero {
			return errors.New("invalid zero retained vector")
		}
		if previous, found := vectors[hash]; found {
			if !slices.EqualFunc(previous, values, func(a, b float64) bool { return math.Float64bits(a) == math.Float64bits(b) }) {
				return errors.New("conflicting retained vectors for one input")
			}
			return nil
		}
		if r.rowsLeft == 0 {
			return errClusterInputBound
		}
		r.rowsLeft--
		vectors[hash] = values
		imported = append(imported, hash)
		return nil
	})
	if err != nil && (errors.Is(err, errClusterInputBound) || ctx.Err() != nil) {
		return nil, err
	}
	if err != nil {
		return nil, errors.New("retained vector import could not verify the public repository and exact vectors")
	}
	return imported, nil
}

func (g *clusterCandidateBuilder) publishRetainedVectors(ctx context.Context, r *clusterInputReader, imported []string, vectors map[string][]float64) error {
	batches := (len(imported) + clusterVectorLookupSize - 1) / clusterVectorLookupSize
	// The cache emits this JSON receipt with a trailing newline and one count
	// up to the batch limit. Reserve all successful receipts before any POST.
	const maxReceiptBytes = len("{\"stored\":64}\n")
	if batches > r.requestsLeft || int64(batches*maxReceiptBytes) > *g.responseBytesLeft {
		return errClusterInputBound
	}
	for chunk := range slices.Chunk(imported, clusterVectorLookupSize) {
		r.requestsLeft--
		entries := make([]clusterCacheVector, 0, len(chunk))
		for _, hash := range chunk {
			values := vectors[hash]
			entries = append(entries, clusterCacheVector{Hash: hash, Raw: appendClusterVector(make([]byte, 0, 8*len(values)), values)})
		}
		payload, err := json.Marshal(struct {
			clusterVectorLookupKey
			Vectors []clusterCacheVector `json:"vectors"`
		}{g.key, entries})
		if err != nil {
			return err
		}
		req, err := http.NewRequestWithContext(ctx, http.MethodPost, g.storeURL, bytes.NewReader(payload))
		if err != nil {
			return errors.New("invalid vector cache publication request")
		}
		req.Header.Set("Authorization", "Bearer "+g.publishToken)
		req.Header.Set("Content-Type", "application/json")
		res, err := g.client.Do(req)
		if err != nil {
			if ctx.Err() != nil || errors.Is(err, errClusterInputBound) {
				return err
			}
			return errors.New("vector cache publication transport failed")
		}
		var receipt struct{ Stored int }
		d := json.NewDecoder(res.Body)
		validReceipt := res.StatusCode == http.StatusOK && d.Decode(&receipt) == nil && d.Decode(new(any)) == io.EOF && receipt.Stored == len(chunk)
		res.Body.Close()
		if !validReceipt {
			return fmt.Errorf("vector cache publication receipt could not be verified (HTTP %d)", res.StatusCode)
		}
	}
	return nil
}
