package cli

import (
	"context"
	"errors"
	"fmt"
	"strings"

	tea "github.com/charmbracelet/bubbletea"
	"github.com/openclaw/gitcrawl/internal/store"
)

func (m *clusterBrowserModel) requestSelectedThreadNeighbors(limit int, threshold float64) tea.Cmd {
	thread, ok := m.selectedThread()
	if !ok {
		m.status = "No selected thread"
		return nil
	}
	if m.store == nil || m.repoID == 0 {
		m.status = "Neighbors unavailable for this view"
		return nil
	}
	m.cancelNeighborLoad()
	m.neighborLoadSeq++
	seq := m.neighborLoadSeq
	loadCtx, cancel := context.WithCancel(m.ctx)
	m.neighborLoadStop = cancel
	repoID := m.repoID
	payload := m.payload
	queryNeighbors := m.queryNeighbors
	threadNumber := thread.Number
	m.focus = focusDetail
	m.detailView.GotoTop()
	m.status = fmt.Sprintf("Loading neighbors for #%d...", threadNumber)
	return func() tea.Msg {
		defer cancel()
		threadID, resolvedNumber, neighbors, err := loadThreadNeighbors(loadCtx, m.store, repoID, payload, queryNeighbors, threadNumber, limit, threshold)
		return tuiNeighborsLoadedMsg{
			seq:          seq,
			threadID:     threadID,
			threadNumber: resolvedNumber,
			neighbors:    neighbors,
			err:          err,
		}
	}
}

func (m *clusterBrowserModel) applyLoadedNeighbors(threadID int64, threadNumber int, neighbors []threadNeighbor) {
	m.neighborCache[threadID] = neighbors
	if thread, ok := m.selectedThread(); ok && thread.ID == threadID {
		m.focus = focusDetail
		m.detailView.GotoTop()
	}
	m.status = fmt.Sprintf("Loaded %d neighbors for #%d", len(neighbors), threadNumber)
}

func (m *clusterBrowserModel) takePendingCmd() tea.Cmd {
	cmd := m.pendingCmd
	m.pendingCmd = nil
	return cmd
}

func (m *clusterBrowserModel) cancelNeighborLoad() {
	if m.neighborLoadStop != nil {
		m.neighborLoadStop()
		m.neighborLoadStop = nil
	}
}

func (m *clusterBrowserModel) invalidateNeighborLoad() {
	m.cancelNeighborLoad()
	m.neighborLoadSeq++
}

func loadThreadNeighbors(ctx context.Context, st *store.Store, repoID int64, payload clusterBrowserPayload, queryNeighbors neighborQuery, number, limit int, threshold float64) (int64, int, []threadNeighbor, error) {
	if st == nil || repoID == 0 {
		return 0, 0, nil, errors.New("neighbors unavailable for this view")
	}
	targetThread, targetVector, err := st.ThreadVectorByNumber(ctx, store.ThreadVectorQuery{
		RepoID:        repoID,
		Model:         payload.EmbedModel,
		Basis:         payload.EmbeddingBasis,
		IncludeClosed: true,
	}, number)
	if err != nil {
		var fallbackErr error
		targetThread, targetVector, fallbackErr = st.ThreadVectorByNumber(ctx, store.ThreadVectorQuery{RepoID: repoID, IncludeClosed: true}, number)
		if fallbackErr != nil {
			return 0, 0, nil, err
		}
	}
	backend := strings.TrimSpace(payload.VectorBackend)
	if backend == "" {
		backend = "exact"
	}
	neighbors, err := findThreadNeighbors(ctx, st, store.ThreadVectorQuery{RepoID: repoID, ActiveView: true},
		targetVector, backend, limit, threshold, queryNeighbors)
	if err != nil {
		return 0, 0, nil, err
	}
	return targetThread.ID, targetThread.Number, neighbors, nil
}
