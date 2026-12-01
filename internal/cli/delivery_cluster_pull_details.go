package cli

import (
	"context"
	"encoding/json"
	"fmt"
	"hash"
	"slices"
	"strconv"
	"strings"

	"github.com/openclaw/crawlkit/remote"
	"github.com/openclaw/gitcrawl/internal/store"
)

type clusterPullDetailCoverage struct {
	Selected        int    `json:"selected"`
	Available       int    `json:"available"`
	Unavailable     int    `json:"unavailable"`
	SelectionSHA256 string `json:"selection_sha256"`
}

type clusterPullDetailReader struct {
	client   *remote.Client
	digest   hash.Hash
	coverage clusterPullDetailCoverage
}

type clusterPullDetailParent struct {
	sequence, ordinal string
}

type clusterPullDetailObservation struct {
	id string
	clusterPullDetailParent
}

func (r *clusterInputReader) resolvePullDetails(ctx context.Context, primary remote.QueryResult, threads []int64) (map[int64]clusterPullDetailObservation, error) {
	cells, err := clusterInputCells(primary, "id", "sequence", "ordinal")
	if err != nil {
		return nil, err
	}
	parents := make(map[int64]clusterPullDetailParent, len(cells))
	for _, row := range cells {
		id, _ := clusterInputID(row[0]) // The primary page already qualified these IDs.
		parents[id] = clusterPullDetailParent{clusterInputText(row[1]), clusterInputText(row[2])}
	}
	found := make(map[int64]clusterPullDetailObservation, len(threads))
	for chunk := range slices.Chunk(threads, 50) {
		if len(chunk) > r.rowsLeft {
			return nil, errClusterInputBound
		}
		raw := make([]string, len(chunk))
		for i, id := range chunk {
			raw[i] = strconv.FormatInt(id, 10)
		}
		err = r.readPages(ctx, r.pullDetails.client, remote.QueryRequest{Name: "gitcrawl.pull-details.coverage",
			Args: map[string]any{"thread_ids": raw}, Limit: len(raw)}, func(page remote.QueryResult) error {
			cells, err := clusterInputCells(page, "thread_id", "parent_sequence", "parent_ordinal", "observation_id", "status")
			if err != nil || len(cells) != len(raw) || page.Cursor != "" || page.Stats.NextCursor != "" || page.Stats.ObservationOrder != "requested-prs" {
				return errClusterInputRows
			}
			for i, row := range cells {
				parent := parents[chunk[i]]
				_, seqOK := clusterInputID(parent.sequence)
				_, ordOK := clusterDetailDecimal(parent.ordinal, 499)
				if row[0] != raw[i] || !seqOK || !ordOK || row[1] != parent.sequence || row[2] != parent.ordinal {
					return errClusterInputRows
				}
				r.pullDetails.coverage.Selected++
				if row[4] == "unavailable" && row[3] == nil {
					r.pullDetails.coverage.Unavailable++
					fmt.Fprintf(r.pullDetails.digest, "%s:%s:%s:unavailable\n", raw[i], parent.sequence, parent.ordinal)
					continue
				}
				obs := clusterPullDetailObservation{id: clusterInputText(row[3]), clusterPullDetailParent: parent}
				if row[4] != "available" || !clusterPullObservationID(obs.id) {
					return errClusterInputRows
				}
				found[chunk[i]] = obs
				fmt.Fprintf(r.pullDetails.digest, "%s:%s:%s:%s\n", raw[i], obs.sequence, obs.ordinal, obs.id)
			}
			return nil
		})
		if err != nil {
			return nil, err
		}
	}
	return found, nil
}

func clusterPullObservationID(id string) bool {
	return len(id) >= 1 && len(id) <= 128 && strings.IndexFunc(id, func(c rune) bool {
		return !(c >= 'a' && c <= 'z' || c >= 'A' && c <= 'Z' || c >= '0' && c <= '9' || c == '-' || c == '_')
	}) < 0
}

func clusterDetailDecimal(value string, maximum int) (int, bool) {
	n, err := strconv.Atoi(value)
	return n, err == nil && n >= 0 && n <= maximum && strconv.Itoa(n) == value
}

func (r *clusterInputReader) readPullDetailObservation(ctx context.Context, thread int64, observation clusterPullDetailObservation) ([]store.PullRequestFile, []store.PullRequestCommit, error) {
	native := strconv.FormatInt(thread, 10)
	var files []store.PullRequestFile
	var commits []store.PullRequestCommit
	seenFiles, seenCommits := map[string]bool{}, map[string]bool{}
	position, wantFiles, wantCommits := 0, 0, 0
	fileFamily, commitFamily := false, false
	err := r.readPages(ctx, r.pullDetails.client, remote.QueryRequest{Name: "gitcrawl.pull-details.observation",
		Args: map[string]any{"thread_id": native, "observation_id": observation.id}, Limit: 1}, func(page remote.QueryResult) error {
		cells, err := clusterInputCells(page, "observation_id", "thread_id", "parent_sequence", "parent_ordinal",
			"position", "family", "raw_json", "file_count", "commit_count")
		if err != nil || len(cells) != 1 || page.Stats.ObservationOrder != "sealed-pr-detail-page" {
			return errClusterInputRows
		}
		row := cells[0]
		nFiles, fileCountOK := clusterDetailDecimal(clusterInputText(row[7]), 3000)
		nCommits, commitCountOK := clusterDetailDecimal(clusterInputText(row[8]), 250)
		if row[0] != observation.id || row[1] != native || row[2] != observation.sequence || row[3] != observation.ordinal ||
			row[4] != strconv.Itoa(position) || !fileCountOK || !commitCountOK ||
			position > 0 && (nFiles != wantFiles || nCommits != wantCommits) || position >= nFiles+nCommits+2 {
			return errClusterInputRows
		}
		wantFiles, wantCommits = nFiles, nCommits
		raw := []byte(clusterInputText(row[6]))
		switch row[5] {
		case "pull_file":
			var data []struct {
				Path         string `json:"filename"`
				PreviousPath string `json:"previous_filename"`
			}
			if commitFamily || json.Unmarshal(raw, &data) != nil || data == nil || len(data) > 100 || len(files)+len(data) > wantFiles {
				return errClusterInputRows
			}
			for _, file := range data {
				if file.Path == "" || seenFiles[file.Path] {
					return errClusterInputRows
				}
				seenFiles[file.Path] = true
				files = append(files, store.PullRequestFile{ThreadID: thread, Path: file.Path, PreviousPath: file.PreviousPath})
			}
			fileFamily = true
		case "pull_commit":
			var data []struct {
				SHA    string `json:"sha"`
				Commit struct {
					Message *string `json:"message"`
				} `json:"commit"`
			}
			if !fileFamily || len(files) != wantFiles || json.Unmarshal(raw, &data) != nil || data == nil ||
				len(data) > 100 || len(commits)+len(data) > wantCommits {
				return errClusterInputRows
			}
			for _, commit := range data {
				if commit.SHA == "" || commit.Commit.Message == nil || seenCommits[commit.SHA] {
					return errClusterInputRows
				}
				seenCommits[commit.SHA] = true
				commits = append(commits, store.PullRequestCommit{ThreadID: thread, SHA: commit.SHA, Message: *commit.Commit.Message})
			}
			commitFamily = true
		default:
			return errClusterInputRows
		}
		position++
		return nil
	})
	if err != nil {
		return nil, nil, err
	}
	if !fileFamily || !commitFamily || len(files) != wantFiles || len(commits) != wantCommits {
		return nil, nil, errClusterInputRows
	}
	r.pullDetails.coverage.Available++
	return files, commits, nil
}
