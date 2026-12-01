package cli

import (
	"bytes"
	"context"
	"crypto/sha256"
	"encoding/json"
	"errors"
	"fmt"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"sync/atomic"
	"testing"

	"github.com/openclaw/crawlkit/remote"
	"github.com/openclaw/gitcrawl/internal/config"
)

func TestMeasureClusterInputs(t *testing.T) {
	for _, mode := range []string{"complete", "exact row bound", "large response", "pin drift", "outside parent", "response bound", "request bound", "row overflow",
		"observation proof", "observation missing", "observation wrong parent", "observation unknown", "observation row shortage",
		"observation final row shortage", "observation request shortage", "pull detail proof", "pull detail unavailable", "pull detail clipped", "pull detail wrong receipt",
		"pull detail cursor conflict", "pull detail unavailable wrong parent"} {
		t.Run(mode, func(t *testing.T) {
			t.Setenv("GITCRAWL_NO_UPDATE_CHECK", "1")
			t.Setenv("CRAWL_REMOTE_TOKEN", "fixture-reader")
			const pin = "pg-gitcrawl-current-v1:fixture:11"
			verifyObservations := strings.HasPrefix(mode, "observation ")
			pullDetails := strings.HasPrefix(mode, "pull detail ")
			var calls atomic.Int32
			handler := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				calls.Add(1)
				var req remote.QueryRequest
				if err := json.NewDecoder(r.Body).Decode(&req); err != nil {
					t.Error("invalid request")
					w.WriteHeader(http.StatusBadRequest)
					return
				}
				if r.Method != http.MethodPost || r.URL.Path != "/v1/apps/gitcrawl/archives/fixture/query" ||
					r.Header.Get("Authorization") != "Bearer fixture-reader" || req.SnapshotID != pin || req.Limit <= 0 || req.Limit > 500 {
					t.Error("request escaped the exact publication or configured reader route")
				}
				page := remote.QueryResult{Stats: remote.QueryStats{SnapshotID: pin, SchemaVersion: 1}}
				switch req.Name {
				case "gitcrawl.repositories.current":
					page.Columns, page.Rows = []string{"id", "full_name", "github_repo_id"}, [][]any{{"1", "Fixture/Repo", "9223372036854775808"}}
					if mode == "large response" {
						page.Columns = append(page.Columns, "raw_json")
						page.Rows[0] = append(page.Rows[0], strings.Repeat("x", (8<<20)+1))
					}
				case "gitcrawl.cluster-inputs.threads":
					if req.Args["repository"] != "Fixture/Repo" {
						t.Error("missing native repository name")
					}
					id := "10"
					if req.Cursor == "threads-next" {
						id = "11"
					}
					page = threadListTestPage(id)
					page.Stats = remote.QueryStats{SnapshotID: pin, SchemaVersion: 1}
					for field, value := range map[string]string{
						"kind": "issue", "state": "open", "title": "example", "body": "full\x00body", "labels_json": `["bug"]`,
					} {
						page.Rows[0][slices.Index(page.Columns, field)] = value
					}
					if pullDetails && id == "11" {
						page.Rows[0][slices.Index(page.Columns, "kind")] = "pull_request"
						page.Columns = append(page.Columns, "sequence", "ordinal")
						page.Rows[0] = append(page.Rows[0], "9", "0")
					}
					if id == "10" {
						page.Cursor = "threads-next"
					}
				case "gitcrawl.cluster-inputs.comment-observations":
					ids, ok := req.Args["threadIds"].([]any)
					if !verifyObservations || !ok || len(ids) != 1 || ids[0] != "10" && ids[0] != "11" || req.Cursor != "" {
						t.Error("observation request escaped the thread page")
						w.WriteHeader(http.StatusBadRequest)
						return
					}
					page.Columns = []string{"thread_id", "comment_observation"}
					page.Stats.ObservationOrder = "completed-publication/thread-id"
					status := "current"
					if ids[0] == "11" {
						status = "stale"
					}
					page.Rows = [][]any{{ids[0], status}}
					switch mode {
					case "observation missing":
						page.Rows = [][]any{}
					case "observation wrong parent":
						page.Rows[0][0] = "99"
					case "observation unknown":
						page.Rows[0][1] = "complete"
					}
				case "gitcrawl.cluster-inputs.comments":
					page.Columns = []string{"id", "thread_id", "body", "author_login", "is_bot", "created_at_gh", "deleted_at"}
					page.Rows = [][]any{}
					ids, ok := req.Args["threadIds"].([]any)
					if !ok || len(ids) != 1 || ids[0] != "10" && ids[0] != "11" {
						t.Error("wrong comment parent scope")
						w.WriteHeader(http.StatusBadRequest)
						return
					}
					if ids[0] == "11" {
						break
					}
					if mode == "pin drift" {
						page.Stats.SnapshotID = "other-pin"
					}
					if req.Cursor == "" {
						page.Rows = [][]any{{"20", "10", "second", "bob", "0", "2026-01-02", nil}}
						page.Cursor = "comments-next"
					} else {
						page.Rows = [][]any{
							{"21", "10", "first", "alice", "0", nil, nil},
							{"22", "10", "ignored-bot-text", "bot", "1", nil, nil},
							{"23", "10", "ignored-deleted-text", "human", "0", nil, "2026-01-03"},
						}
					}
					if mode == "outside parent" && len(page.Rows) > 0 {
						page.Rows[0][1] = "99"
					}
				default:
					t.Error("unexpected request")
					w.WriteHeader(http.StatusBadRequest)
					return
				}
				json.NewEncoder(w).Encode(page)
			}))
			defer handler.Close()
			dir := t.TempDir()
			path := filepath.Join(dir, "reader.toml")
			cfg := config.Default()
			cfg.DBPath = filepath.Join(dir, "must-not-create.db")
			cfg.Remote.Mode, cfg.Remote.Endpoint, cfg.Remote.Archive = remote.ModeCloud, handler.URL, "fixture"
			if err := config.Save(path, cfg); err != nil {
				t.Fatal(err)
			}
			args := []string{"--config", path, "delivery", "measure-cluster-inputs", "--repo", "fixture/repo", "--snapshot", pin,
				"--max-rows", "40", "--max-requests", "10", "--max-bytes", "160000", "--timeout", "8s"}
			if pullDetails {
				t.Setenv("CRAWL_DETAIL_TOKEN", "fixture-details")
				details := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
					var req remote.QueryRequest
					if json.NewDecoder(r.Body).Decode(&req) != nil || req.SnapshotID != pin || req.Limit != 1 ||
						r.URL.Path != "/v1/apps/gitcrawl/archives/fixture/query" || r.Header.Get("Authorization") != "Bearer fixture-details" {
						t.Error("request escaped the detail reader or pin")
						w.WriteHeader(http.StatusBadRequest)
						return
					}
					page := remote.QueryResult{Stats: remote.QueryStats{SnapshotID: pin, SchemaVersion: 1}}
					switch req.Name {
					case "gitcrawl.pull-details.coverage":
						ids, ok := req.Args["thread_ids"].([]any)
						if !ok || len(ids) != 1 || ids[0] != "11" || req.Cursor != "" {
							t.Error("unexpected detail selection")
						}
						page.Columns = []string{"thread_id", "parent_sequence", "parent_ordinal", "observation_id", "status"}
						page.Stats.ObservationOrder = "requested-prs"
						page.Rows = [][]any{{"11", "9", "0", "sealed-id", "available"}}
						if strings.HasPrefix(mode, "pull detail unavailable") {
							page.Rows[0][3], page.Rows[0][4] = nil, "unavailable"
						}
						if mode == "pull detail unavailable wrong parent" {
							page.Rows[0][1], page.Rows[0][2] = nil, nil
						}
					case "gitcrawl.pull-details.observation":
						if req.Args["thread_id"] != "11" || req.Args["observation_id"] != "sealed-id" || mode == "pull detail unavailable" {
							t.Error("requested an unselected observation")
						}
						page.Columns = []string{"observation_id", "thread_id", "parent_sequence", "parent_ordinal", "position",
							"family", "raw_json", "file_count", "commit_count", "completed_at"}
						page.Stats.ObservationOrder = "sealed-pr-detail-page"
						if req.Cursor == "detail-next" {
							page.Rows = [][]any{{"sealed-id", "11", "9", "0", "1", "pull_commit",
								`[{"sha":"abc","commit":{"message":"subject\nbody-only"}}]`, "1", "1", "2026-01-02T00:00:00Z"}}
						} else {
							page.Rows = [][]any{{"sealed-id", "11", "9", "0", "0", "pull_file",
								`[{"filename":"new.go","previous_filename":"old.go","patch":"patch-only"}]`, "1", "1", "2026-01-02T00:00:00Z"}}
							page.Stats.NextCursor = "detail-next"
						}
						if mode == "pull detail clipped" {
							page.Rows[0][8] = "2"
						}
						if mode == "pull detail wrong receipt" {
							page.Rows[0][2] = "8"
						}
						if mode == "pull detail cursor conflict" {
							page.Cursor = "different-cursor"
						}
					default:
						t.Error("unexpected detail request")
						w.WriteHeader(http.StatusBadRequest)
						return
					}
					json.NewEncoder(w).Encode(page)
				}))
				defer details.Close()
				detailCfg := cfg
				detailCfg.Remote.Endpoint, detailCfg.Remote.TokenEnv = details.URL, "CRAWL_DETAIL_TOKEN"
				detailPath := filepath.Join(dir, "details.toml")
				if err := config.Save(detailPath, detailCfg); err != nil {
					t.Fatal(err)
				}
				args = append(args, "--pull-details-config", detailPath)
			}
			if mode == "response bound" {
				args[slices.Index(args, "--max-bytes")+1] = "5"
			}
			if mode == "request bound" {
				args[slices.Index(args, "--max-requests")+1] = "1"
			}
			if mode == "exact row bound" {
				args[slices.Index(args, "--max-rows")+1] = "7"
			}
			if mode == "row overflow" {
				args[slices.Index(args, "--max-rows")+1] = "6"
			}
			if mode == "large response" {
				args[slices.Index(args, "--max-bytes")+1] = "12000000"
			}
			if verifyObservations {
				args = append(args, "--verify-comment-observations")
			}
			var expectedObservationBoundCalls int32
			switch mode {
			case "observation proof":
				args[slices.Index(args, "--max-rows")+1] = "9"
				args[slices.Index(args, "--max-requests")+1] = "8"
			case "observation row shortage":
				args[slices.Index(args, "--max-rows")+1] = "2"
				expectedObservationBoundCalls = 2
			case "observation final row shortage":
				args[slices.Index(args, "--max-rows")+1] = "8"
				expectedObservationBoundCalls = 6
			case "observation request shortage":
				args[slices.Index(args, "--max-requests")+1] = "7"
				expectedObservationBoundCalls = 7
			}
			var out bytes.Buffer
			app := New()
			app.Stdout = &out
			err := app.Run(context.Background(), args)
			if _, err := os.Lstat(cfg.DBPath); !os.IsNotExist(err) {
				t.Fatal("the read-only command touched the local database")
			}
			if mode != "complete" && mode != "exact row bound" && mode != "large response" && mode != "observation proof" &&
				mode != "pull detail proof" && mode != "pull detail unavailable" {
				if err == nil || out.Len() != 0 {
					t.Fatal("expected failure without partial measurements")
				}
				if strings.HasSuffix(mode, "bound") && (!errors.Is(err, errClusterInputBound) || calls.Load() != 1) {
					t.Fatalf("bound failed after %d requests: %v", calls.Load(), err)
				}
				if mode == "row overflow" && !errors.Is(err, errClusterInputBound) {
					t.Fatalf("row bound: %v", err)
				}
				if expectedObservationBoundCalls != 0 {
					if !errors.Is(err, errClusterInputBound) || calls.Load() != expectedObservationBoundCalls {
						t.Fatalf("proof budget failed after %d requests: %v", calls.Load(), err)
					}
				} else if (verifyObservations || pullDetails) && !errors.Is(err, errClusterInputRows) {
					t.Fatalf("invalid observation page: %v", err)
				}
				return
			}
			if err != nil {
				t.Fatal(err)
			}
			var result struct {
				clusterInputMeasure
				Observations map[string]int `json:"comment_observations"`
			}
			if err := json.Unmarshal(out.Bytes(), &result); err != nil {
				t.Fatal(err)
			}
			const base = "# example\n\nfull\x00body\n\nLabels: bug"
			const first = base + "\n\nalice: first\n\nbob: second"
			const prefix = "embedding:v5:max_runes=6000:max_bytes=7000:title_original:text-embedding-3-small\n"
			second := base
			requests := 6
			if pullDetails {
				requests++
				selected := "11:9:0:unavailable\n"
				available, missing := 0, 1
				if mode == "pull detail proof" {
					second += "\n\nChanged files:\n- new.go\n- old.go\n\nCommits:\n- subject"
					selected = "11:9:0:sealed-id\n"
					available, missing = 1, 0
					requests += 2
				}
				if result.PullDetails == nil || result.PullDetails.Selected != 1 || result.PullDetails.Available != available ||
					result.PullDetails.Unavailable != missing || result.PullDetails.SelectionSHA256 != fmt.Sprintf("%x", sha256.Sum256([]byte(selected))) ||
					len(result.UnavailableFamilies) != 2*missing {
					t.Fatalf("unexpected PR detail coverage: %+v", result)
				}
			} else if result.PullDetails != nil {
				t.Fatal("ordinary measurement unexpectedly consumed PR details")
			}
			expected := sha256.Sum256([]byte(fmt.Sprintf("10:%x\n11:%x\n", sha256.Sum256([]byte(prefix+first)), sha256.Sum256([]byte(prefix+second)))))
			if verifyObservations {
				requests = 8
				if len(result.Observations) != 3 || result.Observations["current"] != 1 || result.Observations["stale"] != 1 || result.Observations["unavailable"] != 0 {
					t.Fatalf("unexpected comment observations: %+v", result.Observations)
				}
			} else if result.Observations != nil {
				t.Fatalf("ordinary measurement unexpectedly verified observations: %+v", result.Observations)
			}
			if result.InputSHA256 != fmt.Sprintf("%x", expected) || result.Threads != 2 || result.Comments != 4 || result.UniqueInputs != 2 ||
				result.UniqueInputBytes != int64(len(first)+len(second)) || result.Requests != requests || result.ResponseBytes <= 0 ||
				result.Repository != "Fixture/Repo" || result.SnapshotID != pin || result.SourceCoverage != "unverified" {
				t.Fatalf("unexpected input measurement: %+v", result)
			}
			if strings.Contains(out.String(), "fixture-reader") || strings.Contains(out.String(), "fixture-details") ||
				strings.Contains(out.String(), "ignored-") || strings.Contains(out.String(), "full") || strings.Contains(out.String(), "new.go") ||
				strings.Contains(out.String(), "patch-only") || strings.Contains(out.String(), "body-only") {
				t.Fatal("unexpected body or credential in the aggregate result")
			}
		})
	}
}

func TestClusterCommentObservationPageRejectsAmbiguousParents(t *testing.T) {
	const pin = "pg-gitcrawl-current-v1:fixture:11"
	for _, tc := range []struct {
		name, first, second, cursor, order string
	}{
		{"duplicate", "10", "10", "", "completed-publication/thread-id"},
		{"reversed", "11", "10", "", "completed-publication/thread-id"},
		{"continuation", "10", "11", "unexpected", "completed-publication/thread-id"},
		{"order declaration", "10", "11", "", "completed-publication/unknown-order"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			handler := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				json.NewEncoder(w).Encode(remote.QueryResult{
					Columns: []string{"thread_id", "comment_observation"},
					Rows:    [][]any{{tc.first, "current"}, {tc.second, "unavailable"}}, Cursor: tc.cursor,
					Stats: remote.QueryStats{SnapshotID: pin, SchemaVersion: 1, ObservationOrder: tc.order},
				})
			}))
			defer handler.Close()
			client, err := remote.NewClient(remote.Options{Endpoint: handler.URL, TokenProvider: remote.StaticToken("reader")})
			if err != nil {
				t.Fatal(err)
			}
			reader := clusterInputReader{client: client, archive: "fixture", pin: pin, rowsLeft: 2,
				requestsLeft: 1, commentObservations: &clusterCommentObservationCounts{}}
			if err := reader.readCommentObservations(context.Background(), []string{"10", "11"},
				map[int64][]clusterInputComment{10: nil, 11: nil}); !errors.Is(err, errClusterInputRows) {
				t.Fatalf("invalid observation page: %v", err)
			}
		})
	}
}
