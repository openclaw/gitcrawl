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
	for _, mode := range []string{"complete", "exact row bound", "large response", "pin drift", "outside parent", "response bound", "request bound", "row overflow"} {
		t.Run(mode, func(t *testing.T) {
			t.Setenv("GITCRAWL_NO_UPDATE_CHECK", "1")
			t.Setenv("CRAWL_REMOTE_TOKEN", "fixture-reader")
			const pin = "pg-gitcrawl-current-v1:fixture:11"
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
					if id == "10" {
						page.Cursor = "threads-next"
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
			var out bytes.Buffer
			app := New()
			app.Stdout = &out
			err := app.Run(context.Background(), args)
			if _, err := os.Lstat(cfg.DBPath); !os.IsNotExist(err) {
				t.Fatal("the read-only command touched the local database")
			}
			if mode != "complete" && mode != "exact row bound" && mode != "large response" {
				if err == nil || out.Len() != 0 {
					t.Fatal("expected failure without partial measurements")
				}
				if strings.HasSuffix(mode, "bound") && (!errors.Is(err, errClusterInputBound) || calls.Load() != 1) {
					t.Fatalf("bound failed after %d requests: %v", calls.Load(), err)
				}
				if mode == "row overflow" && !errors.Is(err, errClusterInputBound) {
					t.Fatalf("row bound: %v", err)
				}
				return
			}
			if err != nil {
				t.Fatal(err)
			}
			var result clusterInputMeasure
			if err := json.Unmarshal(out.Bytes(), &result); err != nil {
				t.Fatal(err)
			}
			const base = "# example\n\nfull\x00body\n\nLabels: bug"
			const first = base + "\n\nalice: first\n\nbob: second"
			const prefix = "embedding:v5:max_runes=6000:max_bytes=7000:title_original:text-embedding-3-small\n"
			expected := sha256.Sum256([]byte(fmt.Sprintf("10:%x\n11:%x\n", sha256.Sum256([]byte(prefix+first)), sha256.Sum256([]byte(prefix+base)))))
			if result.InputSHA256 != fmt.Sprintf("%x", expected) || result.Threads != 2 || result.Comments != 4 || result.UniqueInputs != 2 ||
				result.UniqueInputBytes != int64(len(first)+len(base)) || result.Requests != 6 || result.ResponseBytes <= 0 ||
				result.Repository != "Fixture/Repo" || result.SnapshotID != pin || result.SourceCoverage != "unverified" {
				t.Fatalf("unexpected input measurement: %+v", result)
			}
			if strings.Contains(out.String(), "fixture-reader") || strings.Contains(out.String(), "ignored-") || strings.Contains(out.String(), "full") {
				t.Fatal("unexpected body or credential in the aggregate result")
			}
		})
	}
}
