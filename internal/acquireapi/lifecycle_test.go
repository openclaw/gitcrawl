package acquireapi

import (
	"context"
	"encoding/json"
	"fmt"
	"net/http"
	"net/http/httptest"
	"reflect"
	"strconv"
	"strings"
	"testing"
	"time"

	"github.com/openclaw/crawlkit/remote"
	"github.com/openclaw/gitcrawl/internal/github"
	"github.com/openclaw/gitcrawl/internal/remotedelivery"
)

const lifecycleColumns = "id repo_id github_id number kind state title body author_login author_type author_association html_url labels_json assignees_json raw_json content_hash is_draft created_at_gh updated_at_gh closed_at_gh merged_at_gh closed_at_local close_reason_local first_pulled_at last_pulled_at observation_sequence evidence_observation_sequence evidence_source_updated_at updated_at sequence ordinal"
const lifecycleOriginalEvent = "{\n \"__typename\":\"ClosedEvent\", \"id\":\"close-7\", \"createdAt\":\"2026-01-02T00:00:00Z\", \"actor\":null, \"extra\":\"λ\\u0000\"\n}"

type lifecycleFixture struct {
	api               *fixtureAPI
	archiveHandler    http.Handler
	client            *Client
	provider          *github.OctopoolConversations
	providerCursors   []string
	parentDrift       bool
	missingParent     bool
	queryPins         []string
	terminalFirst     bool
	unavailableNumber int
	expectedSince     string
	windowNumbers     []int
	failCandidates    bool
	candidateToken    string
	windowPin         string
	candidateQueries  []remote.QueryRequest
	providerNumbers   []int
}

func newLifecycleFixture(t *testing.T) *lifecycleFixture {
	t.Helper()
	horizon := time.Date(2026, 1, 4, 0, 0, 0, 0, time.UTC)
	f := &lifecycleFixture{expectedSince: "2026-01-01T00:00:00Z", api: &fixtureAPI{t: t, state: State{Revision: 1, Sequence: 20, CompletedThrough: &horizon, Checkpoint: json.RawMessage(`{"version":1,"phase":"previous-mode"}`)}, pages: map[string][]byte{}, receipts: map[string]Receipt{}}}
	api := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		f.api.mu.Lock()
		defer f.api.mu.Unlock()
		if !strings.HasSuffix(r.URL.Path, "/query") {
			f.api.serveLocked(w, r)
			return
		}
		var q remote.QueryRequest
		if json.NewDecoder(r.Body).Decode(&q) != nil {
			t.Error("invalid query")
		}
		token := "reader"
		if q.Name == "gitcrawl.lifecycle.candidates" && f.candidateToken != "" {
			token = f.candidateToken
		}
		if r.Header.Get("Authorization") != "Bearer "+token {
			http.Error(w, "reader credential refused", http.StatusUnauthorized)
			return
		}
		pin := "pg-gitcrawl-current-v1:seed:20"
		if f.windowPin != "" {
			pin = f.windowPin
		}
		if q.Name == "gitcrawl.repositories.current" {
			latest := pin
			if f.windowPin != "" {
				latest = fmt.Sprintf("pg-gitcrawl-current-v1:seed:%d", f.api.state.Sequence)
			}
			json.NewEncoder(w).Encode(remote.QueryResult{Columns: []string{"id", "full_name", "github_repo_id"}, Rows: [][]any{{"3", "EXAMPLE/PROJECT", "42"}}, Stats: remote.QueryStats{SnapshotID: latest}})
			return
		}
		if q.Name == "gitcrawl.lifecycle.candidates" {
			f.candidateQueries = append(f.candidateQueries, q)
			if f.failCandidates {
				http.Error(w, "unavailable", http.StatusServiceUnavailable)
				return
			}
			if q.SnapshotID != pin || q.Limit < 1 || q.Limit > 500 || q.Cursor != "" || q.Args["since"] != f.expectedSince || q.Args["until"] != "2026-01-04T00:00:00Z" {
				t.Error("changed lifecycle window query", q)
			}
			after, _ := q.Args["after_number"].(string)
			minimum, _ := strconv.Atoi(after)
			result := remote.QueryResult{Columns: []string{"number"}, Stats: remote.QueryStats{SnapshotID: pin, SchemaVersion: 1, ObservationOrder: "completed-publication/thread-number"}}
			for _, number := range f.windowNumbers {
				if number > minimum {
					result.Rows = append(result.Rows, []any{strconv.Itoa(number)})
					if len(result.Rows) == q.Limit {
						break
					}
				}
			}
			json.NewEncoder(w).Encode(result)
			return
		}
		if q.Name != "gitcrawl.threads.list" || q.Args["repository"] != "EXAMPLE/PROJECT" || q.Args["includeClosed"] != true || q.SnapshotID != pin {
			t.Error("not a selected pinned parent query", q)
		}
		f.queryPins = append(f.queryPins, q.SnapshotID)
		result := remote.QueryResult{Columns: strings.Fields(lifecycleColumns), Rows: [][]any{}, Stats: remote.QueryStats{SnapshotID: q.SnapshotID}}
		if !f.missingParent {
			for _, v := range q.Args["numbers"].([]any) {
				n, _ := strconv.Atoi(v.(string))
				change, err := remotedelivery.ProjectAcquiredThread(3, int64(100+n), "example/project", map[string]any{"id": json.Number(strconv.Itoa(500 + n)), "number": json.Number(strconv.Itoa(n)), "node_id": fmt.Sprint("PR-", n), "title": "retained", "body": "retained\x00body", "pull_request": map[string]any{}}, nil, "2026-01-01T00:00:00Z", nil)
				if err != nil {
					t.Fatal(err)
				}
				row := make([]any, 0, len(change.Row)+2)
				for _, cell := range change.Row {
					if cell.Value == nil {
						row = append(row, nil)
					} else {
						row = append(row, *cell.Value)
					}
				}
				seq := "5"
				if f.parentDrift {
					seq = "6"
				}
				row = append(row, seq, "0")
				result.Rows = append(result.Rows, row)
			}
		}
		json.NewEncoder(w).Encode(result)
	}))
	f.archiveHandler = api.Config.Handler
	t.Cleanup(api.Close)
	var err error
	f.client, err = NewClient(api.URL, "fixture", "publisher", "reader", nil)
	if err != nil {
		t.Fatal(err)
	}
	provider := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path != "/v1/github/request" || r.Header.Get("Authorization") != "Bearer relay" {
			t.Error("wrong Octopool boundary")
		}
		var request struct {
			Method, Path, Pool string
			GraphQL            struct {
				Query     string
				Variables map[string]any
			}
			Headers map[string]string
		}
		if json.NewDecoder(r.Body).Decode(&request) != nil || request.Method != "POST" || request.Path != "/graphql" || request.Headers["cache-control"] != "max-age=0" {
			t.Error("not fresh native GraphQL")
		}
		cursor, _ := request.GraphQL.Variables["cursor"].(string)
		f.providerCursors = append(f.providerCursors, cursor)
		if request.GraphQL.Variables["since"] != f.expectedSince {
			t.Error("changed since", request.GraphQL.Variables)
		}
		selected, ok := request.GraphQL.Variables["number"].(float64)
		number := int(selected)
		f.providerNumbers = append(f.providerNumbers, number)
		if !ok || number < 1 || request.GraphQL.Variables["owner"] != "example" || request.GraphQL.Variables["repo"] != "project" {
			t.Error("invalid repository-scoped lifecycle selection")
		}
		node := fmt.Sprintf("PR-%d", number)
		if number == f.unavailableNumber {
			fmt.Fprint(w, `{"status":200,"body_encoding":"json","relay":{"route_kind":"graphql_read","cache":"miss"},"identity":{"kind":"github_app"},"body":{"data":{"repository":{"nameWithOwner":"example/project","issueOrPullRequest":null}},"errors":[{"type":"NOT_FOUND","path":["repository","issueOrPullRequest"],"message":"not available"}]}}`)
			return
		}
		events, page := lifecycleOriginalEvent, `{"hasNextPage":true,"endCursor":"next"}`
		if f.terminalFirst {
			page = `{"hasNextPage":false,"endCursor":"last"}`
		}
		if cursor != "" {
			events = `{"__typename":"MergedEvent","id":"merge-7","createdAt":"2026-01-03T00:00:00Z","actor":{"login":"merger"}}, {"__typename":"ClosedEvent","id":"later","createdAt":"2026-01-05T00:00:00Z","actor":null}`
			page = `{"hasNextPage":false,"endCursor":"last"}`
		}
		fmt.Fprintf(w, `{"status":200,"body_encoding":"json","relay":{"route_kind":"graphql_read","cache":"miss"},"identity":{"kind":"github_app"},"body":{"data":{"repository":{"nameWithOwner":"example/project","issueOrPullRequest":{"id":%q,"__typename":"PullRequest","number":%d,"repository":{"nameWithOwner":"example/project"},"timelineItems":{"nodes":[%s],"pageInfo":%s}}}}}}`, node, number, events, page)
	}))
	t.Cleanup(provider.Close)
	f.provider, err = github.NewOctopoolConversations(provider.URL, "fixture", "relay", "example/project")
	if err != nil {
		t.Fatal(err)
	}
	return f
}
func lifecycleOptions() LifecycleOptions {
	return LifecycleOptions{Repository: "example/project", Numbers: []int{7}, Since: time.Date(2026, 1, 1, 0, 0, 0, 0, time.UTC), MaxPages: 10}
}

func TestLifecycleGapPreserves85PagesAndResumesParentProgress(t *testing.T) {
	f := newLifecycleFixture(t)
	f.terminalFirst = true
	o := lifecycleOptions()
	o.Numbers = make([]int, 87)
	for i := range o.Numbers {
		o.Numbers[i] = i + 1
	}
	o.MaxPages = 85
	ctx, cancel := runContext()
	defer cancel()
	before, err := RunLifecycle(ctx, f.client, f.provider, o)
	if err != nil || before.Complete || before.Revision != 86 || len(f.api.pages) != 85 {
		t.Fatal(before, err)
	}
	retained := make(map[string]string)
	for key, value := range f.api.pages {
		retained[key] = string(value)
	}
	scope := string(f.api.state.ActiveRun.Scope)
	runID := f.api.state.ActiveRun.ID
	var original lifecycleCheckpoint
	if json.Unmarshal(f.api.state.Checkpoint, &original) != nil || original.ThreadIndex != 85 || original.NextCursor != "" || original.Schema != "github-lifecycle-checkpoint/v1" {
		t.Fatal(original)
	}
	f.unavailableNumber = 86
	o.MaxPages = 1
	o.Since = time.Time{}
	gap, err := RunLifecycle(ctx, f.client, f.provider, o)
	if err != nil || gap.Complete || gap.LifecycleGaps != 1 || gap.LifecycleOutcome != "in_progress" || gap.Revision != 87 {
		t.Fatal(gap, err)
	}
	var page PageRequest
	if json.Unmarshal(f.api.pages["lifecycle-86"], &page) != nil || page.RunID != runID || page.ExpectedRevision != 86 || page.Final || page.Lifecycle.ThreadID != "186" || page.Lifecycle.Terminal || page.Lifecycle.Cursor != "" || page.Lifecycle.NextCursor != "" || page.Lifecycle.Events == nil || len(page.Lifecycle.Events) != 0 || page.Lifecycle.Unavailable == nil {
		t.Fatal("invalid gap page", page)
	}
	var cp lifecycleCheckpoint
	if json.Unmarshal(page.Checkpoint, &cp) != nil || cp.Schema != "github-lifecycle-checkpoint/v2" || cp.ThreadIndex != 86 || !reflect.DeepEqual(cp.GapRevisions, []string{"87"}) || !reflect.DeepEqual(cp.Unavailable, page.Lifecycle.Unavailable) {
		t.Fatal(cp)
	}
	if string(f.api.state.ActiveRun.Scope) != scope {
		t.Fatal("gap changed frozen window")
	}
	final, err := RunLifecycle(ctx, f.client, f.provider, o)
	if err != nil || !final.Complete || final.LifecycleGaps != 1 || final.LifecycleOutcome != "settled_with_gaps" || final.Revision != 88 {
		t.Fatal(final, err)
	}
	cp = lifecycleCheckpoint{}
	if json.Unmarshal(f.api.state.Checkpoint, &cp) != nil || cp.Unavailable != nil || !reflect.DeepEqual(cp.GapRevisions, []string{"87"}) || cp.ThreadIndex != 87 {
		t.Fatal("later page erased gap reference", cp)
	}
	for key, value := range retained {
		if string(f.api.pages[key]) != value {
			t.Fatal("accepted history changed", key)
		}
	}
	parent, err := parentProgressCheckpoint(f.api.state, o.Repository)
	if err != nil || string(parent) != `{"version":1,"phase":"previous-mode"}` {
		t.Fatal("parent progress lost", string(parent), err)
	}
	mode, _, err := nextCycleMode(f.api.state, Options{Repository: o.Repository})
	if err != nil || mode != "incremental" {
		t.Fatal("next native turn blocked", mode, err)
	}
	calls := len(f.providerCursors)
	recovered, err := RunLifecycle(ctx, f.client, f.provider, o)
	if err != nil || recovered.RunID != runID || !recovered.Complete || recovered.LifecycleOutcome != "settled_with_gaps" || len(f.providerCursors) != calls || f.api.begins != 1 {
		t.Fatal("completion replay lost gap", recovered, err)
	}
	// A later selected run gets its own bounded index; prior immutable gap pages
	// remain the historical evidence after current state advances.
	o.Numbers = []int{88}
	o.Since = lifecycleOptions().Since
	f.unavailableNumber = 0
	later, err := RunLifecycle(ctx, f.client, f.provider, o)
	if err != nil || !later.Complete || later.LifecycleGaps != 0 || later.LifecycleOutcome != "settled" {
		t.Fatal(later, err)
	}
	cp = lifecycleCheckpoint{}
	if json.Unmarshal(f.api.state.Checkpoint, &cp) != nil || cp.Schema != "github-lifecycle-checkpoint/v1" || string(f.api.pages["lifecycle-86"]) == "" {
		t.Fatal("new run lost historical evidence")
	}
}

func TestLifecycleGapLostFinalACKPreservesCursorAndOutcome(t *testing.T) {
	f := newLifecycleFixture(t)
	o := lifecycleOptions()
	o.MaxPages = 1
	ctx, cancel := runContext()
	defer cancel()
	if _, err := RunLifecycle(ctx, f.client, f.provider, o); err != nil {
		t.Fatal(err)
	}
	f.unavailableNumber = 7
	f.api.drop = 2
	if _, err := RunLifecycle(ctx, f.client, f.provider, o); err == nil {
		t.Fatal("lost ACK hidden")
	}
	f.api.waitForDroppedACK()
	var page PageRequest
	json.Unmarshal(f.api.pages["lifecycle-2"], &page)
	if !page.Final || page.Lifecycle.Cursor != "next" || page.Lifecycle.Terminal || page.Lifecycle.Unavailable == nil {
		t.Fatal("saved cursor not accounted", page)
	}
	o.Since = time.Time{}
	result, err := RunLifecycle(ctx, f.client, f.provider, o)
	if err != nil || !result.Complete || result.LifecycleGaps != 1 || result.LifecycleOutcome != "settled_with_gaps" || len(f.providerCursors) != 2 || len(f.api.pages) != 2 {
		t.Fatal(result, err)
	}
}

func TestLifecycleCheckpointGapValidation(t *testing.T) {
	u := &github.LifecycleUnavailable{Kind: "github-parent-not-found", ObservedAt: time.Date(2026, 1, 4, 0, 0, 0, 0, time.UTC), ProviderResponseSHA256: strings.Repeat("a", 64)}
	base := lifecycleCheckpoint{Schema: "github-lifecycle-checkpoint/v2", ThreadIndex: 2, GapRevisions: []string{"3", "5"}, Unavailable: u}
	for _, name := range []string{"valid", "duplicate", "unordered", "noncanonical", "future", "cross-run", "empty", "missing evidence", "stale evidence", "cursor", "invalid evidence", "legacy gap", "too many parents"} {
		t.Run(name, func(t *testing.T) {
			cp := base
			cp.GapRevisions = append([]string{}, base.GapRevisions...)
			switch name {
			case "duplicate":
				cp.GapRevisions = []string{"5", "5"}
			case "unordered":
				cp.GapRevisions = []string{"5", "3"}
			case "noncanonical":
				cp.GapRevisions = []string{"03", "5"}
			case "future":
				cp.GapRevisions = []string{"3", "6"}
			case "cross-run":
				cp.GapRevisions = []string{"1", "5"}
			case "empty":
				cp.GapRevisions = nil
			case "missing evidence":
				cp.Unavailable = nil
			case "stale evidence":
				cp.GapRevisions = []string{"3", "4"}
			case "cursor":
				cp.NextCursor = "next"
			case "invalid evidence":
				copy := *u
				copy.ProviderResponseSHA256 = strings.Repeat("A", 64)
				cp.Unavailable = &copy
			case "legacy gap":
				cp.Schema = "github-lifecycle-checkpoint/v1"
			case "too many parents":
				cp.ThreadIndex = 1
			}
			raw, _ := json.Marshal(cp)
			_, err := readLifecycleCheckpoint(raw, 1, 5, 2)
			if (err == nil) != (name == "valid") {
				t.Fatal(name, err)
			}
		})
	}
	cp := base
	cp.ThreadIndex = 500
	cp.GapRevisions = make([]string, 500)
	for i := range cp.GapRevisions {
		cp.GapRevisions[i] = strconv.Itoa(i + 2)
	}
	raw, _ := json.Marshal(cp)
	if len(raw) >= 65536 {
		t.Fatal("bounded index exceeded checkpoint limit")
	}
	if _, err := readLifecycleCheckpoint(raw, 1, 501, 500); err != nil {
		t.Fatal(err)
	}
}

func TestLifecycleHTTPPreservesRawAndResumesLostACK(t *testing.T) {
	f := newLifecycleFixture(t)
	f.api.drop = 2
	ctx, cancel := runContext()
	defer cancel()
	if _, err := RunLifecycle(ctx, f.client, f.provider, lifecycleOptions()); err == nil {
		t.Fatal("lost ACK must surface")
	}
	f.api.waitForDroppedACK()
	if len(f.api.pages) != 1 || f.api.state.ActiveRun == nil || len(f.providerCursors) != 1 {
		t.Fatal("first page not retained")
	}
	o := lifecycleOptions()
	o.Since = time.Time{}
	result, err := RunLifecycle(ctx, f.client, f.provider, o)
	if err != nil || !result.Complete || result.Threads != 1 || f.api.begins != 1 || !reflect.DeepEqual(f.providerCursors, []string{"", "next"}) {
		t.Fatal("did not resume original cursor", result, err, f.providerCursors)
	}
	if !f.api.state.CompletedThrough.Equal(time.Date(2026, 1, 4, 0, 0, 0, 0, time.UTC)) || len(f.api.changes) != 0 {
		t.Fatal("lifecycle advanced source horizon or wrote parents")
	}
	var first PageRequest
	json.Unmarshal(f.api.pages["lifecycle-1"], &first)
	if first.Lifecycle.Events[0].RawJSON != lifecycleOriginalEvent || first.ChildObservation != nil || len(first.Changes) != 0 {
		t.Fatal("lost raw bytes or fabricated child facts")
	}
	var last PageRequest
	json.Unmarshal(f.api.pages["lifecycle-2"], &last)
	if !last.Final || !last.Lifecycle.Terminal || last.Lifecycle.NextCursor != "" || len(last.Lifecycle.Events) != 1 || strings.Contains(last.Lifecycle.Events[0].RawJSON, "later") {
		t.Fatal("horizon or terminal mapping", last)
	}
}

func TestLifecyclePageLimitAndChangedSelection(t *testing.T) {
	f := newLifecycleFixture(t)
	ctx, cancel := runContext()
	defer cancel()
	o := lifecycleOptions()
	o.MaxPages = 1
	result, err := RunLifecycle(ctx, f.client, f.provider, o)
	if err != nil || result.Complete || len(f.api.pages) != 1 {
		t.Fatal("page bound", result, err)
	}
	for _, mode := range []string{"selection", "since", "parent"} {
		o = lifecycleOptions()
		if mode == "selection" {
			o.Numbers = []int{8}
		}
		if mode == "since" {
			o.Since = o.Since.Add(time.Hour)
		}
		f.parentDrift = mode == "parent"
		if _, err = RunLifecycle(ctx, f.client, f.provider, o); err == nil {
			t.Fatal("resumed changed", mode)
		}
	}
	if len(f.providerCursors) != 1 || len(f.api.pages) != 1 {
		t.Fatal("mismatch fetched or wrote")
	}
}

func TestLifecycleMissingParentAndBoundsBeforeBegin(t *testing.T) {
	f := newLifecycleFixture(t)
	f.missingParent = true
	ctx, cancel := context.WithTimeout(context.Background(), time.Minute)
	defer cancel()
	if _, err := RunLifecycle(ctx, f.client, f.provider, lifecycleOptions()); err == nil {
		t.Fatal("missing parent accepted")
	}
	f.missingParent = false
	for _, numbers := range [][]int{nil, {7, 7}, {0}, make([]int, 501)} {
		o := lifecycleOptions()
		o.Numbers = numbers
		if _, err := RunLifecycle(ctx, f.client, f.provider, o); err == nil {
			t.Fatal("invalid selection")
		}
	}
	o := lifecycleOptions()
	o.Since = time.Time{}
	if _, err := RunLifecycle(ctx, f.client, f.provider, o); err == nil {
		t.Fatal("missing initial since")
	}
	if f.api.begins != 0 || len(f.providerCursors) != 0 {
		t.Fatal("invalid request made progress")
	}
}

func TestLifecycleLostFinalACKRecoversWithoutRecollection(t *testing.T) {
	f := newLifecycleFixture(t)
	f.terminalFirst = true
	f.api.drop = 2
	ctx, cancel := runContext()
	defer cancel()
	if _, err := RunLifecycle(ctx, f.client, f.provider, lifecycleOptions()); err == nil {
		t.Fatal("final ACK unexpectedly delivered")
	}
	f.api.waitForDroppedACK()
	if f.api.state.ActiveRun != nil || f.api.state.CompletedRun == nil || len(f.api.pages) != 1 {
		t.Fatal("final page not completed")
	}
	result, err := RunLifecycle(ctx, f.client, f.provider, lifecycleOptions())
	if err != nil || !result.Complete || result.RunID != f.api.state.CompletedRun.ID || f.api.begins != 1 || len(f.providerCursors) != 1 {
		t.Fatal("final response loss caused recollection", result, err)
	}
	completed := f.api.state.CompletedRun
	f.api.state.CompletedRun = nil
	if _, err = RunLifecycle(ctx, f.client, f.provider, lifecycleOptions()); err == nil {
		t.Fatal("old API without completion metadata silently recollected")
	}
	f.api.state.CompletedRun = completed
	// A changed explicit window is a new request, not inferred completion.
	o := lifecycleOptions()
	o.Since = o.Since.Add(time.Hour)
	f.expectedSince = o.Since.Format(time.RFC3339Nano)
	if _, err = RunLifecycle(ctx, f.client, f.provider, o); err != nil {
		t.Fatal(err)
	}
	if f.api.begins != 2 || len(f.providerCursors) != 2 {
		t.Fatal("changed window silently reused old completion")
	}
}

func TestLegacyLifecycleResumesAndAcknowledgesWithoutParentProgress(t *testing.T) {
	f := newLifecycleFixture(t)
	ctx, cancel := runContext()
	defer cancel()
	o := lifecycleOptions()
	o.MaxPages = 1
	if result, err := RunLifecycle(ctx, f.client, f.provider, o); err != nil || result.Complete {
		t.Fatal(result, err)
	}
	var scope map[string]json.RawMessage
	if err := json.Unmarshal(f.api.state.ActiveRun.Scope, &scope); err != nil {
		t.Fatal(err)
	}
	delete(scope, "parentCheckpoint")
	f.api.state.ActiveRun.Scope, _ = json.Marshal(scope)
	original := string(f.api.state.ActiveRun.Scope)
	horizon := f.api.state.ActiveRun.Horizon
	f.api.drop = 2
	o.Since = time.Time{}
	if _, err := RunLifecycle(ctx, f.client, f.provider, o); err == nil {
		t.Fatal("expected lost final acknowledgement")
	}
	f.api.waitForDroppedACK()
	if f.api.state.ActiveRun != nil || f.api.state.CompletedRun == nil || string(f.api.state.CompletedRun.Scope) != original || !f.api.state.CompletedThrough.Equal(horizon) {
		t.Fatal("legacy scope or completion changed")
	}
	calls := len(f.providerCursors)
	result, err := RunLifecycle(ctx, f.client, f.provider, o)
	if err != nil || !result.Complete || result.RunID != f.api.state.CompletedRun.ID || len(f.providerCursors) != calls || f.api.begins != 1 {
		t.Fatal("legacy completion recollected", result, err)
	}
	if _, err := parentProgressCheckpoint(f.api.state, o.Repository); err == nil {
		t.Fatal("legacy run invented parent progress")
	}
	if !reflect.DeepEqual(f.providerCursors, []string{"", "next"}) {
		t.Fatal("legacy cursor changed", f.providerCursors)
	}
}
