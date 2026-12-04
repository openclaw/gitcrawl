package github

import (
	"context"
	"errors"
	"fmt"
	"io"
	"net/http"
	"strings"
	"testing"
	"time"
)

const codeBlob = "ce013625030ba8dba906f756967f9e9ca394464a" // git hash-object: hello\n
const codeTree = "ee7b2f4bac2d80659cd19ad5bf43f8d59a1cbcfb" // git mktree: z.txt and directory z
const codeEmptyTree = "4b825dc642cb6eb9a060e54bf8d69288fbee4904"
const codeRepoPath = "/repositories/101"
const codeRepoPublic = `{"id":101,"node_id":"R_A","full_name":"Example/demo","owner":{"login":"Example","id":10,"type":"Organization"},"private":false,"visibility":"public"}`
const codeHeadRoot = `{"__typename":"Repository","databaseId":101,"id":"R_A","nameWithOwner":"Example/demo","isPrivate":false,"visibility":"PUBLIC","owner":{"__typename":"Organization","login":"Example","databaseId":10},"isEmpty":false,"defaultBranchRef":{"name":"release/v1","prefix":"refs/heads/","target":{"__typename":"Commit","oid":"` + codeBlob + `","tree":{"oid":"` + codeTree + `"}}}}`
const codeTreeJSON = `{"url":"https://api.github.com/repos/Example/demo/git/trees/` + codeTree + `","sha":"` + codeTree + `","truncated":false,"tree":[{"path":"z","type":"tree","mode":"040000","sha":"` + codeEmptyTree + `"},{"path":"z.txt","type":"blob","size":6,"mode":"100644","sha":"` + codeBlob + `"}]}`
const codeBlobJSON = `{"url":"https://api.github.com/repos/Example/demo/git/blobs/` + codeBlob + `","sha":"` + codeBlob + `","size":6,"encoding":"base64","content":"aGVsbG8K\n"}`

var codeRepo = OrgRepository{101, "R_A", "Example/demo"}

type codeFix struct {
	t                  *testing.T
	paths              []string
	token              string
	allow              bool
	on                 func(string, *orgResponse)
	remaining, graphql int
	head               string
}

func newCodeFix(t *testing.T) *codeFix {
	return &codeFix{t: t, token: "ghs_test", allow: true, remaining: 5000, graphql: 5000, head: codeHeadRoot}
}
func (f *codeFix) ctx() context.Context {
	return WithOrgCodeGrant(WithOrgID(f.t.Context(), 10), func(ctx context.Context, r OrgRepository) error {
		if !f.allow || r != codeRepo {
			return errors.New("not admitted: " + orgSecret)
		}
		return nil
	})
}
func (f *codeFix) client() *Client {
	return New(Options{TokenProvider: func(context.Context) (string, error) { return f.token, nil }, HTTPClient: &http.Client{Transport: appTestTransportFunc(func(r *http.Request) (*http.Response, error) {
		f.t.Helper()
		p := r.URL.RequestURI()
		if r.URL.Host != "api.github.com" || r.Header.Get("Authorization") != "Bearer ghs_test" || r.Header.Get("Cache-Control") != "no-cache" {
			f.t.Fatal("unexpected wire request")
		}
		o := orgResponse{status: 200, headers: make(http.Header)}
		switch p {
		case "/graphql":
			body, _ := io.ReadAll(r.Body)
			if strings.Contains(string(body), "defaultBranchRef") {
				p = "head"
				o.body = `{"data":{"repository":` + f.head + `}}`
			} else {
				p = "probe"
				o.body = fmt.Sprintf(`{"data":{"rateLimit":{"cost":1,"limit":5000,"remaining":%d,"resetAt":"2099-01-01T00:00:00Z"}}}`, f.graphql)
			}
		case "/rate_limit":
			o.body = fmt.Sprintf(`{"resources":{"core":{"limit":5000,"remaining":%d,"reset":4070908800}}}`, f.remaining)
		case codeRepoPath:
			o.body = codeRepoPublic
		case codeRepoPath + "/git/trees/" + codeTree:
			o.body = codeTreeJSON
		case codeRepoPath + "/git/blobs/" + codeBlob:
			o.body = codeBlobJSON
		default:
			f.t.Fatalf("unrecognized path %q", p)
		}
		f.paths = append(f.paths, p)
		o.headers.Set("Date", time.Now().UTC().Format(http.TimeFormat))
		o.headers.Set("X-GitHub-Request-Id", fmt.Sprintf("E0:AF:43:0:%X", len(f.paths)))
		if f.on != nil {
			f.on(p, &o)
		}
		return &http.Response{StatusCode: o.status, Header: o.headers, Body: io.NopCloser(strings.NewReader(o.body)), Request: r}, nil
	})}}).OrgExpansionClient()
}
func TestOrgCodeHeadAtomicMovementAndEmpty(t *testing.T) {
	f := newCodeFix(t)
	c := f.client()
	h, err := c.OrgCodeHead(f.ctx(), codeRepo)
	if err != nil || h != (OrgCodeHead{"release/v1", codeBlob, codeTree, false}) {
		t.Fatal(h, err)
	}
	f.head = strings.Replace(f.head, codeBlob, codeEmptyTree, 1)
	h2, err := c.OrgCodeHead(f.ctx(), codeRepo)
	if err != nil || h.Commit == h2.Commit {
		t.Fatal(h2, err)
	}
	root, _, _ := strings.Cut(f.head, `"isEmpty"`)
	f.head = root + `"isEmpty":true,"defaultBranchRef":null}`
	h, err = c.OrgCodeHead(f.ctx(), codeRepo)
	if err != nil || h != (OrgCodeHead{Empty: true}) {
		t.Fatal(h, err)
	}
	f.head = strings.Replace(f.head, `true`, `false`, 1)
	if _, err = c.OrgCodeHead(f.ctx(), codeRepo); err == nil {
		t.Fatal("null ref != empty")
	}
}
func TestOrgCodeHeadFailClosed(t *testing.T) {
	for _, change := range [][2]string{{`"PUBLIC"`, `"PRIVATE"`}, {`"isPrivate":false`, `"isPrivate":true`}, {`"databaseId":10}`, `"databaseId":11}`}, {`"databaseId":101`, `"databaseId":102`}, {`"R_A"`, `"R_B"`}, {`"Example/demo"`, `"Example/renamed"`}, {`"isPrivate":false`, `"isPrivate":true,"isPrivate":false`}, {`"isEmpty":false`, `"isEmpty":true`}, {`"refs/heads/"`, `"refs/tags/"`}, {`"release/v1"`, `"a/../b"`}, {`"Commit"`, `"Tree"`}, {codeTree, `short`}} {
		f := newCodeFix(t)
		f.head = strings.Replace(f.head, change[0], change[1], 1)
		h, err := f.client().OrgCodeHead(f.ctx(), codeRepo)
		if err == nil || h != (OrgCodeHead{}) {
			t.Fatal(change, h, err)
		}
	}
	f := newCodeFix(t)
	f.on = func(p string, o *orgResponse) {
		if p == "head" {
			o.status = 404
			o.body = orgSecret
		}
	}
	if h, err := f.client().OrgCodeHead(f.ctx(), codeRepo); err == nil || h.Empty || strings.Contains(err.Error(), orgSecret) {
		t.Fatal("404 represented as empty or leaked")
	}
}
func TestOrgCodeImmutableObjects(t *testing.T) {
	f := newCodeFix(t)
	c := f.client()
	es, err := c.OrgCodeTree(f.ctx(), codeRepo, codeTree)
	if err != nil || len(es) != 2 || es[0].Name != "z.txt" || es[0].Size != 6 || es[1].Name != "z" {
		t.Fatal(es, err)
	}
	data, err := c.OrgCodeBlob(f.ctx(), codeRepo, codeBlob, 6)
	if err != nil || string(data) != "hello\n" {
		t.Fatal(err, string(data))
	}
	if len(f.paths) != 12 {
		t.Fatal(f.paths)
	}
}
func TestOrgCodeTreeCorruption(t *testing.T) {
	for _, change := range [][2]string{{`"truncated":false`, `"truncated":true`}, {`"z.txt"`, `"z"`}, {`"z.txt"`, `"../x"`}, {`"z.txt"`, `"a\\b"`}, {`"z.txt"`, `"different"`}, {`"size":6`, `"size":null`}, {`"path":"z.txt"`, `"url":"https://api.github.com/repos/Other/private/git/blobs/` + codeBlob + `","path":"z.txt"`}, {`"040000"`, `"100644"`}, {codeEmptyTree, codeTree}, {`"sha":`, `"sha":"bad","sha":`}, {`/repos/Example/demo`, `/repos/Private/Other`}} {
		f := newCodeFix(t)
		f.on = func(p string, o *orgResponse) {
			if strings.Contains(p, "/git/") {
				o.body = strings.Replace(o.body, change[0], change[1], 1)
			}
		}
		if es, err := f.client().OrgCodeTree(f.ctx(), codeRepo, codeTree); err == nil || es != nil {
			t.Fatal(change, err, es)
		}
	}
}
func TestOrgCodeBlobCorruption(t *testing.T) {
	for _, change := range [][2]string{{`"size":6`, `"size":5`}, {`aGVsbG8K`, `aGVsbG8=`}, {`aGVsbG8K`, `aGVsbG9K`}, {`base64`, `raw`}, {`"content":`, `"content":null,"content":`}, {`aGVsbG8K`, strings.Repeat("a", 6000)}} {
		f := newCodeFix(t)
		f.on = func(p string, o *orgResponse) {
			if strings.Contains(p, "/git/") {
				o.body = strings.Replace(o.body, change[0], change[1], 1)
			}
		}
		if b, err := f.client().OrgCodeBlob(f.ctx(), codeRepo, codeBlob, 6); err == nil || b != nil {
			t.Fatal("accepted corrupt bytes")
		}
	}
}
func TestOrgCodeAdmissionTransitions(t *testing.T) {
	for _, name := range []string{"revoked after quota", "expired", "credential changed", "private after content", "transferred before content", "redirect", "inconsistent visibility", "no owner pin", "no grant", "mismatched scope", "static credential", "flagship", "core half", "graphql half", "cooldown"} {
		t.Run(name, func(t *testing.T) {
			f := newCodeFix(t)
			ctx := f.ctx()
			c := f.client()
			metadata := 0
			switch name {
			case "expired":
				f.allow = false
			case "no grant":
				ctx = WithOrgID(t.Context(), 10)
			case "no owner pin":
				ctx = WithOrgCodeGrant(t.Context(), func(context.Context, OrgRepository) error { return nil })
			case "mismatched scope":
				ctx = WithOrgRepository(ctx, OrgRepository{102, "R_B", "Example/wrong"})
			case "static credential":
				c.tokenProvider = nil
				c.token = "ghs_test"
			case "flagship":
				c.orgExpansion = false
			case "core half":
				f.remaining = 2500
			case "graphql half":
				f.graphql = 2500
			}
			f.on = func(p string, o *orgResponse) {
				switch p {
				case "/rate_limit":
					switch name {
					case "revoked after quota":
						f.allow = false
					case "credential changed":
						f.token = "ghs_other"
					case "cooldown":
						o.headers.Set("Retry-After", "600")
					}
				case codeRepoPath:
					metadata++
					switch {
					case name == "private after content" && metadata == 2:
						o.body = strings.NewReplacer(`"private":false`, `"private":true`, `"public"`, `"private"`).Replace(o.body)
					case name == "transferred before content":
						o.body = strings.Replace(o.body, `"id":10,`, `"id":11,`, 1)
					case name == "inconsistent visibility":
						o.body = strings.Replace(o.body, `"public"`, `"private"`, 1)
					case name == "redirect":
						o.status = 302
						o.headers.Set("Location", "https://example.invalid/"+orgSecret)
					}
				}
			}
			var err error
			if name == "graphql half" {
				_, err = c.OrgCodeHead(ctx, codeRepo)
			} else {
				var b []byte
				b, err = c.OrgCodeBlob(ctx, codeRepo, codeBlob, 6)
				if b != nil {
					t.Fatal("released bytes")
				}
			}
			if err == nil || strings.Contains(err.Error(), orgSecret) {
				t.Fatal(err)
			}
			want := 0
			switch name {
			case "core half", "graphql half", "credential changed", "revoked after quota", "cooldown":
				want = 1
			case "private after content":
				want = 6
			case "redirect", "transferred before content", "inconsistent visibility":
				want = 2
			}
			if len(f.paths) != want {
				t.Fatalf("unexpected dispatch: %v", f.paths)
			}
			if name == "cooldown" && OrgRetryAt(err, time.Now()).Before(time.Now().Add(9*time.Minute)) {
				t.Fatal("lost retry deadline", err)
			}
		})
	}
}

func TestOrgCodeFreshQuotaAndVisibility(t *testing.T) {
	for _, name := range []string{"missing canonical quota", "case alias", "oversized quota", "stale date", "replayed public proof", "cache hit", "revoked after response"} {
		t.Run(name, func(t *testing.T) {
			f := newCodeFix(t)
			metadata := 0
			var first string
			f.on = func(p string, o *orgResponse) {
				switch p {
				case "/rate_limit":
					switch name {
					case "missing canonical quota":
						o.body = strings.Replace(o.body, `"remaining"`, `"Remaining"`, 1)
					case "case alias":
						o.body = strings.Replace(o.body, `"remaining":5000`, `"remaining":1,"Remaining":5000`, 1)
					case "oversized quota":
						o.body += strings.Repeat(" ", 64<<10)
					}
				case codeRepoPath:
					metadata++
					switch name {
					case "stale date":
						o.headers.Set("Date", time.Now().Add(-time.Minute).Format(http.TimeFormat))
					case "cache hit":
						o.headers.Set("X-Cache", "HIT")
					case "replayed public proof":
						if metadata == 1 {
							first = o.headers.Get("X-GitHub-Request-Id")
						} else {
							o.headers.Set("X-GitHub-Request-Id", first)
						}
					case "revoked after response":
						if metadata == 2 {
							f.allow = false
						}
					}
				}
			}
			if b, e := f.client().OrgCodeBlob(f.ctx(), codeRepo, codeBlob, 6); e == nil || b != nil {
				t.Fatal("accepted unusable evidence")
			}
		})
	}
}

func TestOrgCodeBoundedInputsAndCancellation(t *testing.T) {
	f := newCodeFix(t)
	c := f.client()
	ctx, cancel := context.WithCancel(f.ctx())
	cancel()
	if _, err := c.OrgCodeHead(ctx, codeRepo); !errors.Is(err, context.Canceled) {
		t.Fatal(err)
	}
	if _, err := c.OrgCodeTree(f.ctx(), codeRepo, "/../../"); err == nil {
		t.Fatal("invalid tree address")
	}
	for _, n := range []int64{-1, orgCodeMaxBlob + 1} {
		if _, err := c.OrgCodeBlob(f.ctx(), codeRepo, codeBlob, n); err == nil {
			t.Fatal("invalid blob bound")
		}
	}
	if len(f.paths) != 0 {
		t.Fatal(f.paths)
	}
}
