package github

import (
	"context"
	"errors"
	"fmt"
	"io"
	"net/http"
	"reflect"
	"strings"
	"testing"
	"testing/iotest"
	"time"
)

const orgRow = `{"id":9007199254740993,"node_id":"R_one","full_name":"Example/demo","owner":{"login":"Example","type":"Organization"},"private":false,"visibility":"public"}`
const orgSecret = "unpublished-fixture"

var orgExpected = OrgRepository{9007199254740993, "R_one", "Example/demo"}

func censusPayload(count int, rows ...string) string {
	return fmt.Sprintf(`{"total_count":%d,"repositories":[%s]}`, count, strings.Join(rows, ","))
}

type orgResponse struct {
	status  int
	body    string
	headers http.Header
}
type orgFixture struct {
	t      *testing.T
	paths  []string
	tokens int
	quota  string
	reply  func(*http.Request) orgResponse
}

func (f *orgFixture) client() *Client {
	if f.quota == "" {
		f.quota = fmt.Sprintf(`{"resources":{"core":{"limit":5000,"remaining":5000,"reset":%d}}}`, time.Now().Add(time.Hour).Unix())
	}
	return New(Options{Token: "ghp_static", TokenProvider: func(context.Context) (string, error) { f.tokens++; return "ghs_fixture", nil }, HTTPClient: &http.Client{Transport: publicOrgTransport(func(r *http.Request) (*http.Response, error) {
		if r.URL.Scheme != "https" || r.URL.Host != "api.github.com" || r.Header.Get("Authorization") != "Bearer ghs_fixture" || r.Method != "GET" {
			f.t.Fatal("unexpected credential, origin, or method")
		}
		f.paths = append(f.paths, r.URL.RequestURI())
		result := orgResponse{body: f.quota}
		if r.URL.Path != "/rate_limit" {
			result = f.reply(r)
		}
		if result.status == 0 {
			result.status = 200
		}
		return &http.Response{StatusCode: result.status, Header: result.headers, Body: io.NopCloser(strings.NewReader(result.body)), Request: r}, nil
	})}})
}
func TestOrgWatchCompletePublicProjection(t *testing.T) {
	private := strings.NewReplacer(`9007199254740993`, `222`, `R_one`, `R_two`, `demo`, orgSecret, `"private":false`, `"private":true`, `"public"`, `"private"`).Replace(orgRow)
	internal := strings.NewReplacer(`222`, `333`, `R_two`, `R_three`, orgSecret, `internal-name`, `"visibility":"private"`, `"visibility":"internal"`).Replace(private)
	f := orgFixture{t: t, reply: func(r *http.Request) orgResponse {
		switch r.URL.RequestURI() {
		case "/installation/repositories?per_page=100&page=1":
			return orgResponse{body: censusPayload(3, private), headers: http.Header{"Link": {`<https://api.github.com/installation/repositories?page=2&per_page=100>; rel="next"`}}}
		case "/installation/repositories?per_page=100&page=2":
			return orgResponse{body: censusPayload(3, orgRow, internal)}
		case "/repos/Example/demo":
			return orgResponse{body: orgRow}
		default:
			t.Fatalf("unexpected request %q", r.URL.RequestURI())
			return orgResponse{}
		}
	}}
	c := f.client()
	rows, err := c.OrgCensus(t.Context(), "example")
	if err != nil || !reflect.DeepEqual(rows, []OrgRepository{orgExpected}) || f.tokens != 1 {
		t.Fatalf("wrong census or helper selects: %v count=%d", err, len(rows))
	}
	if err = c.ConfirmOrgRepository(t.Context(), rows[0]); err != nil {
		t.Fatal(err)
	}
	if len(f.paths) != 6 || f.tokens != 2 {
		t.Fatalf("missing request guards, path count=%d selects=%d", len(f.paths), f.tokens)
	}
	for _, i := range []int{0, 2, 4} {
		if f.paths[i] != "/rate_limit" {
			t.Fatal("content request lacked quota preflight")
		}
	}
}
func TestOrgWatchRejectsAmbiguousRows(t *testing.T) {
	for _, tc := range []struct{ name, from, to string }{
		{"privateMissing", `,"private":false`, ``}, {"privateNull", `"private":false`, `"private":null`}, {"privateString", `"private":false`, `"private":"false"`}, {"privatePublic", `"private":false`, `"private":true`}, {"publicPrivate", `"public"`, `"private"`}, {"unknown", `"public"`, `"custom"`}, {"missingVisibility", `,"visibility":"public"`, ``}, {"duplicate", `"private":false`, `"private":true,"private":false`}, {"foreign", `"login":"Example"`, `"login":"Other"`}, {"nonOrg", `"Organization"`, `"User"`}, {"transferred", `Example/demo`, `Other/demo`}, {"dot", `Example/demo`, `Example/..`}, {"escaped", `Example/demo`, `Example/%2f`}, {"path", `Example/demo`, `Example/demo/extra`}, {"badID", `9007199254740993`, `0`}, {"missingNode", `R_one`, ``}, {"invalidNode", `R_one`, `with space`}} {
		t.Run(tc.name, func(t *testing.T) {
			row := strings.Replace(orgRow, tc.from, tc.to, 1)
			f := orgFixture{t: t, reply: func(*http.Request) orgResponse { return orgResponse{body: censusPayload(2, orgRow, row)} }}
			rows, err := f.client().OrgCensus(t.Context(), "Example")
			if !errors.Is(err, errOrgIdentity) || rows != nil {
				t.Fatalf("did not reject row: %v", err)
			}
		})
	}
}
func TestOrgWatchConfirmIdentityAndStatus(t *testing.T) {
	for _, row := range []string{strings.Replace(orgRow, `R_one`, `R_two`, 1), strings.Replace(orgRow, `9007199254740993`, `11`, 1), strings.Replace(orgRow, `Example/demo`, `Example/Demo`, 1), strings.Replace(orgRow, `Example/demo`, `Example/`+orgSecret, 1), strings.NewReplacer(`"public"`, `"private"`, `"private":false`, `"private":true`).Replace(orgRow), strings.Replace(orgRow, `"public"`, `"internal"`, 1), orgRow + ` {}`} {
		f := orgFixture{t: t, reply: func(*http.Request) orgResponse { return orgResponse{body: row} }}
		err := f.client().ConfirmOrgRepository(t.Context(), orgExpected)
		if err == nil || strings.Contains(err.Error(), orgSecret) {
			t.Fatal("accepted changed repository or leaked private name")
		}
	}
	for _, status := range []int{301, 302, 307, 404, 403, 429} {
		f := orgFixture{t: t, reply: func(*http.Request) orgResponse {
			return orgResponse{status: status, body: orgSecret, headers: http.Header{"Location": {"https://example.net/" + orgSecret}, "X-Private": {orgSecret}, "Retry-After": {"60"}}}
		}}
		err := f.client().ConfirmOrgRepository(t.Context(), orgExpected)
		var req *RequestError
		if !errors.As(err, &req) || req.Status != status || strings.Contains(fmt.Sprintf("%#v", req), orgSecret) || len(f.paths) != 2 || IsRateLimited(err) != (status == 403 || status == 429) {
			t.Fatalf("failed safe handling for status %d", status)
		}
	}
}
func TestOrgWatchPaginationFailsClosed(t *testing.T) {
	const target = "https://api.github.com/installation/repositories?per_page=100&page=2"
	const valid = `<` + target + `>; rel="next"`
	for _, link := range []string{"", strings.Replace(valid, "api.github.com", "elsewhere.example", 1), strings.Replace(valid, "https:", "http:", 1), strings.Replace(valid, "api.github.com", "user@api.github.com", 1), strings.Replace(valid, "installation/repositories", "repos/Example/"+orgSecret, 1), strings.Replace(valid, "page=2>", "page=3>", 1), strings.Replace(valid, "page=2>", "page=1>", 1), strings.Replace(valid, "page=2>", "page=2&after=foo>", 1), strings.Replace(valid, "page=2>", "page=2&page=2>", 1), valid + ", " + valid} {
		f := orgFixture{t: t, reply: func(*http.Request) orgResponse {
			return orgResponse{body: censusPayload(2, orgRow), headers: http.Header{"Link": {link}}}
		}}
		rows, err := f.client().OrgCensus(t.Context(), "Example")
		if err == nil || rows != nil || len(f.paths) != 2 || strings.Contains(err.Error(), orgSecret) {
			t.Fatal("unsafe continuation or partial census")
		}
	}
	for _, body := range []string{`{}`, `{"repositories":[]}`, `{"total_count":null,"repositories":[]}`, `{"total_count":0,"repositories":null}`, `{"total_count":2,"repositories":[]}`, censusPayload(3, orgRow), censusPayload(2, orgRow), censusPayload(2, strings.Replace(orgRow, "9007199254740993", "42", 1)), censusPayload(2, strings.NewReplacer("9007199254740993", "42", "R_one", "R_two", "Example/demo", "Example/Demo").Replace(orgRow))} {
		f := orgFixture{t: t, reply: func(r *http.Request) orgResponse {
			if r.URL.Query().Get("page") == "1" {
				return orgResponse{body: censusPayload(2, orgRow), headers: http.Header{"Link": {valid}}}
			}
			return orgResponse{body: body}
		}}
		rows, err := f.client().OrgCensus(t.Context(), "Example")
		if err == nil || rows != nil || len(f.paths) != 4 {
			t.Fatal("accepted inconsistent second page or returned partial rows")
		}
	}
}
func TestOrgWatchQuotaAndCredential(t *testing.T) {
	for _, quota := range []string{`{"resources":{}}`, `{"resources":{"core":{"limit":100,"remaining":100}}}`, fmt.Sprintf(`{"resources":{"core":{"limit":101,"remaining":51,"reset":%d}}}`, time.Now().Add(time.Hour).Unix())} {
		f := orgFixture{t: t, quota: quota, reply: func(*http.Request) orgResponse { t.Fatal("spent unreserved request"); return orgResponse{} }}
		rows, err := f.client().OrgCensus(t.Context(), "Example")
		if rows != nil || err == nil {
			t.Fatal("missing quota requirement")
		}
		if strings.Contains(quota, `"remaining":51`) {
			var hit *RateLimitReserveError
			if !errors.As(err, &hit) || hit.Reserve != 51 {
				t.Fatal("lost reserve stop")
			}
		}
	}
	t.Setenv("GITHUB_TOKEN", "ghp_ignored")
	f := orgFixture{t: t}
	for _, options := range []Options{{Token: "ghs_static"}, {TokenProvider: func(context.Context) (string, error) { return "ghp_test", nil }}, {Token: "ghs_static", TokenProvider: func(context.Context) (string, error) { return "", errors.New(orgSecret) }}, {BaseURL: "http://api.github.com", TokenProvider: func(context.Context) (string, error) { t.Fatal("helper executed for unsafe origin"); return "", nil }}} {
		options.HTTPClient = f.client().httpClient
		rows, err := New(options).OrgCensus(t.Context(), "Example")
		if err == nil || rows != nil || strings.Contains(err.Error(), orgSecret) || len(f.paths) > 0 {
			t.Fatal("unsafe credential selection")
		}
	}
	c := f.client()
	if _, err := c.OrgCensus(t.Context(), "Example/../bad"); err == nil {
		t.Fatal("accepted unsafe org")
	}
	for _, name := range []string{"Example/..", "../repo", "Example/x?auth", "Example/%2E", "Example/a\\b"} {
		if c.ConfirmOrgRepository(t.Context(), OrgRepository{1, "R_one", name}) == nil {
			t.Fatal("accepted unsafe name")
		}
	}
	if f.tokens != 0 || len(f.paths) != 0 {
		t.Fatal("invalid input reached provider")
	}
}

func TestOrgInstallationResponseCap(t *testing.T) {
	base := censusPayload(1, orgRow)
	for _, extra := range []int{0, 1} {
		f := orgFixture{t: t, reply: func(*http.Request) orgResponse {
			return orgResponse{body: base + strings.Repeat(" ", publicOrgPageBytes-len(base)+extra)}
		}}
		rows, err := f.client().OrgCensus(t.Context(), "Example")
		if extra == 0 && (err != nil || len(rows) != 1) || extra == 1 && (err == nil || rows != nil) {
			t.Fatalf("extra=%d rows=%d err=%v", extra, len(rows), err)
		}
	}
}

func TestOrgConfirmationInterruptionPreservesExplicitDenial(t *testing.T) {
	for _, denial := range []error{errOrgIdentity, errOrgConfirmation, &RequestError{Status: http.StatusForbidden}, &RequestError{Status: http.StatusNotFound}} {
		if got := OrgConfirmationInterruption(errors.Join(context.DeadlineExceeded, denial)); got != nil {
			t.Errorf("discarded explicit denial %v as %v", denial, got)
		}
	}
}

func TestOrgInterruptedConfirmationBodyLimit(t *testing.T) {
	for _, size := range []int{64, publicOrgPageBytes + 1} {
		f := orgFixture{t: t, reply: func(*http.Request) orgResponse { return orgResponse{body: orgRow} }}
		c := f.client()
		transport := c.httpClient.Transport
		c.httpClient.Transport = publicOrgTransport(func(req *http.Request) (*http.Response, error) {
			res, err := transport.RoundTrip(req)
			if err == nil && req.URL.Path == "/repos/"+orgExpected.FullName {
				res.Body.Close()
				res.Body = io.NopCloser(iotest.DataErrReader(io.MultiReader(strings.NewReader(strings.Repeat(" ", size)), iotest.ErrReader(context.DeadlineExceeded))))
			}
			return res, err
		})
		err := c.ConfirmOrgRepository(t.Context(), orgExpected)
		if size > publicOrgPageBytes {
			if !errors.Is(err, errOrgPage) || !IsOrgIdentityError(err) {
				t.Fatalf("observed oversized body lost its guard: %v", err)
			}
		} else if !errors.Is(err, context.DeadlineExceeded) || IsOrgIdentityError(err) {
			t.Fatalf("incomplete body produced a negative confirmation: %v", err)
		}
	}
}
