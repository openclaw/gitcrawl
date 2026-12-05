package openai

import (
	"bytes"
	"crypto/sha256"
	"encoding/json"
	"errors"
	"io"
	"net/http"
	"strings"
	"time"
)

// An explicitly scoped Responses client cannot carry the credential to
// another URL or silently accept an unrelated generation model.
type clawRouterSummaryTransport struct {
	next  http.RoundTripper
	model string
}

func (t clawRouterSummaryTransport) RoundTrip(r *http.Request) (*http.Response, error) {
	if t.model != "gpt-5.4" || r.Method != "POST" || r.URL.String() != ClawRouterNativeBase+"/responses" || r.GetBody == nil {
		return nil, errors.New("native summary destination refused")
	}
	bound, ok := r.Context().Value(nativeSummaryRequestKey{}).(nativeSummaryBinding)
	if !ok || bound.Model != t.model || bound.Store || r.ContentLength != bound.Bytes {
		return nil, errors.New("native summary request identity refused")
	}
	if int64(len(bound.serialized)) != bound.Bytes || sha256.Sum256(bound.serialized) != bound.SHA {
		return nil, errors.New("native summary request bytes changed")
	}
	// Forward the exact immutable source the typed requester bound, even if an
	// intermediary has supplied a different live Body/GetBody pair.
	if r.Body != nil {
		r.Body.Close()
	}
	r = r.Clone(r.Context())
	r.Body = io.NopCloser(bytes.NewReader(bound.serialized))
	r.GetBody = func() (io.ReadCloser, error) { return io.NopCloser(bytes.NewReader(bound.serialized)), nil }
	resp, e := t.next.RoundTrip(r)
	if e != nil || resp.StatusCode < 200 || resp.StatusCode >= 300 {
		return resp, e
	}
	b, e := io.ReadAll(io.LimitReader(resp.Body, maxSummaryResponseBytes+1))
	resp.Body.Close()
	var result struct {
		Model  string
		Status string
	}
	if e != nil || len(b) > maxSummaryResponseBytes || json.Unmarshal(b, &result) != nil || result.Status != "completed" || !nativeSummaryModel(t.model, result.Model) {
		return nil, errors.New("native summary response model or completion not verified")
	}
	resp.Body = io.NopCloser(bytes.NewReader(b))
	return resp, nil
}
func nativeSummaryModel(expected, actual string) bool {
	if actual == expected {
		return true
	}
	suffix, ok := strings.CutPrefix(actual, expected+"-")
	if !ok {
		return false
	}
	d, e := time.Parse("2006-01-02", suffix)
	return e == nil && d.Format("2006-01-02") == suffix
}

type nativeSummaryRequestKey struct{}
type nativeSummaryBinding struct {
	serialized []byte
	Model      string
	Store      bool
	Bytes      int64
	SHA        [32]byte
}
