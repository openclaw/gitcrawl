package openai

import (
	"bytes"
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
	body, e := r.GetBody()
	if e != nil {
		return nil, e
	}
	var req struct {
		Model string
		Store *bool
	}
	e = json.NewDecoder(io.LimitReader(body, 1<<20)).Decode(&req)
	body.Close()
	if e != nil || req.Model != t.model || req.Store == nil || *req.Store {
		return nil, errors.New("native summary request profile refused")
	}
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
