package github

import (
	"bytes"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"io"
	"net/http"
	"net/url"
	"os"
	"path/filepath"
	"strings"
)

// Page caches are disposable local state, never part of an archive or snapshot.
// Only authenticated issue listing GETs are admitted; other transports own their
// caching and credential contracts.
const maxCachedPageBytes = 16 << 20

type cachedPage struct {
	Key          string `json:"key"`
	ETag         string `json:"etag"`
	LastModified string `json:"last_modified"`
	Link         string `json:"link"`
	Body         []byte `json:"body"`
	BodySHA256   string `json:"body_sha256"`
}

type pageCacheRecoveryKey struct{}

func pageDigest(data []byte) string {
	sum := sha256.Sum256(data)
	return hex.EncodeToString(sum[:])
}

func (c *Client) pageCachePath(req *http.Request) string {
	if c.pageCacheDir == "" || req.Method != http.MethodGet || req.Header.Get("Authorization") == "" || c.appQuota != nil {
		return ""
	}
	if _, pooled := c.httpClient.Transport.(*octopoolTransport); pooled {
		return ""
	}
	parts := strings.Split(strings.Trim(req.URL.Path, "/"), "/")
	origin, err := url.Parse(c.baseURL)
	if err != nil || !strings.EqualFold(origin.Scheme, req.URL.Scheme) || !strings.EqualFold(origin.Host, req.URL.Host) {
		return ""
	}
	// Enterprise origins may have a path prefix, but the final resource must
	// remain the repository's issue listing, never a per-thread child list.
	if len(parts) < 4 || parts[len(parts)-4] != "repos" || parts[len(parts)-1] != "issues" {
		return ""
	}
	partition := pageDigest([]byte(c.baseURL + "\x00" + req.Header.Get("Authorization")))
	key := pageDigest([]byte(req.URL.String() + "\x00" + req.Header.Get("Accept") + "\x00" + req.Header.Get("X-GitHub-Api-Version")))
	return filepath.Join(c.pageCacheDir, partition, key+".json")
}

func readCachedPage(path string) *cachedPage {
	if path == "" {
		return nil
	}
	f, err := os.Open(path)
	if err != nil {
		return nil
	}
	defer f.Close()
	data, err := io.ReadAll(io.LimitReader(f, maxCachedPageBytes+1))
	if err != nil || len(data) > maxCachedPageBytes {
		return nil
	}
	var page cachedPage
	if json.Unmarshal(data, &page) != nil || page.Key != filepath.Base(path) ||
		(page.ETag == "" && page.LastModified == "") || page.BodySHA256 != pageDigest(page.Body) {
		return nil
	}
	var rows []map[string]any
	if json.Unmarshal(page.Body, &rows) != nil || len(bytes.TrimSpace(page.Body)) == 0 || bytes.TrimSpace(page.Body)[0] != '[' {
		return nil
	}
	return &page
}

func writeCachedPage(path string, page cachedPage) {
	if path == "" || (page.ETag == "" && page.LastModified == "") {
		return
	}
	page.Key = filepath.Base(path)
	page.BodySHA256 = pageDigest(page.Body)
	data, err := json.Marshal(page)
	if err != nil || len(data) > maxCachedPageBytes {
		return
	}
	if os.MkdirAll(filepath.Dir(path), 0o700) != nil {
		return
	}
	f, err := os.CreateTemp(filepath.Dir(path), ".page-*")
	if err != nil {
		return
	}
	name := f.Name()
	defer os.Remove(name)
	_, err = f.Write(data)
	closeErr := f.Close()
	if err == nil && closeErr == nil {
		_ = os.Rename(name, path)
	}
}

func (c *Client) cachedPageRequest(req *http.Request) (string, *cachedPage) {
	path := c.pageCachePath(req)
	if c.forceRefresh || req.Context().Value(pageCacheRecoveryKey{}) != nil {
		return path, nil
	}
	page := readCachedPage(path)
	if page != nil {
		if page.ETag != "" {
			req.Header.Set("If-None-Match", page.ETag)
		} else {
			req.Header.Set("If-Modified-Since", page.LastModified)
		}
	}
	return path, page
}

func applyCachedPage(resp *http.Response, page *cachedPage) {
	_ = resp.Body.Close()
	resp.StatusCode = http.StatusOK
	resp.Status = "200 OK"
	resp.Body = io.NopCloser(bytes.NewReader(page.Body))
	resp.ContentLength = int64(len(page.Body))
	// A 304 may omit pagination. The saved page and its Link are one unit.
	resp.Header.Set("Link", page.Link)
	resp.Header.Set("ETag", page.ETag)
	resp.Header.Set("Last-Modified", page.LastModified)
}

func captureCachedPage(path string, resp *http.Response) {
	if path == "" {
		return
	}
	data, err := io.ReadAll(io.LimitReader(resp.Body, maxCachedPageBytes+1))
	// Preserve the original response even if it is oversized or interrupted.
	resp.Body = &cachedReadCloser{Reader: io.MultiReader(bytes.NewReader(data), resp.Body), Closer: resp.Body}
	if err != nil || len(data) > maxCachedPageBytes {
		return
	}
	var rows []map[string]any
	trimmed := bytes.TrimSpace(data)
	if len(trimmed) == 0 || trimmed[0] != '[' || json.Unmarshal(data, &rows) != nil {
		return
	}
	writeCachedPage(path, cachedPage{ETag: resp.Header.Get("ETag"), LastModified: resp.Header.Get("Last-Modified"), Link: resp.Header.Get("Link"), Body: data})
}

type cachedReadCloser struct {
	io.Reader
	io.Closer
}
