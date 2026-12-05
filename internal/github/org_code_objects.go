package github

import (
	"bytes"
	"context"
	"crypto/sha1"
	"crypto/sha256"
	"encoding/base64"
	"encoding/hex"
	"encoding/json"
	"fmt"
	"hash"
	"sort"
	"strings"
	"time"
	"unicode"
	"unicode/utf8"
)

// Policy may impose lower limits. Refuse oversized objects; never return a
// prefix or treat a truncated response as an empty tree/file.
const orgCodeMaxBlob = 8 << 20
const orgCodeMaxTree = 8 << 20
const orgCodeMaxEntries = 65536

func orgCodeOID(s string) bool {
	return (len(s) == 40 || len(s) == 64) && strings.Trim(s, "0123456789abcdef") == "" && strings.Trim(s, "0") != ""
}
func orgCodeHash(oid, kind string, n int) hash.Hash {
	var h hash.Hash
	if len(oid) == 40 {
		h = sha1.New()
	} else {
		h = sha256.New()
	}
	fmt.Fprintf(h, "%s %d\x00", kind, n)
	return h
}
func orgCodeSize(raw json.RawMessage) (int64, bool) {
	var n int64
	if len(raw) == 0 || raw[0] < '0' || raw[0] > '9' || json.Unmarshal(raw, &n) != nil {
		return 0, false
	}
	return n, true
}
func orgCodeName(s string) bool {
	return s != "" && s != "." && s != ".." && !strings.EqualFold(s, ".git") && len(s) <= 255 && utf8.ValidString(s) && !strings.ContainsAny(s, "/\\") && strings.IndexFunc(s, unicode.IsControl) < 0
}
func orgCodeKey(e OrgCodeEntry) string {
	if e.Type == "tree" {
		return e.Name + "/"
	}
	return e.Name
}
func orgCodeDecodeTree(r OrgRepository, m map[string]json.RawMessage, sha string) ([]OrgCodeEntry, error) {
	if string(m["truncated"]) != "false" {
		return nil, errOrgCodeObject
	}
	d := json.NewDecoder(bytes.NewReader(m["tree"]))
	tok, e := d.Token()
	if e != nil || tok != json.Delim('[') {
		return nil, errOrgCodeObject
	}
	out := []OrgCodeEntry{}
	seen := map[string]bool{}
	total := 0
	for d.More() {
		var f map[string]json.RawMessage
		if len(out) >= orgCodeMaxEntries || d.Decode(&f) != nil {
			return nil, errOrgCodeObject
		}
		ent := OrgCodeEntry{Name: orgCodeString(f["path"]), Type: orgCodeString(f["type"]), Mode: orgCodeString(f["mode"]), SHA: orgCodeString(f["sha"])}
		if !orgCodeName(ent.Name) || seen[ent.Name] || !orgCodeOID(ent.SHA) || len(sha) != len(ent.SHA) {
			return nil, errOrgCodeObject
		}
		seen[ent.Name] = true
		var ok bool
		switch ent.Mode {
		case "100644", "100755", "120000":
			ent.Size, ok = orgCodeSize(f["size"])
			ok = ok && ent.Type == "blob"
		case "040000":
			ok = ent.Type == "tree"
		case "160000":
			ok = ent.Type == "commit"
		}
		if !ok {
			return nil, errOrgCodeObject
		}
		// A gitlink can omit its URL. Never follow URLs, but don't accept an
		// explicitly conflicting repository or object identity either.
		if u, present := f["url"]; present && orgCodeString(u) != publicOrgOrigin+"/repos/"+r.FullName+"/git/"+ent.Type+"s/"+ent.SHA {
			return nil, errOrgIdentity
		}
		total += len(strings.TrimLeft(ent.Mode, "0")) + 1 + len(ent.Name) + 1 + len(sha)/2
		out = append(out, ent)
	}
	tok, e = d.Token()
	if e != nil || tok != json.Delim(']') {
		return nil, errOrgCodeObject
	}
	sort.Slice(out, func(i, j int) bool { return orgCodeKey(out[i]) < orgCodeKey(out[j]) })
	h := orgCodeHash(sha, "tree", total)
	for _, ent := range out {
		fmt.Fprintf(h, "%s %s\x00", strings.TrimLeft(ent.Mode, "0"), ent.Name)
		id, _ := hex.DecodeString(ent.SHA)
		h.Write(id)
	}
	if hex.EncodeToString(h.Sum(nil)) != sha {
		return nil, errOrgCodeObject
	}
	return out, nil
}

// OrgCodeTree reads one non-recursive immutable object; returned names are a
// single path component, never filesystem destinations or commands.
func (c *Client) OrgCodeTree(ctx context.Context, r OrgRepository, sha string) ([]OrgCodeEntry, error) {
	if !orgCodeOID(sha) {
		return nil, errOrgCodeObject
	}
	ctx, cancel := context.WithTimeout(ctx, 30*time.Second)
	defer cancel()
	x, err := c.codeRead(ctx, r)
	if err != nil {
		return nil, err
	}
	m, err := x.object("trees", sha, orgCodeMaxTree)
	if err != nil {
		return nil, err
	}
	entries, err := orgCodeDecodeTree(r, m, sha)
	if err != nil {
		return nil, err
	}
	if err = x.finishObject(); err != nil {
		return nil, err
	}
	return entries, nil
}

// OrgCodeBlob returns inert bytes, including binary content. Never resolves a
// symlink, executes a filter, or follows provider download URLs.
func (c *Client) OrgCodeBlob(ctx context.Context, r OrgRepository, sha string, size int64) ([]byte, error) {
	if !orgCodeOID(sha) || size < 0 || size > orgCodeMaxBlob {
		return nil, errOrgCodeObject
	}
	ctx, cancel := context.WithTimeout(ctx, 30*time.Second)
	defer cancel()
	x, err := c.codeRead(ctx, r)
	if err != nil {
		return nil, err
	}
	m, err := x.object("blobs", sha, 2*size+4096)
	if err != nil {
		return nil, err
	}
	n, ok := orgCodeSize(m["size"])
	var content *string
	if !ok || n != size || orgCodeString(m["encoding"]) != "base64" || json.Unmarshal(m["content"], &content) != nil || content == nil {
		return nil, errOrgCodeObject
	}
	data, err := base64.StdEncoding.Strict().DecodeString(*content)
	if err != nil || int64(len(data)) != size {
		return nil, errOrgCodeObject
	}
	h := orgCodeHash(sha, "blob", len(data))
	h.Write(data)
	if hex.EncodeToString(h.Sum(nil)) != sha {
		return nil, errOrgCodeObject
	}
	if err = x.finishObject(); err != nil {
		return nil, err
	}
	return data, nil
}
