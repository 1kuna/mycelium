package myce

import (
	"context"
	"crypto/sha1"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"fmt"
	"net/http"
	"net/http/httptest"
	"path/filepath"
	"slices"
	"strings"
	"sync"
	"testing"
)

// The hub serves files at their exact paths; each segment of a repo filename
// must reach it escaped once (#2667: a name with spaces was escaped twice and
// the hub answered 404).
func TestHubSnapshotEscapesEachPathSegmentOnce(t *testing.T) {
	const repo, revision = "org/repo", "0123456789abcdef0123456789abcdef01234567"
	small := map[string]string{
		"config.json":           `{"plain":true}`,
		"docs/read me.md":       "spaces",
		"notes #1.txt":          "hash",
		"100% done.txt":         "percent",
		"a+b c.txt":             "plus",
		"what? why.txt":         "question",
		"dir with space/x;y.md": "semicolon",
	}
	large, largeBody := "weights #2 of 3.bin", "large file body"
	largeSum := sha256.Sum256([]byte(largeBody))
	files := map[string]string{large: largeBody}
	var siblings []hubSibling
	for name, body := range small {
		files[name] = body
		git := sha1.Sum([]byte(fmt.Sprintf("blob %d\x00%s", len(body), body)))
		siblings = append(siblings, hubSibling{Name: name, BlobID: hex.EncodeToString(git[:])})
	}
	lfs := hubSibling{Name: large}
	lfs.LFS = &struct {
		SHA256 string `json:"sha256"`
		Size   int64  `json:"size"`
	}{hex.EncodeToString(largeSum[:]), int64(len(largeBody))}
	siblings = append(siblings, lfs)

	var mu sync.Mutex
	var requested []string
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		mu.Lock()
		requested = append(requested, r.RequestURI)
		mu.Unlock()
		if r.URL.Path == "/mirror/api/models/"+repo+"/revision/"+revision {
			json.NewEncoder(w).Encode(map[string]any{"sha": revision, "siblings": siblings})
			return
		}
		name, ok := strings.CutPrefix(r.URL.Path, "/mirror/"+repo+"/resolve/"+revision+"/")
		body, found := files[name]
		if !ok || !found || r.URL.RawQuery != "" {
			http.NotFound(w, r)
			return
		}
		fmt.Fprint(w, body)
	}))
	defer srv.Close()

	hub, err := Worker{ModelHubURL: srv.URL + "/mirror"}.modelHub()
	if err != nil {
		t.Fatal(err)
	}
	scratch := t.TempDir()
	input, err := Worker{}.resolveHubSnapshot(context.Background(), hub, ModelSnapshot{Repo: repo, Revision: revision}, scratch)
	if err != nil {
		t.Fatalf("resolve: %v", err)
	}
	for name, body := range small {
		sum := sha256.Sum256([]byte(body))
		if got := input.Manifest[name]; got.SHA256 != hex.EncodeToString(sum[:]) || got.SizeBytes != int64(len(body)) {
			t.Fatalf("%q verified as %+v", name, got)
		}
	}
	if err := input.fetch(context.Background(), large, filepath.Join(t.TempDir(), "large"), input.Manifest[large]); err != nil {
		t.Fatalf("fetch large: %v", err)
	}

	resolve := "/mirror/" + repo + "/resolve/" + revision + "/"
	for _, want := range []string{
		"/mirror/api/models/" + repo + "/revision/" + revision + "?blobs=true",
		resolve + "config.json",
		resolve + "docs/read%20me.md",
		resolve + "notes%20%231.txt",
		resolve + "100%25%20done.txt",
		resolve + "a+b%20c.txt",
		resolve + "what%3F%20why.txt",
		resolve + "dir%20with%20space/x%3By.md",
		resolve + "weights%20%232%20of%203.bin",
	} {
		if !slices.Contains(requested, want) {
			t.Errorf("hub never received %s; got %q", want, requested)
		}
	}
}
