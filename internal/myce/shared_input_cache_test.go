package myce

import (
	"archive/tar"
	"bytes"
	"context"
	"encoding/json"
	"os"
	"path/filepath"
	"strings"
	"testing"
)

func sharedFixtureFile(t *testing.T, root, name, data string) FileRef {
	t.Helper()
	path := filepath.Join(root, name)
	if err := os.MkdirAll(filepath.Dir(path), 0700); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(path, []byte(data), 0700); err != nil {
		t.Fatal(err)
	}
	ref, err := IdentifyFile(path)
	if err != nil {
		t.Fatal(err)
	}
	return ref
}

func TestSharedInputsNASTreeAndArchiveConfinement(t *testing.T) {
	nas := t.TempDir()
	ref := sharedFixtureFile(t, nas, "tree/bin/tool", "tool")
	cache := &SharedInputCache{cache: EnvironmentCache{Root: t.TempDir(), Limit: 1 << 20}}
	t.Cleanup(func() { _ = RemoveOwnedTree(cache.cache.Root) })
	s := SharedInput{NAS: "tree", Manifest: FileManifest{"bin/tool": ref}}
	path, done, err := cache.Acquire(context.Background(), s, nas)
	if err != nil {
		t.Fatal(err)
	}
	done()
	if got, err := os.ReadFile(filepath.Join(path, "bin/tool")); err != nil || string(got) != "tool" {
		t.Fatal(string(got), err)
	}
	manifest, e := json.Marshal(FileManifest{"bin/tool": ref})
	if e != nil {
		t.Fatal(e)
	}
	manifestRef := sharedFixtureFile(t, nas, "manifests/tree.json", string(manifest))
	byManifest := SharedInput{NAS: "tree", ManifestFile: "manifests/tree.json", SHA256: manifestRef.SHA256, SizeBytes: manifestRef.SizeBytes, UnpackedBytes: ref.SizeBytes}
	p, done, e := cache.Acquire(context.Background(), byManifest, nas)
	if e != nil {
		t.Fatal(e)
	}
	done()
	if e = os.Remove(filepath.Join(nas, "manifests/tree.json")); e != nil {
		t.Fatal(e)
	}
	p2, done, e := cache.Acquire(context.Background(), byManifest, nas)
	if e != nil {
		t.Fatal(e)
	}
	done()
	if p != p2 {
		t.Fatal("manifest tree not reused")
	}
	var b bytes.Buffer
	tw := tar.NewWriter(&b)
	_ = tw.WriteHeader(&tar.Header{Name: "../escape", Size: 1, Mode: 0600})
	_, _ = tw.Write([]byte("x"))
	_ = tw.Close()
	bad := sharedFixtureFile(t, nas, "bad.tar", b.String())
	s = SharedInput{NAS: "bad.tar", SHA256: bad.SHA256, SizeBytes: bad.SizeBytes, Archive: "tar", UnpackedBytes: 1}
	if _, done, err = cache.Acquire(context.Background(), s, nas); err == nil {
		done()
		t.Fatal("unsafe archive accepted")
	}
	s.NAS = "../bad.tar"
	if err = s.validate(); err == nil {
		t.Fatal("unsafe NAS accepted")
	}
	s = SharedInput{NAS: "tree", Manifest: FileManifest{"bin/tool": {SHA256: strings.Repeat("0", 64), SizeBytes: 4}}}
	if _, done, err = cache.Acquire(context.Background(), s, nas); err == nil {
		done()
		t.Fatal("wrong manifest accepted")
	}
}
