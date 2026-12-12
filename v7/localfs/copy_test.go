package localfs

import (
	"bytes"
	"os"
	"path/filepath"
	"testing"
	"testing/fstest"
)

func TestCopyDiskTreePreallocatesFinalContents(t *testing.T) {
	root := t.TempDir()
	probe, err := os.Create(filepath.Join(root, "probe"))
	if err != nil {
		t.Fatal(err)
	}
	supported, allocateErr := Preallocate(probe, 1<<20)
	if err := probe.Close(); err != nil {
		t.Fatal(err)
	}
	if allocateErr != nil {
		t.Fatal(allocateErr)
	}

	source := fstest.MapFS{"launcher": {Data: []byte("original")}}
	dest := filepath.Join(root, "publish")
	path := filepath.Join(dest, "launcher")
	replacement := bytes.Repeat([]byte{1}, 1<<20)
	released := false
	err = CopyDiskTree(t.Context(), dest, source, map[string][]byte{"launcher": replacement}, func() {
		released = true
		data, err := os.ReadFile(path)
		if err != nil {
			t.Fatal(err)
		}
		if len(data) != len(replacement) || !bytes.Equal(data, make([]byte, len(replacement))) {
			t.Fatal("publication released before it reserved the final file size")
		}
	})
	if err != nil {
		t.Fatal(err)
	}
	if released != supported {
		t.Fatalf("release = %v, filesystem preallocation supported = %v", released, supported)
	}
	data, err := os.ReadFile(path)
	if err != nil || !bytes.Equal(data, replacement) {
		t.Fatalf("publication did not copy the relocated contents: %v", err)
	}
}
