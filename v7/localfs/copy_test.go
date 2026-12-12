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
	allocated := false
	err = CopyDiskTree(t.Context(), dest, source, map[string][]byte{"launcher": replacement}, func(file *os.File, size int64) (bool, error) {
		var err error
		allocated, err = Preallocate(file, size)
		if err != nil || !allocated {
			return allocated, err
		}
		data, err := os.ReadFile(path)
		if err != nil {
			t.Fatal(err)
		}
		if len(data) != len(replacement) || !bytes.Equal(data, make([]byte, len(replacement))) {
			t.Fatal("publication was not preallocated at the final file size")
		}
		return true, nil
	})
	if err != nil {
		t.Fatal(err)
	}
	if allocated != supported {
		t.Fatalf("allocated = %v, filesystem preallocation supported = %v", allocated, supported)
	}
	data, err := os.ReadFile(path)
	if err != nil || !bytes.Equal(data, replacement) {
		t.Fatalf("publication did not copy the relocated contents: %v", err)
	}
}
