package myce

import (
	"bytes"
	"encoding/json"
	"os"
	"path/filepath"
	"testing"
)

func TestLocalFilesMirrorResumesAtSyncedByteOffset(t *testing.T) {
	dir := t.TempDir()
	root, err := os.OpenRoot(dir)
	if err != nil {
		t.Fatal(err)
	}
	defer root.Close()
	input := []byte("complete checkpoint")
	referenceFile := filepath.Join(t.TempDir(), "file")
	if err = os.WriteFile(referenceFile, input, 0600); err != nil {
		t.Fatal(err)
	}
	ref, err := IdentifyFile(referenceFile)
	if err != nil {
		t.Fatal(err)
	}
	progress := func() {}
	if err = copyFileGenerationMirror(root, "file", "offset", bytes.NewReader(input[:10]), ref, 8, progress); err == nil {
		t.Fatal("interrupted mirror succeeded")
	}
	data, err := os.ReadFile(filepath.Join(dir, "offset"))
	var offset checkpointMirrorOffset
	if err != nil || json.Unmarshal(data, &offset) != nil || offset.Offset != 8 {
		t.Fatal("mirror did not retain the exact synced offset", string(data), err)
	}
	// A different source prefix makes any zero-offset restart fail verification.
	source := append([]byte("XXXXXXXX"), input[8:]...)
	if err = copyFileGenerationMirror(root, "file", "offset", bytes.NewReader(source), ref, 8, progress); err != nil {
		t.Fatal(err)
	}
	if got, err := os.ReadFile(filepath.Join(dir, "file")); err != nil || !bytes.Equal(got, input) {
		t.Fatal("resumed mirror bytes differ", string(got), err)
	}
}
