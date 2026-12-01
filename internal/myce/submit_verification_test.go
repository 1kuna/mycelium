package myce

import (
	"os"
	"path/filepath"
	"testing"
)

func submitVerificationInput(t *testing.T, q *Queue) Spec {
	t.Helper()
	if err := q.ConfigureFileStore(t.TempDir(), 1<<20, true); err != nil {
		t.Fatal(err)
	}
	source := filepath.Join(t.TempDir(), "input")
	data := []byte("small verified input")
	if err := os.WriteFile(source, data, 0600); err != nil {
		t.Fatal(err)
	}
	ref, err := IdentifyFile(source)
	if err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(q.files.blob(ref), data, 0600); err != nil {
		t.Fatal(err)
	}
	s := spec("experiment")
	s.SubmissionKey = "verified-input"
	s.Files = FileManifest{"input": ref}
	return s
}
