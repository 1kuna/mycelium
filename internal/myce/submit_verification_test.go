package myce

import (
	"errors"
	"os"
	"path/filepath"
	"testing"
)

func TestSubmitDuringFileStoreChange(t *testing.T) {
	for _, withInput := range []bool{false, true} {
		name := "plain_command"
		if withInput {
			name = "verified_input"
		}
		t.Run(name, func(t *testing.T) {
			q, _ := fixture(t)
			spec := proofSpec("store-change")
			if withInput {
				spec = submitVerificationInput(t, q)
			}
			// Submission probes checkpoint availability after preparing
			// inputs and before entering the writer transaction.
			nextStore := t.TempDir()
			q.checkpointProbe = func() bool {
				if err := q.ConfigureFileStore(nextStore, 1<<20, true); err != nil {
					t.Error(err)
				}
				return true
			}
			job, err := q.Submit(spec)
			if withInput {
				if !errors.Is(err, ErrStale) {
					t.Fatalf("submission verified against an old store returned %v", err)
				}
				return
			}
			if err != nil || job == nil || job.State != "queued" {
				t.Fatalf("plain submission during storage activation: job=%v err=%v", job, err)
			}
		})
	}
}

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
	if err := os.WriteFile(q.files.BlobPath(ref.SHA256), data, 0600); err != nil {
		t.Fatal(err)
	}
	s := projectSpec("test", false)
	s.SubmissionKey = "verified-input"
	s.Files = FileManifest{"input": ref}
	return s
}
