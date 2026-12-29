//go:build linux

package worker

import (
	"os"
	"path/filepath"
	"testing"
)

func TestRemoveAttemptTreeHandlesVolatileOverlayWorkdir(t *testing.T) {
	root := filepath.Join(t.TempDir(), "attempt")
	work := filepath.Join(root, ".myce-volatile", "scratch", "work", "incompat", "volatile")
	if err := os.MkdirAll(work, 0700); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(work, "upper-file"), []byte("stale"), 0600); err != nil {
		t.Fatal(err)
	}
	if err := os.Chmod(filepath.Join(root, ".myce-volatile", "scratch", "work", "incompat"), 0); err != nil {
		t.Fatal(err)
	}
	if err := removeAttemptTree(root); err != nil {
		t.Fatal(err)
	}
	if _, err := os.Stat(root); !os.IsNotExist(err) {
		t.Fatalf("stale attempt remains: %v", err)
	}
}
