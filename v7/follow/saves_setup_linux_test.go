package follow

import (
	"errors"
	"os"
	"path/filepath"
	"testing"
)

func TestFailedCheckpointSetupCanRetry(t *testing.T) {
	root := t.TempDir()
	mine, theirs := filepath.Join(root, "mine"), filepath.Join(root, "theirs")
	if _, err := newSaves(mine, theirs, os.Getuid(), os.Getgid()); !errors.Is(err, os.ErrNotExist) {
		t.Fatalf("opening missing checkpoint source: %v", err)
	}
	if _, err := os.Stat(mine); !errors.Is(err, os.ErrNotExist) {
		t.Fatalf("failed setup left the guest checkpoint directory: %v", err)
	}
	if err := os.Mkdir(theirs, 0o700); err != nil {
		t.Fatal(err)
	}
	state := "kept program state"
	if err := os.WriteFile(filepath.Join(theirs, "state"), []byte(state), 0o600); err != nil {
		t.Fatal(err)
	}
	s, err := newSaves(mine, theirs, os.Getuid(), os.Getgid())
	if err != nil {
		t.Fatalf("retrying checkpoint setup: %v", err)
	}
	defer s.mine.Close()
	defer s.theirs.Close()
	got, err := os.ReadFile(filepath.Join(mine, "state"))
	if err != nil || string(got) != state {
		t.Fatalf("copied checkpoint state = %q, %v", got, err)
	}
}
