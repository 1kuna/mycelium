//go:build darwin || linux

package files

import (
	"os"
	"path/filepath"
	"testing"
)

func TestColdUsageSurvivesDirectoryDetach(t *testing.T) {
	parent := t.TempDir()
	mount := filepath.Join(parent, "mounted")
	if err := os.Mkdir(mount, 0o755); err != nil {
		t.Fatal(err)
	}
	root, err := os.OpenRoot(mount)
	if err != nil {
		t.Fatal(err)
	}
	defer root.Close()
	_, want, err := coldUsage(root)
	if err != nil {
		t.Fatal(err)
	}
	if err := os.Rename(mount, filepath.Join(parent, "detached")); err != nil {
		t.Fatal(err)
	}
	if _, total, err := coldUsage(root); err != nil || total == 0 || total != want {
		t.Fatalf("held volume capacity = %d, %v; want %d", total, err, want)
	}
}
