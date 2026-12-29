//go:build darwin || linux

package localfs

import (
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"strings"
	"testing"

	"golang.org/x/sys/unix"
)

// The caller makes and detaches a disposable mount at FIXTURE/tree/volume.
// On Linux this runs in a private mount namespace. Keep the sentinels on
// the test mount so a regression cannot damage an unrelated filesystem.
func TestRemoveTreeMountBoundary(t *testing.T) {
	fixture := os.Getenv("MYCE_REMOVE_TREE_MOUNT_FIXTURE")
	if fixture == "" {
		t.Skip("requires a disposable mount fixture")
	}
	root := filepath.Join(fixture, "tree")
	mount := filepath.Join(root, "volume")
	locked := filepath.Join(mount, "locked")
	keep := filepath.Join(mount, "keep")
	if err := os.Mkdir(locked, 0o555); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(keep, []byte("keep"), 0o600); err != nil {
		t.Fatal(err)
	}
	for i := range 40 {
		sibling := filepath.Join(root, fmt.Sprintf("sibling-%02d", i))
		if err := os.Mkdir(sibling, 0o700); err != nil {
			t.Fatal(err)
		}
		if err := os.WriteFile(filepath.Join(sibling, "discard"), nil, 0o600); err != nil {
			t.Fatal(err)
		}
	}
	err := RemoveTree(root)
	var boundary *MountBoundaryError
	if !errors.As(err, &boundary) || boundary.Path != mount || !strings.Contains(err.Error(), mount) {
		t.Errorf("cleanup did not report the mount at %q: %v", mount, err)
	}
	if got, err := os.ReadFile(keep); err != nil || string(got) != "keep" {
		t.Errorf("cleanup changed a mounted file: %q, %v", got, err)
	}
	if info, err := os.Stat(locked); err != nil || info.Mode().Perm() != 0o555 {
		t.Errorf("cleanup changed a mounted directory: %v, %v", info, err)
	}
	if entries, err := os.ReadDir(root); err != nil || len(entries) != 1 || entries[0].Name() != "volume" {
		t.Errorf("cleanup left ordinary siblings: %v, %v", entries, err)
	}
}

func TestRemoveTreeMountAfterInspection(t *testing.T) {
	if os.Getenv("MYCE_REMOVE_TREE_MOUNT_FIXTURE") == "" {
		t.Skip("requires a disposable mount fixture")
	}
	root := t.TempDir()
	target := filepath.Join(root, "late")
	if err := os.Mkdir(target, 0o700); err != nil {
		t.Fatal(err)
	}
	parent, err := os.Open(root)
	if err != nil {
		t.Fatal(err)
	}
	defer parent.Close()
	before, err := inspectRemovalEntry(parent, "late")
	if err != nil {
		t.Fatal(err)
	}
	// Attach after reading the directory's identity, while the parent is
	// pinned. The traversal's open must recheck what it actually acquired.
	detach := attachLateRemovalMount(t, target)
	keep := filepath.Join(target, "keep")
	if err := os.WriteFile(keep, []byte("keep"), 0o600); err != nil {
		t.Fatal(err)
	}
	if dir, err := openRemovalDir(parent, "late", before); !errors.Is(err, unix.EXDEV) {
		if dir != nil {
			dir.Close()
		}
		t.Fatalf("opened a mount placed after inspection: %v", err)
	}
	var boundary *MountBoundaryError
	if err := RemoveTree(target); !errors.As(err, &boundary) || boundary.Path != target {
		t.Fatalf("removing a mount at the root failed to name it: %v", err)
	}
	if got, err := os.ReadFile(keep); err != nil || string(got) != "keep" {
		t.Fatalf("cleanup changed a mounted file: %q, %v", got, err)
	}
	detach()
	if err := RemoveTree(root); err != nil {
		t.Fatalf("retry after detach: %v", err)
	}
	if _, err := os.Lstat(root); !errors.Is(err, os.ErrNotExist) {
		t.Fatalf("retry left the tree behind: %v", err)
	}
}
