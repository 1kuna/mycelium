//go:build darwin || linux

package localfs

import (
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"testing"
)

func TestRemoveTreeRepairsOwnerPermissions(t *testing.T) {
	for _, mode := range []os.FileMode{0, 0o200, 0o400, 0o100} {
		t.Run(fmt.Sprintf("%04o", mode), func(t *testing.T) {
			root := filepath.Join(t.TempDir(), "tree")
			child := filepath.Join(root, "locked")
			if err := os.MkdirAll(child, 0o700); err != nil {
				t.Fatal(err)
			}
			if err := os.WriteFile(filepath.Join(child, "discard"), nil, 0o600); err != nil {
				t.Fatal(err)
			}
			if err := os.Chmod(child, mode); err != nil {
				t.Fatal(err)
			}
			if err := os.Chmod(root, mode); err != nil {
				t.Fatal(err)
			}
			t.Cleanup(func() {
				_ = os.Chmod(root, 0o700)
				_ = os.Chmod(child, 0o700)
			})
			if err := RemoveTree(root); err != nil {
				t.Fatal(err)
			}
			if _, err := os.Lstat(root); !errors.Is(err, os.ErrNotExist) {
				t.Fatalf("locked tree remains: %v", err)
			}
		})
	}
}
