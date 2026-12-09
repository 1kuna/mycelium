//go:build darwin || linux

package localfs

import (
	"os"
	"path/filepath"
)

// RenameDurable publishes a synced file or staged directory on one volume.
func RenameDurable(from, to string) error {
	if err := os.Rename(from, to); err != nil {
		return err
	}
	return SyncParent(to)
}

// SyncParent persists a published name in its parent directory.
func SyncParent(path string) error {
	dir, err := os.Open(filepath.Dir(path))
	if err != nil {
		return err
	}
	defer dir.Close()
	return dir.Sync()
}

// RenameInRoot publishes through an open directory capability.
func RenameInRoot(root *os.Root, from, to string) error {
	if err := root.Rename(from, to); err != nil {
		return err
	}
	return SyncInRoot(root, filepath.Dir(to))
}

func SyncInRoot(root *os.Root, name string) error {
	dir, err := root.Open(name)
	if err != nil {
		return err
	}
	defer dir.Close()
	return dir.Sync()
}
