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
	dir, err := os.Open(filepath.Dir(to))
	if err != nil {
		return err
	}
	defer dir.Close()
	return dir.Sync()
}
