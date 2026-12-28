package localfs

import (
	"errors"
	"fmt"
	"io/fs"
	"os"
	"path/filepath"
)

// RemoveTree discards an attempt or an overlay with restricted directories.
// Try deleting with the installed permissions first. Darwin workers can
// unlink through a directory ACL even if they cannot chmod the directory.
// The fallback walks without following symlinks under the attempts folder.
func RemoveTree(root string) error {
	parent, err := os.OpenRoot(filepath.Dir(root))
	if errors.Is(err, fs.ErrNotExist) {
		return nil
	}
	if err != nil {
		return err
	}
	defer parent.Close()
	name := filepath.Base(root)
	if removeErr := parent.RemoveAll(name); removeErr != nil {
		if err := MakeDirsRemovable(parent, name); err != nil {
			return errors.Join(removeErr, err)
		}
		if err := parent.RemoveAll(name); err != nil {
			return err
		}
	}
	if _, err := parent.Lstat(name); !errors.Is(err, fs.ErrNotExist) {
		return fmt.Errorf("attempt tree still present or unreadable after removal: %v", err)
	}
	return nil
}

// MakeDirsRemovable restores owner access without following links.
func MakeDirsRemovable(parent *os.Root, name string) error {
	return fs.WalkDir(parent.FS(), name, func(path string, d fs.DirEntry, err error) error {
		if err != nil || !d.IsDir() {
			return err
		}
		info, err := d.Info()
		if err != nil {
			return err
		}
		if info.Mode().Perm()&0700 != 0700 {
			return parent.Chmod(path, info.Mode().Perm()|0700)
		}
		return nil
	})
}
