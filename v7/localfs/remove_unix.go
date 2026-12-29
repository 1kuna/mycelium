//go:build darwin || linux

package localfs

import (
	"errors"
	"fmt"
	"io/fs"
	"os"
	"path/filepath"

	"golang.org/x/sys/unix"
)

// RemoveTree discards a tree without following links or crossing a mount.
// The tree must be on the same filesystem as its immediate parent.
func RemoveTree(path string) error {
	if path == "" {
		return nil
	}
	name := filepath.Base(path)
	if name == "." || name == ".." || name == "/" {
		return &fs.PathError{Op: "remove", Path: path, Err: unix.EINVAL}
	}
	path, err := filepath.Abs(path)
	if err != nil {
		return err
	}
	parent, err := os.Open(filepath.Dir(path))
	if errors.Is(err, fs.ErrNotExist) {
		return nil
	}
	if err != nil {
		return err
	}
	defer parent.Close()
	if err := removeTreeEntry(parent, name, path, false); err != nil {
		return err
	}
	if _, err := inspectRemovalEntry(parent, name); !errors.Is(err, fs.ErrNotExist) {
		return fmt.Errorf("tree %q still present or unreadable after removal: %v", path, err)
	}
	return nil
}

func removeTreeEntry(parent *os.File, name, path string, repairParent bool) (err error) {
	defer func() {
		switch {
		case errors.Is(err, fs.ErrNotExist):
			err = nil // Another sweep already removed it.
		case errors.Is(err, unix.EXDEV), errors.Is(err, unix.EBUSY):
			err = &MountBoundaryError{Path: path}
		case err != nil:
			var pathErr *fs.PathError
			var mountErr *MountBoundaryError
			if !errors.As(err, &pathErr) && !errors.As(err, &mountErr) {
				err = &fs.PathError{Op: "remove", Path: path, Err: err}
			}
		}
	}()
	fd := int(parent.Fd())
	entry, err := inspectRemovalEntry(parent, name)
	if err != nil {
		return err
	}
	flags := 0
	if entry.Mode&unix.S_IFMT == unix.S_IFDIR {
		dir, err := openRemovalDir(parent, name, path, entry)
		if err != nil {
			return err
		}
		defer dir.Close()
		children, err := dir.Readdirnames(-1)
		if err != nil {
			return err
		}
		for _, child := range children {
			if err := removeTreeEntry(dir, child, filepath.Join(path, child), true); err != nil {
				return err
			}
		}
		flags = unix.AT_REMOVEDIR
	}
	return withRemovalAccess(parent, repairParent, func() error {
		current, err := inspectRemovalEntry(parent, name)
		if err != nil {
			return err
		}
		if current.Dev != entry.Dev {
			return unix.EXDEV
		}
		if current.Ino != entry.Ino {
			return unix.ESTALE
		}
		return unix.Unlinkat(fd, name, flags)
	})
}

func withRemovalAccess(parent *os.File, repair bool, change func() error) error {
	err := change()
	if !repair || !errors.Is(err, fs.ErrPermission) {
		return err
	}
	info, statErr := parent.Stat()
	if statErr != nil {
		return statErr
	}
	mode := info.Mode().Perm()
	if mode&0o700 == 0o700 {
		return err
	}
	if chmodErr := parent.Chmod(mode | 0o700); chmodErr != nil {
		return chmodErr
	}
	return change()
}
