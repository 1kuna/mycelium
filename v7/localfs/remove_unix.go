//go:build darwin || linux

package localfs

import (
	"context"
	"errors"
	"fmt"
	"io/fs"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"syscall"

	"golang.org/x/sys/unix"
)

// RemoveTree discards a tree without following links or crossing a mount.
// The tree must be on the same filesystem as its immediate parent.
func RemoveTree(path string) error {
	return removeTree(path, "")
}

// RemoveInstalledTree checks for mounts before deleting any installed
// state. Keep the lock entry in place until the rest of the state is gone.
func RemoveInstalledTree(path, lock string) error {
	if err := CheckRemoveMounts(path); err != nil {
		return err
	}
	last, err := filepath.Rel(path, lock)
	if lock != "" && err == nil && !filepath.IsLocal(last) {
		// The queue claim may have resolved an alias such as /var.
		if root, rootErr := filepath.EvalSymlinks(path); rootErr == nil {
			last, err = filepath.Rel(root, lock)
		}
	}
	if lock == "" || err != nil || !filepath.IsLocal(last) || last == "." {
		last = ""
	}
	return removeTree(path, last)
}

// CheckRemoveMounts checks the mount table without entering any mounted
// filesystem. The descriptor-based removal still checks for late mounts.
func CheckRemoveMounts(path string) error {
	if path == "" {
		return nil
	}
	path, err := filepath.Abs(path)
	if err != nil {
		return err
	}
	parent, err := filepath.EvalSymlinks(filepath.Dir(path))
	if errors.Is(err, fs.ErrNotExist) {
		return nil
	}
	if err != nil {
		return err
	}
	root := filepath.Join(parent, filepath.Base(path))
	mounts, err := removalMountPoints()
	if err != nil {
		return err
	}
	for _, mount := range mounts {
		if rel, err := filepath.Rel(root, mount); err == nil && filepath.IsLocal(rel) {
			return &MountBoundaryError{Path: filepath.Join(path, rel)}
		}
	}
	return nil
}

func removeTree(path, last string) error {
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
	return RemoveTreeAt(context.Background(), parent, name, path, nil, last)
}

// RemoveTreeAt discards a child of a pinned directory. If expected is supplied,
// the child must match that identity. path is used only for error messages.
// lastChild is a relative lock path to remove after the other entries.
func RemoveTreeAt(ctx context.Context, parent *os.File, name, path string, expected os.FileInfo, lastChild string) error {
	if name == "" || name == "." || name == ".." || strings.ContainsRune(name, '/') {
		return &fs.PathError{Op: "remove", Path: path, Err: unix.EINVAL}
	}
	if err := removeTreeEntry(ctx, parent, name, &removalPath{name: path}, expected, false, lastChild); err != nil {
		return err
	}
	if _, err := inspectRemovalEntry(parent, name); !errors.Is(err, fs.ErrNotExist) {
		return fmt.Errorf("tree %q still present or unreadable after removal: %v", path, err)
	}
	return nil
}

type removalPath struct {
	parent *removalPath
	name   string
}

func (p *removalPath) String() string {
	var parts []string
	for node := p; node != nil; node = node.parent {
		parts = append(parts, node.name)
	}
	slices.Reverse(parts)
	return strings.Join(parts, "/")
}

func removeTreeEntry(ctx context.Context, parent *os.File, name string, path *removalPath, expected os.FileInfo, repairParent bool, lastChild string) (err error) {
	if err := ctx.Err(); err != nil {
		return err
	}
	defer func() {
		switch {
		case errors.Is(err, fs.ErrNotExist):
			err = nil // Another sweep already removed it.
		case errors.Is(err, unix.EXDEV), errors.Is(err, unix.EBUSY):
			err = &MountBoundaryError{Path: path.String()}
		case err != nil:
			var pathErr *fs.PathError
			var mountErr *MountBoundaryError
			if !errors.As(err, &pathErr) && !errors.As(err, &mountErr) {
				err = &fs.PathError{Op: "remove", Path: path.String(), Err: err}
			}
		}
	}()
	fd := int(parent.Fd())
	entry, err := inspectRemovalEntry(parent, name)
	if err != nil {
		return err
	}
	if expected != nil {
		want := expected.Sys().(*syscall.Stat_t)
		if entry.Dev != want.Dev {
			return unix.EXDEV
		}
		if entry.Ino != want.Ino || entry.Mode&unix.S_IFMT != want.Mode&unix.S_IFMT {
			return unix.ESTALE
		}
	}
	flags := 0
	if entry.Mode&unix.S_IFMT == unix.S_IFDIR {
		dir, err := openRemovalDir(parent, name, entry)
		if err != nil {
			return err
		}
		defer dir.Close()
		children, err := dir.Readdirnames(-1)
		if err != nil {
			var pathErr *fs.PathError
			if errors.As(err, &pathErr) {
				return pathErr.Err
			}
			return err
		}
		var first error
		last, below, _ := strings.Cut(lastChild, "/")
		for _, child := range children {
			if child == last {
				continue
			}
			err := removeTreeEntry(ctx, dir, child, &removalPath{parent: path, name: child}, nil, true, "")
			if errors.Is(err, context.Canceled) || errors.Is(err, context.DeadlineExceeded) {
				return err
			}
			if err != nil && first == nil {
				first = err
			}
		}
		if first != nil {
			// Descendants already report their own paths.
			return first
		}
		if slices.Contains(children, last) {
			if err := removeTreeEntry(ctx, dir, last, &removalPath{parent: path, name: last}, nil, true, below); err != nil {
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
