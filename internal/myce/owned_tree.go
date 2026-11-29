package myce

import (
	"context"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"strings"

	"golang.org/x/sys/unix"
)

var errMountBoundary = errors.New("mount boundary")

func mountBoundary(path string) error {
	return fmt.Errorf("refusing tree cleanup at %q: %w", path, errMountBoundary)
}

type cleanupDir struct {
	*os.File
	path  string
	stat  unix.Stat_t
	mount cleanupMount
}

func cleanupAnchor(file *os.File) (cleanupDir, error) {
	path, err := filepath.Abs(file.Name())
	if err != nil {
		return cleanupDir{}, err
	}
	path, err = filepath.EvalSymlinks(path)
	if err != nil {
		return cleanupDir{}, err
	}
	return cleanupDirFromFile(file, path)
}

func cleanupDirFromFile(file *os.File, path string) (cleanupDir, error) {
	dir := cleanupDir{File: file, path: path}
	if err := unix.Fstat(int(file.Fd()), &dir.stat); err != nil {
		return cleanupDir{}, err
	}
	if dir.stat.Mode&unix.S_IFMT != unix.S_IFDIR {
		return cleanupDir{}, fmt.Errorf("%q is not a cleanup directory", file.Name())
	}
	var err error
	dir.mount, err = cleanupMountForFD(int(file.Fd()))
	return dir, err
}

// Open and check one directory component relative to a pinned parent. Each
// chmod, read and child unlink then operates on that same checked descriptor.
func (dir cleanupDir) openChild(name string) (cleanupDir, error) {
	path := filepath.Join(dir.path, name)
	fd, err := unix.Openat(int(dir.Fd()), name, unix.O_RDONLY|unix.O_DIRECTORY|unix.O_NOFOLLOW|unix.O_CLOEXEC, 0)
	if err != nil {
		return cleanupDir{}, &os.PathError{Op: "open cleanup directory", Path: path, Err: err}
	}
	file := os.NewFile(uintptr(fd), path)
	child, err := cleanupDirFromFile(file, path)
	if err == nil && (child.stat.Dev != dir.stat.Dev || child.mount != dir.mount) {
		err = mountBoundary(path)
	}
	if err != nil {
		file.Close()
		return cleanupDir{}, err
	}
	return child, nil
}

// RemoveOwnedTree uses a caller-owned parent as the trusted storage anchor.
// Use removeOwnedTreeAt when the target is deeper in a job-writable tree.
func RemoveOwnedTree(path string) error {
	if path == "" || filepath.Base(filepath.Clean(path)) == "." {
		return fmt.Errorf("invalid cleanup path %q", path)
	}
	return removeOwnedTreeBelow(filepath.Dir(path), path)
}

func removeOwnedTreeBelow(anchor, path string) error {
	name, err := filepath.Rel(anchor, path)
	if err != nil {
		return err
	}
	parent, err := os.Open(anchor)
	if errors.Is(err, os.ErrNotExist) {
		return nil
	}
	if err != nil {
		return err
	}
	defer parent.Close()
	return removeOwnedTreeAt(parent, name)
}

func removeOwnedTreeAt(parent *os.File, name string) error {
	dir, err := cleanupAnchor(parent)
	if err != nil {
		return fmt.Errorf("identify cleanup anchor %q: %w", parent.Name(), err)
	}
	mounts, err := cleanupMountPoints()
	if err != nil {
		return fmt.Errorf("read cleanup mount table: %w", err)
	}
	return dir.removeTree(name, mounts)
}

// checkOwnedTreeMounts previews the same mount-table check used by removal.
func checkOwnedTreeMounts(path string) error {
	parent, err := filepath.Abs(filepath.Dir(path))
	if err != nil {
		return err
	}
	parent, err = filepath.EvalSymlinks(parent)
	if err != nil {
		return err
	}
	mounts, err := cleanupMountPoints()
	if err != nil {
		return err
	}
	return (cleanupDir{path: parent}).checkMounts(filepath.Base(path), mounts, true)
}

// The preflight keeps the whole tree when a mount already exists, including
// file mounts and same-device binds. The descriptor checks remain necessary
// because a mount can appear after the snapshot.
func (dir cleanupDir) checkMounts(name string, mounts []string, descendants bool) error {
	target := filepath.Join(dir.path, name)
	for _, mount := range mounts {
		if mount == target ||
			(pathBelow(dir.path, mount) && pathBelow(mount, target)) ||
			(descendants && pathBelow(target, mount)) {
			return mountBoundary(mount)
		}
	}
	return nil
}

func pathBelow(parent, child string) bool {
	return child != parent && strings.HasPrefix(child, strings.TrimSuffix(parent, string(os.PathSeparator))+string(os.PathSeparator))
}

func (dir cleanupDir) removeTree(name string, mounts []string) error {
	if !filepath.IsLocal(name) || filepath.Clean(name) != name || name == "." {
		return fmt.Errorf("invalid cleanup entry %q", name)
	}
	if err := dir.checkMounts(name, mounts, true); err != nil {
		return err
	}
	err := dir.removeRelative(name)
	if errors.Is(err, os.ErrNotExist) {
		return nil
	}
	return err
}

func (dir cleanupDir) removeRelative(name string) error {
	parent, rest, nested := strings.Cut(name, string(os.PathSeparator))
	if !nested {
		return dir.removeChild(name)
	}
	child, err := dir.openChild(parent)
	if err != nil {
		return err
	}
	defer child.Close()
	return child.removeRelative(rest)
}

func (dir cleanupDir) removeChild(name string) error {
	// unlinkat cannot follow a symlink or unlink a live mount. Try leaves
	// first, so we never need to open a FIFO, device or mounted regular file.
	fd := int(dir.Fd())
	err := unix.Unlinkat(fd, name, 0)
	switch {
	case err == nil, errors.Is(err, os.ErrNotExist):
		return nil
	case errors.Is(err, unix.EBUSY):
		return mountBoundary(filepath.Join(dir.Name(), name))
	case errors.Is(err, unix.EISDIR), errors.Is(err, unix.EPERM):
		// Darwin returns EPERM for directories.
	default:
		return &os.PathError{Op: "unlink cleanup entry", Path: filepath.Join(dir.Name(), name), Err: err}
	}

	child, openErr := dir.openChild(name)
	switch {
	case errors.Is(openErr, os.ErrNotExist):
		return nil
	case errors.Is(openErr, unix.ENOTDIR):
		return &os.PathError{Op: "unlink cleanup entry", Path: filepath.Join(dir.Name(), name), Err: err}
	case openErr != nil:
		return openErr
	}
	defer child.Close()

	// Staged inputs and prepared environments can have read-only directories.
	if child.stat.Mode&0700 != 0700 {
		if err := unix.Fchmod(int(child.Fd()), uint32(child.stat.Mode)&07777|0700); err != nil {
			return &os.PathError{Op: "chmod cleanup directory", Path: child.Name(), Err: err}
		}
	}
	// Read before unlinking: removing entries can invalidate directory offsets.
	names, err := child.Readdirnames(-1)
	if err != nil {
		return err
	}
	for _, entry := range names {
		if err := child.removeChild(entry); err != nil {
			return err
		}
	}
	return dir.removeEmptyChild(name)
}

// allocatedBytes measures only the checked tree. Hard links to one inode
// count once, as in the other worker cache reports.
func (dir cleanupDir) allocatedBytes(ctx context.Context, name string) (int64, error) {
	seen := make(map[uint64]bool)
	var count func(cleanupDir, string) (int64, error)
	count = func(parent cleanupDir, name string) (int64, error) {
		if err := ctx.Err(); err != nil {
			return 0, err
		}
		var stat unix.Stat_t
		err := unix.Fstatat(int(parent.Fd()), name, &stat, unix.AT_SYMLINK_NOFOLLOW)
		if errors.Is(err, os.ErrNotExist) {
			return 0, nil
		}
		if err != nil {
			return 0, err
		}
		if stat.Dev != parent.stat.Dev {
			return 0, mountBoundary(filepath.Join(parent.path, name))
		}
		if stat.Mode&unix.S_IFMT != unix.S_IFDIR {
			if seen[stat.Ino] {
				return 0, nil
			}
			seen[stat.Ino] = true
			return stat.Blocks * 512, nil
		}

		child, err := parent.openChild(name)
		if err != nil {
			return 0, err
		}
		defer child.Close()
		if seen[child.stat.Ino] {
			return 0, nil
		}
		seen[child.stat.Ino] = true
		names, err := child.Readdirnames(-1)
		if err != nil {
			return 0, err
		}
		bytes := child.stat.Blocks * 512
		for _, entry := range names {
			n, err := count(child, entry)
			if err != nil {
				return 0, err
			}
			bytes += n
		}
		return bytes, nil
	}
	return count(dir, name)
}

func (dir cleanupDir) removeEmptyChild(name string) error {
	err := unix.Unlinkat(int(dir.Fd()), name, unix.AT_REMOVEDIR)
	if errors.Is(err, unix.EBUSY) {
		return mountBoundary(filepath.Join(dir.Name(), name))
	}
	if err != nil && !errors.Is(err, os.ErrNotExist) {
		return &os.PathError{Op: "rmdir cleanup entry", Path: filepath.Join(dir.Name(), name), Err: err}
	}
	return nil
}
