package myce

import (
	"errors"
	"fmt"
	"net/url"
	"os"
	"path/filepath"
	"syscall"
)

func prepareQueueState(database string) error {
	parent, uploads := filepath.Dir(database), database+".uploads"
	if err := CheckStateRoots(parent, uploads); err != nil {
		return err
	}
	if err := os.MkdirAll(parent, 0700); err != nil {
		return err
	}
	if err := privateQueueDirectories(database); err != nil {
		return err
	}
	return markStateRoots(parent, uploads)
}

// The configured directory holds the lock and default roots. SQLite places
// its WAL beside the resolved database, which may have a different parent.
func privateQueueDirectories(database string) error {
	parent, err := filepath.EvalSymlinks(filepath.Dir(database))
	if err != nil {
		return err
	}
	if err := tightenQueuePath(parent, os.ModeDir|0700); err != nil {
		return err
	}
	resolved, err := resolveQueueDatabase(database)
	if err != nil {
		return fmt.Errorf("resolve queue database %s: %w", database, err)
	}
	if dir := filepath.Dir(resolved); dir != parent {
		if err := tightenQueuePath(dir, os.ModeDir|0700); err != nil {
			return err
		}
	}
	for _, dir := range []string{database + ".uploads", database + ".files", database + ".joining"} {
		if _, err := os.Lstat(dir); errors.Is(err, os.ErrNotExist) {
			continue
		} else if err != nil {
			return err
		}
		resolved, err := filepath.EvalSymlinks(dir)
		if err != nil {
			return err
		}
		if err := tightenQueuePath(resolved, os.ModeDir|0700); err != nil {
			return err
		}
	}
	return nil
}

// Resolve each symlink's parent before inspecting its final component. The
// database file can be absent on first start, but its parent must exist.
func resolveQueueDatabase(path string) (string, error) {
	for range 255 { // Match filepath.EvalSymlinks' limit for symlink chains.
		dir, name := filepath.Split(path)
		if name == "" {
			return "", errors.New("expected a database filename")
		}
		if dir == "" {
			dir = "."
		}
		parent, err := filepath.EvalSymlinks(dir)
		if err != nil {
			return "", err
		}
		path = filepath.Join(parent, name)
		info, err := os.Lstat(path)
		if errors.Is(err, os.ErrNotExist) {
			return path, nil
		}
		if err != nil {
			return "", withStateDirectoryOwner(parent, err)
		}
		if info.Mode()&os.ModeSymlink == 0 {
			return path, nil
		}
		path, err = os.Readlink(path)
		if err != nil {
			return "", err
		}
		if !filepath.IsAbs(path) {
			// Preserve ".." following a directory symlink for the next walk.
			path = parent + string(filepath.Separator) + path
		}
	}
	return "", errors.New("too many database symlinks")
}

// Queue databases and their sidecars hold credentials. SQLite creates new
// sidecars with the database mode. Tighten existing files before SQLite
// takes locks, since closing another descriptor can release its POSIX locks.
func privateQueueFiles(dsn string) error {
	path := dsn
	if u, err := url.Parse(dsn); err == nil && u.Scheme == "file" {
		path = u.Path
	}
	if path == "" || path == ":memory:" {
		return nil
	}
	path, err := resolveQueueDatabase(path)
	if err != nil {
		return fmt.Errorf("resolve queue database %s: %w", dsn, err)
	}
	// Create the database privately before SQLite opens it. An existing
	// database and all sidecars use the same permission-only open below.
	file, err := os.OpenFile(path, os.O_WRONLY|os.O_CREATE|os.O_EXCL, 0600)
	if err == nil {
		if err := file.Close(); err != nil {
			return err
		}
	} else if !errors.Is(err, os.ErrExist) {
		return fmt.Errorf("create queue database %s: %w", path, withStateDirectoryOwner(filepath.Dir(path), err))
	}
	if err := tightenQueuePath(path, 0600); err != nil {
		return err
	}
	for _, suffix := range []string{"-wal", "-shm", "-journal"} {
		if err := tightenQueuePath(path+suffix, 0600); err != nil && !errors.Is(err, os.ErrNotExist) {
			return err
		}
	}
	return nil
}

// Open the resolved path without following a replacement symlink. Apply the
// mode and remove ACLs on the same descriptor whose owner we checked.
func tightenQueuePath(path string, mode os.FileMode) (err error) {
	file, err := openQueuePathForPermissions(path)
	if err != nil {
		if info, statErr := os.Lstat(path); statErr == nil {
			return fmt.Errorf("open queue state path %s (owner uid %d): %w", path, info.Sys().(*syscall.Stat_t).Uid, err)
		}
		return fmt.Errorf("open queue state path %s: %w", path, err)
	}
	defer file.Close()
	info, err := file.Stat()
	if err != nil {
		return fmt.Errorf("stat queue state path %s: %w", path, err)
	}
	uid := int(info.Sys().(*syscall.Stat_t).Uid)
	defer func() {
		if err != nil {
			err = fmt.Errorf("tighten queue state path %s (owner uid %d): %w", path, uid, err)
		}
	}()
	if uid != os.Geteuid() {
		return fmt.Errorf("must be owned by queue uid %d", os.Geteuid())
	}
	if info.Mode().Type() != mode.Type() {
		return errors.New("unexpected file type")
	}
	// On Linux the group mode bits represent the ACL mask. Clear them
	// before removing the ACL so they never become owning-group grants.
	if info.Mode() != mode {
		if err := chmodQueuePath(file, mode.Perm()); err != nil {
			return fmt.Errorf("set mode %04o: %w", mode.Perm(), err)
		}
	}
	if err := removeQueueACL(file, mode.IsDir()); err != nil {
		return err
	}
	current, err := os.Lstat(path)
	if err != nil {
		return fmt.Errorf("verify queue state path: %w", err)
	}
	if !os.SameFile(info, current) || current.Mode() != mode {
		return fmt.Errorf("could not verify the path and mode %04o", mode.Perm())
	}
	return nil
}
