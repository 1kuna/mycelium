package myce

import (
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"syscall"

	"golang.org/x/sys/unix"
)

func prepareQueueState(database string) error {
	parent, uploads := filepath.Dir(database), database+".uploads"
	if err := CheckStateRoots(parent, uploads); err != nil {
		return err
	}
	for _, dir := range []string{parent, uploads} {
		if err := os.MkdirAll(dir, 0700); err != nil {
			return err
		}
	}
	if err := privateQueueDirectories(database); err != nil {
		return err
	}
	return markStateRoots(parent, uploads)
}

// The configured directory holds the lock and default roots. SQLite places
// its WAL beside the resolved database, which may have a different parent.
func privateQueueDirectories(database string) error {
	parent := filepath.Dir(database)
	if err := privateQueueDirectory(parent); err != nil {
		return err
	}
	if _, err := os.Lstat(database); err == nil {
		resolved, err := filepath.EvalSymlinks(database)
		if err != nil {
			return fmt.Errorf("resolve queue database %s: %w", database, err)
		}
		if dir := filepath.Dir(resolved); dir != parent {
			if err := privateQueueDirectory(dir); err != nil {
				return err
			}
		}
	} else if !errors.Is(err, os.ErrNotExist) {
		return err
	}
	for _, dir := range []string{database + ".uploads", database + ".files", database + ".joining"} {
		if _, err := os.Lstat(dir); errors.Is(err, os.ErrNotExist) {
			continue
		} else if err != nil {
			return err
		}
		if err := privateQueueDirectory(dir); err != nil {
			return err
		}
	}
	return nil
}

func privateQueueDirectory(path string) error {
	if err := tightenQueueDirectory(path); err != nil {
		return fmt.Errorf("queue state directory %s holds credentials: %w", path, err)
	}
	return nil
}

func tightenQueueDirectory(path string) error {
	resolved, err := filepath.EvalSymlinks(path)
	if err != nil {
		return err
	}
	fd, err := unix.Open(resolved, unix.O_RDONLY|unix.O_DIRECTORY|unix.O_NOFOLLOW|unix.O_CLOEXEC, 0)
	if err != nil {
		return err
	}
	dir := os.NewFile(uintptr(fd), resolved)
	defer dir.Close()
	info, err := dir.Stat()
	if err != nil {
		return err
	}
	uid := int(info.Sys().(*syscall.Stat_t).Uid)
	if uid != os.Geteuid() {
		return fmt.Errorf("owned by uid %d; must be owned by queue uid %d", uid, os.Geteuid())
	}
	if err := checkQueueDirectoryACL(dir, info); err != nil {
		return err
	}
	if info.Mode().Perm() != 0700 {
		if err := dir.Chmod(0700); err != nil {
			return fmt.Errorf("set mode 0700: %w", err)
		}
	}
	current, err := os.Stat(path)
	if err != nil {
		return err
	}
	if !os.SameFile(info, current) || current.Mode().Perm() != 0700 {
		return errors.New("could not verify the directory and mode 0700")
	}
	return nil
}
