//go:build darwin || linux

package testhost

import (
	"errors"
	"fmt"
	"io/fs"
	"os"
	"os/exec"
	"path/filepath"
	"strconv"
	"syscall"

	"golang.org/x/sys/unix"
)

// owner holds this process's folder lock. A collected file would release it.
var owner *os.File

// scratch points TMPDIR at a new folder under one parent for this user. The
// folder stays locked while this process lives, and the kernel drops the lock
// however it dies, so an unlocked folder has no owner.
func scratch(temp string) (func(), error) {
	parent := filepath.Join(temp, "myce-test-"+strconv.Itoa(os.Getuid()))
	if err := os.Mkdir(parent, 0700); err != nil && !errors.Is(err, fs.ErrExist) {
		return nil, err
	}
	// Creating and locking a folder is one step to every other run.
	admission, err := lockDir(parent, unix.LOCK_EX)
	if err != nil {
		return nil, err
	}
	defer admission.Close()
	dead, err := unowned(parent)
	if err != nil {
		return nil, err
	}
	dir, err := os.MkdirTemp(parent, "")
	if err != nil {
		return nil, err
	}
	if owner, err = lockDir(dir, unix.LOCK_EX); err != nil {
		return nil, err
	}
	admission.Close()
	for _, folder := range dead {
		if err := remove(folder.Name()); err != nil {
			fmt.Fprintln(os.Stderr, "Mycelium test folder left behind:", err)
		}
		folder.Close()
	}
	sweepBuilds(temp)
	os.Setenv("TMPDIR", dir)
	// Go 1.26's testing.T.TempDir prefers GOTMPDIR. Keep test fixtures
	// in the suite folder even when the outer Go build used another disk.
	os.Setenv("GOTMPDIR", dir)
	os.Setenv(scratchEnv, dir)
	return func() {
		if err := remove(dir); err != nil {
			fmt.Fprintln(os.Stderr, "Mycelium test folder left behind:", err)
		}
		owner.Close()
	}, nil
}

// unowned locks and returns the folders whose process is gone.
func unowned(parent string) ([]*os.File, error) {
	entries, err := os.ReadDir(parent)
	if err != nil {
		return nil, err
	}
	var dead []*os.File
	for _, entry := range entries {
		folder, err := lockDir(filepath.Join(parent, entry.Name()), unix.LOCK_EX|unix.LOCK_NB)
		if errors.Is(err, unix.EWOULDBLOCK) || errors.Is(err, fs.ErrNotExist) {
			continue // in use, or its own run just removed it
		}
		if err != nil {
			return nil, err
		}
		dead = append(dead, folder)
	}
	return dead, nil
}

func lockDir(path string, mode int) (*os.File, error) {
	folder, err := os.OpenFile(path, unix.O_DIRECTORY|unix.O_NOFOLLOW, 0)
	if err != nil {
		return nil, err
	}
	if err := flock(int(folder.Fd()), mode); err != nil {
		folder.Close()
		return nil, err
	}
	return folder, nil
}

// remove deletes a test folder, including read-only directories. It detaches
// a build volume a killed test left mounted and never deletes through a mount.
func remove(root string) error {
	var top syscall.Stat_t
	if err := syscall.Lstat(root, &top); err != nil {
		return err
	}
	err := filepath.WalkDir(root, func(path string, entry fs.DirEntry, err error) error {
		if err != nil || !entry.IsDir() {
			return err
		}
		var info syscall.Stat_t
		if err := syscall.Lstat(path, &info); err != nil {
			return err
		}
		if info.Dev != top.Dev {
			if out, err := exec.Command(detach[0], append(detach[1:], path)...).CombinedOutput(); err != nil {
				return fmt.Errorf("detach %s: %w: %s", path, err, out)
			}
			return fs.SkipDir
		}
		if info.Mode&0700 != 0700 {
			return os.Chmod(path, 0700)
		}
		return nil
	})
	if err != nil {
		return err
	}
	return os.RemoveAll(root)
}

func flock(fd, mode int) error {
	for {
		err := unix.Flock(fd, mode)
		if !errors.Is(err, unix.EINTR) {
			return err
		}
	}
}
