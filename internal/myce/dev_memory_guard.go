package myce

import (
	"errors"
	"fmt"
	"io/fs"
	"os"

	"golang.org/x/sys/unix"
)

// Use the same local directory even when the worker and operator have
// different accounts or TMPDIR settings. Only the kernel lock is state.
const devMemoryGuardPath = "/tmp/myce-dev-memory-v1"

func lockDevMemory(path string, mode int) (*os.File, error) {
	const flags = unix.O_RDONLY | unix.O_DIRECTORY | unix.O_NOFOLLOW | unix.O_CLOEXEC
	fd, err := unix.Open(path, flags, 0)
	created := false
	if errors.Is(err, fs.ErrNotExist) {
		err = os.Mkdir(path, 0755)
		if err != nil && !errors.Is(err, fs.ErrExist) {
			return nil, fmt.Errorf("create dev memory guard: %w", err)
		}
		created = err == nil
		fd, err = unix.Open(path, flags, 0)
	}
	if err != nil {
		return nil, fmt.Errorf("open dev memory guard: %w", err)
	}
	f := os.NewFile(uintptr(fd), path)
	// A service's restrictive umask must not hide the marker from an
	// operator running dev under a different account.
	if created {
		if err := f.Chmod(0755); err != nil {
			f.Close()
			return nil, fmt.Errorf("share dev memory guard: %w", err)
		}
	}
	for {
		err = unix.Flock(fd, mode)
		if !errors.Is(err, unix.EINTR) {
			break
		}
	}
	if err != nil {
		f.Close()
		return nil, fmt.Errorf("lock dev memory guard: %w", err)
	}
	return f, nil
}
