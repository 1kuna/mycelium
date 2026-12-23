//go:build darwin || linux

// Package localfs contains the native filesystem operations shared by v7.
package localfs

import (
	"errors"
	"os"

	"golang.org/x/sys/unix"
)

func TryLock(f *os.File) error {
	return unix.Flock(int(f.Fd()), unix.LOCK_EX|unix.LOCK_NB)
}

// TrySharedLock acquires a nonblocking shared lock until the file closes.
func TrySharedLock(f *os.File) error {
	return unix.Flock(int(f.Fd()), unix.LOCK_SH|unix.LOCK_NB)
}

// Unlock releases f's lock at once. Closing f does not: a process being
// started holds a copy of f until it runs its own program.
func Unlock(f *os.File) error { return unix.Flock(int(f.Fd()), unix.LOCK_UN) }

func LockBusy(err error) bool { return errors.Is(err, unix.EWOULDBLOCK) }
