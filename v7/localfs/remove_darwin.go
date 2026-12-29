package localfs

import (
	"errors"
	"io/fs"
	"os"

	"golang.org/x/sys/unix"
)

const removalStatFlags = unix.AT_SYMLINK_NOFOLLOW

func inspectRemovalEntry(parent *os.File, name string) (st unix.Stat_t, err error) {
	err = unix.Fstatat(int(parent.Fd()), name, &st, removalStatFlags)
	return st, err
}

func openRemovalDir(parent *os.File, name, path string, expected unix.Stat_t) (*os.File, error) {
	var base unix.Stat_t
	if err := unix.Fstat(int(parent.Fd()), &base); err != nil {
		return nil, err
	}
	if expected.Dev != base.Dev {
		return nil, unix.EXDEV
	}
	const read = unix.O_RDONLY | unix.O_DIRECTORY | unix.O_NOFOLLOW | unix.O_CLOEXEC
	// Darwin fcntl.h defines O_SEARCH as O_EXEC | O_DIRECTORY.
	const search = 0x40000000 | unix.O_DIRECTORY | unix.O_NOFOLLOW | unix.O_CLOEXEC
	fd, err := unix.Openat(int(parent.Fd()), name, read, 0)
	searchOnly := errors.Is(err, fs.ErrPermission)
	if searchOnly {
		fd, err = unix.Openat(int(parent.Fd()), name, search, 0)
	}
	if err != nil {
		return nil, err
	}
	dir := os.NewFile(uintptr(fd), path)
	if err := verifyRemovalDir(int(parent.Fd()), fd, expected); err != nil {
		dir.Close()
		return nil, err
	}
	mode := os.FileMode(expected.Mode & 0o777)
	if mode&0o500 != 0o500 {
		// Use only the checked descriptor. The job account may own this
		// directory and the worker can have access solely through an ACL.
		_ = dir.Chmod(mode | 0o700)
	}
	if searchOnly {
		defer dir.Close()
		readFD, err := unix.Openat(fd, ".", read, 0)
		if err != nil {
			return nil, err
		}
		if err := verifyRemovalDir(int(parent.Fd()), readFD, expected); err != nil {
			unix.Close(readFD)
			return nil, err
		}
		return os.NewFile(uintptr(readFD), path), nil
	}
	return dir, nil
}

func verifyRemovalDir(parent, dir int, expected unix.Stat_t) error {
	var opened unix.Stat_t
	if err := unix.Fstat(dir, &opened); err != nil {
		return err
	}
	if opened.Dev != expected.Dev {
		return unix.EXDEV
	}
	if opened.Ino != expected.Ino {
		return unix.ESTALE
	}
	var parentFS, childFS unix.Statfs_t
	if err := unix.Fstatfs(parent, &parentFS); err != nil {
		return err
	}
	if err := unix.Fstatfs(dir, &childFS); err != nil {
		return err
	}
	if parentFS.Fsid != childFS.Fsid {
		return unix.EXDEV
	}
	return nil
}
