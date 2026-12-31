package localfs

import (
	"errors"
	"fmt"
	"io/fs"
	"os"

	"golang.org/x/sys/unix"
)

const removalRead = unix.O_RDONLY | unix.O_DIRECTORY | unix.O_NOFOLLOW | unix.O_CLOEXEC

func removalMountPoints() ([]string, error) {
	count, err := unix.Getfsstat(nil, unix.MNT_NOWAIT)
	if err != nil {
		return nil, err
	}
	for {
		table := make([]unix.Statfs_t, count+16)
		count, err = unix.Getfsstat(table, unix.MNT_NOWAIT)
		if err != nil {
			return nil, err
		}
		if count >= len(table) {
			continue
		}
		points := make([]string, count)
		for i, mount := range table[:count] {
			points[i] = unix.ByteSliceToString(mount.Mntonname[:])
		}
		return points, nil
	}
}

func inspectRemovalEntry(parent *os.File, name string) (st unix.Stat_t, err error) {
	err = unix.Fstatat(int(parent.Fd()), name, &st, unix.AT_SYMLINK_NOFOLLOW)
	return st, err
}

func openRemovalDir(parent *os.File, name string, expected unix.Stat_t) (*os.File, error) {
	var base unix.Stat_t
	if err := unix.Fstat(int(parent.Fd()), &base); err != nil {
		return nil, err
	}
	if expected.Dev != base.Dev {
		return nil, unix.EXDEV
	}
	// Darwin fcntl.h defines O_SEARCH as O_EXEC | O_DIRECTORY.
	const search = 0x40000000 | unix.O_DIRECTORY | unix.O_NOFOLLOW | unix.O_CLOEXEC
	fd, err := unix.Openat(int(parent.Fd()), name, removalRead, 0)
	searchOnly := errors.Is(err, fs.ErrPermission)
	if searchOnly {
		fd, err = unix.Openat(int(parent.Fd()), name, search, 0)
		if errors.Is(err, fs.ErrPermission) && expected.Mode&0o500 != 0o500 && expected.Uid == uint32(os.Geteuid()) {
			return repairRemovalDir(parent, name, expected)
		}
	}
	if err != nil {
		return nil, err
	}
	dir := os.NewFile(uintptr(fd), name)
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
		readFD, err := unix.Openat(fd, ".", removalRead, 0)
		if err != nil {
			return nil, err
		}
		if err := verifyRemovalDir(int(parent.Fd()), readFD, expected); err != nil {
			unix.Close(readFD)
			return nil, err
		}
		return os.NewFile(uintptr(readFD), name), nil
	}
	return dir, nil
}

func repairRemovalDir(parent *os.File, name string, expected unix.Stat_t) (*os.File, error) {
	current, err := inspectRemovalEntry(parent, name)
	if err != nil {
		return nil, err
	}
	if err := verifyRemovalIdentity(current, expected); err != nil {
		return nil, err
	}
	mode := uint32(current.Mode) & 0o7777
	identity := fmt.Sprintf("/.vol/%d/%d", uint32(expected.Dev), expected.Ino)
	// A locked directory needs a pathname chmod. Darwin translates /.vol
	// back to a path, so a mount arriving during that lookup could have
	// its root mode changed, potentially removing access for other accounts.
	// Only a verified descriptor can be read or traversed.
	const noFollowAny = 0x0800 // AT_SYMLINK_NOFOLLOW_ANY in Darwin's fcntl.h
	if err := unix.Fchmodat(unix.AT_FDCWD, identity, mode|0o700, noFollowAny); err != nil {
		if errors.Is(err, fs.ErrNotExist) {
			current, inspectErr := inspectRemovalEntry(parent, name)
			if inspectErr != nil {
				return nil, inspectErr
			}
			if identityErr := verifyRemovalIdentity(current, expected); identityErr != nil {
				return nil, identityErr
			}
			return nil, fmt.Errorf("cannot resolve directory by volume and file ID: %v", err)
		}
		return nil, err
	}
	fd, err := unix.Openat(int(parent.Fd()), name, removalRead, 0)
	if err == nil {
		if err = verifyRemovalDir(int(parent.Fd()), fd, expected); err == nil {
			return os.NewFile(uintptr(fd), name), nil
		}
		unix.Close(fd)
	}
	// Restore the repaired directory if the original inode can still be
	// opened and verified. An unfamiliar directory gets no further writes.
	if original, openErr := unix.Open(identity, removalRead, 0); openErr == nil {
		defer unix.Close(original)
		if verifyRemovalDir(int(parent.Fd()), original, expected) == nil {
			err = errors.Join(err, unix.Fchmod(original, mode))
		}
	}
	if errors.Is(err, fs.ErrNotExist) {
		return nil, fmt.Errorf("directory changed after permission repair: %v", err)
	}
	return nil, err
}

func verifyRemovalDir(parent, dir int, expected unix.Stat_t) error {
	var opened unix.Stat_t
	if err := unix.Fstat(dir, &opened); err != nil {
		return err
	}
	if err := verifyRemovalIdentity(opened, expected); err != nil {
		return err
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

func verifyRemovalIdentity(current, expected unix.Stat_t) error {
	if current.Dev != expected.Dev {
		return unix.EXDEV
	}
	if current.Ino != expected.Ino || current.Mode&unix.S_IFMT != unix.S_IFDIR {
		return unix.ESTALE
	}
	return nil
}
