package localfs

import (
	"errors"
	"fmt"
	"io/fs"
	"os"

	"golang.org/x/sys/unix"
)

const removalStatFlags = unix.AT_SYMLINK_NOFOLLOW | unix.AT_NO_AUTOMOUNT

func inspectRemovalEntry(parent *os.File, name string) (st unix.Stat_t, err error) {
	// Even metadata lookups should avoid a mounted directory. Besides
	// catching file bind mounts, this avoids querying a stale network mount.
	fd, err := unix.Openat2(int(parent.Fd()), name, &unix.OpenHow{
		Flags:   unix.O_PATH | unix.O_NOFOLLOW | unix.O_CLOEXEC,
		Resolve: unix.RESOLVE_NO_XDEV | unix.RESOLVE_NO_SYMLINKS,
	})
	if err != nil {
		return st, err
	}
	defer unix.Close(fd)
	err = unix.Fstat(fd, &st)
	return st, err
}

func openRemovalDir(parent *os.File, name, path string, expected unix.Stat_t) (*os.File, error) {
	// Bind mounts may have the same device and inode as the covered
	// directory. Make the kernel refuse every mount crossing in the lookup.
	fd, err := unix.Openat2(int(parent.Fd()), name, &unix.OpenHow{
		Flags:   unix.O_PATH | unix.O_DIRECTORY | unix.O_CLOEXEC,
		Resolve: unix.RESOLVE_NO_XDEV | unix.RESOLVE_NO_SYMLINKS,
	})
	if err != nil {
		return nil, err
	}
	defer unix.Close(fd)
	var opened unix.Stat_t
	if err := unix.Fstat(fd, &opened); err != nil {
		return nil, err
	}
	if opened.Dev != expected.Dev || opened.Ino != expected.Ino {
		return nil, unix.ESTALE
	}
	if mode := uint32(opened.Mode) & 0o7777; mode&0o500 != 0o500 {
		err := unix.Fchmodat(fd, "", mode|0o700, unix.AT_EMPTY_PATH)
		if errors.Is(err, fs.ErrInvalid) || errors.Is(err, unix.ENOSYS) || errors.Is(err, unix.EOPNOTSUPP) {
			// Older kernels can address the same pinned inode through
			// its procfs descriptor link.
			_ = unix.Chmod(fmt.Sprintf("/proc/self/fd/%d", fd), mode|0o700)
		}
	}
	readFD, err := unix.Openat2(fd, ".", &unix.OpenHow{
		Flags:   unix.O_RDONLY | unix.O_DIRECTORY | unix.O_CLOEXEC,
		Resolve: unix.RESOLVE_NO_XDEV | unix.RESOLVE_NO_SYMLINKS,
	})
	if err != nil {
		return nil, err
	}
	return os.NewFile(uintptr(readFD), path), nil
}
