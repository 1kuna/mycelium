package localfs

import (
	"errors"
	"fmt"
	"io/fs"
	"os"
	"strings"

	"golang.org/x/sys/unix"
)

const removalResolve = unix.RESOLVE_NO_XDEV | unix.RESOLVE_NO_SYMLINKS

func removalMountPoints() ([]string, error) {
	data, err := os.ReadFile("/proc/self/mountinfo")
	if err != nil {
		return nil, err
	}
	unescape := strings.NewReplacer(`\040`, " ", `\011`, "\t", `\012`, "\n", `\134`, `\`)
	var points []string
	for line := range strings.SplitSeq(strings.TrimSuffix(string(data), "\n"), "\n") {
		fields := strings.Fields(line)
		if len(fields) < 6 {
			return nil, errors.New("cannot read mount points from mountinfo")
		}
		points = append(points, unescape.Replace(fields[4]))
	}
	return points, nil
}

// CheckRemoveTree verifies that the worker can safely clean up job files.
func CheckRemoveTree() error {
	fd, err := unix.Openat2(unix.AT_FDCWD, ".", &unix.OpenHow{
		Flags:   unix.O_PATH | unix.O_DIRECTORY | unix.O_CLOEXEC,
		Resolve: removalResolve,
	})
	if err != nil {
		return fmt.Errorf("safe job cleanup requires Linux openat2 (kernel 5.6 or newer, allowed by the worker sandbox): %w", err)
	}
	return unix.Close(fd)
}

func inspectRemovalEntry(parent *os.File, name string) (st unix.Stat_t, err error) {
	// Even metadata lookups should avoid a mounted directory. Besides
	// catching file bind mounts, this avoids querying a stale network mount.
	fd, err := unix.Openat2(int(parent.Fd()), name, &unix.OpenHow{
		Flags:   unix.O_PATH | unix.O_NOFOLLOW | unix.O_CLOEXEC,
		Resolve: removalResolve,
	})
	if err != nil {
		return st, err
	}
	defer unix.Close(fd)
	err = unix.Fstat(fd, &st)
	return st, err
}

func openRemovalDir(parent *os.File, name string, expected unix.Stat_t) (*os.File, error) {
	// Bind mounts may have the same device and inode as the covered
	// directory. Make the kernel refuse every mount crossing in the lookup.
	fd, err := unix.Openat2(int(parent.Fd()), name, &unix.OpenHow{
		Flags:   unix.O_PATH | unix.O_DIRECTORY | unix.O_CLOEXEC,
		Resolve: removalResolve,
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
		Resolve: removalResolve,
	})
	if err != nil {
		return nil, err
	}
	return os.NewFile(uintptr(readFD), name), nil
}
