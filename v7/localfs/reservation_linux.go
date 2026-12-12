package localfs

import (
	"errors"
	"os"

	"golang.org/x/sys/unix"
	"golang.org/x/text/cases"
	"golang.org/x/text/unicode/norm"
)

func ReservationPathKey(parent, target string) string {
	dir, err := os.Open(parent)
	if err != nil {
		return target
	}
	defer dir.Close()
	const casefold = 0x40000000 // FS_CASEFOLD_FL, inherited by new directories.
	flags, err := unix.IoctlGetInt(int(dir.Fd()), unix.FS_IOC_GETFLAGS)
	if err == nil && flags&casefold != 0 {
		return cases.Fold().String(norm.NFD.String(target))
	}
	return target
}

func Preallocate(file *os.File, size int64) (bool, error) {
	fd := int(file.Fd())
	var st unix.Statfs_t
	if err := unix.Fstatfs(fd, &st); err != nil {
		return false, err
	}
	if st.Type == unix.BTRFS_SUPER_MAGIC {
		// Preallocated extents must remain reusable for the eventual write.
		const noCopyOnWrite = 0x00800000 // FS_NOCOW_FL
		flags, err := unix.IoctlGetInt(fd, unix.FS_IOC_GETFLAGS)
		if err != nil {
			return false, nil
		}
		if err := unix.IoctlSetPointerInt(fd, unix.FS_IOC_SETFLAGS, flags|noCopyOnWrite); err != nil {
			return false, nil
		}
	}
	err := unix.Fallocate(fd, 0, 0, size)
	if errors.Is(err, unix.ENOTSUP) || errors.Is(err, unix.ENOSYS) || errors.Is(err, unix.EINVAL) {
		return false, nil
	}
	if err != nil {
		return false, err
	}
	return hasAllocatedBlocks(file, size)
}
