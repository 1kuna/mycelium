//go:build darwin || linux

package files

import (
	"os"

	"golang.org/x/sys/unix"
)

func coldUsage(root *os.Root) (free, total uint64, err error) {
	st, err := coldVolume(root)
	if err != nil {
		return 0, 0, err
	}
	return uint64(st.Bavail) * uint64(st.Bsize), uint64(st.Blocks) * uint64(st.Bsize), nil
}

func coldAllocation(root *os.Root) (uint64, error) {
	st, err := coldVolume(root)
	return uint64(st.Bsize), err
}

func coldVolume(root *os.Root) (st unix.Statfs_t, err error) {
	fd, err := root.Open(".")
	if err != nil {
		return st, err
	}
	defer fd.Close()
	if err := unix.Fstatfs(int(fd.Fd()), &st); err != nil {
		return st, err
	}
	const readOnly = 1 // Linux ST_RDONLY and Darwin MNT_RDONLY
	if st.Flags&readOnly != 0 {
		return st, unix.EROFS
	}
	return st, nil
}
