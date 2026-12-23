//go:build darwin || linux

package files

import (
	"os"

	"golang.org/x/sys/unix"
)

func coldUsage(root *os.Root) (free, total uint64, err error) {
	fd, err := root.Open(".")
	if err != nil {
		return 0, 0, err
	}
	defer fd.Close()
	var st unix.Statfs_t
	if err := unix.Fstatfs(int(fd.Fd()), &st); err != nil {
		return 0, 0, err
	}
	const readOnly = 1 // Linux ST_RDONLY and Darwin MNT_RDONLY
	if st.Flags&readOnly != 0 {
		return 0, 0, unix.EROFS
	}
	return uint64(st.Bavail) * uint64(st.Bsize), uint64(st.Blocks) * uint64(st.Bsize), nil
}
