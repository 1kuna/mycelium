package localfs

import (
	"os"

	"golang.org/x/sys/unix"
)

func HandleReadOnly(f *os.File) (bool, error) {
	var st unix.Statfs_t
	err := unix.Fstatfs(int(f.Fd()), &st)
	return st.Flags&unix.MNT_RDONLY != 0, err
}
