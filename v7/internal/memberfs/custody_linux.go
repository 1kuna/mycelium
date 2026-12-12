package memberfs

import (
	"fmt"
	"os"
	"syscall"

	"golang.org/x/sys/unix"
)

func incarnation(root *os.Root, name string, info os.FileInfo) (string, error) {
	// Closing a second descriptor for the database would drop this
	// process's POSIX SQLite locks. Stat relative to the pinned directory.
	dir, err := root.Open(".")
	if err != nil {
		return "", err
	}
	defer dir.Close()
	var st unix.Statx_t
	const mask = unix.STATX_INO | unix.STATX_BTIME
	if err := unix.Statx(int(dir.Fd()), name, unix.AT_SYMLINK_NOFOLLOW, mask, &st); err != nil {
		return "", err
	}
	if st.Mask&mask != mask || st.Btime.Sec == 0 {
		return "", errNoBirth
	}
	actual := info.Sys().(*syscall.Stat_t)
	if st.Ino != actual.Ino || unix.Mkdev(st.Dev_major, st.Dev_minor) != actual.Dev {
		return "", ErrMemberCopy
	}
	return fmt.Sprintf("%x:%x:%x:%x", actual.Dev, st.Ino, st.Btime.Sec, st.Btime.Nsec), nil
}
