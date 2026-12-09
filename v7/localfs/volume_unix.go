//go:build darwin || linux

package localfs

import (
	"fmt"
	"os"
	"syscall"

	"golang.org/x/sys/unix"
)

func Usage(path string) (free, total uint64, err error) {
	var st unix.Statfs_t
	if err := unix.Statfs(path, &st); err != nil {
		return 0, 0, err
	}
	return uint64(st.Bavail) * uint64(st.Bsize), uint64(st.Blocks) * uint64(st.Bsize), nil
}

func Volume(path string) (string, error) {
	var st unix.Statfs_t
	if err := unix.Statfs(path, &st); err != nil {
		return "", err
	}
	return fmt.Sprintf("%x:%x", st.Fsid.Val[0], st.Fsid.Val[1]), nil
}

func Device(path string) (uint64, error) {
	info, err := os.Stat(path)
	if err != nil {
		return 0, err
	}
	return uint64(info.Sys().(*syscall.Stat_t).Dev), nil
}

// HandleDevice identifies the already opened directory without resolving its path.
func HandleDevice(f *os.File) (uint64, error) {
	info, err := f.Stat()
	if err != nil {
		return 0, err
	}
	return uint64(info.Sys().(*syscall.Stat_t).Dev), nil
}

func HandleUsage(f *os.File) (free, total uint64, id string, err error) {
	var st unix.Statfs_t
	if err := unix.Fstatfs(int(f.Fd()), &st); err != nil {
		return 0, 0, "", err
	}
	return uint64(st.Bavail) * uint64(st.Bsize), uint64(st.Blocks) * uint64(st.Bsize),
		fmt.Sprintf("%x:%x", st.Fsid.Val[0], st.Fsid.Val[1]), nil
}
