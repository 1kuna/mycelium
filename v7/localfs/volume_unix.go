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
	id, _, err := VolumeState(path)
	return id, err
}

// VolumeState includes mount flags so a remount can invalidate a filesystem proof.
func VolumeState(path string) (id string, flags uint64, err error) {
	var st unix.Statfs_t
	if err := unix.Statfs(path, &st); err != nil {
		return "", 0, err
	}
	return fmt.Sprintf("%x:%x", st.Fsid.Val[0], st.Fsid.Val[1]), uint64(st.Flags), nil
}

func Device(path string) (uint64, error) {
	info, err := os.Stat(path)
	if err != nil {
		return 0, err
	}
	return uint64(info.Sys().(*syscall.Stat_t).Dev), nil
}

// AllocatedBytes reports the device and allocated blocks of a uniquely
// linked regular file. Directory metadata does not earn a credit.
func AllocatedBytes(_ string, info os.FileInfo) (device, bytes uint64) {
	st := info.Sys().(*syscall.Stat_t)
	device = uint64(st.Dev)
	if info.Mode().IsRegular() && st.Nlink == 1 && st.Blocks > 0 {
		bytes = uint64(st.Blocks) * 512
	}
	return device, bytes
}
