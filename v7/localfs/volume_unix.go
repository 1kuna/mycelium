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

func AllocationBlockSize(path string) (uint64, error) {
	var st unix.Statfs_t
	if err := unix.Statfs(path, &st); err != nil {
		return 0, err
	}
	return uint64(st.Bsize), nil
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
	return device(info), nil
}

// FileDevice identifies the filesystem of an open file or directory.
func FileDevice(file *os.File) (uint64, error) {
	info, err := file.Stat()
	if err != nil {
		return 0, err
	}
	return device(info), nil
}

func device(info os.FileInfo) uint64 {
	return uint64(info.Sys().(*syscall.Stat_t).Dev)
}

// FileIdentity identifies an open file within its filesystem.
func FileIdentity(file *os.File) ([2]uint64, error) {
	info, err := file.Stat()
	if err != nil {
		return [2]uint64{}, err
	}
	st := info.Sys().(*syscall.Stat_t)
	return [2]uint64{uint64(st.Dev), st.Ino}, nil
}

// hasAllocatedBlocks verifies physical blocks instead of the logical length.
func hasAllocatedBlocks(file *os.File, size int64) (bool, error) {
	info, err := file.Stat()
	if err != nil {
		return false, err
	}
	return info.Sys().(*syscall.Stat_t).Blocks*512 >= size, nil
}

// VolumeUsage measures the filesystem through the held file or directory.
func VolumeUsage(file *os.File) (id string, free, total uint64, err error) {
	var st unix.Statfs_t
	if err := unix.Fstatfs(int(file.Fd()), &st); err != nil {
		return "", 0, 0, err
	}
	id = fmt.Sprintf("%x:%x", st.Fsid.Val[0], st.Fsid.Val[1])
	return id, uint64(st.Bavail) * uint64(st.Bsize), uint64(st.Blocks) * uint64(st.Bsize), nil
}

// Writable reports why names in dir can't be added or removed, if they can't.
func Writable(dir string) error {
	if err := unix.Access(dir, unix.W_OK|unix.X_OK); err != nil {
		return &os.PathError{Op: "write", Path: dir, Err: err}
	}
	return nil
}

// LinkedInode identifies a file that has other names. It is nil for any other.
func LinkedInode(info os.FileInfo) any {
	if st := info.Sys().(*syscall.Stat_t); st.Nlink > 1 {
		return [2]uint64{uint64(st.Dev), st.Ino}
	}
	return nil
}

// OwnedBy reports whether the file belongs to uid.
func OwnedBy(info os.FileInfo, uid int) bool {
	st, ok := info.Sys().(*syscall.Stat_t)
	return ok && int(st.Uid) == uid
}

// Allocated is the disk a file occupies, which can be less than its length.
func Allocated(info os.FileInfo) uint64 {
	return uint64(info.Sys().(*syscall.Stat_t).Blocks) * 512
}
