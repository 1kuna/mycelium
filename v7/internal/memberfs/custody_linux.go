package memberfs

import (
	"errors"
	"os"
	"syscall"
	"unsafe"

	"golang.org/x/sys/unix"
)

func volumeUUID(dir *os.File) ([16]byte, error) {
	var fs unix.Statfs_t
	if err := unix.Fstatfs(int(dir.Fd()), &fs); err != nil {
		return [16]byte{}, err
	}
	// Memory and overlay mounts may generate a new UUID on every mount.
	if fs.Type == unix.TMPFS_MAGIC || fs.Type == unix.OVERLAYFS_SUPER_MAGIC {
		return [16]byte{}, ErrVolumeID
	}
	// Linux FS_IOC_GETFSUUID = _IOR(0x15, 0, struct fsuuid2).
	const getFSUUID = 0x80111500
	var result struct {
		length uint8
		uuid   [16]byte
	}
	_, _, errno := unix.Syscall(unix.SYS_IOCTL, dir.Fd(), getFSUUID, uintptr(unsafe.Pointer(&result)))
	if errno == unix.ENOTTY && fs.Type == unix.EXT4_SUPER_MAGIC {
		// Older ext4 kernels expose the same on-disk UUID through
		// EXT4_IOC_GETFSUUID = _IOR('f', 44, struct fsuuid).
		const ext4GetFSUUID = 0x8008662c
		var ext4 struct {
			length, flags uint32
			uuid          [16]byte
		}
		ext4.length = uint32(len(ext4.uuid))
		_, _, errno = unix.Syscall(unix.SYS_IOCTL, dir.Fd(), ext4GetFSUUID, uintptr(unsafe.Pointer(&ext4)))
		if errno != 0 {
			return [16]byte{}, errno
		}
		if ext4.length != uint32(len(ext4.uuid)) {
			return [16]byte{}, ErrVolumeID
		}
		return ext4.uuid, nil
	}
	if errno != 0 {
		return [16]byte{}, errno
	}
	if int(result.length) != len(result.uuid) {
		return [16]byte{}, ErrVolumeID
	}
	return result.uuid, nil
}

func birthTime(dir *os.File, name string, actual *syscall.Stat_t) (int64, int64, error) {
	// Closing a second descriptor for the database would drop this
	// process's POSIX SQLite locks. Stat relative to the pinned directory.
	var st unix.Statx_t
	const mask = unix.STATX_INO | unix.STATX_BTIME
	if err := unix.Statx(int(dir.Fd()), name, unix.AT_SYMLINK_NOFOLLOW, mask, &st); err != nil {
		return 0, 0, errors.Join(ErrBirthTime, err)
	}
	if st.Mask&mask != mask {
		return 0, 0, ErrBirthTime
	}
	if st.Ino != actual.Ino || unix.Mkdev(st.Dev_major, st.Dev_minor) != actual.Dev {
		return 0, 0, ErrMemberCopy
	}
	return st.Btime.Sec, int64(st.Btime.Nsec), nil
}
