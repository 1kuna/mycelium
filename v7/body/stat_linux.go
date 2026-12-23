package body

import (
	"os"
	"path/filepath"
	"syscall"

	"golang.org/x/sys/unix"
)

var rootDev = func() uint64 {
	var s syscall.Stat_t
	_ = syscall.Lstat("/", &s)
	return uint64(s.Dev)
}()

// onDevice tells files of two filesystems with one number apart. The top bits
// stay free for guests to mark what isn't a donor's.
func onDevice(ino, dev uint64) uint64 { return (ino ^ dev<<48 ^ dev<<20) &^ (3 << 62) }

// Lstat describes what is at p on this machine, nil when nothing is.
func Lstat(p string) *Meta {
	var s syscall.Stat_t
	if syscall.Lstat(p, &s) != nil {
		return nil
	}
	m := &Meta{Mode: s.Mode, UID: s.Uid, GID: s.Gid, Nlink: uint32(s.Nlink), Size: s.Size, Mtime: s.Mtim.Nano(), Ctime: s.Ctim.Nano(), Ino: s.Ino}
	if d := uint64(s.Dev); d != rootDev {
		m.Ino = onDevice(m.Ino, d)
	}
	if m.Mode&syscall.S_IFMT == syscall.S_IFLNK {
		m.Link, _ = os.Readlink(p)
	}
	return m
}

// DatedHere says that this machine's clock dates the changes to p: that it is
// on a disk or in memory here.
func DatedHere(p string) bool {
	var s syscall.Statfs_t
	if syscall.Statfs(p, &s) != nil {
		// A link that leads nowhere has no answer of its own.
		if syscall.Statfs(filepath.Dir(p), &s) != nil {
			return false
		}
	}
	switch uint32(s.Type) {
	case unix.EXT4_SUPER_MAGIC, unix.XFS_SUPER_MAGIC, unix.BTRFS_SUPER_MAGIC, unix.F2FS_SUPER_MAGIC, unix.TMPFS_MAGIC, unix.OVERLAYFS_SUPER_MAGIC, unix.SQUASHFS_MAGIC, unix.EROFS_SUPER_MAGIC_V1, 0x2fc12fc1: // the last is ZFS
		return true
	}
	return false
}

// Born is when what is at p was made, 0 when its disk doesn't tell.
func Born(p string) int64 {
	var s unix.Statx_t
	if unix.Statx(unix.AT_FDCWD, p, unix.AT_SYMLINK_NOFOLLOW, unix.STATX_BTIME, &s) != nil || s.Mask&unix.STATX_BTIME == 0 {
		return 0
	}
	return s.Btime.Sec*1e9 + int64(s.Btime.Nsec)
}
