package body

import (
	"os"
	"syscall"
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
