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

// Lstat describes what is at p on this machine, nil when nothing is.
func Lstat(p string) *Meta {
	var s syscall.Stat_t
	if syscall.Lstat(p, &s) != nil {
		return nil
	}
	m := &Meta{Mode: s.Mode, UID: s.Uid, GID: s.Gid, Nlink: uint32(s.Nlink), Size: s.Size, Mtime: s.Mtim.Nano(), Ctime: s.Ctim.Nano(), Ino: s.Ino}
	if d := uint64(s.Dev); d != rootDev {
		m.Ino ^= d<<48 | d<<20 // two filesystems can use one number
	}
	if m.Mode&syscall.S_IFMT == syscall.S_IFLNK {
		m.Link, _ = os.Readlink(p)
	}
	return m
}
