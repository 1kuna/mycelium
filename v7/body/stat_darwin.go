package body

import (
	"os"
	"syscall"
)

// Lstat describes what is at p on this machine, nil when nothing is.
func Lstat(p string) *Meta {
	var s syscall.Stat_t
	if syscall.Lstat(p, &s) != nil {
		return nil
	}
	m := &Meta{Mode: uint32(s.Mode), UID: s.Uid, GID: s.Gid, Nlink: uint32(s.Nlink), Size: s.Size, Mtime: s.Mtimespec.Nano(), Ctime: s.Ctimespec.Nano(), Ino: s.Ino}
	if m.Mode&syscall.S_IFMT == syscall.S_IFLNK {
		m.Link, _ = os.Readlink(p)
	}
	return m
}

// DatedHere says that this machine's clock dates the changes to p.
func DatedHere(string) bool { return true }

// Born is when what is at p was made, 0 when that is unknown.
func Born(p string) int64 {
	var s syscall.Stat_t
	if syscall.Lstat(p, &s) != nil {
		return 0
	}
	return s.Birthtimespec.Nano()
}
