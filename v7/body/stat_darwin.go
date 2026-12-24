package body

import (
	"os"
	"syscall"
)

func lstat(p string) (m *Meta, err error) {
	var s syscall.Stat_t
	if err := syscall.Lstat(p, &s); err != nil {
		return nil, err
	}
	m = &Meta{Mode: uint32(s.Mode), UID: s.Uid, GID: s.Gid, Nlink: uint32(s.Nlink), Size: s.Size, Mtime: s.Mtimespec.Nano(), Ctime: s.Ctimespec.Nano(), Ino: s.Ino}
	if m.Mode&syscall.S_IFMT == syscall.S_IFLNK {
		m.Link, err = os.Readlink(p)
	}
	return m, err
}
