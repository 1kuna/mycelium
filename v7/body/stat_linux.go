package body

import (
	"os"
	"strings"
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

// attrs are what this program may see of a file's extended attributes.
func attrs(p string) map[string]string {
	n, err := unix.Llistxattr(p, nil)
	if err != nil || n == 0 {
		return nil
	}
	names := make([]byte, 64<<10)
	if n, err = unix.Llistxattr(p, names); err != nil || n == 0 {
		return nil
	}
	all, val := map[string]string{}, make([]byte, 64<<10)
	for _, name := range strings.Split(strings.TrimSuffix(string(names[:n]), "\x00"), "\x00") {
		if n, err := unix.Lgetxattr(p, name, val); err == nil {
			all[name] = string(val[:n])
		}
	}
	return all
}

// alive reports whether there is a process, or a group when n is negative.
func alive(n int) (bool, error) {
	err := unix.Kill(n, 0)
	return err != unix.ESRCH, nil
}

func lstat(p string) (m *Meta, err error) {
	var s syscall.Stat_t
	if err := syscall.Lstat(p, &s); err != nil {
		return nil, err
	}
	m = &Meta{Mode: s.Mode, UID: s.Uid, GID: s.Gid, Nlink: uint32(s.Nlink), Size: s.Size, Mtime: s.Mtim.Nano(), Ctime: s.Ctim.Nano(), Ino: s.Ino, Blocks: s.Blocks, Attrs: attrs(p)}
	if d := uint64(s.Dev); d != rootDev {
		m.Ino = onDevice(m.Ino, d)
	}
	if m.Mode&syscall.S_IFMT == syscall.S_IFLNK {
		m.Link, err = os.Readlink(p)
	}
	return m, err
}
