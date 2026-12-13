package plantrace

import (
	"errors"
	"os"
	"path/filepath"

	"golang.org/x/sys/unix"
)

// Open creates exactly one recording, even across a service restart.
// Pin the parent through verification and creation. Never spill to disk
// if a memory filesystem is missing.
func Open(path string) (*os.File, error) {
	dir, err := os.Open(filepath.Dir(path))
	if err != nil {
		return nil, err
	}
	defer dir.Close()
	fd := int(dir.Fd())
	var fs unix.Statfs_t
	if err := unix.Fstatfs(fd, &fs); err != nil {
		return nil, err
	}
	var st unix.Stat_t
	if err := unix.Fstat(fd, &st); err != nil {
		return nil, err
	}
	if fs.Type != unix.TMPFS_MAGIC || st.Uid != uint32(os.Geteuid()) || st.Mode&0777 != 0700 {
		return nil, errors.New("trace requires a private queue-owned directory on tmpfs")
	}
	out, err := unix.Openat(fd, filepath.Base(path), unix.O_WRONLY|unix.O_CREAT|unix.O_EXCL|unix.O_CLOEXEC, 0600)
	if err != nil {
		return nil, err
	}
	return os.NewFile(uintptr(out), path), nil
}
