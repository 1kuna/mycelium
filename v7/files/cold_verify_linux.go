package files

import (
	"os"

	"golang.org/x/sys/unix"
)

func openColdRead(root *os.Root, path string, direct bool) (*os.File, []byte, func(), error) {
	if !direct {
		f, err := root.Open(path)
		return f, nil, func() {}, err
	}
	f, err := root.OpenFile(path, os.O_RDONLY|unix.O_DIRECT, 0)
	if err != nil {
		return nil, nil, nil, err
	}
	// Direct I/O requires an aligned buffer. CIFS accepts a short final
	// read for a file that does not end on a block boundary.
	buf, err := unix.Mmap(-1, 0, mib, unix.PROT_READ|unix.PROT_WRITE, unix.MAP_PRIVATE|unix.MAP_ANONYMOUS)
	if err != nil {
		f.Close()
		return nil, nil, nil, err
	}
	return f, buf, func() { _ = unix.Munmap(buf) }, nil
}

func coldUsage(root *os.Root) (free, total uint64, err error) {
	fd, err := root.Open(".")
	if err != nil {
		return 0, 0, err
	}
	defer fd.Close()
	var st unix.Statfs_t
	if err := unix.Fstatfs(int(fd.Fd()), &st); err != nil {
		return 0, 0, err
	}
	if st.Flags&unix.ST_RDONLY != 0 {
		return 0, 0, unix.EROFS
	}
	return st.Bavail * uint64(st.Bsize), st.Blocks * uint64(st.Bsize), nil
}
