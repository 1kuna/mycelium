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
