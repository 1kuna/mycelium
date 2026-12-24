package follow

import (
	"encoding/binary"
	"errors"
	"os"
	"unsafe"

	"golang.org/x/sys/unix"
)

// cloneOpen is f as it is now, in a file without a name. It takes no room
// until one of the two changes.
func cloneOpen(f *os.File, at string) (*os.File, error) {
	if err := f.Sync(); err != nil { // before that some of it lies nowhere yet
		return nil, err
	}
	_ = os.Remove(at)
	if err := unix.Fclonefileat(int(f.Fd()), unix.AT_FDCWD, at, 0); err != nil {
		return nil, err
	}
	c, err := os.Open(at)
	return c, errors.Join(err, os.Remove(at))
}

// lies is where the parts of a file lie on the volume. What is written gets a
// new place as long as another file still has the old one, so parts of two
// clones that lie in the same place are the same.
type lies struct{ off, n, at int64 }

func whereItLies(f *os.File) (ls []lies, err error) {
	size, err := f.Seek(0, 2)
	if err != nil {
		return nil, err
	}
	for off := int64(0); off < size; {
		data, err := f.Seek(off, seekData)
		if errors.Is(err, unix.ENXIO) {
			return ls, nil
		}
		if err != nil {
			return nil, err
		}
		end, err := f.Seek(data, seekHole)
		if err != nil {
			return nil, err
		}
		for off = data; off < end; {
			// struct log2phys, packed to four bytes: flags, length, offset
			var b [20]byte
			binary.NativeEndian.PutUint64(b[4:], uint64(end-off))
			binary.NativeEndian.PutUint64(b[12:], uint64(off))
			if err := log2phys(f.Fd(), &b); err != nil {
				return nil, err
			}
			n, at := int64(binary.NativeEndian.Uint64(b[4:])), int64(binary.NativeEndian.Uint64(b[12:]))
			if n <= 0 || at <= 0 {
				return nil, errors.New("the disk doesn't say where a file lies")
			}
			n = min(n, end-off)
			ls = append(ls, lies{off, n, at})
			off += n
		}
	}
	return ls, nil
}

func log2phys(fd uintptr, b *[20]byte) error {
	const log2physExt = 65 // F_LOG2PHYS_EXT
	if _, _, e := unix.Syscall(unix.SYS_FCNTL, fd, log2physExt, uintptr(unsafe.Pointer(b))); e != 0 {
		return e
	}
	return nil
}
