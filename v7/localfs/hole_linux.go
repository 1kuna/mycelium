package localfs

import (
	"os"

	"golang.org/x/sys/unix"
)

// PunchHole deallocates file blocks without changing their logical offsets.
func PunchHole(file *os.File, offset, length int64) error {
	return unix.Fallocate(int(file.Fd()), unix.FALLOC_FL_PUNCH_HOLE|unix.FALLOC_FL_KEEP_SIZE, offset, length)
}
