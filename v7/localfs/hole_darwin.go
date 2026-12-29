package localfs

import (
	"os"

	"golang.org/x/sys/unix"
)

// PunchHole deallocates file blocks without changing their logical offsets.
func PunchHole(file *os.File, offset, length int64) error {
	// The leading fields of Fstore_t are ABI-compatible with fpunchhole_t:
	// two unused 32-bit words followed by the offset and length.
	request := unix.Fstore_t{Offset: offset, Length: length}
	return unix.FcntlFstore(file.Fd(), unix.F_PUNCHHOLE, &request)
}
