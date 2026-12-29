//go:build darwin

package localfs

import (
	"os"

	"golang.org/x/sys/unix"
)

// Clone makes dst a copy-on-write clone of src (APFS).
func Clone(src, dst string) error { return unix.Clonefile(src, dst, unix.CLONE_NOFOLLOW) }

// CloneFile makes a copy-on-write clone from an open file.
func CloneFile(src *os.File, dst string) error {
	return unix.Fclonefileat(int(src.Fd()), unix.AT_FDCWD, dst, unix.CLONE_NOOWNERCOPY)
}
