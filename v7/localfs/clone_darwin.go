//go:build darwin

package localfs

import (
	"errors"
	"os"

	"golang.org/x/sys/unix"
)

// Clone makes dst a copy-on-write clone of src (APFS).
func Clone(src, dst string) error { return unix.Clonefile(src, dst, unix.CLONE_NOFOLLOW) }

// CloneFile makes a copy-on-write clone from an open file.
func CloneFile(src *os.File, dst string) error {
	var st unix.Stat_t
	if err := unix.Fstat(int(src.Fd()), &st); err != nil {
		return err
	}
	// The kernel preserves these flags, which can prevent cleanup.
	const locked = unix.UF_IMMUTABLE | unix.UF_APPEND | unix.SF_IMMUTABLE | unix.SF_APPEND | unix.SF_NOUNLINK | unix.SF_RESTRICTED
	if st.Flags&locked != 0 {
		return errors.ErrUnsupported
	}
	return unix.Fclonefileat(int(src.Fd()), unix.AT_FDCWD, dst, unix.CLONE_NOOWNERCOPY)
}
