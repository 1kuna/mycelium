//go:build darwin

package localfs

import (
	"errors"
	"os"

	"golang.org/x/sys/unix"
)

// Clone makes dst a copy-on-write clone of src (APFS).
func Clone(src, dst string) error { return unix.Clonefile(src, dst, unix.CLONE_NOFOLLOW) }

// CloneFile makes a copy-on-write clone from an open file, clearing user
// flags that would prevent writes or removing the clone.
func CloneFile(src *os.File, dst string) error {
	var st unix.Stat_t
	if err := unix.Fstat(int(src.Fd()), &st); err != nil {
		return err
	}
	// System flags can leave a clone the submitter cannot clean up.
	if st.Flags&(unix.SF_IMMUTABLE|unix.SF_APPEND|unix.SF_NOUNLINK|unix.SF_RESTRICTED) != 0 {
		return errors.ErrUnsupported
	}
	if err := unix.Fclonefileat(int(src.Fd()), unix.AT_FDCWD, dst, unix.CLONE_NOOWNERCOPY); err != nil {
		return err
	}
	const locked = unix.UF_IMMUTABLE | unix.UF_APPEND
	err := unix.Lstat(dst, &st)
	if err == nil && st.Flags&locked != 0 {
		err = unix.Chflags(dst, int(st.Flags&^locked))
	}
	if err != nil {
		return errors.Join(err, os.Remove(dst))
	}
	return nil
}
