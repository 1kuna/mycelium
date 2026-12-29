//go:build linux

package localfs

import (
	"os"

	"golang.org/x/sys/unix"
)

// Clone makes dst a copy-on-write clone of src (btrfs, XFS reflink).
func Clone(src, dst string) error {
	s, err := os.Open(src)
	if err != nil {
		return err
	}
	defer s.Close()
	return CloneFile(s, dst)
}

// CloneFile makes a copy-on-write clone from an open file.
func CloneFile(src *os.File, dst string) error {
	d, err := os.OpenFile(dst, os.O_CREATE|os.O_EXCL|os.O_WRONLY, 0o644)
	if err != nil {
		return err
	}
	err = unix.IoctlFileClone(int(d.Fd()), int(src.Fd()))
	if cerr := d.Close(); err == nil {
		err = cerr
	}
	if err != nil {
		os.Remove(dst)
	}
	return err
}
