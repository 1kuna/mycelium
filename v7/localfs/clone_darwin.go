//go:build darwin

package localfs

import "golang.org/x/sys/unix"

// Clone makes dst a copy-on-write clone of src (APFS).
func Clone(src, dst string) error { return unix.Clonefile(src, dst, unix.CLONE_NOFOLLOW) }
