package env

import (
	"context"

	"golang.org/x/sys/unix"
)

func clonePublicTree(_ context.Context, source, dest string) string {
	// Omit CLONE_ACL so a writable view does not copy the shared image's ACL.
	if unix.Clonefile(source, dest, unix.CLONE_NOFOLLOW) == nil {
		return "apfs_clonefile"
	}
	return ""
}
