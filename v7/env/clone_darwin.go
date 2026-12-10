package env

import (
	"context"

	"golang.org/x/sys/unix"
)

func clonePublicTree(_ context.Context, source, dest string) string {
	if unix.Clonefile(source, dest, unix.CLONE_NOFOLLOW) == nil {
		return "apfs_clonefile"
	}
	return ""
}
