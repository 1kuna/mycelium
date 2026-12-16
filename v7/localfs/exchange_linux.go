package localfs

import (
	"errors"

	"golang.org/x/sys/unix"
)

// ExchangeDurable swaps two existing directory names atomically and syncs
// their parents. Both paths must be on the same supporting filesystem.
func ExchangeDurable(a, b string) error {
	if err := unix.Renameat2(unix.AT_FDCWD, a, unix.AT_FDCWD, b, unix.RENAME_EXCHANGE); err != nil {
		return err
	}
	return errors.Join(SyncParent(a), SyncParent(b))
}
