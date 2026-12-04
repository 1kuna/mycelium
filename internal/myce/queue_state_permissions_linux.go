package myce

import (
	"errors"
	"fmt"
	"os"

	"golang.org/x/sys/unix"
)

func checkQueueDirectoryACL(dir *os.File, info os.FileInfo) error {
	check := func(attribute string) error {
		_, err := unix.Fgetxattr(int(dir.Fd()), attribute, nil)
		switch {
		case err == nil:
			return errors.New("ACL can grant access to other users; remove the ACL")
		case errors.Is(err, unix.ENODATA), errors.Is(err, unix.ENOTSUP):
			return nil
		default:
			return fmt.Errorf("inspect ACL: %w", err)
		}
	}
	// The group mode bits contain the POSIX ACL mask. A zero mask disables
	// every named user and group entry. A default ACL can affect new files.
	if info.Mode().Perm()&0070 != 0 {
		if err := check("system.posix_acl_access"); err != nil {
			return err
		}
	}
	return check("system.posix_acl_default")
}
