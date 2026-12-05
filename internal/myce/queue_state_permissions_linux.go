package myce

import (
	"errors"
	"fmt"
	"os"

	"golang.org/x/sys/unix"
)

func openQueuePathForPermissions(path string) (*os.File, error) {
	fd, err := unix.Open(path, unix.O_PATH|unix.O_NOFOLLOW|unix.O_CLOEXEC, 0)
	if err != nil {
		return nil, err
	}
	return os.NewFile(uintptr(fd), path), nil
}

// O_PATH pins the inode without requiring read access. Use the pinned path
// for metadata operations, which cannot use an O_PATH fd directly.
func queuePermissionFDPath(file *os.File) string {
	return fmt.Sprintf("/proc/self/fd/%d", file.Fd())
}

func chmodQueuePath(file *os.File, mode os.FileMode) error {
	return os.Chmod(queuePermissionFDPath(file), mode)
}

func removeQueueACL(file *os.File, directory bool) error {
	path := queuePermissionFDPath(file)
	remove := func(attribute string) error {
		err := unix.Removexattr(path, attribute)
		if err == nil || errors.Is(err, unix.ENODATA) || errors.Is(err, unix.ENOTSUP) {
			return nil
		}
		return fmt.Errorf("remove %s ACL: %w", attribute, err)
	}
	if err := remove("system.posix_acl_access"); err != nil {
		return err
	}
	if directory {
		// Stop default ACLs from being inherited by newly created state.
		return remove("system.posix_acl_default")
	}
	return nil
}
