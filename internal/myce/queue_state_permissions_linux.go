package myce

import (
	"errors"
	"fmt"
	"os"

	"golang.org/x/sys/unix"
)

func removeQueueACL(file *os.File, directory bool) error {
	remove := func(attribute string) error {
		err := unix.Fremovexattr(int(file.Fd()), attribute)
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
