//go:build !windows

package follow

import (
	"errors"
	"syscall"
)

func errno(err error) int {
	var e syscall.Errno
	if errors.As(err, &e) {
		return int(e)
	}
	return int(syscall.EIO)
}
