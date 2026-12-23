//go:build !windows

package startup

import (
	"errors"
	"syscall"
)

func passingHost(err error) bool {
	return errors.Is(err, syscall.EDQUOT) || errors.Is(err, syscall.ESTALE) || errors.Is(err, syscall.EHOSTDOWN)
}
