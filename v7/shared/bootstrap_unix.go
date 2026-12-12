//go:build darwin || linux

package shared

import (
	"os"

	"golang.org/x/sys/unix"
)

const attemptAttr = "user.mycelium.bootstrap"

func markAttempt(f *os.File, token string) error {
	return unix.Fsetxattr(int(f.Fd()), attemptAttr, []byte(token), unix.XATTR_CREATE)
}

func checkAttempt(f *os.File, token string) error {
	value := make([]byte, len(token))
	n, err := unix.Fgetxattr(int(f.Fd()), attemptAttr, value)
	if err != nil {
		return err
	}
	if string(value[:n]) != token {
		return ErrInvalidBootstrap
	}
	return nil
}
