//go:build darwin || linux

package shared

import (
	"fmt"
	"os"
	"syscall"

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

func lockIdentity(f *os.File) (string, error) {
	info, err := f.Stat()
	if err != nil {
		return "", err
	}
	st := info.Sys().(*syscall.Stat_t)
	return fmt.Sprintf("%x-%x", st.Dev, st.Ino), nil
}
