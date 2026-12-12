//go:build darwin || linux

package memberfs

import (
	"errors"
	"fmt"
	"os"
	"syscall"

	"golang.org/x/sys/unix"
)

const attemptAttr = "user.mycelium.bootstrap"

func MarkAttempt(f *os.File, token string) error {
	return unix.Fsetxattr(int(f.Fd()), attemptAttr, []byte(token), unix.XATTR_CREATE)
}

func CheckAttempt(f *os.File, token string) error {
	value := make([]byte, len(token))
	n, err := unix.Fgetxattr(int(f.Fd()), attemptAttr, value)
	if errors.Is(err, missingAttribute) {
		return errors.Join(ErrUnmarked, err)
	}
	if err != nil {
		return err
	}
	if string(value[:n]) != token {
		return ErrAttempt
	}
	return nil
}

func LockIdentity(f *os.File) (string, error) {
	info, err := f.Stat()
	if err != nil {
		return "", err
	}
	st := info.Sys().(*syscall.Stat_t)
	return fmt.Sprintf("%x-%x", st.Dev, st.Ino), nil
}

func unsupported(err error) bool { return errors.Is(err, unix.ENOTSUP) }

func diskFull(err error) bool {
	return errors.Is(err, unix.ENOSPC) || errors.Is(err, unix.EDQUOT)
}
