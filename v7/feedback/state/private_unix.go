//go:build !windows

package state

import (
	"errors"
	"os"
)

func protectDir(dir string) error {
	info, err := os.Lstat(dir)
	if err != nil {
		return err
	}
	if !info.IsDir() || info.Mode().Perm()&0o077 != 0 {
		return errors.New("feedback state must be in a private directory")
	}
	return nil
}
