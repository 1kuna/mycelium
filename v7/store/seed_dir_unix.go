//go:build darwin || linux

package store

import (
	"fmt"
	"os"
	"syscall"
)

func seedDirectoryID(dir *os.Root) (string, error) {
	info, err := dir.Stat(".")
	if err != nil {
		return "", err
	}
	stat := info.Sys().(*syscall.Stat_t)
	return fmt.Sprintf("%x:%x", stat.Dev, stat.Ino), nil
}
