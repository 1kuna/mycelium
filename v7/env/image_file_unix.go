//go:build darwin || linux

package env

import (
	"io/fs"
	"syscall"
)

func imageRegularFile(info fs.FileInfo) bool {
	stat, ok := info.Sys().(*syscall.Stat_t)
	return ok && stat.Nlink == 1 && info.Mode()&(fs.ModeSetuid|fs.ModeSetgid) == 0
}
