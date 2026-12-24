//go:build !windows

package author

import (
	"io/fs"
	"syscall"

	"golang.org/x/sys/unix"
)

// systemFile reports a file that came with the operating system.
func systemFile(info fs.FileInfo) bool {
	s, ok := info.Sys().(*syscall.Stat_t)
	return ok && s.Uid == 0
}

func writable(dir string) bool { return unix.Access(dir, unix.W_OK) == nil }
