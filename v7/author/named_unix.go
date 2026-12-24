//go:build !windows

package author

import (
	"io/fs"
	"syscall"
)

// systemFile reports a file that came with the operating system.
func systemFile(info fs.FileInfo) bool {
	s, ok := info.Sys().(*syscall.Stat_t)
	return ok && s.Uid == 0
}
