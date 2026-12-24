//go:build !windows

package localfs

import (
	"io/fs"
	"syscall"
)

func owner(st fs.FileInfo) int { return int(st.Sys().(*syscall.Stat_t).Uid) }
