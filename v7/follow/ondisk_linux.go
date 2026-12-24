package follow

import (
	"os"

	"golang.org/x/sys/unix"
)

// onDisk makes sure that what was written to files, which are on one disk, is
// there before anything that is written after this.
func onDisk(files []*os.File) error { return unix.Syncfs(int(files[0].Fd())) }
