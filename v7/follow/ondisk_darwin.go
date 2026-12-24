package follow

import (
	"os"

	"golang.org/x/sys/unix"
)

// onDisk makes sure that what was written to files is on the disk before
// anything that is written after this.
func onDisk(files []*os.File) error {
	for _, f := range files {
		if err := unix.Fsync(int(f.Fd())); err != nil {
			return err
		}
	}
	// macOS leaves what was synced in the disk's own cache. One barrier is for
	// everything that is there, and costs a twentieth of emptying it.
	_, err := unix.FcntlInt(files[len(files)-1].Fd(), unix.F_BARRIERFSYNC, 0)
	return err
}
