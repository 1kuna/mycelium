//go:build darwin || linux

package runtime

import (
	"errors"
	"fmt"
	"io"
	"os"
	"sync/atomic"

	"golang.org/x/sys/unix"
)

const testScratchEnv = "MYCE_TEST_SCRATCH"

var testChild bool

// RunTestChild gives fixture supervisors the lifetime of the outer suite,
// including when a fixture replaces its worker to test adoption.
func RunTestChild() {
	testChild = true
	RunChild()
}

func watchTestSuite(path string, ctl io.Closer, done <-chan struct{}, suiteEnded *atomic.Bool) error {
	folder, err := os.OpenFile(path, unix.O_DIRECTORY|unix.O_NOFOLLOW, 0)
	if err != nil {
		return fmt.Errorf("open test suite scratch: %w", err)
	}
	go func() {
		defer folder.Close()
		for {
			err := unix.Flock(int(folder.Fd()), unix.LOCK_SH)
			if errors.Is(err, unix.EINTR) {
				continue
			}
			if err != nil {
				fmt.Fprintln(os.Stderr, "mycelium runtime: lock test suite scratch:", err)
				return
			}
			break
		}
		// EOF asks the confined launcher to end its members. It already
		// handles XPU jobs cooperatively. Hold the scratch lock until exit.
		suiteEnded.Store(true)
		_ = ctl.Close()
		<-done
	}()
	return nil
}
