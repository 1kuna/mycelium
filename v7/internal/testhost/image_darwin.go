package testhost

import (
	"fmt"
	"os/exec"
	"path/filepath"
	"sync"
	"testing"
	"time"
)

// MountImage mounts a disposable disk image at target. The returned function
// detaches it once. Cleanup also calls it if the test has not.
func MountImage(t *testing.T, target string) func() {
	t.Helper()
	image := filepath.Join(t.TempDir(), "fixture.dmg")
	for _, args := range [][]string{
		{"create", "-quiet", "-size", "32m", "-fs", "HFS+", "-volname", "MyceFixture", image},
		{"attach", "-quiet", "-nobrowse", "-mountpoint", target, image},
	} {
		if err := hdiutil(args...); err != nil {
			t.Fatal(err)
		}
	}
	detach := sync.OnceFunc(func() {
		if err := DetachImage(image, target); err != nil {
			t.Error(err)
		}
	})
	t.Cleanup(detach)
	return detach
}

// DetachImage waits out a process that briefly holds the image's disk open.
// Such a detach fails after it unmounts the volume, even with -force, and
// leaves the image attached with no mount to name. Mount it again by its
// file, so that a later try can finish.
func DetachImage(image, target string) error {
	for deadline := time.Now().Add(20 * time.Second); ; time.Sleep(250 * time.Millisecond) {
		err := hdiutil("detach", "-quiet", "-force", target)
		if err == nil {
			return nil
		}
		if time.Now().After(deadline) {
			return err
		}
		// The next detach reports the failure if this one matters.
		_ = hdiutil("attach", "-quiet", "-nobrowse", "-mountpoint", target, image)
	}
}

func hdiutil(args ...string) error {
	if out, err := exec.Command("/usr/bin/hdiutil", args...).CombinedOutput(); err != nil {
		return fmt.Errorf("hdiutil %s: %w: %s", args[0], err, out)
	}
	return nil
}
