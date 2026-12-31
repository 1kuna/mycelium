package install

import (
	"errors"
	"os"
	"sync"
	"testing"

	"golang.org/x/sys/unix"
)

func TestLinuxQueueUninstallRefusesBindMountedState(t *testing.T) {
	queueUninstallRefusesMount(t, func(target string) func() {
		if err := unix.Mount(t.TempDir(), target, "", unix.MS_BIND, ""); err != nil {
			if errors.Is(err, unix.EPERM) && os.Getenv("MYCE_TEST_REQUIRE_QUEUE_BIND") != "1" {
				t.Skip("requires a private mount namespace with bind-mount permission")
			}
			t.Fatal(err)
		}
		return sync.OnceFunc(func() {
			if err := unix.Unmount(target, 0); err != nil {
				t.Error(err)
				_ = unix.Unmount(target, unix.MNT_DETACH)
			}
		})
	})
}
