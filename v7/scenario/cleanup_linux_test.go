package scenario

import (
	"errors"
	"os"
	"os/exec"
	"sync"
	"syscall"
	"testing"

	"golang.org/x/sys/unix"
)

func TestWorkerCleanupPreservesMountedFiles(t *testing.T) {
	if mountNamespace(t) {
		checkMountedCleanup(t, mountCleanupFixture)
	}
}

func mountNamespace(t *testing.T) bool {
	t.Helper()
	const child = "MYCE_TEST_PRIVATE_MOUNT_NAMESPACE"
	if os.Getenv(child) != t.Name() {
		exe, err := os.Executable()
		if err != nil {
			t.Fatal(err)
		}
		cmd := exec.CommandContext(t.Context(), exe, "-test.run=^"+t.Name()+"$", "-test.timeout=75s", "-test.v")
		cmd.Env = append(os.Environ(), child+"="+t.Name())
		cmd.SysProcAttr = &syscall.SysProcAttr{
			Cloneflags:                 unix.CLONE_NEWUSER | unix.CLONE_NEWNS,
			UidMappings:                []syscall.SysProcIDMap{{ContainerID: 0, HostID: os.Getuid(), Size: 1}},
			GidMappings:                []syscall.SysProcIDMap{{ContainerID: 0, HostID: os.Getgid(), Size: 1}},
			GidMappingsEnableSetgroups: false,
		}
		out, err := cmd.CombinedOutput()
		if errors.Is(err, syscall.EPERM) && cmd.Process == nil {
			t.Skipf("private user and mount namespaces unavailable: %v", err)
		}
		t.Logf("%s", out)
		if err != nil {
			t.Fatal(err)
		}
		return false
	}
	if err := unix.Mount("", "/", "", unix.MS_REC|unix.MS_PRIVATE, ""); err != nil {
		t.Fatal(err)
	}
	return true
}

func mountCleanupFixture(t *testing.T, target string) func() {
	t.Helper()
	if err := unix.Mount("tmpfs", target, "tmpfs", 0, "size=1m"); err != nil {
		t.Fatal(err)
	}
	detach := sync.OnceFunc(func() {
		if err := unix.Unmount(target, 0); err != nil {
			t.Error(err)
			_ = unix.Unmount(target, unix.MNT_DETACH)
		}
	})
	t.Cleanup(detach)
	return detach
}
