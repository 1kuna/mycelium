package scenario

import (
	"bytes"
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
	const launch = "launch"
	const unavailable = "private user and mount namespaces unavailable"
	required := os.Getenv("MYCE_TEST_REQUIRE_FUSE") == "1"
	phase := os.Getenv(child)
	if phase == t.Name() {
		err := unix.Mount("", "/", "", unix.MS_REC|unix.MS_PRIVATE, "")
		// AppArmor can allow the namespace and still deny mounts inside it.
		if errors.Is(err, unix.EACCES) && !required {
			t.Skip(unavailable)
		}
		if err != nil {
			t.Fatal(err)
		}
		return true
	}

	exe, err := os.Executable()
	if err != nil {
		t.Fatal(err)
	}
	cmd := exec.CommandContext(t.Context(), exe, "-test.run=^"+t.Name()+"$", "-test.timeout=75s", "-test.v")
	// The runtime makes its worker process non-dumpable. If earlier tests ran
	// workers in this process, Linux can deny Go's writes to the child UID/GID
	// maps. Exec a clean launcher before requesting the namespaces.
	next := launch
	if phase == launch {
		next = t.Name()
		cmd.SysProcAttr = &syscall.SysProcAttr{
			Cloneflags:                 unix.CLONE_NEWUSER | unix.CLONE_NEWNS,
			UidMappings:                []syscall.SysProcIDMap{{ContainerID: 0, HostID: os.Getuid(), Size: 1}},
			GidMappings:                []syscall.SysProcIDMap{{ContainerID: 0, HostID: os.Getgid(), Size: 1}},
			GidMappingsEnableSetgroups: false,
		}
	}
	cmd.Env = append(os.Environ(), child+"="+next)
	out, err := cmd.CombinedOutput()
	if phase == launch && errors.Is(err, syscall.EPERM) && cmd.Process == nil && !required {
		t.Skipf("%s: %v", unavailable, err)
	}
	t.Logf("%s", out)
	if err != nil {
		t.Fatal(err)
	}
	if phase != launch && bytes.Contains(out, []byte(unavailable)) {
		t.Skip(unavailable)
	}
	return false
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
