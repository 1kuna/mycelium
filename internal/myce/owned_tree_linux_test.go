package myce

import (
	"errors"
	"os"
	"os/exec"
	"path/filepath"
	"reflect"
	"strings"
	"syscall"
	"testing"

	"golang.org/x/sys/unix"
)

func TestOwnedTreeParseMountInfo(t *testing.T) {
	table := "20 1 8:1 / / rw - ext4 /dev/example rw\n" +
		`21 20 8:1 /other\040dir /attempt/has\040a\011tab\012and\134slash rw shared:8 - ext4 /dev/example rw` + "\n"
	mounts, err := parseCleanupMountInfo(strings.NewReader(table))
	want := []string{"/", "/attempt/has a\ttab\nand\\slash"}
	if err != nil || !reflect.DeepEqual(mounts, want) {
		t.Fatalf("mounts %q, want %q: %v", mounts, want, err)
	}
	if _, err := parseCleanupMountInfo(strings.NewReader(table + "broken entry\n")); err == nil {
		t.Fatal("accepted a partial mount table")
	}
}

func TestOwnedTreeLinuxMounts(t *testing.T) {
	const isolated = "MYCE_TEST_OWNED_TREE_MOUNT_NAMESPACE"
	namespace, err := os.Readlink("/proc/self/ns/mnt")
	if err != nil {
		t.Fatal(err)
	}
	if parent := os.Getenv(isolated); parent != "" {
		if namespace == parent {
			t.Fatal("test subprocess is still in the parent's mount namespace")
		}
		if err := unix.Mount("", "/", "", unix.MS_REC|unix.MS_PRIVATE, ""); err != nil {
			if errors.Is(err, unix.EPERM) || errors.Is(err, unix.EACCES) {
				t.Skipf("runner cannot make the isolated mount namespace private: %v", err)
			}
			t.Fatalf("make isolated mount namespace private: %v", err)
		}
		t.Run("bind", func(t *testing.T) { testOwnedTreeLinuxMount(t, true, false) })
		t.Run("tmpfs", func(t *testing.T) { testOwnedTreeLinuxMount(t, false, false) })
		t.Run("bind_after_snapshot", func(t *testing.T) { testOwnedTreeLinuxMount(t, true, true) })
		return
	}

	run := func(attrs *syscall.SysProcAttr) ([]byte, error) {
		cmd := exec.Command(os.Args[0], "-test.run=^TestOwnedTreeLinuxMounts$", "-test.v")
		cmd.Env = append(os.Environ(), isolated+"="+namespace)
		cmd.SysProcAttr = attrs
		return cmd.CombinedOutput()
	}
	// First use only a mount namespace when the runner already has the needed
	// capability. Otherwise request an unprivileged user and mount namespace.
	out, err := run(&syscall.SysProcAttr{Cloneflags: unix.CLONE_NEWNS})
	if errors.Is(err, unix.EPERM) || errors.Is(err, unix.EACCES) {
		out, err = run(&syscall.SysProcAttr{
			Cloneflags:  unix.CLONE_NEWUSER | unix.CLONE_NEWNS,
			UidMappings: []syscall.SysProcIDMap{{ContainerID: 0, HostID: os.Getuid(), Size: 1}},
			GidMappings: []syscall.SysProcIDMap{{ContainerID: 0, HostID: os.Getgid(), Size: 1}},
		})
	}
	if errors.Is(err, unix.EPERM) || errors.Is(err, unix.EACCES) {
		t.Skipf("runner cannot create a mount namespace with mount privileges: %v", err)
	}
	if err != nil {
		t.Fatalf("isolated mount test: %v\n%s", err, out)
	}
	if strings.Contains(string(out), "--- SKIP: TestOwnedTreeLinuxMounts (") {
		t.Skipf("isolated mount test:\n%s", out)
	}
	t.Logf("isolated mount test:\n%s", out)
}

func testOwnedTreeLinuxMount(t *testing.T, bind, afterSnapshot bool) {
	t.Helper()
	worker, attempt, at := setupMountedAttempt(t)
	mount := filepath.Join(attempt, "mount here")
	source := t.TempDir()
	sentinel := filepath.Join(mount, "external")
	if bind {
		sentinel = filepath.Join(source, "external")
	}
	createSentinel := func() {
		t.Helper()
		if err := os.Mkdir(sentinel, 0700); err != nil {
			t.Fatal(err)
		}
		if err := os.WriteFile(filepath.Join(sentinel, "kept"), []byte("external data"), 0400); err != nil {
			t.Fatal(err)
		}
		if err := os.Chmod(sentinel, 0500); err != nil {
			t.Fatal(err)
		}
		if bind {
			t.Cleanup(func() { _ = os.Chmod(sentinel, 0700) })
		}
	}
	if bind {
		createSentinel()
	}
	mounted := false
	t.Cleanup(func() {
		if mounted {
			if err := unix.Unmount(mount, unix.MNT_DETACH); err != nil {
				t.Error("detach test mount:", err)
			}
		}
	})
	mountTree := func() {
		t.Helper()
		var err error
		if bind {
			err = unix.Mount(source, mount, "", unix.MS_BIND, "")
		} else {
			err = unix.Mount("tmpfs", mount, "tmpfs", unix.MS_NODEV|unix.MS_NOSUID, "size=64k")
		}
		if errors.Is(err, unix.EPERM) || errors.Is(err, unix.EACCES) {
			t.Skipf("runner cannot mount the isolated test tree: %v", err)
		}
		if err != nil {
			t.Fatal("mount isolated test tree:", err)
		}
		mounted = true
		if !bind {
			createSentinel()
		}
		var parent, mountedFS unix.Stat_t
		if err := errors.Join(unix.Stat(attempt, &parent), unix.Stat(mount, &mountedFS)); err != nil {
			t.Fatal(err)
		}
		if same := parent.Dev == mountedFS.Dev; same != bind {
			t.Fatalf("bind=%t, same-device=%t", bind, same)
		}
	}
	var readMounts func() ([]string, error)
	var staleMounts []string
	if afterSnapshot {
		readMounts = func() ([]string, error) {
			var err error
			staleMounts, err = cleanupMountPoints()
			if err == nil {
				mountTree()
			}
			return staleMounts, err
		}
	} else {
		mountTree()
	}
	assertAttemptMountRefused(t, worker, mount, at, readMounts)
	if afterSnapshot {
		// Exercise the destructive walk's own defense, independently of the
		// collector's guarded accounting.
		parent, err := os.Open(filepath.Dir(attempt))
		if err != nil {
			t.Fatal(err)
		}
		defer parent.Close()
		dir, err := cleanupAnchor(parent)
		if err != nil {
			t.Fatal(err)
		}
		err = dir.removeTree(filepath.Base(attempt), staleMounts)
		if !errors.Is(err, errMountBoundary) {
			t.Fatalf("remover crossed a mount added after preflight: %v", err)
		}
	}
	assertMode(t, sentinel, 0500)
	if data, err := os.ReadFile(filepath.Join(sentinel, "kept")); err != nil || string(data) != "external data" {
		t.Fatalf("collector changed mounted source: %q, %v", data, err)
	}
	if err := unix.Unmount(mount, 0); err != nil {
		t.Fatal(err)
	}
	mounted = false
	assertAttemptCollectedOnRetry(t, worker, attempt, at, nil)
	if bind {
		assertMode(t, sentinel, 0500)
	}
}
