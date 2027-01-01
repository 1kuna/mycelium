package install

import (
	"errors"
	"io"
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"sync"
	"testing"

	"mycelium/v7/contract"

	"golang.org/x/sys/unix"
)

func TestLinuxQueueUninstallWithoutOpenat2(t *testing.T) {
	old := checkQueueRemoval
	t.Cleanup(func() { checkQueueRemoval = old })
	for _, unavailable := range []error{unix.ENOSYS, unix.EPERM} {
		t.Run(unavailable.Error(), func(t *testing.T) {
			checkQueueRemoval = func() error { return unavailable }
			root := t.TempDir()
			l, err := localLayout(root, "queue")
			if err != nil {
				t.Fatal(err)
			}
			cfg := contract.NodeConfig{DB: filepath.Join(l.State(), "queue.db"), StateRoot: l.State()}
			keep := filepath.Join(root, "keep")
			for _, path := range []string{filepath.Join(l.State(), "ordinary"), l.Unit(), keep} {
				if err := writeFile(path, []byte("keep"), 0o600); err != nil {
					t.Fatal(err)
				}
			}
			if err := os.Symlink(keep, filepath.Join(l.State(), "outside")); err != nil {
				t.Fatal(err)
			}
			if err := writeJSON(l.Config(), cfg); err != nil {
				t.Fatal(err)
			}
			if err := uninstallCmd(t.Context(), []string{"--root", root, "--role", "queue"}, io.Discard, io.Discard); err != nil {
				t.Fatal(err)
			}
			for _, path := range []string{l.State(), l.Unit(), l.Config()} {
				if _, err := os.Lstat(path); !errors.Is(err, os.ErrNotExist) {
					t.Fatalf("uninstall left %s: %v", path, err)
				}
			}
			if got, err := os.ReadFile(keep); err != nil || string(got) != "keep" {
				t.Fatalf("uninstall affected a file outside queue state: %q, %v", got, err)
			}
		})
	}
}

func TestLinuxQueueUninstallRefusesBindMountedState(t *testing.T) {
	const inNamespace = "MYCE_TEST_REQUIRE_QUEUE_BIND"
	if os.Getenv(inNamespace) != "1" {
		binary, err := os.Executable()
		if err != nil {
			t.Fatal(err)
		}
		cmd := exec.CommandContext(t.Context(), "unshare", "--user", "--map-root-user", "--mount", "--",
			binary, "-test.run=^"+t.Name()+"$", "-test.v")
		cmd.Env = append(os.Environ(), inNamespace+"=1")
		out, err := cmd.CombinedOutput()
		if errors.Is(err, exec.ErrNotFound) || strings.HasPrefix(string(out), "unshare: unshare failed: Operation not permitted") {
			t.Skipf("requires a private mount namespace with bind-mount permission: %v %s", err, out)
		}
		if err != nil {
			t.Fatalf("bind mount test in a private namespace: %v\n%s", err, out)
		}
		t.Logf("%s", out)
		return
	}
	queueUninstallRefusesMount(t, func(target string) func() {
		if err := unix.Mount(t.TempDir(), target, "", unix.MS_BIND, ""); err != nil {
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
