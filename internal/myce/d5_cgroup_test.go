package myce

import (
	"errors"
	"os"
	"os/exec"
	"path/filepath"
	"runtime"
	"strings"
	"testing"
)

func TestMemoryCgroupChildrenLinuxIntegration(t *testing.T) {
	if runtime.GOOS != "linux" {
		t.Skip("real child memory caps require Linux; macOS is admission-only")
	}
	root := filepath.Clean(os.Getenv("MYCE_TEST_MEMORY_CGROUP"))
	if !strings.HasPrefix(root, "/sys/fs/cgroup/") {
		t.Skip("requires MYCE_TEST_MEMORY_CGROUP delegated test parent")
	}
	membership, err := os.ReadFile("/proc/self/cgroup")
	if err != nil {
		t.Fatal(err)
	}
	if !strings.Contains(string(membership), "0::"+strings.TrimPrefix(filepath.Join(root, "worker"), "/sys/fs/cgroup")+"\n") {
		t.Skip("runner must be in the supplied parent's worker leaf")
	}
	c, err := delegateMemory(osMemoryFS{}, root, os.Getpid())
	if err != nil {
		t.Fatal(err)
	}
	parent, err := c.create("attempt-children-"+ID(), 256<<20, 0)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() {
		if _, err := os.Stat(parent.path); err == nil {
			if err := parent.cleanup(RealClock{}); err != nil {
				t.Error(err)
			}
		}
	})
	children, err := parent.children()
	if err != nil {
		t.Fatal(err)
	}
	main, err := children.create("main", 32<<20, 0)
	if err != nil {
		t.Fatal(err)
	}
	side, err := children.create("sidecar-helper", 32<<20, 0)
	if err != nil {
		t.Fatal(err)
	}
	start := func(a *memoryAttempt, argv ...string) *exec.Cmd {
		t.Helper()
		r, w, err := os.Pipe()
		if err != nil {
			t.Fatal(err)
		}
		defer r.Close()
		defer w.Close()
		cmd := exec.Command("sh", append([]string{"-c", `read gate || exit 125; exec "$@"`, "cap-test"}, argv...)...)
		cmd.Env = append(os.Environ(), "MYCE_TEST_ALLOCATE_MEMORY=1")
		cmd.Stdin = r
		if err := cmd.Start(); err != nil {
			t.Fatal(err)
		}
		t.Cleanup(func() { _ = cmd.Process.Kill(); _ = cmd.Wait() })
		if err := a.attach(cmd.Process.Pid); err != nil {
			t.Fatal(err)
		}
		if _, err := w.WriteString("start\n"); err != nil {
			t.Fatal(err)
		}
		return cmd
	}
	helper := start(side, "sleep", "600")
	allocation := start(main, os.Args[0], "-test.run=^TestMemoryCeilingAllocationHelper$")
	if err := allocation.Wait(); err == nil {
		t.Fatal("allocation escaped child cap")
	}
	if err := main.failure(); err == nil {
		t.Fatal("child OOM not recorded")
	}
	if err := side.failure(); err != nil {
		t.Fatal("sibling affected by main OOM", err)
	}
	if _, err := processBirth(helper.Process.Pid); err != nil {
		t.Fatal("sibling killed by main OOM", err)
	}
	if err := parent.cleanup(RealClock{}); err != nil {
		t.Fatal(err)
	}
	if _, err := os.Stat(parent.path); !errors.Is(err, os.ErrNotExist) {
		t.Fatal("child hierarchy survived cleanup", err)
	}
}
