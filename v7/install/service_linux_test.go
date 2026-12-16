package install

import (
	"context"
	"errors"
	"fmt"
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"testing"

	"mycelium/v7/contract"
	"mycelium/v7/runtime"
)

func TestMain(m *testing.M) {
	runtime.RunChild()
	os.Exit(m.Run())
}

// Run with MYCE_TEST_LIVE_SERVICE=1 as a fresh Linux user whose systemd
// manager has io available, on a kernel with io.weight.
func TestWorkerServiceLiveDelegation(t *testing.T) {
	mode := os.Getenv("MYCE_TEST_LIVE_SERVICE")
	if mode == "" {
		t.Skip("requires a dedicated Linux systemd user and io.weight")
	}
	l, err := localLayout("", "worker")
	must := func(err error) {
		t.Helper()
		if err != nil {
			t.Fatal(err)
		}
	}
	must(err)
	s := Setup{Layout: l}
	ctl := func(args ...string) {
		t.Helper()
		must(Service(t.Context(), "systemctl", append([]string{"--user"}, args...)...))
	}
	if mode == "1" {
		for _, path := range []string{l.Unit(), l.base()} {
			if _, err := os.Lstat(path); !errors.Is(err, os.ErrNotExist) {
				t.Fatalf("requires an empty installation, %s: %v", path, err)
			}
		}
		exe, err := os.Executable()
		must(err)
		t.Cleanup(func() {
			Service(context.Background(), "systemctl", "--user", "stop", filepath.Base(l.Unit()))
			os.Remove(l.Unit())
			os.RemoveAll(l.base())
			Service(context.Background(), "systemctl", "--user", "daemon-reload")
		})
		log := filepath.Join(l.base(), "test.log")
		must(writeFile(l.Binary(), fmt.Appendf(nil,
			"#!/bin/sh\nexport MYCE_TEST_LIVE_SERVICE=unit\nexec %q -test.run '^TestWorkerServiceLiveDelegation$' -test.v >%q 2>&1\n",
			exe, log), 0755))
		old := strings.Replace(s.UnitText(), "Delegate=memory cpu io", "Delegate=memory cpu", 1)
		must(writeFile(l.Unit(), []byte(old), 0644))
		ctl("daemon-reload")
		err = Service(t.Context(), "systemctl", "--user", "start", "--wait", filepath.Base(l.Unit()))
		result, readErr := os.ReadFile(log)
		must(readErr)
		t.Logf("%s", result)
		must(err)
		if !strings.Contains(string(result), "--- PASS: TestWorkerServiceLiveDelegation") {
			t.Fatal("unit did not complete the test")
		}
		return
	}
	if mode != "unit" {
		t.Fatal("unexpected test mode")
	}
	s.Node.Slice = runtime.WorkerSlice(filepath.Base(l.Unit()))
	r := runtime.New(runtime.Config{Slice: s.Node.Slice})
	// Match an old worker's subtree: prepare the runner (which checks
	// controllers), then leave only cpu and memory delegated to the jobs.
	dirs := func(root string) contract.AttemptDirs {
		return contract.AttemptDirs{Root: root, Work: filepath.Join(root, "work"), Tmp: filepath.Join(root, "tmp"), Checkpoint: filepath.Join(root, "checkpoint"), Scratch: filepath.Join(root, "scratch")}
	}
	spec := contract.ProcessSpec{
		Ref:     contract.AttemptRef{Job: "migration-test", Attempt: 1},
		Dirs:    dirs(t.TempDir()),
		Command: []string{"/bin/sleep", "infinity"},
		Cores:   1, MemoryLimit: 64 << 20, DiskWeight: 120,
	}
	bootstrap, err := r.Start(t.Context(), spec)
	must(err)
	must(bootstrap.Kill())
	<-bootstrap.Done()
	control := filepath.Join(s.Node.Slice, "cgroup.subtree_control")
	enabled, err := os.ReadFile(control)
	must(err)
	if strings.Contains(string(enabled), "io") {
		must(os.WriteFile(control, []byte("-io"), 0))
	}

	spec.Ref.Attempt++
	spec.Dirs = dirs(t.TempDir())
	p, err := r.Start(t.Context(), spec)
	must(err)
	t.Cleanup(func() { p.Kill() })
	c := p.Custody()
	weightFile := filepath.Join(filepath.Dir(strings.TrimPrefix(c.Group, "cgroup:")), "io.weight")
	if _, err := os.Stat(weightFile); !errors.Is(err, os.ErrNotExist) {
		t.Fatalf("legacy tree already has io.weight: %v", err)
	}
	before, err := exec.Command("systemctl", "--user", "show", "--property=MainPID,InvocationID", filepath.Base(l.Unit())).Output()
	must(err)
	if status := WorkerService(t.Context(), s.Node, l.Config(), l.Binary()); status != "current" {
		t.Fatal(status)
	}
	adopted, err := runtime.New(runtime.Config{Slice: s.Node.Slice}).Adopt(t.Context(), c, nil, 0)
	must(err)
	weighted := adopted.(interface {
		SetDiskWeight(int) error
		LiveTree() bool
	})
	must(weighted.SetDiskWeight(contract.DiskWeight("production", "urgent")))
	data, err := os.ReadFile(weightFile)
	must(err)
	if first, _, _ := strings.Cut(string(data), "\n"); first != "default 120" {
		t.Fatalf("io.weight = %q", data)
	}
	after, err := exec.Command("systemctl", "--user", "show", "--property=MainPID,InvocationID", filepath.Base(l.Unit())).Output()
	must(err)
	if !weighted.LiveTree() || adopted.Custody() != c || string(after) != string(before) {
		t.Fatal("migration changed worker invocation or attempt identity")
	}
}
