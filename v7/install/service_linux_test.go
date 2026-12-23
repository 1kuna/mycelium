package install

import (
	"context"
	"errors"
	"fmt"
	"os"
	"os/exec"
	"path/filepath"
	"slices"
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
	const queueUnit = "myce-test-queue.service"
	queuePath := filepath.Join(filepath.Dir(l.Unit()), queueUnit)
	ctl := func(args ...string) {
		t.Helper()
		must(Service(t.Context(), "systemctl", append([]string{"--user"}, args...)...))
	}
	if mode == "1" {
		for _, path := range []string{l.Unit(), l.base(), queuePath} {
			if _, err := os.Lstat(path); !errors.Is(err, os.ErrNotExist) {
				t.Fatalf("requires an empty installation, %s: %v", path, err)
			}
		}
		exe, err := os.Executable()
		must(err)
		t.Cleanup(func() {
			Service(context.Background(), "systemctl", "--user", "stop", filepath.Base(l.Unit()), queueUnit)
			os.Remove(l.Unit())
			os.Remove(queuePath)
			os.RemoveAll(l.base())
			Service(context.Background(), "systemctl", "--user", "daemon-reload")
		})
		log := filepath.Join(l.base(), "test.log")
		must(writeFile(l.Binary(), fmt.Appendf(nil,
			"#!/bin/sh\nexport MYCE_TEST_LIVE_SERVICE=unit\nexec %q -test.run '^TestWorkerServiceLiveDelegation$' -test.v >%q 2>&1\n",
			exe, log), 0755))
		old := strings.Replace(s.UnitText(), "Delegate=memory cpu io", "Delegate=memory cpu", 1)
		must(writeFile(l.Unit(), []byte(old), 0644))
		must(writeFile(queuePath, []byte("[Service]\nExecStart=/bin/sleep infinity\n"), 0644))
		ctl("daemon-reload")
		ctl("start", queueUnit)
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
	services := func() string {
		t.Helper()
		ctl("is-active", queueUnit)
		ctl("is-active", filepath.Base(l.Unit()))
		data, err := exec.Command("systemctl", "--user", "show", "--property=MainPID,InvocationID", queueUnit, filepath.Base(l.Unit())).Output()
		must(err)
		return string(data)
	}
	before := services()
	ctl("daemon-reexec")
	if after := services(); before != after {
		t.Fatalf("user manager re-exec changed queue or worker identity\nbefore: %s\nafter: %s", before, after)
	}
	t.Logf("queue and worker kept their PIDs and invocation IDs across daemon-reexec:\n%s", before)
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
	data, err = os.ReadFile(filepath.Join(s.Node.Slice, "worker", "io.weight"))
	must(err)
	if first, _, _ := strings.Cut(string(data), "\n"); first != "default 1000" {
		t.Fatalf("worker io.weight = %q", data)
	}
	if !weighted.LiveTree() || adopted.Custody() != c || services() != before {
		t.Fatal("migration changed worker invocation or attempt identity")
	}
}

func TestWorkerServiceActivatesOnlyManagedChange(t *testing.T) {
	s := Setup{Layout: Layout{Home: t.TempDir(), OS: "linux", Role: "worker"}}
	old := strings.Replace(s.UnitText(), "Delegate=memory cpu io", "Delegate=memory cpu", 1)
	root := t.TempDir()
	group := "/user.slice/app.slice/myce-worker.service"
	s.Node.Slice = filepath.Join(root, group)
	check := func(err error) {
		t.Helper()
		if err != nil {
			t.Fatal(err)
		}
	}
	check(writeFile(s.Unit(), []byte(old), 0644))
	control := filepath.Join(s.Node.Slice, "cgroup.subtree_control")
	controllers := filepath.Join(s.Node.Slice, "cgroup.controllers")
	check(writeFile(control, []byte("cpu memory"), 0644))
	check(writeFile(controllers, []byte("cpu memory"), 0644))
	var commands []string
	var configured, parentReady bool
	probe := workerProbe{cgroups: root, output: func(_ context.Context, name string, args ...string) ([]byte, error) {
		if name != "systemctl" || args[1] != "show" {
			t.Fatalf("unexpected probe %s %v", name, args)
		}
		delegated := "cpu memory"
		if configured {
			delegated += " io"
		}
		return fmt.Appendf(nil, "MainPID=%d\nFragmentPath=%s\nControlGroup=%s\nNeedDaemonReload=no\nDelegateControllers=%s\n",
			os.Getpid(), s.Unit(), group, delegated), nil
	}}
	restore := Service
	t.Cleanup(func() { Service = restore })
	Service = func(_ context.Context, name string, args ...string) error {
		command := name + " " + strings.Join(args, " ")
		commands = append(commands, command)
		switch command {
		case "systemctl --user daemon-reload":
			configured = true
		case "systemctl --user set-property --runtime myce-worker.service IOAccounting=yes":
			if parentReady {
				check(os.WriteFile(controllers, []byte("cpu memory io"), 0644))
			}
		default:
			t.Fatalf("unexpected service command %q", command)
		}
		return nil
	}
	if status, err := s.workerService(t.Context(), probe, "invocation"); err != nil || !strings.HasPrefix(status, delegateChange) {
		t.Fatalf("without parent io: %q, %v", status, err)
	}
	if got, _ := os.ReadFile(s.Unit()); string(got) != s.UnitText() {
		t.Fatal("delegation was not made persistent")
	}
	if got, _ := os.ReadFile(control); string(got) != "cpu memory" {
		t.Fatal("attempted to enable a controller that was unavailable")
	}
	parentReady = true
	if status, err := s.workerService(t.Context(), probe, "invocation"); err != nil || status != "current" {
		t.Fatalf("same invocation after retry: %q, %v", status, err)
	}
	if got, _ := os.ReadFile(control); string(got) != "+io" {
		t.Fatalf("expected additive subtree control write, got %q", got)
	}
	if !slices.Equal(commands, []string{
		"systemctl --user daemon-reload",
		"systemctl --user set-property --runtime myce-worker.service IOAccounting=yes",
		"systemctl --user set-property --runtime myce-worker.service IOAccounting=yes",
	}) {
		t.Fatalf("service commands %v", commands)
	}
	check(writeFile(s.Unit(), []byte(old+"# operator change\n"), 0644))
	if status, err := s.workerService(t.Context(), probe, "invocation"); err != nil || !strings.HasPrefix(status, "pending: local") {
		t.Fatalf("local override: %q, %v", status, err)
	}
	if len(commands) != 3 {
		t.Fatalf("local override activated: %v", commands)
	}
}
