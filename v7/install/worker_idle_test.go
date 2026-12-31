//go:build darwin || linux

package install

import (
	"context"
	"errors"
	"io"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"testing"

	"mycelium/v7/contract"
	"mycelium/v7/localfs"
	"mycelium/v7/runtime"
	"mycelium/v7/store"
	"mycelium/v7/worker"
)

func queueUninstallRefusesMount(t *testing.T, attach func(string) func()) {
	t.Helper()
	root := t.TempDir()
	l, err := localLayout(root, "queue")
	if err != nil {
		t.Fatal(err)
	}
	cfg := contract.NodeConfig{DB: filepath.Join(l.State(), "queue.db"), StateRoot: l.State()}
	target := filepath.Join(l.State(), "nested", "volume")
	if err := os.MkdirAll(target, 0o700); err != nil {
		t.Fatal(err)
	}
	detach := attach(target)
	t.Cleanup(detach)
	protected := filepath.Join(target, "mounted")
	ordinary := filepath.Join(l.State(), "ordinary")
	for _, path := range []string{protected, ordinary, l.Unit()} {
		if err := writeFile(path, []byte("keep"), 0o600); err != nil {
			t.Fatal(err)
		}
	}
	if err := writeJSON(l.Config(), cfg); err != nil {
		t.Fatal(err)
	}
	args := []string{"--root", root, "--role", "queue"}
	err = uninstallCmd(t.Context(), args, io.Discard, io.Discard)
	var boundary *localfs.MountBoundaryError
	if !errors.As(err, &boundary) || boundary.Path != target {
		t.Fatalf("uninstall failed to name the mounted path: %v", err)
	}
	for _, path := range []string{protected, ordinary, l.Unit(), l.Config()} {
		if _, err := os.Stat(path); err != nil {
			t.Fatalf("uninstall touched %s before refusing the mount: %v", path, err)
		}
	}
	detach()
	if err := uninstallCmd(t.Context(), args, io.Discard, io.Discard); err != nil {
		t.Fatalf("retry after unmount: %v", err)
	}
	if _, err := os.Stat(l.State()); !errors.Is(err, os.ErrNotExist) {
		t.Fatalf("retry left queue state: %v", err)
	}
}

func TestMacUninstallKeepsMarkerAfterCanceledStop(t *testing.T) {
	l := Layout{Home: t.TempDir(), OS: "darwin", Role: "worker"}
	cfg := contract.NodeConfig{PersonalApp: true}
	if err := writeJSON(l.Config(), cfg); err != nil {
		t.Fatal(err)
	}
	if err := writeFile(l.Unit(), nil, 0o600); err != nil {
		t.Fatal(err)
	}
	oldService, oldProbe := Service, installProbe
	t.Cleanup(func() { Service, installProbe = oldService, oldProbe })
	ctx, cancel := context.WithCancel(t.Context())
	defer cancel()
	Service = func(context.Context, string, ...string) error {
		cancel() // launchd completed bootout as the uninstall was interrupted
		return nil
	}
	installProbe.output = func(ctx context.Context, _ string, _ ...string) ([]byte, error) {
		return nil, ctx.Err()
	}

	if err := l.end(ctx, false); !errors.Is(err, context.Canceled) {
		t.Fatalf("uninstall did not stop at cancellation: %v", err)
	}
	if _, err := os.Stat(l.Unit()); err != nil {
		t.Fatalf("expected the LaunchAgent to remain after interruption: %v", err)
	}
	if !Ending(l.Config()) {
		t.Fatal("uninstall cleared its marker after stopping the worker")
	}
	if err := l.end(t.Context(), false); err != nil {
		t.Fatal(err)
	}
	if !Ending(l.Config()) {
		t.Fatal("uninstall cleared its marker before removing the installation")
	}
	if err := l.remove(t.Context(), cfg, false, nil); err != nil {
		t.Fatal(err)
	}
	if Ending(l.Config()) {
		t.Fatal("successful uninstall left its marker behind")
	}
}

func TestMacWorkerRemovalTakesCustodyBeforeDeletingState(t *testing.T) {
	l := Layout{Home: t.TempDir(), OS: "darwin", Role: "worker"}
	cfg := contract.NodeConfig{StateRoot: l.State()}
	if err := writeFile(filepath.Join(l.State(), "keep"), nil, 0o600); err != nil {
		t.Fatal(err)
	}
	lock, err := worker.TakeCustody(l.State())
	if err != nil {
		t.Fatal(err)
	}
	err = l.remove(t.Context(), cfg, false, nil)
	lock.Close()
	if !errors.Is(err, errWorkerBusy) {
		t.Fatalf("removal did not refuse a worker holding custody: %v", err)
	}
	if _, err := os.Stat(filepath.Join(l.State(), "keep")); err != nil {
		t.Fatal(err)
	}
	if err := l.remove(t.Context(), cfg, false, nil); err != nil {
		t.Fatal(err)
	}
	if _, err := os.Stat(l.State()); !errors.Is(err, os.ErrNotExist) {
		t.Fatalf("retry left state: %v", err)
	}
}

type launchctlServiceNotFound struct{}

func (launchctlServiceNotFound) Error() string { return "service not found" }
func (launchctlServiceNotFound) ExitCode() int { return 113 }

func TestMacMemberQueueRemovalRetriesAfterBootout(t *testing.T) {
	l := Layout{Home: t.TempDir(), OS: "darwin", Role: "queue"}
	cfg := contract.NodeConfig{DB: filepath.Join(l.State(), "queue.db"), StateRoot: l.State()}
	if err := os.MkdirAll(l.State(), 0o700); err != nil {
		t.Fatal(err)
	}
	if err := writeJSON(l.Config(), cfg); err != nil {
		t.Fatal(err)
	}
	if err := writeFile(l.Unit(), nil, 0o600); err != nil {
		t.Fatal(err)
	}
	claim, err := store.Take(cfg.DB)
	if err != nil {
		t.Fatal(err)
	}
	defer claim.Close()
	oldService, oldProbe := Service, installProbe
	t.Cleanup(func() { Service, installProbe = oldService, oldProbe })
	first := true
	ctx, cancel := context.WithCancel(t.Context())
	defer cancel()
	Service = func(context.Context, string, ...string) error {
		if first {
			first = false
			cancel()
			return nil
		}
		return launchctlServiceNotFound{}
	}
	installProbe.output = func(_ context.Context, _ string, args ...string) ([]byte, error) {
		if strings.HasSuffix(args[1], "/local.mycelium.queue") {
			return nil, launchctlServiceNotFound{}
		}
		return nil, nil
	}
	if err := l.dropQueue(ctx, cfg); !errors.Is(err, context.Canceled) {
		t.Fatalf("removal did not wait on the busy queue: %v", err)
	}
	if _, err := os.Stat(l.Config()); err != nil {
		t.Fatalf("interrupted removal lost retry settings: %v", err)
	}
	if err := claim.Close(); err != nil {
		t.Fatal(err)
	}
	if err := l.dropQueue(t.Context(), cfg); err != nil {
		t.Fatal(err)
	}
	for _, path := range []string{l.Config(), l.Unit(), l.State()} {
		if _, err := os.Stat(path); !errors.Is(err, os.ErrNotExist) {
			t.Fatalf("retry left %s: %v", path, err)
		}
	}
}

func TestInstallWorkerRequiresIdleInstallation(t *testing.T) {
	for _, tc := range []struct {
		name, services, group, populated, priorSlice string
		busy, manual                                 bool
	}{
		{name: "live worker", services: "myce-worker.service loaded active running Mycelium worker", busy: true},
		{name: "remaining delegated tree", group: "app.slice/myce-worker.service", populated: "1", busy: true},
		{name: "job in the jobs unit", group: "app.slice/myce-worker-jobs.service/attempt-a-1", populated: "1", busy: true},
		{name: "jobs unit with only its holder", group: "app.slice/myce-worker-jobs.service/holder", populated: "1"},
		{name: "remaining legacy tree", group: "myce.slice/myce-jobs.slice/myce-attempt-test.scope", populated: "1", busy: true},
		{name: "previous custom cgroup", group: "old-cgroup", priorSlice: "/user-manager/old-cgroup", populated: "1", busy: true},
		{name: "manual worker", manual: true, busy: true},
		{name: "idle with an empty cgroup", services: "myce-worker.service loaded inactive dead Mycelium worker", group: "app.slice/myce-worker.service", populated: "0"},
		{name: "fresh install"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			s := Setup{Layout: Layout{Home: t.TempDir(), OS: "linux", Role: "worker"}, priorSlice: tc.priorSlice}
			s.Authorize("http://queue.invalid", "test-credential", "")
			root := t.TempDir()
			group := filepath.Join(root, "user-manager", tc.group)
			if err := os.MkdirAll(group, 0o755); err != nil {
				t.Fatal(err)
			}
			if tc.group != "" {
				if err := os.WriteFile(filepath.Join(group, "cgroup.events"), []byte("populated "+tc.populated+"\nfrozen 0\n"), 0o644); err != nil {
					t.Fatal(err)
				}
			}
			previousProbe, previousService := installProbe, Service
			t.Cleanup(func() { installProbe, Service = previousProbe, previousService })
			installProbe = workerProbe{cgroups: root, output: func(_ context.Context, name string, args ...string) ([]byte, error) {
				if name == "/bin/ps" {
					return sharedBinaryPS(s.Layout, tc.manual, args), nil
				}
				if name != "systemctl" || args[0] != "--user" {
					t.Fatalf("unexpected probe: %s %v", name, args)
				}
				switch args[1] {
				case "list-units":
					return []byte(tc.services), nil
				case "show":
					return []byte("/user-manager\n"), nil
				default:
					t.Fatalf("unexpected service query: %v", args)
					return nil, nil
				}
			}}
			var serviceCalls []string
			Service = func(_ context.Context, _ string, args ...string) error {
				serviceCalls = append(serviceCalls, args[1])
				return nil
			}
			err := s.Apply(t.Context())
			_, unitErr := os.Stat(s.Unit())
			if tc.busy {
				if !errors.Is(err, errWorkerBusy) || len(serviceCalls) != 0 || !errors.Is(unitErr, os.ErrNotExist) {
					t.Fatalf("busy install returned %v, service calls %v, unit stat %v", err, serviceCalls, unitErr)
				}
			} else if err != nil || unitErr != nil || !slices.Equal(serviceCalls, []string{"daemon-reload", "enable", "start"}) {
				t.Fatalf("idle install returned %v, service calls %v, unit stat %v", err, serviceCalls, unitErr)
			}

			// Changing only the unit uses the same guard. Even an idle
			// change must leave the installed binary and credentials alone.
			s.Node.Slice = tc.priorSlice
			if err := writeJSON(s.Config(), s.Node); err != nil {
				t.Fatal(err)
			}
			files := map[string]string{s.Binary(): "installed executable", s.Credentials(): "installed authority", s.Unit(): "old unit"}
			for path, data := range files {
				if err := writeFile(path, []byte(data), 0600); err != nil {
					t.Fatal(err)
				}
			}
			serviceCalls = nil
			err = workerUnitCmd(t.Context(), s.Layout, false, io.Discard)
			if tc.busy {
				if !errors.Is(err, errWorkerBusy) || len(serviceCalls) != 0 {
					t.Fatalf("busy service apply returned %v, service calls %v", err, serviceCalls)
				}
			} else {
				if err != nil || !slices.Equal(serviceCalls, []string{"daemon-reload", "enable", "start"}) {
					t.Fatalf("idle service apply returned %v, service calls %v", err, serviceCalls)
				}
				files[s.Unit()] = s.UnitText()
			}
			for path, want := range files {
				if got, err := os.ReadFile(path); err != nil || string(got) != want {
					t.Fatalf("service apply changed %s unexpectedly: %v", filepath.Base(path), err)
				}
			}
		})
	}
}

func TestInstallWorkerChecksMacAgentAndDetachedProcesses(t *testing.T) {
	for _, tc := range []struct {
		name, agents string
		detached     bool
		busy         bool
	}{
		{name: "running agent", agents: "100 0 local.mycelium.worker\n", busy: true},
		{name: "running legacy custodian", agents: "100 0 local.mycelium.attempt.test\n", busy: true},
		{name: "detached supervisor without ledger", detached: true, busy: true},
		{name: "loaded but stopped", agents: "- 0 local.mycelium.worker\n"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			l := Layout{Home: t.TempDir(), OS: "darwin", Role: "worker"}
			p := workerProbe{output: func(_ context.Context, name string, args ...string) ([]byte, error) {
				if name == "/bin/launchctl" {
					return []byte("PID Status Label\n" + tc.agents), nil
				}
				if name != "/bin/ps" {
					t.Fatalf("unexpected probe: %s", name)
				}
				return sharedBinaryPS(l, tc.detached, args), nil
			}}
			if err := p.macIdle(t.Context(), l); tc.busy && !errors.Is(err, errWorkerBusy) || !tc.busy && err != nil {
				t.Fatalf("macOS idle check returned %v, want busy %t", err, tc.busy)
			}
		})
	}
}

// sharedBinaryPS is ps on a machine whose queue and CLI always run from the
// shared binary, plus a supervisor when one is left.
func sharedBinaryPS(l Layout, supervisor bool, args []string) []byte {
	commands := map[string]string{
		"100": l.Binary() + " queue --config " + l.Config(),
		"101": l.Binary() + " wait job-1",
		"102": l.Binary() + " " + runtime.ChildArg + " supervise plan.json",
	}
	if i := slices.Index(args, "-p"); i >= 0 {
		return []byte(commands[args[i+1]] + "\n")
	}
	out := "100 " + l.Binary() + "\n101 " + l.Binary() + " (deleted)\n"
	if supervisor {
		out += "102 " + l.Binary() + "\n"
	}
	return []byte(out)
}

func TestUncoveredLimits(t *testing.T) {
	const unset = "MemoryMax=infinity\nTasksMax=4000\n"
	for _, tc := range []struct{ name, worker, jobs, want string }{
		{"both units covered by service.d", "MemoryMax=8\nTasksMax=4000\n", "MemoryMax=8\nTasksMax=4000\n", ""},
		{"jobs have their own", "MemoryMax=1\nTasksMax=4000\n", "MemoryMax=8\nTasksMax=4000\n", ""},
		{"jobs have something else", "MemoryMax=1\nTasksMax=4000\n", unset + "Nice=1\n", "MemoryMax"},
		{"one of two devices", unset + "IOReadBandwidthMax=/dev/a 10\nIOReadBandwidthMax=/dev/b infinity\n", unset, "IOReadBandwidthMax"},
	} {
		if got := strings.Join(uncoveredLimits(tc.worker+"\n"+tc.jobs+"\n"+unset), ","); got != tc.want {
			t.Errorf("%s: %q, want %q", tc.name, got, tc.want)
		}
	}
}
