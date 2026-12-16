//go:build darwin || linux

package install

import (
	"context"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"testing"
)

func TestInstallWorkerRequiresIdleInstallation(t *testing.T) {
	for _, tc := range []struct {
		name, services, group, populated, priorSlice string
		busy, manual                                 bool
	}{
		{name: "live worker", services: "myce-worker.service loaded active running Mycelium worker", busy: true},
		{name: "remaining delegated tree", group: "app.slice/myce-worker.service", populated: "1", busy: true},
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
					if tc.manual {
						return []byte("100 " + s.Binary() + "\n"), nil
					}
					return nil, nil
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
			p := workerProbe{output: func(_ context.Context, name string, _ ...string) ([]byte, error) {
				if name == "/bin/launchctl" {
					return []byte("PID Status Label\n" + tc.agents), nil
				}
				if name != "/bin/ps" {
					t.Fatalf("unexpected probe: %s", name)
				}
				if tc.detached {
					return []byte("100 " + l.Binary() + "\n"), nil
				}
				return nil, nil
			}}
			if err := p.macIdle(t.Context(), l); tc.busy && !errors.Is(err, errWorkerBusy) || !tc.busy && err != nil {
				t.Fatalf("macOS idle check returned %v, want busy %t", err, tc.busy)
			}
		})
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
