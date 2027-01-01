package install

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"io"
	"os"
	"os/exec"
	"path/filepath"
	"slices"
	"strings"
	"testing"

	"mycelium/v7/contract"
)

func TestLockedAccountCheckUsesPayloadUID(t *testing.T) {
	roster := filepath.Join(t.TempDir(), "job-pool")
	command := lockedAccountCheck(roster)
	for _, uid := range []uint32{uint32(os.Geteuid()), uint32(os.Geteuid() + 1)} {
		if err := os.WriteFile(roster, fmt.Appendf(nil, "%d\n", uid), 0o600); err != nil {
			t.Fatal(err)
		}
		out, err := exec.CommandContext(t.Context(), command[0], command[1:]...).CombinedOutput()
		if uid == uint32(os.Geteuid()) {
			if err != nil || strings.TrimSpace(string(out)) != "hello" {
				t.Fatalf("expected UID refused: %v, %q", err, out)
			}
		} else if e := (*exec.ExitError)(nil); !errors.As(err, &e) || e.ExitCode() != setupJobWrongAccount {
			t.Fatalf("unexpected UID did not fail setup: %v, %q", err, out)
		}
	}
}

func TestLocalSetupStopsBeforeNextStepAndCanRetry(t *testing.T) {
	steps := []string{"prepare", "check", "join"}
	for i := range len(steps) + 1 {
		t.Run(fmt.Sprintf("interrupt-after-%d", i), func(t *testing.T) {
			ctx, cancel := context.WithCancel(t.Context())
			defer cancel()
			var history []string
			step := func(name string) func(context.Context) error {
				return func(context.Context) error {
					history = append(history, name)
					if len(history) == i {
						cancel()
					}
					return nil
				}
			}
			if i == 0 {
				cancel()
			}
			run := func(ctx context.Context) error {
				return finishLocalSetup(ctx, step("prepare"), step("check"), step("join"))
			}
			if err := run(ctx); !errors.Is(err, context.Canceled) || !slices.Equal(history, steps[:i]) {
				t.Fatalf("interrupted setup ran %v: %v", history, err)
			}
			if err := run(t.Context()); err != nil || !slices.Equal(history[i:], steps) {
				t.Fatalf("retry ran %v: %v", history[i:], err)
			}
		})
	}
}

// This runs with the real launcher and root-owned pool on a disposable Mac.
func TestLocalSetupRunsWithLockedAccount(t *testing.T) {
	if os.Getenv("MYCE_DISPOSABLE_SETUP_POOL") != "1" {
		t.Skip("needs the disposable hosted runner's job pool")
	}
	l, err := localLayout("", "worker")
	if err != nil {
		t.Fatal(err)
	}
	n := contract.NodeConfig{StateRoot: l.State(), CacheRoot: filepath.Join(l.State(), "cache")}
	var report bytes.Buffer
	if err := checkLockedPayload(t.Context(), l, n, &report); err != nil {
		t.Fatal(err)
	}
	t.Log(strings.TrimSpace(report.String()))
	if _, err := os.Lstat(l.Config()); !errors.Is(err, os.ErrNotExist) {
		t.Fatalf("local check wrote a fleet config: %v", err)
	}
	if entries, err := os.ReadDir(filepath.Join(n.StateRoot, "attempts")); err != nil || len(entries) != 0 {
		t.Fatalf("local check left attempt files: %v, %v", entries, err)
	}
}

func TestDedicateRefusesAMacSomebodyUses(t *testing.T) {
	for name, c := range map[string]struct {
		n      contract.NodeConfig
		laptop bool
		refuse bool
	}{
		"laptop":        {laptop: true, refuse: true},
		"shared host":   {n: contract.NodeConfig{Role: "interactive"}, refuse: true},
		"services host": {n: contract.NodeConfig{Role: "services"}, refuse: true},
		"personal":      {n: contract.NodeConfig{Role: "node", Personal: true}, refuse: true},
		"lending app":   {n: contract.NodeConfig{PersonalApp: true}, refuse: true},
		"plain worker":  {n: contract.NodeConfig{Role: "node"}},
		"new Mac":       {},
	} {
		if got := notDedicated(c.n, c.laptop); (got != "") != c.refuse {
			t.Errorf("%s: %q", name, got)
		}
	}
	// The agents' workstation: a plain worker by its own configuration,
	// marked shared only at the queue.
	for _, c := range []struct {
		st     contract.HostState
		refuse bool
	}{{contract.HostState{Role: "interactive"}, true}, {contract.HostState{Role: "node", InteractiveReserveGB: 8}, true},
		{contract.HostState{}, true}, {contract.HostState{Role: "node"}, false}} {
		if got := sharedHost(c.st); (got != "") != c.refuse {
			t.Errorf("queue state %+v: %q", c.st, got)
		}
	}
	if sameName("\n", "") || sameName("yes\n", "closet mini") || !sameName("node1's Mac mini\n", "node1’s Mac mini") {
		t.Error("confirmation must be the computer's name")
	}
}

func TestDedicateUndoSkipsQueuePreflight(t *testing.T) {
	t.Setenv("HOME", t.TempDir())
	l, err := localLayout("", "worker")
	if err != nil {
		t.Fatal(err)
	}
	self, err := os.Executable()
	if err != nil {
		t.Fatal(err)
	}
	if err := writeJSON(l.Config(), contract.NodeConfig{Host: "test-worker", Queue: "http://127.0.0.1:1"}); err != nil {
		t.Fatal(err)
	}
	if err := os.Link(self, l.Binary()); err != nil {
		t.Fatal(err)
	}
	probe := installProbe
	t.Cleanup(func() { installProbe = probe })
	installProbe.output = func(context.Context, string, ...string) ([]byte, error) {
		t.Fatal("undo entered the setup service and queue preflight")
		return nil, nil
	}
	ctx, cancel := context.WithCancel(t.Context())
	cancel() // Reach the sudo boundary without running any privileged command.
	if err := dedicateCmd(ctx, []string{"--undo"}, io.Discard, io.Discard); !errors.Is(err, context.Canceled) {
		t.Fatalf("undo did not reach the sudo boundary: %v", err)
	}
}

func TestUndoChecksLocalWorkWithQueueUnreachable(t *testing.T) {
	l := Layout{Home: t.TempDir(), OS: "darwin", Role: "worker"}
	if err := writeJSON(l.Config(), contract.NodeConfig{
		Host: "test-worker", Queue: "http://127.0.0.1:1", StateRoot: l.State(),
	}); err != nil {
		t.Fatal(err)
	}
	for _, tc := range []struct {
		name, agents                string
		loaded, detached, noSession bool
		want                        string
	}{
		{name: "unloaded with unreachable queue"},
		{name: "no GUI session", noSession: true},
		{name: "loaded worker with no PID", loaded: true, want: "stop the Mac worker"},
		{name: "legacy attempt", agents: "100 0 local.mycelium.attempt.test", want: "worker_install_busy"},
		{name: "detached supervisor", detached: true, want: "worker_install_busy"},
		{name: "detached supervisor without GUI", detached: true, noSession: true, want: "worker_install_busy"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			p := workerProbe{output: func(_ context.Context, name string, args ...string) ([]byte, error) {
				switch name {
				case "/bin/launchctl":
					switch strings.Join(args, " ") {
					case "print gui/501/local.mycelium.worker":
						if tc.loaded {
							return nil, nil
						}
						return nil, launchctlServiceNotFound{}
					case "print gui/501":
						if tc.noSession {
							return nil, launchctlStatus(112)
						}
						return nil, nil
					case "asuser 501 /bin/launchctl list":
						return []byte(tc.agents), nil
					}
				case "/bin/ps":
					if args[0] == "-xww" && args[2] != "501" {
						t.Fatalf("checked ps for UID %s, want the worker UID", args[2])
					}
					return sharedBinaryPS(l, tc.detached, args), nil
				}
				t.Fatalf("unexpected probe %s %v", name, args)
				return nil, nil
			}}
			err := p.dedicatedWorkerStopped(t.Context(), l, "501")
			if tc.want == "" && err != nil || tc.want != "" && (err == nil || !strings.Contains(err.Error(), tc.want)) {
				t.Fatalf("stop check returned %v, want %q", err, tc.want)
			}
		})
	}
}
