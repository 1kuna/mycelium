package install

import (
	"bytes"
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
