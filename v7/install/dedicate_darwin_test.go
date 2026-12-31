package install

import (
	"errors"
	"os"
	"os/exec"
	"strings"
	"testing"

	"mycelium/v7/contract"
)

func TestLockedAccountCheckUsesPayloadUID(t *testing.T) {
	for _, uid := range []uint32{uint32(os.Geteuid()), uint32(os.Geteuid() + 1)} {
		command := lockedAccountCheck([]uint32{uid})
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
