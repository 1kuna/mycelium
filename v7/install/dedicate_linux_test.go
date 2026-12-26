package install

import (
	"os/exec"
	"strings"
	"testing"

	"mycelium/v7/contract"
)

func TestLinuxDedication(t *testing.T) {
	node := contract.NodeConfig{Role: "node", Host: "worker"}
	st := contract.HostState{Machine: "worker", Role: "node"}
	if err := linuxEligible(node, st, false); err != nil {
		t.Fatal(err)
	}
	for name, test := range map[string]struct {
		n        contract.NodeConfig
		s        contract.HostState
		portable bool
	}{
		"shared profile": {node, contract.HostState{Machine: "worker", Role: "node", InteractiveReserveGB: 1}, false},
		"personal":       {contract.NodeConfig{Role: "node", Host: "worker", Personal: true}, st, false},
		"interactive":    {contract.NodeConfig{Role: "interactive", Host: "worker"}, st, false},
		"laptop":         {node, st, true},
		"different host": {node, contract.HostState{Machine: "other", Role: "node"}, false},
		"no report":      {node, contract.HostState{}, false},
	} {
		t.Run(name, func(t *testing.T) {
			if linuxEligible(test.n, test.s, test.portable) == nil {
				t.Fatal("accepted unsafe machine")
			}
		})
	}
	cmd := exec.Command("/bin/bash", "-n")
	cmd.Stdin = strings.NewReader(linuxCare)
	if out, err := cmd.CombinedOutput(); err != nil {
		t.Fatalf("embedded helper: %s: %v", out, err)
	}
}

func TestKernelTrialRequiresFreshDrain(t *testing.T) {
	good := contract.HostState{Off: "kernel trial", Quiescent: true}
	if err := trialReady(good); err != nil {
		t.Fatal(err)
	}
	for _, s := range []contract.HostState{
		{Quiescent: true}, {Off: "other hold", Quiescent: true}, {Off: "kernel trial"},
		{Off: "kernel trial", Quiescent: true, Running: []contract.AttemptRef{{Job: "still-running"}}},
		{Off: "kernel trial", Quiescent: true, BuildCleanup: &contract.BuildCleanupHold{}},
	} {
		if trialReady(s) == nil {
			t.Fatalf("accepted %+v", s)
		}
	}
}
