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
	node.Role, st.Role = "services", "services"
	if err := linuxEligible(node, st, false); err != nil {
		t.Fatal(err)
	}
}

func TestLinuxHelperParses(t *testing.T) {
	cmd := exec.Command("python3", "-I", "-c", "import ast,sys; ast.parse(sys.stdin.read())")
	cmd.Stdin = strings.NewReader(linuxCare)
	if out, err := cmd.CombinedOutput(); err != nil {
		t.Fatalf("check embedded helper: %v: %s", err, out)
	}
}
