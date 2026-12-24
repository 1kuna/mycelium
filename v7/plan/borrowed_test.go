package plan

import (
	"testing"

	"mycelium/v7/contract"
)

// lending is a Mac that also runs ARM Linux jobs with another machine's tools.
func lending(id, from string) contract.MachineView {
	m := mac(id, 10, 16)
	own := contract.ExecutionLane{Kind: m.Inventory.Kind, Sandbox: []string{"seatbelt"}}
	guest := contract.ExecutionLane{From: from, Sandbox: []string{contract.SandboxGuest}, Tools: []string{"uv"}, ToolsAsked: []string{"uv"},
		Kind: contract.MachineKind{OS: "linux", Arch: "arm64", Platforms: []string{"cpu"}, MemoryLayout: "discrete"}}
	m.Inventory.Lanes = []contract.ExecutionLane{own, guest}
	return m
}

func TestLinuxJobsUseMacsThatBorrowTheirTools(t *testing.T) {
	job := func(id string, change func(*contract.JobView)) contract.JobView {
		j := cpuJob(id, 2, 1)
		j.Variants[0].Target.Arch, j.Variants[0].Tools = "arm64", []string{"uv"}
		if change != nil {
			change(&j)
		}
		return j
	}
	home := node("home", 2, 64)
	home.Inventory.Kind.Arch, home.Inventory.Tools, home.Inventory.ToolsAsked = "arm64", []string{"uv"}, []string{"uv"}
	m := lending("mac", "home")
	m.Inventory.DarwinJobSlots = 1 // guests don't run as this Mac's job users
	jobs := []contract.JobView{job("a", nil), job("b", nil), job("c", nil)}
	p := planChecked(t, snapshot([]contract.MachineView{home, m}, jobs...))
	for _, j := range jobs {
		if startOf(p, j.ID) == nil {
			t.Errorf("%s waits: %+v", j.ID, p.Reasons[j.ID])
		}
	}
	for name, change := range map[string]func(*contract.JobView){
		"production": func(j *contract.JobView) {
			j.Class = "production"
			j.ParityKinds = []string{"linux,arm64,cpu"} // approved on the real thing
		},
		"unsandboxed": func(j *contract.JobView) { j.Variants[0].Isolation = "unsandboxed" },
		"unsuited":    func(j *contract.JobView) { j.NoGuest = "it looks for /mnt/data" },
		"sidecars":    func(j *contract.JobView) { j.Variants[0].Sidecars = true },
	} {
		if s := startOf(planChecked(t, snapshot([]contract.MachineView{m}, job("x", change))), "x"); s != nil {
			t.Errorf("%s work ran in a guest", name)
		}
	}
}
