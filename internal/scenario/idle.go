package scenario

import (
	"net/http"
	"testing"
)

// MY-52: a slot is idle while work waits only for work the plan doesn't rule
// off its machine.
func (suite suite) idle(t *testing.T) {
	f := suite.newScenarioFleet(t, cpuNode, unifiedGPU)
	spec := scenarioJob()
	spec.Targets = []ExecutionTarget{{OS: "darwin", Arch: "arm64", Platform: "cpu"}}
	f.submit(spec)
	f.check(cpuNode)

	var utilization struct {
		Idle struct {
			Slots struct {
				Cards []struct {
					Device  string `json:"device"`
					Host    string `json:"host"`
					Current string `json:"current_state"`
				} `json:"cards"`
			} `json:"slots"`
		} `json:"idle"`
	}
	if err := f.client.Call(f.ctx, http.MethodGet, "/api/status?sections=idle", nil, &utilization); err != nil {
		t.Fatal(err)
	}
	states := map[string]string{}
	for _, c := range utilization.Idle.Slots.Cards {
		states[c.Host+"/"+c.Device] = c.Current
	}
	cpu, unified := f.workers[cpuNode].HostID+"/cpu", f.workers[unifiedGPU].HostID+"/metal"
	if states[cpu] != "idle_no_demand" || states[unified] != "idle_with_work_waiting" {
		t.Fatalf("idle slots %v, want %s idle with no demand and %s idle with work waiting", states, cpu, unified)
	}
}
