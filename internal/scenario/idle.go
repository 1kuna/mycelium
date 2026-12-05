package scenario

import (
	"net/http"
	"testing"
	"time"
)

func (suite suite) idle(t *testing.T) {
	f := suite.newScenarioFleet(t, cpuNode)
	var spec Spec
	spec.Name, spec.Project = "pinned work", "scenario"
	spec.Run.Command = []string{"true"}
	spec.AllowedMachines = []string{f.workers[cpuNode].ID}
	f.submit(spec)
	f.advance(time.Second)

	var utilization struct {
		Idle struct {
			Slots struct {
				Cards []struct {
					Device string `json:"device"`
					Host   string `json:"host"`
				} `json:"cards"`
			} `json:"slots"`
		} `json:"idle"`
	}
	if err := f.client.Call(f.ctx, http.MethodGet, "/api/status?sections=idle", nil, &utilization); err != nil {
		t.Fatal(err)
	}
	cards := utilization.Idle.Slots.Cards
	if len(cards) != 1 || cards[0].Device != "cpu" || cards[0].Host != f.workers[cpuNode].HostID {
		t.Fatal("idle status omitted the enrolled CPU slot")
	}
}
