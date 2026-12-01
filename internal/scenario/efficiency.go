package scenario

import (
	"net/http"
	"reflect"
	"testing"
	"time"
)

func (suite suite) efficiency(t *testing.T) {
	f := suite.newScenarioFleet(t, cpuNode)
	var spec Spec
	spec.Name, spec.Project = "pinned work", "scenario"
	spec.Run.Command = []string{"true"}
	spec.AllowedMachines = []string{f.workers[cpuNode].ID}
	f.submit(spec)
	f.advance(time.Second)

	type report struct {
		Metrics *struct {
			UnjustifiedHostPins int      `json:"unjustified_host_pins"`
			IdleCompatibleHours *float64 `json:"idle_compatible_gpu_hours"`
			NonProductionBusy   *float64 `json:"non_production_gpu_busy_share"`
		} `json:"metrics"`
	}
	var efficiency report
	var status struct {
		Efficiency report `json:"efficiency"`
	}
	if err := f.client.Call(f.ctx, http.MethodGet, "/api/efficiency", nil, &efficiency); err != nil {
		t.Fatal(err)
	}
	if err := f.client.Call(f.ctx, http.MethodGet, "/api/status?sections=efficiency", nil, &status); err != nil {
		t.Fatal(err)
	}
	if efficiency.Metrics == nil || efficiency.Metrics.UnjustifiedHostPins != 1 {
		t.Fatalf("efficiency did not count the job's machine pin: %+v", efficiency.Metrics)
	}
	if efficiency.Metrics.IdleCompatibleHours != nil || efficiency.Metrics.NonProductionBusy != nil {
		t.Fatal("CPU-only inventory produced a GPU measurement")
	}
	if !reflect.DeepEqual(efficiency, status.Efficiency) {
		t.Fatal("status and efficiency disagree on metrics from the same clock")
	}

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
