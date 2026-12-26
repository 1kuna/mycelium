package api

import (
	"testing"

	"mycelium/v7/contract"
)

func TestWatchKeepsCPUPrecisionForPercentages(t *testing.T) {
	m := watchedMachineView("worker", 8, 7.875)
	p := seePicture(t, &Watch{}, contract.Snapshot{Now: t0, Machines: []contract.MachineView{m}}, contract.Plan{}, nil)
	used := p.Machines[0].Used
	if used == nil {
		t.Fatal("busy cores missing")
	}
	if *used != 0.125 {
		t.Fatalf("busy cores = %v, want 0.125 so the page can round 1.5625%% to 2%%", *used)
	}
}
