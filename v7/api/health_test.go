package api

import (
	"slices"
	"testing"
	"time"

	"mycelium/v7/contract"
)

func TestHealthCountsUniqueJobsAndWindowedStorageRefusals(t *testing.T) {
	v := statusFixture()
	v.Machines[1].Fresh, v.Machines[1].Silent = true, false
	v.Machines[1].Inventory.DeviceMemoryUnavailable = true
	v.Jobs = append(v.Jobs, contract.Job{ID: "another", State: contract.StateQueued})
	v.Plan.Capacity = []contract.CapacityAction{
		{Machine: "m1", Job: "wait-room", Cause: "storage_floor", Bytes: 10},
		{Machine: "m1", Job: "wait-room", Cause: "storage_floor", Bytes: 20},
		{Machine: "m1", Job: "another", Cause: "storage_floor", Bytes: 30},
		{Machine: "m2", Job: "another", Cause: "missing_variant", Action: "Add and test a variant targeting xpu"},
	}
	v.CapacityHistory = []contract.CapacityMiss{
		{At: t0.Add(-time.Hour), Machine: "m1", Job: "wait-room", Cause: "storage_floor"},
		{At: t0.Add(-time.Hour), Machine: "m1", Job: "finished", Cause: "storage_floor"},
		{At: t0.Add(-25 * time.Hour), Machine: "m1", Job: "expired", Cause: "storage_floor"},
		{At: t0.Add(-time.Hour), Machine: "m1", Cause: "storage_floor", Refusal: "preflight"},
		{At: t0.Add(-time.Hour), Machine: "m1", Cause: "storage_floor", Refusal: "upload"},
	}
	out := healthOf(v)
	m := out.Machines[0]
	if m.ID != "m1" || m.DeviceMemoryUnavailable || m.Idle.Defect != 3 || m.Idle.Opportunity != 3 || m.Missed["storage_floor"] != 3 ||
		m.Refusals["preflight"] != 1 || m.Refusals["upload"] != 1 ||
		!slices.ContainsFunc(m.Actions, func(a contract.HealthAction) bool { return a.Cause == "storage_floor" && a.Bytes == 30 && a.Jobs == 2 }) {
		t.Fatalf("unexpected health %+v", m)
	}
	if got := out.Machines[1]; !got.DeviceMemoryUnavailable || got.Missed["missing_variant"] != 1 || len(got.Actions) != 1 || got.Actions[0].Jobs != 1 {
		t.Fatalf("unexpected variant advice %+v", got)
	}
}
