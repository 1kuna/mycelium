package api

import (
	"slices"
	"strings"
	"testing"
	"time"

	"mycelium/v7/contract"
)

func TestHealthShowsDarwinCleanupEvenWithOtherBlockers(t *testing.T) {
	v := statusFixture()
	m := &v.Machines[0]
	m.Inventory.DarwinJobSlots = 2
	m.Sample.DarwinJobsUnavailable = []contract.AttemptRef{{Job: "old", Attempt: 1}}
	actions := healthOf(v, "").Machines[0].Actions
	if len(actions) != 1 || actions[0].Jobs != 0 || !strings.Contains(actions[0].Action, "worker log") {
		t.Fatalf("expected a repair action without claiming a start: %+v", actions)
	}
	if detail := Status(v, nil).Machines[0].Detail; !strings.Contains(detail, "1 of 2") {
		t.Fatalf("missing withheld accounts: %s", detail)
	}
	v.Plan.Capacity = []contract.CapacityAction{{Machine: m.ID, Job: "wait-room", Cause: actions[0].Cause, Action: actions[0].Action}}
	if got := healthOf(v, "").Machines[0].Actions; len(got) != 1 || got[0].Jobs != 1 {
		t.Fatalf("expected a single action with its eligible job: %+v", got)
	}
	m.Silent = true
	if got := healthOf(v, "").Machines[0].Actions; len(got) != 0 {
		t.Fatalf("advised repair from a stale sample: %+v", got)
	}
}

func TestHealthCountsUniqueJobsAndWindowedStorageRefusals(t *testing.T) {
	v := statusFixture()
	v.Machines[1].Fresh, v.Machines[1].Silent = true, false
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
	out := healthOf(v, "")
	m := out.Machines[0]
	if m.ID != "m1" || m.Idle.Defect != 3 || m.Idle.Opportunity != 3 || m.Missed["storage_floor"] != 3 ||
		m.Refusals["preflight"] != 1 || m.Refusals["upload"] != 1 ||
		!slices.ContainsFunc(m.Actions, func(a contract.HealthAction) bool { return a.Cause == "storage_floor" && a.Bytes == 30 && a.Jobs == 2 }) {
		t.Fatalf("unexpected health %+v", m)
	}
	if got := out.Machines[1]; got.Missed["missing_variant"] != 1 || len(got.Actions) != 1 || got.Actions[0].Jobs != 1 {
		t.Fatalf("unexpected variant advice %+v", got)
	}
}

func TestProjectHealthClipsAndDeduplicatesObservedSlotHours(t *testing.T) {
	ago := func(hours time.Duration) time.Time { return t0.Add(-hours * time.Hour) }
	spell := func(project, slot string, from, through time.Duration) contract.CapacityMiss {
		return contract.CapacityMiss{Project: project, Machine: "m1", Slot: slot, Since: ago(from), At: ago(through)}
	}
	view := contract.View{
		At:   t0,
		Jobs: []contract.Job{{ID: "retained", Spec: contract.Spec{Project: "example"}}},
		CapacityHistory: []contract.CapacityMiss{
			spell("example", "cpu", 30, 22),
			spell("example", "cpu", 23, 20),
			spell("another", "cpu", 20, 0),
			{At: ago(22), Machine: "m1", Job: "pruned-job", Project: "example", Cause: contract.CapacityPin},
			{At: ago(20), Machine: "m1", Job: "retained", Cause: contract.CapacityVariant},
			{At: ago(25), Machine: "m1", Job: "old", Project: "example", Cause: contract.CapacityVariant},
			{At: ago(1), Machine: "m1", Job: "other-project", Project: "another", Cause: contract.CapacityPin},
		},
		CapacitySpells: []contract.CapacityMiss{
			spell("example", "cpu", 23, 20), // same interval was committed after the view was read
			spell("example", "metal:0", 2, 0),
		},
	}
	out := healthOf(view, "example")
	if len(out.Machines) != 1 {
		t.Fatalf("machines %+v", out.Machines)
	}
	m := out.Machines[0]
	if m.Idle.Opportunity != 6 || !slices.Equal(m.BlockedJobs[contract.CapacityPin], []string{"pruned-job"}) ||
		!slices.Equal(m.BlockedJobs[contract.CapacityVariant], []string{"retained"}) {
		t.Fatalf("health %+v", m)
	}
}
