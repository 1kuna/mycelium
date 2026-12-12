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

func TestCustodyIssuesInStatusAndHealth(t *testing.T) {
	ref := contract.AttemptRef{Job: "held", Attempt: 2}
	hold := contract.Reason{Code: contract.CustodySupervisorLost, Machine: "worker", Owner: contract.OwnerOperator, Detail: "missing receipt", Clears: "exit verified", Next: "verify host restart"}.Hold()
	issue := contract.Alert{Code: contract.CauseCustodyUnresolved, Machine: "worker", Ref: &ref, Owner: hold.Owner, Text: hold.Summary(), Hold: hold}
	v := contract.View{At: t0, Alerts: []contract.Alert{issue}, Jobs: []contract.Job{{ID: ref.Job, Spec: contract.Spec{Project: "project"}, State: contract.StateSucceeded}}}
	if s := Status(v, nil); len(s.Alerts) != 1 || alertNext(s.Alerts[0]) != hold.Next {
		t.Fatalf("missing fleet alert %+v", s)
	}
	for _, project := range []string{"", "project"} {
		if h := healthOf(v, project); len(h.Waiting) != 1 || h.Waiting[0].Hold != hold {
			t.Fatalf("missing health issue %+v", h)
		}
	}
	if h := healthOf(v, "another"); len(h.Waiting) != 0 {
		t.Fatal("cross-project custody report")
	}
}
