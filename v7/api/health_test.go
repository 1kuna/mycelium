package api

import (
	"bytes"
	"encoding/json"
	"reflect"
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
		{At: t0.Add(-time.Hour), Machine: "m1", Cause: contract.CauseLaunchBusy, Refusal: "too many open files"},
		{At: t0.Add(-time.Minute), Machine: "m1", Cause: contract.CauseLaunchBusy, Refusal: "too many open files"},
	}
	out := healthOf(v, "")
	m := out.Machines[0]
	if m.ID != "m1" || m.Idle.Defect != 3 || m.Idle.Opportunity != 3 || len(m.IdleObserved) != 0 || m.Missed["storage_floor"] != 3 ||
		m.Refusals["preflight"] != 1 || m.Refusals["upload"] != 1 || len(m.Refusals) != 2 || m.LaunchRefusals["too many open files"] != 2 ||
		!slices.ContainsFunc(m.Actions, func(a contract.HealthAction) bool { return a.Cause == "storage_floor" && a.Bytes == 30 && a.Jobs == 2 }) {
		t.Fatalf("unexpected health %+v", m)
	}
	if got := out.Machines[1]; got.Missed["missing_variant"] != 1 || len(got.Actions) != 1 || got.Actions[0].Jobs != 1 {
		t.Fatalf("unexpected variant advice %+v", got)
	}
	raw, err := json.Marshal(out)
	if err != nil {
		t.Fatal(err)
	}
	// Decode the original fields with their original value shape and also
	// verify the key exists when every current-plan estimate is zero.
	var legacy struct {
		Machines []struct {
			Idle struct {
				Defect, Opportunity, Legitimate float64
			} `json:"idle_slot_hours"`
		}
	}
	if err := json.Unmarshal(raw, &legacy); err != nil {
		t.Fatal(err)
	}
	if out.IdleHoursScope != contract.IdleHoursCurrentPlan || len(legacy.Machines) != 3 ||
		contract.IdleHours(legacy.Machines[0].Idle) != out.Machines[0].Idle ||
		contract.IdleHours(legacy.Machines[1].Idle) != out.Machines[1].Idle ||
		contract.IdleHours(legacy.Machines[2].Idle) != out.Machines[2].Idle ||
		out.Machines[2].Idle != (contract.IdleHours{}) ||
		!bytes.Contains(raw, []byte(`"idle_slot_hours":{"defect":0,"opportunity":0,"legitimate":0}`)) {
		t.Fatalf("legacy idle fields changed: %s", raw)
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
	if out.IdleHoursScope != "" || m.Idle.Opportunity != 6 || len(m.IdleObserved) != 0 || !slices.Equal(m.BlockedJobs[contract.CapacityPin], []string{"pruned-job"}) ||
		!slices.Equal(m.BlockedJobs[contract.CapacityVariant], []string{"retained"}) {
		t.Fatalf("health %+v", m)
	}
}

func TestFleetHealthDeduplicatesRecordedIdleObservations(t *testing.T) {
	ago := func(h int) time.Time { return t0.Add(-time.Duration(h) * time.Hour) }
	spell := func(machine, project, slot string, from, through int) contract.CapacityMiss {
		return contract.CapacityMiss{Machine: machine, Project: project, Slot: slot, Since: ago(from), At: ago(through)}
	}
	v := contract.View{
		At: t0,
		CapacityHistory: []contract.CapacityMiss{
			spell("m1", "alpha", "cuda:0", 27, 20),
			spell("m1", "beta", "cuda:0", 23, 5),
			spell("m1", "beta", "cpu", 10, 10),
			spell("expired", "alpha", "cpu", 27, 25),
			{Machine: "m1", Job: "miss", Project: "alpha", Cause: contract.CapacityPin, At: ago(1)},
		},
		CapacitySpells: []contract.CapacityMiss{
			spell("m1", "beta", "cuda:0", 23, 5),
			spell("m1", "alpha", "cuda:0", 4, -1),
		},
	}
	// The first two projects overlap on one card. The hour between
	// the closed and open spells was never observed as an opportunity.
	hours := v.OpportunityHours("", t0.Add(-contract.CapacityWindow))
	if len(hours) != 1 || hours["m1"] != 23 {
		t.Fatalf("fleet opportunity hours %v", hours)
	}
	out := healthOf(v, "")
	want := []contract.IdleObservation{
		{Slot: "cpu", First: ago(10), Last: ago(10)},
		{Slot: "cuda:0", First: ago(23), Last: ago(4)},
	}
	if len(out.Machines) != 1 || out.Machines[0].Idle != (contract.IdleHours{}) ||
		!slices.Equal(out.Machines[0].IdleObserved, want) {
		t.Fatalf("unexpected fleet evidence %+v", out.Machines)
	}
}

func TestHealthOpeningProgress(t *testing.T) {
	since := t0.Add(-time.Hour)
	done := t0.Add(-time.Minute)
	older := since.Add(-time.Hour)
	project := contract.Spec{Project: "p"}
	refs := []contract.AttemptRef{{Job: "finished", Attempt: 1}, {Job: "retry", Attempt: 1}}
	v := contract.View{At: t0, Jobs: []contract.Job{
		{ID: "head", Spec: project, State: contract.StateQueued, WaitingSince: since},
		{ID: "other", State: contract.StateQueued, WaitingSince: older},
		{ID: "parent", Spec: project, State: contract.StateQueued, WaitingSince: older, FanOut: &contract.FanOutState{}},
		{ID: "blocked", Spec: project, State: contract.StateQueued, WaitingSince: older, Dependency: &contract.DependencyState{State: "blocked"}},
		{ID: "finished", State: contract.StateSucceeded, Attempt: 1, FinishedAt: &done},
		{ID: "retry", State: contract.StateSucceeded, Attempt: 2, FinishedAt: &t0},
	}, Plan: contract.Plan{At: t0, Openings: map[string]*contract.Opening{"head": {Since: since, Generation: 2, Releases: refs}}},
		Machines: []contract.MachineView{{ID: "m", Running: []contract.RunningAttempt{{Ref: refs[0], Exited: true}}}}}
	for remaining := 1; remaining >= 0; remaining-- {
		report := healthOf(v, "p")
		if report.OldestReady == nil || report.OldestReady.ID != "head" || report.OldestReady.Since != since || len(report.Openings) != 1 {
			t.Fatalf("wrong wait %+v", report)
		}
		row := report.Openings[0]
		if row.StillCharged != remaining || row.Holders != 2 || row.Generation != 2 || row.LastFinish == nil || *row.LastFinish != done {
			t.Fatalf("wrong holder progress %+v", row)
		}
		v.At = v.At.Add(time.Hour)
		v.Plan.At = v.At
		v.Machines[0].Running = nil
	}
	v.Jobs[0].State = contract.StateRunning
	if got := healthOf(v, "p"); got.OldestReady != nil || len(got.Openings) != 0 {
		t.Fatalf("stale wait %+v", got)
	}
}

func TestHealthAndIdleStatusUsePublishedDeviceFit(t *testing.T) {
	d := contract.DeviceFit{
		Machine: "m1", Slot: "xpu:0",
		Obstacles: []contract.DeviceObstacle{{Kind: contract.DeviceShortage, Job: "job", Detail: "cores: needs 8.0, 4.0 free"}},
	}
	v := contract.View{Plan: contract.Plan{DeviceFits: []contract.DeviceFit{d}}}
	health := healthOf(v, "")
	if len(health.Machines) != 1 || !reflect.DeepEqual(health.Machines[0].Devices, []contract.DeviceFit{d}) ||
		!reflect.DeepEqual(idleOf(v).Devices, []contract.DeviceFit{d}) {
		t.Fatalf("device answer diverged from plan: health %+v, status %+v", health, idleOf(v))
	}
	if scoped := healthOf(v, "other"); len(scoped.Machines) != 0 {
		t.Fatalf("project health exposed fleet device diagnoses: %+v", scoped.Machines)
	}
}

func TestCheckpointMirrorFloorInHealthAndStatus(t *testing.T) {
	job := contract.CheckpointMirrorHold{Job: "job-1", RequiredBytes: 128 << 30}
	floor := &contract.VolumeFloor{FreeBytes: 0, FloorBytes: 500 << 30, HeldJobs: []contract.CheckpointMirrorHold{job}}
	hold := contract.Alert{Code: contract.AlertCheckpointMirrorHeldByFloor, Owner: contract.OwnerOperator, VolumeFloor: floor}
	view := contract.View{Alerts: []contract.Alert{hold}}
	health, status := healthOf(view, ""), Status(view, nil)
	for name, alerts := range map[string][]contract.Alert{"health": health.CheckpointMirror, "status": status.Alerts} {
		if len(alerts) != 1 || alerts[0].Code != hold.Code ||
			alerts[0].VolumeFloor == nil || alerts[0].VolumeFloor.FreeBytes != floor.FreeBytes ||
			alerts[0].VolumeFloor.FloorBytes != floor.FloorBytes ||
			len(alerts[0].VolumeFloor.HeldJobs) != 1 || alerts[0].VolumeFloor.HeldJobs[0] != job {
			t.Errorf("%s alerts = %+v, want hold with %+v for %+v", name, alerts, floor, job)
		}
	}
}
