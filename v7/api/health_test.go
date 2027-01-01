package api

import (
	"net/url"
	"reflect"
	"slices"
	"testing"
	"time"

	"mycelium/v7/contract"
)

func TestHealthCountsUniqueJobsAndWindowedStorageRefusals(t *testing.T) {
	v := statusFixture()
	v.Machines[0].Inventory.MachineCare = "restart pending"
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
	out := healthOf(v, "", v.At.Add(-contract.HealthWindow), v.At)
	m := out.Machines[0]
	if m.MachineCare != "restart pending" || m.ID != "m1" || m.Missed["storage_floor"] != 3 ||
		m.Refusals["preflight"] != 1 || m.Refusals["upload"] != 1 || len(m.Refusals) != 2 || m.LaunchRefusals["too many open files"] != 2 ||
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
	out := healthOf(view, "example", view.At.Add(-contract.HealthWindow), view.At)
	if len(out.Machines) != 1 {
		t.Fatalf("machines %+v", out.Machines)
	}
	m := out.Machines[0]
	if m.Opportunity != 6 || len(m.IdleBy) != 0 || !slices.Equal(m.BlockedJobs[contract.CapacityPin], []string{"pruned-job"}) ||
		!slices.Equal(m.BlockedJobs[contract.CapacityVariant], []string{"retained"}) {
		t.Fatalf("health %+v", m)
	}
}

func TestFleetHealthSplitsIdleHoursByReason(t *testing.T) {
	ago := func(h int) time.Time { return t0.Add(-time.Duration(h) * time.Hour) }
	spell := func(slot, cause string, from, through int) contract.CapacityMiss {
		return contract.CapacityMiss{Machine: "m1", Slot: slot, Cause: cause, Since: ago(from), At: ago(through)}
	}
	v := contract.View{
		At: t0,
		CapacityHistory: []contract.CapacityMiss{
			spell("cpu", contract.CapacityMemory, 60, 40),
			spell("cpu", contract.CapacityPin, 40, 5),
			spell("cuda:0", contract.IdleSeemedToFit, 12, 10),
			{Machine: "m1", Project: "alpha", Slot: "cpu", Since: ago(30), At: ago(1)}, // a project's own opportunity
		},
		CapacitySpells: []contract.CapacityMiss{
			spell("cpu", contract.CapacityPin, 40, 5), // committed after the view was read
			spell("cpu", contract.CapacityMemory, 5, 0),
		},
	}
	for _, c := range []struct {
		query string
		want  []contract.IdleReason
	}{
		{"", []contract.IdleReason{{Slot: "cpu", Reason: contract.CapacityPin, Hours: 19}, {Slot: "cpu", Reason: contract.CapacityMemory, Hours: 5}, {Slot: "cuda:0", Reason: contract.IdleSeemedToFit, Hours: 2}}},
		{"since=10h&until=" + ago(35).Format(time.RFC3339), []contract.IdleReason{{Slot: "cpu", Reason: contract.CapacityMemory, Hours: 5}, {Slot: "cpu", Reason: contract.CapacityPin, Hours: 5}}},
	} {
		q, err := url.ParseQuery(c.query)
		if err != nil {
			t.Fatal(err)
		}
		from, through, err := healthPeriod(q, v.At)
		if err != nil {
			t.Fatal(err)
		}
		if out := healthOf(v, "", from, through); len(out.Machines) != 1 || !slices.Equal(out.Machines[0].IdleBy, c.want) {
			t.Errorf("%q: %+v", c.query, out.Machines)
		}
	}
	if _, _, err := healthPeriod(url.Values{"since": {"200h"}}, v.At); err == nil {
		t.Error("reported a period whose records are gone")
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
		report := healthOf(v, "p", v.At.Add(-contract.HealthWindow), v.At)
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
	if got := healthOf(v, "p", v.At.Add(-contract.HealthWindow), v.At); got.OldestReady != nil || len(got.Openings) != 0 {
		t.Fatalf("stale wait %+v", got)
	}
}

func TestHealthReportsUnconfirmedCardReleaseWithoutWaitingJobs(t *testing.T) {
	aged := contract.RunningAttempt{
		Ref: contract.AttemptRef{Job: "original", Attempt: 2}, Devices: []string{"xpu:0"},
		Inactive: true, UnconfirmedCustody: true, CustodyInactiveAt: t0.Add(-contract.MachineLossGrace),
	}
	recent, cpu, related := aged, aged, aged
	recent.CustodyInactiveAt = recent.CustodyInactiveAt.Add(time.Second)
	cpu.Devices = nil
	related.UnconfirmedCustody = false
	stopping := contract.RunningAttempt{
		Ref: contract.AttemptRef{Job: "stopping", Attempt: 1}, Devices: []string{"xpu:1"},
		Stopping: true, StopAt: aged.CustodyInactiveAt.Add(-time.Second), ReleaseBy: t0.Add(-time.Second),
	}
	exited, recentStop, cudaStop := stopping, stopping, stopping
	exited.Exited = true
	recentStop.StopAt = t0.Add(-time.Second)
	cudaStop.Devices = []string{"cuda:0"}
	v := contract.View{At: t0, Machines: []contract.MachineView{{
		ID: "m1", Running: []contract.RunningAttempt{aged, recent, cpu, related, stopping, exited, recentStop, cudaStop},
	}}}
	health := healthOf(v, "", v.At.Add(-contract.HealthWindow), v.At)
	want := []contract.UnconfirmedRelease{
		{Ref: stopping.Ref, Devices: stopping.Devices, Since: stopping.StopAt},
		{Ref: aged.Ref, Devices: aged.Devices, Since: aged.CustodyInactiveAt},
	}
	if len(health.Machines) != 1 || !reflect.DeepEqual(health.Machines[0].UnconfirmedReleases, want) || len(health.Waiting) != 0 {
		t.Fatalf("wrong release report: %+v", health)
	}
	if scoped := healthOf(v, "p", v.At.Add(-contract.HealthWindow), v.At); len(scoped.Machines) != 0 {
		t.Fatalf("project health exposed a fleet release: %+v", scoped.Machines)
	}
	if alerts := Alerts(v); len(alerts) != 0 {
		t.Fatalf("a release line produced a machine alert: %+v", alerts)
	}
}

func TestHealthWaitsForIntelCardSavingWindow(t *testing.T) {
	attempt := contract.RunningAttempt{
		Ref: contract.AttemptRef{Job: "saving", Attempt: 1}, Devices: []string{"xpu:0"},
		Stopping: true, StopAt: t0.Add(-2 * contract.MachineLossGrace),
	}
	v := contract.View{At: t0, Machines: []contract.MachineView{{
		ID: "m1", Running: []contract.RunningAttempt{attempt},
	}}}
	for _, deadline := range []time.Time{{}, t0.Add(time.Second), t0.Add(-time.Second)} {
		v.Machines[0].Running[0].ReleaseBy = deadline
		report := healthOf(v, "", t0.Add(-contract.HealthWindow), t0)
		got := report.Machines[0].UnconfirmedReleases
		if want := !deadline.IsZero() && deadline.Before(t0); (len(got) == 1) != want {
			t.Fatalf("release forecast %v: got %+v, want stuck line = %v", deadline, got, want)
		}
	}
}

func TestHealthAndIdleStatusUsePublishedDeviceFit(t *testing.T) {
	d := contract.DeviceFit{
		Machine: "m1", Slot: "xpu:0",
		Obstacles: []contract.DeviceObstacle{{Kind: contract.DeviceShortage, Job: "job", Detail: "cores: needs 8.0, 4.0 free"}},
	}
	v := contract.View{Plan: contract.Plan{DeviceFits: []contract.DeviceFit{d}}}
	health := healthOf(v, "", v.At.Add(-contract.HealthWindow), v.At)
	if len(health.Machines) != 1 || !reflect.DeepEqual(health.Machines[0].Devices, []contract.DeviceFit{d}) ||
		!reflect.DeepEqual(idleOf(v, idleSpells(v)).Devices, []contract.DeviceFit{d}) {
		t.Fatalf("device answer diverged from plan: health %+v, status %+v", health, idleOf(v, idleSpells(v)))
	}
	if scoped := healthOf(v, "other", v.At.Add(-contract.HealthWindow), v.At); len(scoped.Machines) != 0 {
		t.Fatalf("project health exposed fleet device diagnoses: %+v", scoped.Machines)
	}
}

func TestHealthReportsUnencodableResponse(t *testing.T) {
	h := Handler(fixtureQueue(), fakeBlobs{}, Options{
		Token: token,
		QueueBackup: func() contract.QueueBackupHealth {
			return contract.QueueBackupHealth{SnapshotAt: time.Date(10000, 1, 1, 0, 0, 0, 0, time.UTC)}
		},
	})
	w := serve(h, call{method: "GET", path: "/api/health"})
	if w.Code != 500 || w.Header().Get("X-Myce-Error-Code") != "request_failed" {
		t.Fatalf("health status = %d, body = %q", w.Code, w.Body.String())
	}
}
