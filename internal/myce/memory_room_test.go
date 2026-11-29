package myce

import (
	"math"
	"testing"
	"time"
)

// Idle RAM offered to jobs on fleet-shaped hosts (synthetic, rounded to the
// shapes in the 2026-11-11 capacity audit): total, idle p50/p95/max, explicit
// reserve and authored allowance. Every protection is one margin on the live
// reading, so no mode subtracts the idle footprint twice.
func TestHostMemoryLedgerFleetShapes(t *testing.T) {
	type shape struct {
		name                 string
		total, p50, p95, max float64
		reserve, allowance   float64
		unified, darwin      bool
		role                 string
		measured             bool
		want                 float64
	}
	for _, s := range []shape{
		{name: "unified-authored", total: 121.06, p50: 4, p95: 4.5, max: 5, reserve: 16, allowance: 96, unified: true, want: 96},
		{name: "unified-measured", total: 121.06, p50: 4, p95: 4.5, max: 5, reserve: 16, allowance: 96, unified: true, measured: true, want: 101.06},
		{name: "services-authored", total: 31.21, p50: 8.2, p95: 12, max: 14.6, reserve: 4, allowance: 24, role: hostRoleServices, want: 16.61},
		{name: "services-measured", total: 31.21, p50: 8.2, p95: 12, max: 14.6, reserve: 4, allowance: 24, role: hostRoleServices, measured: true, want: 16.61},
		{name: "node16-authored", total: 16, p50: 6.6, p95: 8, max: 8.6, reserve: 4, allowance: 5.25, darwin: true, want: 5.25},
		{name: "node16-measured", total: 16, p50: 6.6, p95: 8, max: 8.6, reserve: 4, allowance: 5.25, darwin: true, measured: true, want: 5.4},
		{name: "node24-authored", total: 24, p50: 12.7, p95: 14, max: 14.7, reserve: 3, allowance: 6.5, darwin: true, want: 6.5},
		{name: "node24-measured", total: 24, p50: 12.7, p95: 14, max: 14.7, reserve: 3, allowance: 6.5, darwin: true, measured: true, want: 8.3},
	} {
		t.Run(s.name, func(t *testing.T) {
			q, clock := fixture(t)
			m := machine(s.name, "cpu", s.name+"-host")
			m.CapabilityProfile.SystemMemoryBytes = uint64(s.total * (1 << 30))
			if s.darwin {
				m.CapabilityProfile.OS, m.CapabilityProfile.Arch = "darwin", "arm64"
			}
			if s.unified {
				m.GPU, m.UnifiedMemory, m.CapabilityProfile.MemoryLayout = "cuda", true, "unified"
				m.ReservedMemoryGB = s.reserve
			}
			m.HostMemoryMeasured, m.HostMemoryBudgetGB, m.HostMemoryBudgetMeasured = true, s.allowance, s.measured
			m.CapabilityProfile.Availability = &Availability{Mode: "dedicated", Available: true}
			m.MemoryObservation = &HostMemoryObservation{TotalGB: s.total, MyceliumGB: .1, ReserveGB: s.reserve, BaselineVersion: 1, Quiescent: true}
			idle := func(used float64) {
				m.MemoryObservation.UsedGB = used
				m.HostAvailableMemoryGB = max(0, s.total-used-s.reserve)
			}
			for i := range 100 {
				idle(s.p50)
				if i >= 88 {
					idle(s.p95)
				}
				if i == 99 {
					idle(s.max)
				}
				q.recordExternalMemory(&m)
				clock.Advance(time.Minute)
			}
			q.s.HostMaintenance = map[string]HostMaintenance{m.HostID: {Role: s.role, MemoryBudget: &HostMemoryBudget{GiB: s.allowance, Measured: s.measured}}}
			idle(s.p50)
			sample := clock.Now()
			m.HostHealth = &HostHealth{Probe: &ProbeObservation{PeriodSeconds: 12, CostSeconds: .1, ValidSeconds: 24.1}, History: []HostHealthSample{{At: sample}}}
			if _, err := q.Checkin(Checkin{Machine: m, period: 12 * time.Second}); err != nil {
				t.Fatal(err)
			}
			if d := q.s.Machines[m.ID].HostMemoryDerivation; s.measured && d != nil {
				q.s.Machines[m.ID].HostMemoryBudgetGB = d.AllowanceGB // The worker acknowledges the reply.
			}
			q.refreshHostMemory()
			got := q.s.Machines[m.ID].FreeHostMemoryGB
			if math.Abs(got-s.want) > .01 {
				t.Fatalf("idle room %.2f GiB, want %.2f", got, s.want)
			}
		})
	}
}

// A measured allowance moves with idle history. Until the worker acknowledges
// the new value, admission uses the lower of new and acknowledged: a rise
// waits for the acknowledgement, a fall binds at once, and neither pauses the
// host or drops its readiness.
func TestHostMemoryLedgerMeasuredShiftNeverPauses(t *testing.T) {
	q, clock := fixture(t)
	m := measuredMemoryMachine() // 32 GiB, reserve 2, authored fallback 20.
	m.CapabilityProfile.Availability = &Availability{Mode: "dedicated", Available: true}
	m.MemoryObservation.Quiescent = true
	idle := func(used float64, n int) {
		for range n {
			m.MemoryObservation.UsedGB, m.HostAvailableMemoryGB = used, 32-used-2
			q.recordExternalMemory(&m)
			clock.Advance(time.Minute)
		}
	}
	idle(4, 10)
	q.s.HostMaintenance = map[string]HostMaintenance{m.HostID: {MemoryBudget: &HostMemoryBudget{GiB: 20, Measured: true}}}
	reply := check(t, q, m, nil)
	ack := func(gib float64) {
		m.HostMemoryBudgetGB = gib
		check(t, q, m, nil)
	}
	ack(reply.HostMemoryBudget.GiB)
	stored := func() *Machine { return q.s.Machines[m.ID] }
	if got := stored().EffectiveHostMemoryBudgetGB; got != 26 || stored().HostMemoryPolicyMismatch {
		t.Fatal("measured allowance not applied", got)
	}
	healthy, err := q.HostMaintenanceStatus(m.HostID)
	if err != nil {
		t.Fatal(err)
	}

	// Idle use falls: the derived allowance rises to 28 before acknowledgement.
	idle(2, 40)
	reply = check(t, q, m, nil)
	if reply.AdmissionBlocked || reply.HostMemoryBudget.GiB != 28 {
		t.Fatal("rising allowance paused admission", reply.AdmissionBlocked, reply.HostMemoryBudget)
	}
	if got := stored().EffectiveHostMemoryBudgetGB; got != 26 || stored().HostMemoryPolicyMismatch || stored().FreeHostMemoryGB != 26 {
		t.Fatal("unacknowledged rise was spent or reported as pending", got, stored().FreeHostMemoryGB)
	}
	j := submit(t, q, cpuSpec(1, 1))
	if got := check(t, q, m, nil).Job; got == nil || got.ID != j.ID {
		t.Fatal("pending acknowledgement held admission", job(t, q, j.ID).Reason)
	}
	if status, err := q.HostMaintenanceStatus(m.HostID); err != nil || status.Healthy != healthy.Healthy {
		t.Fatal("a measured shift changed readiness", status.Healthy, healthy.Healthy, err)
	}
	ack(28)
	if got := stored().EffectiveHostMemoryBudgetGB; got != 28 {
		t.Fatal("acknowledged rise not applied", got)
	}

	// Idle use rises: the lower derived allowance binds before acknowledgement.
	finish(t, q, q.s.Jobs[j.ID], true)
	idle(10, 200)
	check(t, q, m, nil)
	if got := stored().EffectiveHostMemoryBudgetGB; got >= 28 || got != stored().HostMemoryDerivation.AllowanceGB {
		t.Fatal("falling allowance waited for acknowledgement", got, stored().HostMemoryDerivation)
	}
}

// Reopen the old queue database, then check both sides of the worker
// acknowledgement. The raw sample, owner reserve and charge admission must
// all agree after the old 96 GiB ceiling clears.
func TestHostMemoryLiveCUDAMigration(t *testing.T) {
	q, clock := fixture(t)
	m := unifiedCUDAAdmissionMachine()
	m.MemoryObservation = &HostMemoryObservation{TotalGB: 121, UsedGB: 4, ReserveGB: 4, BaselineVersion: 1}
	m.ReservedMemoryGB, m.FreeMemoryGB, m.TotalMemoryGB = 4, 113, 117
	m.HostAvailableMemoryGB = 113
	report := func() Reply {
		t.Helper()
		m.HostHealth = &HostHealth{History: []HostHealthSample{{At: clock.Now()}}}
		return check(t, q, m, nil)
	}
	report()
	// Persist the exact pre-upgrade policy form without the new override marker.
	if err := q.update(func() error {
		policy := q.s.HostMaintenance[m.HostID]
		legacy, _ := hostMemoryAllowance(96)
		policy.MemoryBudget = &legacy
		q.s.HostMaintenance[m.HostID] = policy
		measured, _ := hostMemoryAllowance(48)
		measured.Measured = true
		q.s.HostMaintenance["legacy-measured"] = HostMaintenance{MemoryBudget: &measured}
		shared, _ := hostMemoryAllowance(4)
		q.s.HostMaintenance["shared"] = HostMaintenance{
			MemoryBudget: &shared, SharedHost: &SharedHostProfile{InteractiveReserveGB: 4},
		}
		return nil
	}); err != nil {
		t.Fatal(err)
	}
	q = reopenQueue(t, q, clock)
	if budget := q.s.HostMaintenance["legacy-measured"].MemoryBudget; budget == nil || budget.Measured || budget.GiB != 0 {
		t.Fatalf("legacy measured allowance was retained: %+v", budget)
	}
	if budget := q.s.HostMaintenance["shared"].MemoryBudget; budget == nil || budget.GiB != 4 {
		t.Fatalf("shared host lost its 4 GiB slice: %+v", budget)
	}

	terms := func() *HostMemoryTerms {
		t.Helper()
		status, err := q.HostMaintenanceStatus(m.HostID)
		if err != nil || len(status.Workers) != 1 || status.Workers[0].Machine.HostMemory == nil {
			t.Fatalf("host status: %+v, %v", status, err)
		}
		return status.Workers[0].Machine.HostMemory
	}
	if reply := report(); reply.HostMemoryBudget.GiB != 0 || reply.HostMemoryBudget.Measured {
		t.Fatalf("legacy worker revived its old cap: %+v", reply.HostMemoryBudget)
	}
	if got := terms(); got.RoomGB != 96 || got.AllowanceGB != 96 || got.AllowanceSource != "worker_acknowledgement" {
		t.Fatalf("queue spent a cap removal before worker acknowledgement: %+v", got)
	}
	m.HostMemoryBudgetGB = 0
	clock.Advance(time.Second)
	report()
	if got := terms(); got.PhysicalGB != 121 || got.RawAvailableGB == nil || *got.RawAvailableGB != 117 ||
		got.MarginGB != 4 || got.RoomGB != 113 || got.AllowanceSource != "" {
		t.Fatalf("wrong idle physical room after migration: %+v", got)
	}

	tooBig := spec("experiment")
	tooBig.Needs.MinDeviceMemoryGB, tooBig.Needs.MinHostMemoryGB = 24, 90
	large := submit(t, q, tooBig)
	if reply := report(); reply.Job != nil {
		t.Fatalf("admitted beyond physical room: %+v", reply.Job)
	}
	fits := spec("experiment")
	fits.Needs.MinDeviceMemoryGB, fits.Needs.MinHostMemoryGB = 24, 88.75
	want := submit(t, q, fits)
	got := assignedJob(report())
	if got == nil || got.ID != want.ID {
		t.Fatalf("fitting 112.75 GiB request still blocked: large %s, fitting %s", job(t, q, large.ID).Reason, job(t, q, want.ID).Reason)
	}
	finish(t, q, got, true)

	if _, err := q.ChangeHostMaintenance(m.HostID, HostMaintenanceRequest{Action: "drain"}); err != nil {
		t.Fatal(err)
	}
	manual := 100.0
	if _, err := q.ChangeHostMaintenance(m.HostID, HostMaintenanceRequest{Action: "budget", MemoryBudgetGB: &manual}); err != nil {
		t.Fatal(err)
	}
	m.HostMemoryBudgetGB = manual
	report()
	q = reopenQueue(t, q, clock)
	report()
	if got := terms(); got.RoomGB != 100 || got.AllowanceSource != "manual_override" {
		t.Fatalf("operator override did not survive a restart: %+v", got)
	}
}

// The owners' current resident use is already in the raw sample. Only the
// projected increase from the independently maintained R5 hold is deducted.
func TestHostMemoryLiveDiscreteOwners(t *testing.T) {
	q, clock := fixture(t)
	m := r5Machine(0)
	m.HostMemoryBudgetMeasured = false
	m.GPU, m.CapabilityProfile.SystemMemoryBytes = "xpu", 63<<30
	m.MemoryObservation = &HostMemoryObservation{TotalGB: 63, ReserveGB: 2, BaselineVersion: 1, Quiescent: true}
	q.s.HostMaintenance = map[string]HostMaintenance{m.HostID: {Role: hostRoleServices}}
	for i := range 20 {
		used := 10.0
		if i == 19 {
			used = 15
		}
		m.MemoryObservation.UsedGB, m.HostAvailableMemoryGB = used, 63-used-2
		q.recordExternalMemory(&m)
		clock.Advance(time.Second)
	}
	if err := q.update(func() error {
		q.stagedMemoryEvidence().writeOwners(ownersKey(&m, "ram"), memoryOwnersHold{PeakGB: 16, Window: firstOwnersWindow})
		return nil
	}); err != nil {
		t.Fatal(err)
	}

	m.MemoryObservation.Quiescent = false
	m.MemoryObservation.UsedGB, m.HostAvailableMemoryGB = 12, 49
	pool := r5RAM(58, 46)
	pool.KeepGB, pool.OwnersGB, pool.ReachGB = 5, 12, shadowGB(46)
	r5Check(t, q, m, pool)
	status, err := q.HostMaintenanceStatus(m.HostID)
	if err != nil {
		t.Fatal(err)
	}
	got := status.Workers[0].Machine.HostMemory
	if got == nil || got.RawAvailableGB == nil || *got.RawAvailableGB != 51 || got.MarginGB != 5 ||
		got.OwnersHoldGB != 4 || got.RoomGB != 42 || got.AllowanceSource != "" {
		t.Fatalf("live room must be 51 raw - 5 margin - 4 owners: %+v", got)
	}
	need := cpuSpec(1, 43)
	need.Needs.MinHostMemoryGB = 43
	over := submit(t, q, need)
	if got := assignedJob(r5Check(t, q, m, pool)); got != nil {
		t.Fatalf("admitted over the owners' hold: %+v", got)
	}
	need.Needs.HostMemoryGB, need.Needs.MinHostMemoryGB = 42, 42
	fit := submit(t, q, need)
	gotJob := assignedJob(r5Check(t, q, m, pool))
	if gotJob == nil || gotJob.ID != fit.ID {
		t.Fatalf("42 GiB did not fit: large %s, fitting %s", job(t, q, over.ID).Reason, job(t, q, fit.ID).Reason)
	}
}
