package myce

import (
	"strings"
	"testing"
	"time"
)

const rebaseTestPeriod = 10 * time.Second

func rebaseHostCheckin(t *testing.T, q *Queue, m Machine) Reply {
	t.Helper()
	reply, err := q.Checkin(Checkin{Machine: m, period: rebaseTestPeriod})
	if err != nil {
		t.Fatal(err)
	}
	return reply
}

func rebaseHostFixture(t *testing.T, m *Machine) (*Queue, *fakeClock) {
	t.Helper()
	q, clock := fixture(t)
	*m = measuredMemoryMachine()
	m.CapabilityProfile.OS = "darwin"
	m.MemoryObservation.Quiescent, m.MemoryObservation.ReserveGB = true, 0
	m.MemoryObservation.UsedGB, m.HostAvailableMemoryGB = 9, 23
	rebaseHostCheckin(t, q, *m)
	if _, err := q.ChangeHostMaintenance(m.HostID, HostMaintenanceRequest{Action: "rebase-memory"}); err == nil {
		t.Fatal("accepted rebase on an enabled host")
	}
	if _, err := q.ChangeHostMaintenance(m.HostID, HostMaintenanceRequest{Action: "drain"}); err != nil {
		t.Fatal(err)
	}
	status, err := q.ChangeHostMaintenance(m.HostID, HostMaintenanceRequest{Action: "rebase-memory"})
	if err != nil || status.ExternalMemory == nil || !status.ExternalMemory.RebaseRequestedAt.Equal(clock.Now()) {
		t.Fatalf("rebase receipt: %+v %v", status.ExternalMemory, err)
	}
	return q, clock
}

func TestMeasuredHostMemoryRebaseAdoptsFreshPeak(t *testing.T) {
	var m Machine
	q, clock := rebaseHostFixture(t, &m)
	key := ownersKey(&m, "ram")
	prior := memoryOwnersHold{PeakGB: 10.5, Window: 2 * firstOwnersWindow}
	if err := q.update(func() error {
		q.stagedMemoryEvidence().writeOwners(key, prior)
		return nil
	}); err != nil {
		t.Fatal(err)
	}
	clock.Advance(rebaseTestPeriod)
	start := clock.Now()
	for clock.Now().Sub(start) < time.Hour {
		used := 4.0
		if clock.Now().Sub(start) == 40*time.Minute {
			used = 6
		}
		m.MemoryObservation.UsedGB, m.HostAvailableMemoryGB = used, 32-used
		if got := rebaseHostCheckin(t, q, m).HostMemoryBudget.GiB; got != 23 {
			t.Fatalf("pending rebase admitted %g GiB, want 23", got)
		}
		clock.Advance(rebaseTestPeriod)
	}
	status, err := q.HostMaintenanceStatus(m.HostID)
	if err != nil {
		t.Fatal(err)
	}
	d := status.Workers[0].Machine.HostMemoryDerivation
	if d.BaselineWindow != "7d" || !strings.Contains(d.Reason, "awaits") ||
		q.currentMemoryEvidence().owners[key].PeakGB != prior.PeakGB || q.currentMemoryEvidence().owners[key].Window != prior.Window {
		t.Fatalf("pending allowance or owners changed early: %+v %+v", d, q.currentMemoryEvidence().owners[key])
	}
	if got := rebaseHostCheckin(t, q, m).HostMemoryBudget.GiB; got != 26 {
		t.Fatalf("one hour of idle readings gives %g GiB, want 26", got)
	}
	status, err = q.HostMaintenanceStatus(m.HostID)
	if err != nil {
		t.Fatal(err)
	}
	d = status.Workers[0].Machine.HostMemoryDerivation
	if d.BaselineWindow != "post_rebase" || !d.BaselineSince.Equal(start) || d.History.P50GB != 4 || d.History.MaxGB != 6 ||
		!status.ExternalMemory.RebaseRequestedAt.IsZero() || status.ExternalMemory.Week.MaxGB != 8 {
		t.Fatalf("rebase status lost the fresh idle or retained residual evidence: %+v %+v", d, status.ExternalMemory)
	}
	reading := m
	reading.MemoryShadow = &MemoryShadowReport{Pools: []MemoryShadowPool{{Name: "ram", OwnersGB: 4, ReachGB: shadowGB(26)}}, stopForecast: true}
	rebaseHostCheckin(t, q, reading)
	hold, peak, _ := q.ramOwnersDeduction(q.s.Machines[reading.ID], 26, 0)
	if hold != 2 || peak != 6 || q.currentMemoryEvidence().owners[key].Window != prior.Window {
		t.Fatalf("owners hold = %g, peak = %g, retained window = %v", hold, peak, q.currentMemoryEvidence().owners[key].Window)
	}
	q = reopenQueue(t, q, clock)
	if h := q.externalMemoryStatus(m.HostID); h == nil || !h.RebasedFrom.Equal(start) || q.currentMemoryEvidence().owners[key].PeakGB != 6 {
		t.Fatalf("rebase and owners peak did not survive restart: %+v %+v", h, q.currentMemoryEvidence().owners[key])
	}
	clock.Advance(rebaseTestPeriod)
	m.HostMemoryBudgetGB = 26 // The worker acknowledges the increased allowance.
	rebaseHostCheckin(t, q, m)
	if got := q.s.Machines[m.ID].EffectiveHostMemoryBudgetGB; got != 26 {
		t.Fatalf("acknowledged rebase did not increase the queue allowance: %g GiB", got)
	}
	clock.Advance(rebaseTestPeriod)
	m.MemoryObservation.UsedGB, m.HostAvailableMemoryGB = 9, 23
	if got := rebaseHostCheckin(t, q, m).HostMemoryBudget.GiB; got != 23 {
		t.Fatalf("returning peak did not lower the allowance at once: %g GiB", got)
	}
	if got := q.s.Machines[m.ID].EffectiveHostMemoryBudgetGB; got != 23 {
		t.Fatalf("queue waited for the worker to acknowledge the lower allowance: %g GiB", got)
	}
}

func TestMeasuredHostMemoryRebaseRejectsThinEvidence(t *testing.T) {
	var m Machine
	q, clock := rebaseHostFixture(t, &m)
	clock.Advance(rebaseTestPeriod)
	first := clock.Now()
	rebaseHostCheckin(t, q, m)
	clock.Advance(time.Hour) // A long silence and a low sample are insufficient.
	m.MemoryObservation.UsedGB, m.HostAvailableMemoryGB = 4, 28
	if got := rebaseHostCheckin(t, q, m).HostMemoryBudget.GiB; got != 23 {
		t.Fatalf("rebase credited an unobserved hour: %g GiB", got)
	}
	start := clock.Now()
	for clock.Now().Sub(start) < time.Hour {
		clock.Advance(rebaseTestPeriod)
		if clock.Now().Sub(start) >= time.Minute {
			m.MemoryObservation.UsedGB, m.HostAvailableMemoryGB = 8, 24
		}
		if got := rebaseHostCheckin(t, q, m).HostMemoryBudget.GiB; got != 23 {
			t.Fatalf("brief dip increased the allowance: %g GiB", got)
		}
	}
	status, err := q.HostMaintenanceStatus(m.HostID)
	if err != nil || !status.ExternalMemory.RebasedFrom.Equal(first) || !status.ExternalMemory.RebaseRequestedAt.IsZero() || status.ExternalMemory.Quiescent.Week.MaxGB != 9 {
		t.Fatalf("fresh hour did not include the high readings: %+v %v", status.ExternalMemory, err)
	}
	if _, err = q.ChangeHostMaintenance(m.HostID, HostMaintenanceRequest{Action: "rebase-memory"}); err != nil {
		t.Fatal(err)
	}
	if status, err = q.ChangeHostMaintenance(m.HostID, HostMaintenanceRequest{Action: "resume"}); err != nil ||
		!status.ExternalMemory.RebaseRequestedAt.IsZero() || !status.ExternalMemory.RebasedFrom.Equal(first) {
		t.Fatalf("resume failed to cancel only the pending rebase: %+v %v", status.ExternalMemory, err)
	}
}
