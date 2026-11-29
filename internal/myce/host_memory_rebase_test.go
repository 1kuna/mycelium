package myce

import (
	"context"
	"math"
	"path/filepath"
	"syscall"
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
	m.HostMemoryBudgetGB, m.HostMemoryBudgetMeasured = 0, false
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
		rebaseHostCheckin(t, q, m)
		clock.Advance(rebaseTestPeriod)
	}
	status, err := q.HostMaintenanceStatus(m.HostID)
	if err != nil {
		t.Fatal(err)
	}
	h := status.ExternalMemory
	if hold := q.currentMemoryEvidence().owners[key]; h.RebaseRequestedAt.IsZero() || h.Quiescent.Week.MaxGB != 9 ||
		hold.PeakGB != prior.PeakGB || hold.Window != prior.Window {
		t.Fatalf("pending rebase changed the idle or owners peak: %+v %+v", h, hold)
	}
	if reply := rebaseHostCheckin(t, q, m); reply.HostMemoryBudget.GiB != 0 || reply.HostMemoryBudget.Measured {
		t.Fatalf("rebase reinstated a fixed allowance: %+v", reply.HostMemoryBudget)
	}
	status, err = q.HostMaintenanceStatus(m.HostID)
	if err != nil {
		t.Fatal(err)
	}
	h = status.ExternalMemory
	terms := status.Workers[0].Machine.HostMemory
	if !h.RebasedFrom.Equal(start) || h.Quiescent.Week.P50GB != 4 || h.Quiescent.Week.MaxGB != 6 ||
		!h.RebaseRequestedAt.IsZero() || h.Week.MaxGB != 8 || terms.MarginGB != 2 || terms.LiveGB != 26 {
		t.Fatalf("rebase lost physical room or retained evidence: %+v %+v", h, terms)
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
	rebaseHostCheckin(t, q, m)
	if got := q.s.Machines[m.ID].HostMemory; got.LiveGB != 26 || got.AllowanceSource != "" {
		t.Fatalf("restart lost the rebased margin: %+v", got)
	}
	clock.Advance(rebaseTestPeriod)
	m.MemoryObservation.UsedGB, m.HostAvailableMemoryGB = 9, 23
	rebaseHostCheckin(t, q, m)
	if got := q.s.Machines[m.ID].HostMemory; got.MarginGB != 5 || got.LiveGB != 18 || got.AllowanceSource != "" {
		t.Fatalf("a returning peak did not widen the live margin immediately: %+v", got)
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
	rebaseHostCheckin(t, q, m)
	if h := q.externalMemoryStatus(m.HostID); h.RebaseRequestedAt.IsZero() || h.Quiescent.Week.MaxGB != 9 {
		t.Fatalf("rebase credited an unobserved hour: %+v", h)
	}
	start := clock.Now()
	for clock.Now().Sub(start) < time.Hour {
		clock.Advance(rebaseTestPeriod)
		if clock.Now().Sub(start) >= time.Minute {
			m.MemoryObservation.UsedGB, m.HostAvailableMemoryGB = 8, 24
		}
		rebaseHostCheckin(t, q, m)
		if h := q.externalMemoryStatus(m.HostID); h.Quiescent.Week.MaxGB != 9 {
			t.Fatalf("brief dip erased the peak: %+v", h)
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

func TestDrainedHostMemoryHistoryDistinguishesDevAndOwnerPeak(t *testing.T) {
	for _, tc := range []struct {
		name string
		dev  bool
		peak float64
	}{{"dev process tree", true, 9}, {"external owner", false, 12.411}} {
		t.Run(tc.name, func(t *testing.T) {
			var m Machine
			q, clock := rebaseHostFixture(t, &m)
			key := ownersKey(&m, "ram")
			prior := memoryOwnersHold{LapsedPeakGB: 10, LapsedAt: clock.Now(), Window: firstOwnersWindow}
			if err := q.update(func() error {
				q.stagedMemoryEvidence().writeOwners(key, prior)
				return nil
			}); err != nil {
				t.Fatal(err)
			}

			clock.Advance(rebaseTestPeriod)
			m.MemoryObservation.UsedGB, m.HostAvailableMemoryGB = 4, 28
			rebaseHostCheckin(t, q, m)
			clock.Advance(rebaseTestPeriod)
			guardPath := filepath.Join(t.TempDir(), "guard")
			if tc.dev {
				guard, err := lockDevMemory(guardPath, syscall.LOCK_SH)
				if err != nil {
					t.Fatal(err)
				}
				defer guard.Close()
			}
			const spike = 3.411 + 9 // Host use after the process tree touches 9 GiB.
			const free = 32 - spike
			m.CapabilityProfile.SystemMemoryBytes = 32 << 30
			oldRSS := workerMemoryRSS
			t.Cleanup(func() { workerMemoryRSS = oldRSS })
			workerMemoryRSS = func(context.Context) (float64, error) { return .093, nil }
			w := Worker{hostRawMemorySource: func(context.Context) (float64, error) { return free, nil }}
			gate := w.sampleHeartbeatHostMemory(t.Context(), &m, guardPath)
			if gate.Unavailable || gate.RawGB != free || m.MemoryObservation == nil {
				t.Fatalf("physical reading lost: gate %+v, observation %+v", gate, m.MemoryObservation)
			}
			m.MemoryObservation.Quiescent = true // The managed worker owns no work.
			m.MemoryShadow = &MemoryShadowReport{
				Pools:        []MemoryShadowPool{{Name: "ram", OwnersGB: 12.411, ReachGB: shadowGB(26)}},
				stopForecast: true,
			}
			rebaseHostCheckin(t, q, m)

			h := q.externalMemoryStatus(m.HostID)
			if math.Abs(h.Quiescent.Week.MaxGB-tc.peak) > 1e-9 || math.Abs(h.Quiescent.Day.MaxGB-tc.peak) > 1e-9 {
				t.Fatalf("idle history peak: %+v", h.Quiescent)
			}
			r := q.s.ExternalMemory[m.HostID]
			hold := q.currentMemoryEvidence().owners[key]
			if tc.dev {
				if r.WasQuiescent || h.Week.MaxGB != 8 || !r.Rebase.ContinuousFrom.IsZero() || r.Rebase.Idle.MaxGB != 4 || hold.PeakGB != 0 {
					t.Fatalf("dev sample affected owners' evidence: history %+v, rebase %+v, hold %+v", h, r.Rebase, hold)
				}
			} else if !r.WasQuiescent || math.Abs(h.Week.MaxGB-(spike-.093)) > 1e-9 || math.Abs(r.Rebase.Idle.MaxGB-tc.peak) > 1e-9 || hold.PeakGB != 10 {
				t.Fatalf("owner peak lost: history %+v, rebase %+v, hold %+v", h, r.Rebase, hold)
			}
			s := q.s.Machines[m.ID].ramOwners
			if !s.physical || math.Abs(s.used-spike) > 1e-9 {
				t.Fatalf("physical pressure lost: %+v", s)
			}
		})
	}
}
