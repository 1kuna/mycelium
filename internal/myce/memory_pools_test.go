package myce

import (
	"slices"
	"testing"
	"time"
)

// hardCPUSpec states its RAM as a hard floor, the one declared size left.
func hardCPUSpec(cores int, ram float64) Spec {
	s := cpuSpec(cores, 0)
	s.Needs.Memory, s.Needs.MinHostMemoryGB = "auto", ram
	return s
}

func TestMemoryPoolReplayBackfill(t *testing.T) {
	for _, tc := range []struct {
		issue                  string
		ram, holder, head, cpu float64
		accelerator, sameCard  bool
	}{
		{"787", 96, 56, 52, 1, false, false},
		{"1966", 24, 6, 19, 2, true, true},
		{"1717", 16, 11, 9, 8, true, false},
	} {
		t.Run(tc.issue, func(t *testing.T) {
			q, clock := fixture(t)
			m := backfillMachine("pooled", tc.ram)
			m.Capabilities = append(m.Capabilities, pooledMemoryCapability)
			m.HostAvailableMemoryGB = tc.ram
			if tc.sameCard {
				m.CapabilityProfile.MemoryLayout = "separate"
				m.Devices[0].UnifiedMemory = false
				m.Devices[0].MemoryMeasured = true
			}
			gpuSpec := func(host float64) Spec {
				s := spec("experiment")
				s.Needs.Platform = Platform{Required: []string{"cuda"}}
				s.Needs.MinDeviceMemoryGB, s.Needs.MinHostMemoryGB = 4, host
				return s
			}
			machineCheck(t, q, m)
			s := hardCPUSpec(1, tc.holder)
			if tc.sameCard {
				s = gpuSpec(tc.holder)
			}
			original := submit(t, q, s)
			first := assignedJob(machineCheck(t, q, m))
			if first == nil || first.ID != original.ID {
				t.Fatal("holder was not assigned")
			}
			clock.Advance(time.Second)
			s = hardCPUSpec(1, tc.head)
			if tc.accelerator {
				s = gpuSpec(tc.head)
			}
			s.Needs.MinHostMemoryGB = tc.head
			head := submit(t, q, s)
			if got := assignedJob(machineCheck(t, q, m, first)); got != nil {
				t.Fatal("head bypassed its current blocker", got.ID)
			}
			clock.Advance(time.Second)
			small := submit(t, q, hardCPUSpec(1, tc.cpu))
			admitted := assignedJob(machineCheck(t, q, m, first))
			if tc.issue == "1717" {
				if admitted != nil {
					t.Fatal("CPU demand consumed required RAM")
				}
				peer := machine("alternate", "cpu")
				peer.Capabilities = append(peer.Capabilities, pooledMemoryCapability)
				peer.HostMemoryMeasured, peer.HostAvailableMemoryGB = true, 16
				if got := assignedJob(machineCheck(t, q, peer)); got == nil || got.ID != small.ID {
					t.Fatal("portable CPU work did not take the alternative target")
				}
			} else if admitted == nil || admitted.ID != small.ID || admitted.Memory.RAM.ChargeGB != tc.cpu {
				t.Fatalf("surplus did not admit the expected small job: %+v", admitted)
			}
			if tc.sameCard {
				large := submit(t, q, hardCPUSpec(1, 7))
				if got := assignedJob(machineCheck(t, q, m, first, admitted)); got != nil && got.ID == large.ID {
					t.Fatal("backfill exceeded the head's surplus")
				}
			}
			finish(t, q, first, true)
			var remaining []*Job
			if admitted != nil {
				remaining = append(remaining, admitted)
			}
			if got := assignedJob(machineCheck(t, q, m, remaining...)); got == nil || got.ID != head.ID {
				t.Fatalf("head did not start on release: %+v, %s", got, job(t, q, head.ID).Reason)
			}
		})
	}
}

func TestMemoryPoolUnifiedProductionUsesComparableCompletedPeak(t *testing.T) {
	q, clock := fixture(t)
	m := sharedUnifiedMachine()
	const allowance, previousEstimate, completedPeak = 44, 7.7, 24.4
	m.HostMemoryBudgetGB = allowance
	pool := r5RAM(allowance, allowance)
	r5Check(t, q, m, pool)

	s := sharedSpec("production", 0)
	s.Needs.HostMemoryGB, s.Needs.Memory = 0, "auto"
	target := m.Devices[0].machine(m)
	key := pooledEvidenceKey(&Job{Spec: s}, &target)
	q.currentMemoryEvidence().observeExpected(key, previousEstimate)

	calibration := submit(t, q, s)
	first := r5Start(t, q, r5Check(t, q, m, pool), calibration.ID)
	if first.Memory.RAM.ChargeGB != previousEstimate {
		t.Fatalf("fixture did not start at the previous estimate: %+v", first.Memory)
	}
	// A sampling gap does not erase the observed footprint. It still cannot
	// replace the qualified series used to permit device sharing.
	r5Clean(t, q, first, memoryRunPool{PeakGB: completedPeak}, memoryRunPool{})
	if peaks := q.currentMemoryEvidence().exact[key.v2()].Peaks; !slices.Equal(peaks, []float64{previousEstimate}) {
		t.Fatalf("incomplete measurement qualified sharing: %v", peaks)
	}

	a := submit(t, q, s)
	clock.Advance(time.Second)
	b := submit(t, q, s)
	next := r5Start(t, q, r5Check(t, q, m, pool), a.ID)
	if ram := next.Memory.RAM; ram.ChargeGB != completedPeak || ram.TypicalGB != completedPeak || ram.PriorPeakGB != 0 {
		t.Fatalf("new job did not inherit the comparable completed peak: %+v", ram)
	}
	if got := assignedJob(r5Check(t, q, m, pool, next)); got != nil {
		t.Fatalf("offered overlapping production before measuring the running attempt: %s", got.ID)
	}
	finish(t, q, next, true)
	r5Start(t, q, r5Check(t, q, m, pool), b.ID)
}

func TestUnifiedBackfillKeepsHighestRankedRAMTurn(t *testing.T) {
	q, _ := fixture(t)
	m := sharedUnifiedMachine()
	m.HostMemoryBudgetGB = 100
	m.Capabilities = append(m.Capabilities, pooledMemoryCapability, sampledMemoryCapability)
	m.HostAvailableMemoryGB = 60
	target := m.Devices[0].machine(m)
	high := sharedSpec("production", 0)
	high.Needs.MinHostMemoryGB = 70
	q.currentMemoryEvidence().observeExpected(pooledEvidenceKey(&Job{Spec: high}, &target), 70)
	low := sharedSpec("experiment", 5)
	low.Needs.MinHostMemoryGB = 5
	head := submit(t, q, high)
	small := submit(t, q, low)
	pool := r5RAM(100, 60)
	if got := assignedJob(r5Check(t, q, m, pool)); got != nil {
		t.Fatalf("lower-ranked cold work took custody while the head could not fit: %+v", got)
	}
	m.HostAvailableMemoryGB = 100
	next := r5Start(t, q, r5Check(t, q, m, r5RAM(100, 100)), head.ID)
	if got := assignedJob(r5Check(t, q, m, r5RAM(100, 100), next)); got != nil {
		t.Fatalf("exclusive backfill %s was offered beside the head; candidate %s", got.ID, small.ID)
	}
}
