package myce

import (
	"testing"
	"time"
)

// #2625 round 3: admission regressions where the measured rule replaced the
// old estimator. Each matches main's behaviour.

// A 119 GiB unified CUDA host with a 4 GiB reserve, as reviewed on #2625.
func joinHost() Machine {
	m := sharedUnifiedMachine()
	m.CapabilityProfile.SystemMemoryBytes = 119 << 30
	m.HostMemoryBudgetGB = 115
	m.MemoryObservation = &HostMemoryObservation{TotalGB: 119, UsedGB: 19, ReserveGB: 4}
	m.HostAvailableMemoryGB = 96
	m.Devices[0].ReserveMemoryGB = 4
	m.Capabilities = append(m.Capabilities, pooledMemoryCapability, sampledMemoryCapability)
	return m
}

func joinJob(name, tier string, gb float64, resumable bool) Spec {
	s := sharedSpec(tier, 0)
	s.Name, s.Needs.MinHostMemoryGB, s.Resumable = name, gb, resumable
	return s
}

func joinFootprint(j *Job, gb float64) MemoryShadowAttempt {
	return MemoryShadowAttempt{ID: j.ID, Attempt: j.Attempt, ExpectedGB: j.Memory.RAM.TypicalGB, FootprintGB: shadowGB(gb), HighWaterGB: gb}
}

// joinCheck reports pool p with each job's footprint, in order.
func joinCheck(t *testing.T, q *Queue, m Machine, p MemoryShadowPool, jobs ...*Job) Reply {
	t.Helper()
	p.sum()
	m.MemoryShadow = &MemoryShadowReport{Pools: []MemoryShadowPool{p}, stopForecast: true, ReactionSeconds: 11}
	c := Checkin{Machine: m, period: time.Second, AttemptProtocol: keyedAttemptProtocol}
	for i, j := range jobs {
		a := p.Attempts[i]
		c.Attempts = append(c.Attempts, AttemptReport{Execution: Execution{ID: j.ID, Attempt: j.Attempt}, Session: j.Session, Started: true,
			CurrentHostMemory: &CurrentHostMemory{SampleID: q.clock.Now().UnixNano(), NonreclaimableGB: *a.FootprintGB, FootprintGB: a.FootprintGB}})
	}
	r, err := q.Checkin(c)
	if err != nil {
		t.Fatal(err)
	}
	return r
}

func TestUnifiedColdLaunchUsesTheFloor(t *testing.T) {
	q, _ := fixture(t)
	m := joinHost()
	j := submit(t, q, joinJob("cuda-cold-70g-floor", "experiment", 70, true))
	a := assignedJob(r5Check(t, q, m, r5RAM(115, 96)))
	if a == nil || a.ID != j.ID || !a.Memory.RAM.Alone {
		t.Fatalf("fixture needs exclusive offer: %+v", a)
	}
	// Host free changed in the gap between the check-in and actual launch.
	if err := (HostRAMGate{RawGB: 84}).check(&m, *a.Memory, true); err != nil {
		t.Fatalf("exclusive 70 GiB job refused with 80 GiB net free: %v", err)
	}
}

func TestUnifiedRetainedHighWaterAfterRestart(t *testing.T) {
	q, clock := fixture(t)
	m := joinHost()
	s := joinJob("retained-peak", "experiment", 5, false)
	target := m.Devices[0].machine(m)
	q.currentMemoryEvidence().observeExpected(pooledEvidenceKey(&Job{Spec: s}, &target), 5)
	j := submit(t, q, s)
	a := r5Start(t, q, r5Check(t, q, m, r5RAM(115, 96)), j.ID)
	// The peak is durable, but the in-memory report is not available after
	// restart. An actual reacquisition can report the attempt before its
	// first fresh footprint.
	clock.Advance(time.Second)
	p := r5RAM(115, 66)
	p.Attempts = []MemoryShadowAttempt{joinFootprint(a, 35)}
	m.HostAvailableMemoryGB = 66
	m.MemoryObservation = &HostMemoryObservation{TotalGB: 119, UsedGB: 53, ReserveGB: 4}
	joinCheck(t, q, m, p, a)
	q = reopenCancellationQueue(t, q, clock)
	q.mu.Lock()
	stored := q.s.Jobs[a.ID]
	charge, pending := q.hostJobChargeGrowth(stored)
	durable := stored.Memory.RAM.PeakGB
	q.mu.Unlock()
	if durable != 35 {
		t.Fatalf("missing durable peak: %g", durable)
	}
	if charge != 35 || pending != 35 {
		t.Fatalf("after restart held %g GiB pending %g GiB, want the 35 GiB high-water", charge, pending)
	}
	contender := joinJob("after-restart", "experiment", 70, false)
	q.currentMemoryEvidence().observeExpected(pooledEvidenceKey(&Job{Spec: contender}, &target), 70)
	b := submit(t, q, contender)
	clock.Advance(time.Second)
	m.HostAvailableMemoryGB = 95
	m.MemoryObservation = &HostMemoryObservation{TotalGB: 119, UsedGB: 24, ReserveGB: 4}
	p = r5RAM(115, 91)
	p.KeepGB = 4
	// The old execution recontacts the queue before its first footprint.
	p.Attempts = []MemoryShadowAttempt{{ID: a.ID, Attempt: a.Attempt, ExpectedGB: 5}}
	p.sum()
	m.MemoryShadow = &MemoryShadowReport{Pools: []MemoryShadowPool{p}, stopForecast: true, ReactionSeconds: 11}
	reply, err := q.Checkin(Checkin{Machine: m, period: time.Second, AttemptProtocol: keyedAttemptProtocol, Attempts: []AttemptReport{{Execution: Execution{ID: a.ID, Attempt: a.Attempt}, Session: a.Session, Started: true}}})
	if err != nil {
		t.Fatal(err)
	}
	if got := assignedJob(reply); got != nil {
		t.Fatalf("offered %s (70 GiB, want %s withheld) before the holder's first footprint", got.ID, b.ID)
	}
}

func TestDiscreteColdCardCustody(t *testing.T) {
	for _, platform := range []string{"cuda", "xpu"} {
		t.Run(platform, func(t *testing.T) {
			q, _ := fixture(t)
			m := sharedDiscreteMachine(platform)
			m.Devices[0].MemoryMeasured = true
			m.Devices[0].MemoryMode = "measured"
			m.Capabilities = append(m.Capabilities, pooledMemoryCapability, sampledMemoryCapability)
			first := sharedSpec("experiment", 0)
			first.Name = "unmeasured-card-a"
			first.Needs.Platform = Platform{Required: []string{platform}}
			second := first
			second.Name = "unmeasured-card-b"
			a, b := submit(t, q, first), submit(t, q, second)
			reply := r5Check(t, q, m, r5RAM(32, 32))
			var offers int
			for _, d := range reply.Attempts {
				if d.Job == nil {
					continue
				}
				offers++
				if card := d.Job.Memory.Card; !card.Alone {
					t.Fatalf("cold card offered without custody: %+v", card)
				}
			}
			if offers == 1 {
				holder := assignedJob(reply)
				if holder.ID != a.ID && holder.ID != b.ID {
					t.Fatal("wrong job")
				}
				if err := q.Started(result(holder, false)); err != nil {
					t.Fatal(err)
				}
				if got := assignedJob(r5Check(t, q, m, r5RAM(32, 32), holder)); got != nil {
					offers++
				}
			}
			if offers != 1 {
				t.Fatalf("%d cold offers shared one unmeasured card, want 1", offers)
			}
		})
	}
}

func TestDeclaredSizeInvalidStillRejected(t *testing.T) {
	q, _ := fixture(t)
	s := hardCPUSpec(1, 0)
	s.Needs.HostMemoryGB = -1
	if _, err := q.Submit(s); err == nil {
		t.Fatal("submit accepted a negative declared size")
	}
	if _, err := q.Resolve(ResolveRequest{Spec: s}); err == nil {
		t.Fatal("resolve accepted a negative declared size")
	}
}
