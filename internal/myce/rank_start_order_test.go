package myce

import (
	"context"
	"fmt"
	"testing"
	"time"
)

// MY-70: any work that can run concurrently does, and a lower-ranked job
// never starts ahead of a higher-ranked one unless there is spare concurrent
// room that no waiting higher-ranked job can use. Ranks here are project
// weights in one tier (MY-68): "high" weighs 4, "low" and "other" weigh 1.
// Each host type gets the same cases; low is always submitted first:
//
//   - both fit: low and high run together, high no later than low;
//   - one fits: high runs, low waits;
//   - pooled hosts, in units of half the host's memory or cores:
//     high waits for a holder: "other" holds one unit and high needs two.
//     The spare unit is high's, so low (one unit) waits too: a higher-ranked
//     job is left waiting for that room;
//     high can't use the host: high needs more than the host has, so low
//     runs in the spare unit.
//
// Declared GPU memory no longer chooses cards (MY-69), so GPU hosts vary
// their card count instead: two cards for "both fit", one for "one fits".
type rankOrderHost struct {
	name    string
	machine func(cards int) Machine
	spec    func(project string, units int) Spec
	// prime records comparable measurements where the host admits only
	// measured work beside other attempts.
	prime  func(q *Queue, m Machine, s Spec, units int)
	pooled bool
}

func rankOrderHosts() []rankOrderHost {
	gpuSpec := func(platform string) func(string, int) Spec {
		return func(project string, units int) Spec {
			s := spec("experiment")
			s.Project, s.Name = project, fmt.Sprintf("%s-%d", project, units)
			s.Needs.Platform = Platform{Required: []string{platform}}
			return s
		}
	}
	cardsOf := func(platform string) func(int) Machine {
		return func(cards int) Machine {
			m := m3Machine()
			m.Devices = m.Devices[:cards]
			m.GPU = platform
			m.CapabilityProfile.Accelerators[0].Type = platform
			for i := range m.Devices {
				m.Devices[i].Platform = platform
			}
			return m
		}
	}
	pooledSpec := func(platform string, unitGB float64) func(string, int) Spec {
		return func(project string, units int) Spec {
			s := sharedSpec("experiment", 0)
			s.Project, s.Name = project, fmt.Sprintf("%s-%d", project, units)
			s.Needs.Platform = Platform{Required: []string{platform}}
			s.Needs.MinHostMemoryGB = unitGB * float64(units)
			return s
		}
	}
	primePooled := func(unitGB float64) func(*Queue, Machine, Spec, int) {
		return func(q *Queue, m Machine, s Spec, units int) {
			target := m
			if len(m.Devices) > 0 {
				target = m.Devices[0].machine(m)
			}
			q.currentMemoryEvidence().observeExpected(pooledEvidenceKey(&Job{Spec: s}, &target), unitGB*float64(units))
		}
	}
	return []rankOrderHost{
		{name: "cpu", machine: func(int) Machine {
			m := r5Machine(64) // a Linux CPU worker on measured RAM admission (#2506)
			m.HostAvailableMemoryGB = 64
			m.Capabilities = append(m.Capabilities, measuredLinuxRAMCapability)
			m.MemoryContainment = &MemoryContainment{State: "available"}
			return m
		}, spec: func(project string, units int) Spec {
			s := cpuSpec(4*units, 0)
			s.Project, s.Name, s.Needs.Memory = project, fmt.Sprintf("%s-%d", project, units), "auto"
			return s
		}, pooled: true},
		{name: "discrete-gpu", machine: cardsOf("cuda"), spec: gpuSpec("cuda")},
		{name: "xpu", machine: cardsOf("xpu"), spec: gpuSpec("xpu")},
		{name: "mac", machine: func(int) Machine {
			m := darwinRAMFixture(64)
			m.GPU = "metal"
			m.CapabilityProfile.MemoryLayout = "unified"
			m.CapabilityProfile.Accelerators = []AcceleratorProfile{{Type: "metal", MemoryBytes: 64 << 30}}
			m.Devices = []MachineDevice{{ID: "0", Platform: "metal", Identity: "fixture", Selector: "0", UnifiedMemory: true,
				MemoryMeasured: true, MemoryMode: "unified", TotalMemoryGB: 64, BudgetGB: 48, FreeMemoryGB: 48}}
			m.HostAvailableMemoryGB = 48
			return m
		}, spec: pooledSpec("metal", 12), prime: primePooled(12), pooled: true},
		{name: "unified-cuda", machine: func(int) Machine {
			m := sharedUnifiedMachine()
			m.HostMemoryBudgetGB, m.HostAvailableMemoryGB = 100, 100
			m.Capabilities = append(m.Capabilities, pooledMemoryCapability, sampledMemoryCapability)
			return m
		}, spec: pooledSpec("cuda", 40), prime: primePooled(40), pooled: true},
	}
}

func setRankWeights(q *Queue) {
	q.mu.Lock()
	defer q.mu.Unlock()
	if q.s.Policies == nil {
		q.s.Policies = map[string]ProjectPolicy{}
	}
	for name, w := range map[string]float64{"high": 4, "low": 1, "other": 1} {
		p := q.s.Policies[name]
		p.Weight = w
		q.s.Policies[name] = p
	}
}

func TestRankStartOrderAcrossHostTypes(t *testing.T) {
	for _, h := range rankOrderHosts() {
		cases := []string{"both-fit", "one-fits"}
		if h.pooled {
			cases = append(cases, "high-waits-for-holder", "high-cannot-use-host")
		}
		for _, c := range cases {
			t.Run(h.name+"/"+c, func(t *testing.T) {
				q, clock := fixture(t)
				setRankWeights(q)
				cards := 2
				if c == "one-fits" {
					cards = 1
				}
				m := h.machine(cards)
				var running []*Job
				checkin := func() []*Job {
					t.Helper()
					var reply Reply
					if h.pooled {
						// Each running attempt reports a small measured footprint, as
						// a sampling worker does.
						capacity := m.HostAvailableMemoryGB
						pool := r5RAM(capacity, capacity-float64(len(running)))
						for _, r := range running {
							expected := 0.0
							if r.Memory != nil {
								expected = r.Memory.RAM.ChargeGB
							}
							pool.Attempts = append(pool.Attempts, MemoryShadowAttempt{ID: r.ID, Attempt: r.Attempt, ExpectedGB: expected, FootprintGB: shadowGB(1)})
						}
						reply = r5Check(t, q, m, pool, running...)
					} else {
						reply = machineCheck(t, q, m, running...)
					}
					var started []*Job
					for _, d := range reply.Attempts {
						if d.Job == nil {
							continue
						}
						if err := q.Started(result(d.Job, false)); err != nil {
							t.Fatal(err)
						}
						running = append(running, d.Job)
						started = append(started, d.Job)
					}
					return started
				}
				checkin()
				submitAt := func(project string, units int) *Job {
					s := h.spec(project, units)
					if h.prime != nil {
						h.prime(q, m, s, units)
					}
					clock.Advance(time.Millisecond)
					return submit(t, q, s)
				}
				lowUnits, highUnits := 1, 1
				switch c {
				case "one-fits":
					if h.pooled {
						lowUnits, highUnits = 2, 2
					}
				case "high-waits-for-holder", "high-cannot-use-host":
					holder := submitAt("other", 1)
					if got := checkin(); len(got) != 1 || got[0].ID != holder.ID {
						t.Fatalf("holder did not start: %v", got)
					}
					highUnits = 2
					if c == "high-cannot-use-host" {
						highUnits = 3
					}
				}
				low := submitAt("low", lowUnits)
				high := submitAt("high", highUnits)
				order := map[string]int{}
				for round := 1; round <= 3; round++ {
					for _, j := range checkin() {
						order[j.ID] = round
					}
				}
				waitOf := func(id string) string {
					j, err := q.jobSnapshot(id, context.Background())
					if err != nil || j.Hold == nil {
						return fmt.Sprint(err)
					}
					return j.Hold.Reason + ": " + j.Hold.Detail
				}
				lowRound, lowRan := order[low.ID]
				highRound, highRan := order[high.ID]
				switch c {
				case "both-fit":
					if !lowRan || !highRan || lowRound < highRound {
						t.Fatalf("both fit, want both running with high no later: low=%t@%d high=%t@%d; high waits: %s", lowRan, lowRound, highRan, highRound, waitOf(high.ID))
					}
				case "one-fits":
					if !highRan || lowRan {
						t.Fatalf("one fits, want high running and low waiting: low=%t high=%t; high waits: %s", lowRan, highRan, waitOf(high.ID))
					}
				case "high-waits-for-holder":
					if highRan || lowRan {
						t.Fatalf("room kept for waiting high was taken: low=%t high=%t", lowRan, highRan)
					}
				case "high-cannot-use-host":
					if highRan || !lowRan {
						t.Fatalf("spare room high can't use sat idle: low=%t high=%t; low waits: %s", lowRan, highRan, waitOf(low.ID))
					}
				}
			})
		}
	}
}
