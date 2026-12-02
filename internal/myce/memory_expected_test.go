package myce

import (
	"fmt"
	"testing"
)

func TestMemoryExpectedRetryKeepsPriorAttemptPeak(t *testing.T) {
	for _, legacy := range []bool{false, true} {
		t.Run(fmt.Sprintf("legacy-copy=%t", legacy), func(t *testing.T) {
			q, clock := fixture(t)
			m := sharedUnifiedMachine()
			m.HostMemoryBudgetGB = 96
			m.Capabilities = append(m.Capabilities, pooledMemoryCapability, sampledMemoryCapability)
			pool := r5RAM(96, 96)
			r5Check(t, q, m, pool)
			prior := sharedSpec("experiment", 1)
			prior.Run.Command = []string{"unrelated-work"}
			seed := submit(t, q, prior)
			a := r5Start(t, q, r5Check(t, q, m, pool), seed.ID)
			r5Clean(t, q, a, memoryRunPool{PeakGB: 7.71, Complete: true}, memoryRunPool{})

			j := submit(t, q, sharedSpec("experiment", 8))
			first := r5Start(t, q, r5Check(t, q, m, pool), j.ID)
			// Another work's peak is no estimate for this one. An
			// unmeasured unified CUDA first run holds the pool alone (#2623).
			if ram := first.Memory.RAM; ram.Evidence.Level != "unknown" || !ram.Alone {
				t.Fatalf("expected an exclusive unmeasured first run: %+v", ram)
			}
			r := result(first, false)
			r.Interrupted = true
			if legacy {
				// A reboot can leave only the check-in's retained footprint
				// and a legacy allocation without a frozen platform field.
				if err := q.update(func() error {
					stored := q.touchJob(j.ID)
					pools := *stored.Memory
					pools.Platform = ""
					stored.Memory = &pools
					retainPoolPeaks(stored, 26, 0)
					return nil
				}); err != nil {
					t.Fatal(err)
				}
			} else {
				r.MemoryPeak = &AttemptMemoryPeak{Learned: &memoryRunPeaks{RAM: memoryRunPool{PeakGB: 26}}}
			}
			if err := q.Complete(r); err != nil {
				t.Fatal(err)
			}
			q = reopenCancellationQueue(t, q, clock)
			queued := job(t, q, j.ID)
			if queued.State != "queued" || len(queued.Copies) != 1 || queued.Copies[0].Memory.RAM.PeakGB != 26 {
				t.Fatalf("retry lost prior memory evidence: state=%s copies=%+v", queued.State, queued.Copies)
			}
			discrete := sharedDiscreteMachine("xpu")
			xpu := discrete.Devices[0].machine(discrete)
			if got := q.resolvePooledSize(queued, &xpu).pools.RAM.PriorPeakGB; got != 0 {
				t.Fatalf("unified CUDA peak leaked to a different platform: %g", got)
			}
			peer := m
			peer.ID, peer.HostID, peer.Session = "peer", "peer-host", "peer-session"
			second := r5Start(t, q, r5Check(t, q, peer, pool), j.ID)
			if ram := second.Memory.RAM; second.Attempt != first.Attempt+1 || ram.ChargeGB != 26 || ram.PriorPeakGB != 26 || ram.Alone {
				t.Fatalf("retry needs its own measured floor and can share the pool: %+v", ram)
			}
			unrelated := submit(t, q, sharedSpec("experiment", 9))
			other := r5Start(t, q, r5Check(t, q, m, pool), unrelated.ID)
			if ram := other.Memory.RAM; !ram.Alone || ram.PriorPeakGB != 0 {
				t.Fatalf("one job's partial sample changed another job's estimate: %+v", ram)
			}
		})
	}
}

func r5Check(t *testing.T, q *Queue, m Machine, pool MemoryShadowPool, runs ...*Job) Reply {
	t.Helper()
	pool.sum()
	m.MemoryShadow = &MemoryShadowReport{Pools: []MemoryShadowPool{pool}, ReactionSeconds: 11, stopForecast: true}
	return machineCheck(t, q, m, runs...)
}

func r5RAM(budget, free float64) MemoryShadowPool {
	return MemoryShadowPool{Name: "ram", CapacityGB: budget, FreeGB: shadowGB(free)}
}

func r5Clean(t *testing.T, q *Queue, j *Job, ram, card memoryRunPool) {
	t.Helper()
	r := result(j, true)
	r.MemoryPeak = &AttemptMemoryPeak{HostGB: shadowGB(ram.PeakGB), Learned: &memoryRunPeaks{RAM: ram, Card: card}}
	if err := q.Complete(r); err != nil {
		t.Fatal(err)
	}
}

func r5Machine(budget float64) Machine {
	m := cpuMachine("worker", "host", "cpu", 8, budget)
	m.Devices = []MachineDevice{}
	m.HostMemoryBudgetGB, m.HostMemoryBudgetMeasured = budget, true
	m.CapabilityProfile.SystemMemoryBytes = 100 << 30
	m.Capabilities = append(m.Capabilities, pooledMemoryCapability, sampledMemoryCapability)
	return m
}

func r5Start(t *testing.T, q *Queue, reply Reply, id string) *Job {
	t.Helper()
	j := assignedJob(reply)
	if j == nil || j.ID != id {
		t.Fatalf("job not assigned: %+v; queued: %+v", j, job(t, q, id).Hold)
	}
	if err := q.Started(result(j, false)); err != nil {
		t.Fatal(err)
	}
	return j
}
