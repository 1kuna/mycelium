package myce

import (
	"fmt"
	"testing"

	"mycelium/internal/placement"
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
			if ram := first.Memory.RAM; ram.ChargeGB != 7.71 || ram.Evidence.Level != "platform" || !ram.Alone {
				t.Fatalf("expected exclusive placement on the platform prior: %+v", ram)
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
			if start, _ := q.qualificationPlacement(queued, &xpu); start.PriorPeak != 0 {
				t.Fatalf("unified CUDA peak leaked to a different platform: %g", start.PriorPeak)
			}
			peer := m
			peer.ID, peer.HostID, peer.Session = "peer", "peer-host", "peer-session"
			second := r5Start(t, q, r5Check(t, q, peer, pool), j.ID)
			if ram := second.Memory.RAM; second.Attempt != first.Attempt+1 || ram.ChargeGB != 26 || ram.PriorPeakGB != 26 || ram.Evidence.Level != "platform" || ram.Alone {
				t.Fatalf("retry needs its own measured floor and can share the pool: %+v", ram)
			}
			unrelated := submit(t, q, sharedSpec("experiment", 9))
			other := r5Start(t, q, r5Check(t, q, m, pool), unrelated.ID)
			if ram := other.Memory.RAM; ram.ChargeGB != 7.71 || ram.PriorPeakGB != 0 {
				t.Fatalf("one job's partial sample changed another job's estimate: %+v", ram)
			}
		})
	}
}

func TestPlacementXPUCardEvidenceRequiresCoveredInput(t *testing.T) {
	q, _ := fixture(t)
	m := machine("xpu", "xpu")
	j := &Job{Spec: Spec{
		Kind: "audio", Workload: &Workload{InputShape: "recording", Units: 2},
		Files: FileManifest{"recording.wav": {SHA256: "first"}},
	}}
	key := pooledEvidenceKey(j, &m)
	evidence := newMemoryEvidence()
	evidence.observeExpected(key, 3)
	key.Pool = "card"
	evidence.observeExpectedInput(key, 5, xpuCardInput(j), 0)
	for _, tc := range []struct {
		name, digest string
		card         float64
	}{{"same input", "first", 5}, {"uncovered input", "second", 0}} {
		t.Run(tc.name, func(t *testing.T) {
			j.Spec.Files["recording.wav"] = FileRef{SHA256: tc.digest}
			history, family, _ := q.learnedRuns(j, []*Machine{&m}, evidence)
			var card float64
			for _, runs := range [][]placement.Run{history, family} {
				for _, r := range runs {
					card = max(card, r.Card, r.CardFloor)
				}
			}
			if card != tc.card {
				t.Fatalf("comparable card evidence = %g GiB, want %g", card, tc.card)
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
