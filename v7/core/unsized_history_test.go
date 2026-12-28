package core

import (
	"slices"
	"testing"
	"time"

	"mycelium/v7/contract"
	"mycelium/v7/pour"
	"mycelium/v7/store"
)

func TestRestartRestoresRAMProbeLimit(t *testing.T) {
	t.Parallel()
	e := newEnv(t)
	m := &machine{rec: store.Machine{ID: "worker"}}
	j := &store.Job{ID: "finished", Spec: spec("past command"), State: contract.StateSucceeded}
	work := j.Spec.SiblingRecipe()
	must(t, e.q.write(func(tx *store.Tx) error {
		if err := tx.PutMachine(&m.rec); err != nil {
			return err
		}
		if err := tx.PutJob(j); err != nil {
			return err
		}
		// A large but older run falls outside the recent window. The last
		// attempt has ended but is still held by the worker.
		for i := range unsizedKept + 1 {
			ended := t0.Add(time.Duration(i-unsizedKept-1) * time.Second)
			started := ended.Add(-time.Second)
			peak := uint64(1 << 30)
			switch i {
			case 0:
				peak = 32 << 30
			case unsizedKept:
				peak = 4 << 30
			}
			a := store.Attempt{
				Ref: contract.AttemptRef{Job: j.ID, Attempt: i + 1}, Machine: m.rec.ID,
				Target: contract.ExecutionTarget{Platform: "cpu"}, StartedAt: &started, EndedAt: &ended,
				Outcome: contract.OutcomeAccepted, Released: i != unsizedKept,
				MemorySources: map[string]contract.MemorySource{"ram": contract.MemoryGuess},
				PeakSamples:   map[string]uint64{"ram": peak},
			}
			if err := tx.PutAttempt(&a); err != nil {
				return err
			}
			m.noteUnsized(&store.Attempt{}, &a, func() contract.WorkKey { return work })
		}
		// An older record without a started timestamp gives no evidence.
		return tx.PutAttempt(&store.Attempt{Ref: contract.AttemptRef{Job: "old", Attempt: 1},
			Machine: m.rec.ID, EndedAt: tptr(t0), Released: true})
	}))

	const gib = 1 << 30
	target := contract.ExecutionTarget{OS: "linux", Arch: "arm64", Platform: "cpu"}
	plan := func(history []contract.UnsizedRun) contract.Plan {
		s := contract.Snapshot{Now: t0, Machines: []contract.MachineView{{
			ID: m.rec.ID, Session: "session", Role: "node", Fresh: true, Lending: true,
			Inventory: contract.Inventory{Kind: contract.MachineKind{OS: target.OS, Arch: target.Arch,
				Platforms: []string{"cpu"}, MemoryLayout: "discrete"}, LogicalCPUs: 16, RAMBytes: 96 * gib,
				Containment: "cgroup-v2", RAMProbes: true},
			Sample: contract.Sample{At: t0, Relieves: true, FreeCPUs: 15,
				Pools: []contract.Pool{{Name: "ram", CapacityBytes: 96 * gib, FreeBytes: 10 * gib}}},
			Unsized: history,
		}}}
		service := contract.JobView{ID: "service", Project: "p", Class: "interactive", State: contract.StateRunning,
			Ready: true, Variants: []contract.Variant{{Target: target, CPUCores: 1, FirstRunHost: 80 * gib}},
			Estimates: map[contract.RouteKey]contract.Estimate{{Machine: m.rec.ID}: {
				Duration: contract.Unknown, PeakHost: 80 * gib, HostSource: contract.MemoryDeclared,
			}}}
		service.Running = &contract.RunningAttempt{Ref: contract.AttemptRef{Job: service.ID, Attempt: 1},
			Machine: m.rec.ID, StartedAt: t0.Add(-time.Minute), Class: service.Class, Cores: 1,
			Expected: map[string]uint64{"ram": 80 * gib}}
		holder := service
		holder.ID, holder.Class = "holder", "test"
		holder.Variants = []contract.Variant{{Target: target, CPUCores: 1, FirstRunHost: 6 * gib}}
		holder.Estimates = map[contract.RouteKey]contract.Estimate{{Machine: m.rec.ID}: {
			Duration: contract.Unknown, PeakHost: 6 * gib, HostSource: contract.MemoryDeclared,
		}}
		holder.Running = &contract.RunningAttempt{Ref: contract.AttemptRef{Job: holder.ID, Attempt: 1},
			Machine: m.rec.ID, StartedAt: t0.Add(-time.Minute), Class: holder.Class, Cores: 1,
			Expected: map[string]uint64{"ram": 6 * gib}}
		s.Machines[0].Running = []contract.RunningAttempt{*service.Running, *holder.Running}
		s.Machines[0].Sample.Attempts = []contract.AttemptReading{{
			Ref: service.Running.Ref, Footprint: service.Running.Expected, Cores: 1, Clean: true,
		}, {
			Ref: holder.Running.Ref, Footprint: holder.Running.Expected, Cores: 1, Clean: true,
		}}
		job := contract.JobView{ID: "test", Project: "p", Class: "test", State: contract.StateQueued,
			Work: "new command", Queued: t0, Ready: true, Variants: []contract.Variant{{Target: target, CPUCores: 1}},
			Estimates: map[contract.RouteKey]contract.Estimate{{Machine: m.rec.ID}: {PeakHost: gib / 4, HostSource: contract.MemoryMedian}}}
		s.Jobs = []contract.JobView{service, holder, job}
		return pour.New().Plan(s)
	}
	check := func(history []contract.UnsizedRun) {
		t.Helper()
		p := plan(history)
		if len(p.Starts) != 1 || p.Starts[0].Expected["ram"] != 4*gib || p.Starts[0].MemorySources["ram"] != contract.MemoryRAMProbe {
			t.Fatalf("want the same 4 GiB capped start beside the service, got %+v (%+v)", p.Starts, p.Reasons)
		}
	}
	check(m.unsized)
	e.reopen()
	got := e.q.machines[m.rec.ID].unsized
	check(got)
	if !slices.Equal(got, m.unsized) {
		t.Fatalf("restored %d runs, want the same %d runs", len(got), len(m.unsized))
	}
}
