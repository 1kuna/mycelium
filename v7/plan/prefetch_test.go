package plan

import (
	"testing"
	"time"

	"mycelium/v7/contract"
)

// A job waiting for room has its cached inputs named for the machine it
// waits on, once per worker in rank order, and never once they are there.
func TestWaitingJobsInputsPrefetchWhereTheyWillRun(t *testing.T) {
	a := volumeWorker("a", 50*gb, 50*gb)
	busy := cpuJob("busy", 8, 1)
	run(&a, &busy, t0.Add(-time.Minute))
	waiting := func(id string, key string) contract.JobView {
		j := cpuJob(id, 4, 1)
		j.PrivateDisk = contract.DiskNeeds{InputBytes: 11 * gb}
		j.SetupDisk = &contract.SetupDisk{Cache: map[string]uint64{key: 10 * gb}}
		return j
	}
	head, next := waiting("head", "files/model"), waiting("next", "files/data")
	next.Queued = head.Queued.Add(time.Minute)
	p := planChecked(t, snapshot([]contract.MachineView{a}, busy, head, next))
	if r := p.Reasons[head.ID]; r.Machine != "a" || startOf(p, head.ID) != nil {
		t.Fatalf("head should wait on a: %+v", r)
	}
	if got := p.Prefetch["a"]; got != head.ID {
		t.Fatalf("prefetch on a = %q, want the highest-ranked waiting job %q", got, head.ID)
	}
	head.ParityKinds = []string{"arm"}
	p = planChecked(t, snapshot([]contract.MachineView{a}, busy, head, next))
	if p.Prefetch["a"] != next.ID {
		t.Fatalf("unapproved kind received a prefetch hint: %v", p.Prefetch)
	}
	head.ParityKinds = nil
	a.Cached = []string{"files/model"}
	p = planChecked(t, snapshot([]contract.MachineView{a}, busy, head, next))
	if got := p.Prefetch["a"]; got != next.ID {
		t.Fatalf("prefetch on a = %q once the head's inputs are cached, want %q", got, next.ID)
	}
	head.Ephemeral, next.Ephemeral = true, true
	p = planChecked(t, snapshot([]contract.MachineView{a}, busy, head, next))
	if len(p.Prefetch) != 0 {
		t.Fatalf("prefetched an ephemeral job's inputs into the shared cache: %v", p.Prefetch)
	}
}
