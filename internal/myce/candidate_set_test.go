package myce

import (
	"fmt"
	"testing"
	"time"
)

// Reproduce the occupied-worker backlog from the seven-day simulator: queued
// work fits after a command completes, but cannot preempt its own priority tier.
// Report scaling without a machine-dependent wall-time assertion.
func BenchmarkCandidateBacklog(b *testing.B) {
	for _, count := range []int{100, 500} {
		b.Run(fmt.Sprint(count), func(b *testing.B) {
			clock := &fakeClock{now: time.Date(2026, 10, 5, 0, 0, 0, 0, time.UTC)}
			m := machine("worker", "fake")
			m.FreeMemoryGB, m.TotalMemoryGB = 8, 16
			q := &Queue{simulation: true, clock: clock, root: "/simulated-checkpoints", nasAvailable: true, unreported: map[string]bool{}, s: state{Jobs: map[string]*Job{}, Machines: map[string]*Machine{m.ID: &m}}}
			q.s.Jobs["running"] = &Job{ID: "running", State: "running", Machine: m.ID, Session: m.Session, Spec: projectSpec("a")}
			for i := range count {
				id := fmt.Sprintf("queued-%06d", i)
				q.s.Jobs[id] = &Job{ID: id, State: "queued", Queued: clock.Now(), Spec: projectSpec(string(rune('a' + i%3)))}
			}
			q.refreshHostCPU()
			b.ResetTimer()
			for range b.N {
				q.maintainModels()
			}
		})
	}
}
