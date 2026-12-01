package myce

import (
	"fmt"
	"strings"
	"testing"
	"time"
)

func TestRemainingHealthAttemptStreak(t *testing.T) {
	for _, hosts := range []int{2, 200} {
		t.Run(fmt.Sprint(hosts), func(t *testing.T) {
			q, c := fixture(t)
			m := cpuMachine("worker", "host", "cpu", 4, 16)
			if err := q.update(func() error {
				q.touchMachine(m.ID)
				q.s.Machines[m.ID] = &m
				for i := 1; i < hosts; i++ {
					peer := cpuMachine(fmt.Sprintf("peer-%d", i), fmt.Sprintf("peer-%d", i), "cpu", 4, 16)
					q.touchMachine(peer.ID)
					q.s.Machines[peer.ID] = &peer
				}
				return nil
			}); err != nil {
				t.Fatal(err)
			}
			// Exercise the committed exact-attempt observer, including duplicate and
			// enriched replay. This hook also receives queue-caused quiet losses.
			j := &Job{ID: "job", State: "queued", Spec: cpuSpec(1, 1)}
			record := func(attempt int, infra, planned, staging bool) {
				t.Helper()
				c.Advance(time.Second)
				o := AttemptOutcome{Attempt: attempt, Machine: m.ID, Session: m.Session, Interrupted: infra, PoliteStop: planned, inputsStaged: !infra}
				if staging {
					o.ExecutionCause = &RuntimeCause{Operation: "input_staging", Class: "storage_full"}
				}
				if err := q.update(func() error { q.recordAttemptOutcome(j, o); return nil }); err != nil {
					t.Fatal(err)
				}
			}
			for i := 1; i <= 4; i++ {
				record(i, false, false, false)
			}
			if firings(q, "infrastructure_loss_streak") != 0 {
				t.Fatal("healthy endings alerted")
			}
			record(5, true, false, true)
			record(5, true, false, true)
			requireIncident(t, q, "staging_cache_refused", "attempt-staging/worker", 1, true)
			if firings(q, "infrastructure_loss_streak") != 0 {
				t.Fatal("same attempt counted twice")
			}
			record(6, true, true, false)
			record(7, true, false, true)
			requireIncident(t, q, "infrastructure_loss_streak", "infrastructure-streak/worker", 1, true)
			record(8, true, false, true)
			requireIncident(t, q, "infrastructure_loss_streak", "infrastructure-streak/worker", 1, true)
			record(9, false, false, false)
			requireIncident(t, q, "infrastructure_loss_streak", "infrastructure-streak/worker", 1, false)
			requireIncident(t, q, "staging_cache_refused", "attempt-staging/worker", 1, false)
		})
	}
}
