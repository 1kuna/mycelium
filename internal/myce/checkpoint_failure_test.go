package myce

import (
	"testing"
	"time"
)

func TestCheckpointFailureDoesNotExhaustRetryBudget(t *testing.T) {
	for _, priority := range []string{"production", "experiment"} {
		t.Run(priority, func(t *testing.T) {
			q, clock := fixture(t)
			m := machine("storage-worker", "fake")
			s := spec(priority)
			if priority == "production" {
				// Keep the increasing cooldowns inside the separate start budget.
				s.StartWindow = MaxProductionStartWindow.String()
			}
			j := submit(t, q, s)
			for attempt := 1; attempt <= 4; attempt++ {
				a := check(t, q, m, nil).Job
				if a == nil || a.Attempt != attempt {
					t.Fatalf("retry %d not assigned: %v", attempt, a)
				}
				if err := q.Started(result(a, false)); err != nil {
					t.Fatal(err)
				}
				clock.Advance(time.Second)
				r := result(a, false)
				r.Interrupted = true
				r.ExecutionCause = &RuntimeCause{Operation: "checkpoint", Class: "storage_interrupted", CheckpointStorage: &CheckpointStorageEvidence{At: clock.Now(), Reason: "mount_probe_stalled", OperationAgeSeconds: 120}}
				if err := q.Complete(r); err != nil {
					t.Fatal(err)
				}
				got := job(t, q, j.ID)
				if got.State != "queued" || got.Losses != 0 || got.InfrastructureRetries != 0 {
					t.Fatal("storage interruption spent retry budget", got)
				}
				advanceHostCooldown(t, q, clock, j.ID, &m)
			}
		})
	}
}
