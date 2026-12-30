package core

import (
	"testing"
	"time"

	"mycelium/v7/contract"
)

func TestCheckpointIntervalCountsRunningJobTime(t *testing.T) {
	e := newEnv(t)
	m := &machine{}
	m.rec.ID = "worker"
	m.rec.FirstSeen = e.q.clock.Now().Add(-10 * time.Hour)
	if got := e.q.interruption(m); got != 2*time.Hour {
		t.Fatalf("interruption interval without observations = %v, want 2h", got)
	}
	now := e.q.clock.Now()
	e.q.obs = []contract.Observation{
		{At: now, Machine: "worker", Run: 10 * time.Hour, Outcome: contract.OutcomeAccepted},
		{At: now, Machine: "worker", Run: 10 * time.Hour, Outcome: contract.OutcomePlanned},
		{At: now, Machine: "worker", Run: 2 * time.Hour, Outcome: contract.OutcomeHostFault},
		{At: now, Machine: "worker", Outcome: contract.OutcomeHostFault}, // failed before running
		{At: now, Machine: "other", Run: 20 * time.Hour, Outcome: contract.OutcomeHostFault},
		{At: now.Add(-RecordRetention - time.Second), Machine: "worker", Run: 20 * time.Hour, Outcome: contract.OutcomeHostFault},
	}
	if got, want := e.q.interruption(m), 12*time.Hour; got != want {
		t.Fatalf("estimated interruption interval = %v, want %v", got, want)
	}
}
