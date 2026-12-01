package myce

import (
	"testing"
	"time"
)

func TestAttemptStopSnapshotSurvivesCleanup(t *testing.T) {
	q, c := fixture(t)
	m := cpuMachine("host", "host", "cpu", 8, 16)
	m.MemoryObservation = &HostMemoryObservation{TotalGB: 16, UsedGB: 3, MyceliumGB: 2}
	m.HostHealth = &HostHealth{History: []HostHealthSample{{At: c.Now(), HostHealthReading: HostHealthReading{Pressure: 0}}}}
	m.IOPressure = &IOPressure{Some: &PressureStall{Avg10: 2}, SampledAt: c.Now()}
	check(t, q, m, nil)
	var first time.Time
	if err := q.update(func() error {
		j := &Job{ID: "stopped", Spec: cpuSpec(1, 2), State: "running", Attempt: 1, Machine: m.ID, Session: m.Session}
		q.putJob(j.ID, j)
		q.recordAttemptOutcome(j, AttemptOutcome{Attempt: 1, Machine: m.ID, Session: m.Session, Interrupted: true, Forced: true})
		first = j.AttemptHistory[0].StopObservation.At
		return nil
	}); err != nil {
		t.Fatal(err)
	}
	c.Advance(time.Second)
	if err := q.update(func() error {
		q.touchMachine(m.ID).MemoryObservation.UsedGB = 15
		q.touchMachine(m.ID).HostHealth.History[0].Pressure = 10
		q.touchMachine(m.ID).IOPressure.Some.Avg10 = 20
		j := q.touchJob("stopped")
		q.recordAttemptOutcome(j, AttemptOutcome{Attempt: 1, Machine: m.ID, Session: m.Session, Interrupted: true, Forced: true})
		return nil
	}); err != nil {
		t.Fatal(err)
	}
	o := q.s.Jobs["stopped"].AttemptHistory[0].StopObservation
	if o == nil || !o.At.Equal(first) || o.HeadroomGB == nil || *o.HeadroomGB != 13 || o.MemoryPressure == nil || *o.MemoryPressure != 0 || o.IOPressure == nil || o.IOPressure.Some == nil || o.IOPressure.Some.Avg10 != 2 {
		t.Fatalf("cleanup rewrote original stop evidence: %+v", o)
	}
}

func timePointer(t time.Time) *time.Time { return &t }
