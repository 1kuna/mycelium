package myce

import (
	"testing"
	"time"
)

func TestPriorityPreemptionAfterReleasedAttempt(t *testing.T) {
	q, clock := fixture(t)
	m := m3Machine()
	m.Devices = m.Devices[:1]
	victim := submit(t, q, spec("experiment"))
	first := assignedJob(machineCheck(t, q, m))
	if first == nil || first.ID != victim.ID {
		t.Fatal("no experiment", first)
	}
	// A completed interrupted attempt releases custody, then retries under
	// the same job. Its new unstarted offer legitimately reserves the slot.
	finishInterrupted(t, q, first)
	clock.Advance(time.Second)
	second := assignedJob(machineCheck(t, q, m))
	if second == nil || second.ID != victim.ID || second.Attempt != first.Attempt+1 {
		t.Fatal("no retry", second)
	}
	if second.ReleaseConfirmed || !second.Copies[0].ReleaseConfirmed {
		t.Fatal("retry did not distinguish current and historical custody", second)
	}
	oldRelease := result(first, false)
	oldRelease.ReleaseOnly = true
	if err := q.Complete(oldRelease); err != nil {
		t.Fatal(err)
	}
	if got := job(t, q, victim.ID); got.ReleaseConfirmed || got.Attempt != second.Attempt {
		t.Fatal("old release discharged the new reservation", got)
	}
	production := submit(t, q, spec("production"))
	got := job(t, q, victim.ID)
	if got.State != "stopping" || priorityStop(got) == nil || priorityStop(got).Demand != production.ID {
		t.Fatal("released previous attempt hid slot-holding retry from preemption", got)
	}
	if next := assignedJob(machineCheck(t, q, m, second)); next != nil {
		t.Fatal("replacement admitted before exact cleanup", next)
	}
	ack := result(second, false)
	ack.ReleaseOnly = true
	if err := q.Complete(ack); err != nil {
		t.Fatal(err)
	}
	if next := assignedJob(machineCheck(t, q, m)); next == nil || next.ID != production.ID {
		t.Fatal("production not admitted after preempted reservation released", next)
	}
}
