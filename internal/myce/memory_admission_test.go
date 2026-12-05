package myce

import (
	"testing"
	"time"
)

func memoryAdmissionFixture(t *testing.T) (*Queue, *fakeClock, Machine) {
	t.Helper()
	q, clock := fixture(t)
	m := guardedCPUMachine("worker", "host", "cpu", 8, 21.3)
	m.HostMemoryBudgetGB = 24
	m.CapabilityProfile.SystemMemoryBytes = 31 << 30
	m.Devices = []MachineDevice{}
	machineCheck(t, q, m)
	return q, clock, m
}

func TestMemoryAdmissionPreservesCancelledOwnerThroughDeadline(t *testing.T) {
	q, clock, m := memoryAdmissionFixture(t)
	run := startObservation(t, q, m, cpuSpec(1, 17))
	s := cpuSpec(1, 21.3)
	s.Priority = "production"
	cutoff := clock.Now().Add(10 * time.Minute)
	s.StartBy = &cutoff
	// Non-resumable work remains resident. A reservation cannot grant its RAM.
	queued := submit(t, q, s)
	if err := openReservation(q, "validation", "host="+m.HostID, queued.ID); err != nil {
		t.Fatal(err)
	}
	cancelAck(t, q, run.ID)
	clock.Advance(time.Second)
	m.HostAvailableMemoryGB = 4
	reply := machineCheck(t, q, m)
	if len(reply.Attempts) != 1 || !reply.Attempts[0].Stop || !reply.Attempts[0].UserCancel || reply.Attempts[0].ID != run.ID ||
		reply.Attempts[0].Attempt != run.Attempt || reply.Attempts[0].Session != run.Session || assignedJob(reply) != nil {
		t.Fatalf("expected only the exact holder's stop, got %+v", reply.Attempts)
	}
	snapshot, err := q.Snapshot()
	if err != nil {
		t.Fatal(err)
	}
	if mem := snapshot.Machines[0].HostMemory; mem == nil || mem.ChargedGB != 17 || mem.PendingGB != 17 || mem.RoomGB != -13 {
		t.Fatalf("cancelled holder must be charged once until release: %+v", mem)
	}
	clock.Advance(10 * time.Minute)
	if err := q.Tick(); err != nil {
		t.Fatal(err)
	}
	r := result(&run, false)
	r.ReleaseOnly, r.Interrupted = true, true
	if err := q.Complete(r); err != nil {
		t.Fatal(err)
	}
	q = memoryFactsRestart(t, q, clock)
	if got := job(t, q, queued.ID); got.State != "failed" || got.Attempt != 0 {
		t.Fatal("absolute start deadline did not expire while waiting for release", got.State, got.Attempt)
	}
	got := job(t, q, run.ID)
	if got.State != "cancelled" || !got.ReleaseConfirmed || len(got.AttemptHistory) != 1 {
		t.Fatalf("cancelled execution did not settle: %s, confirmed=%t, history=%+v", got.State, got.ReleaseConfirmed, got.AttemptHistory)
	}
	if outcome := got.AttemptHistory[0]; outcome.Attempt != run.Attempt || outcome.Machine != run.Machine ||
		outcome.Session != run.Session || outcome.State != "cancelled" || !outcome.Interrupted {
		t.Fatalf("lost exact cancelled attempt outcome: %+v", outcome)
	}
}

func TestMemoryAdmissionNamesOrphanRelease(t *testing.T) {
	q, _, m := memoryAdmissionFixture(t)
	orphan := HostRelease{CPUOnly: true, Host: m.HostID, Job: "previous", Attempt: 3, Machine: m.ID, Session: "old-session", HostChargeGB: 4}
	if err := q.update(func() error {
		q.s.HostReleases = map[string]HostRelease{releaseKey(orphan): orphan}
		return nil
	}); err != nil {
		t.Fatal(err)
	}
	demand := submit(t, q, cpuSpec(1, 20))
	if got := assignedJob(machineCheck(t, q, m)); got != nil {
		t.Fatal("offered work before orphan RAM was released", got.ID)
	}
	snapshot, err := q.Snapshot()
	if err != nil {
		t.Fatal(err)
	}
	if mem := snapshot.Machines[0].HostMemory; mem == nil || mem.ChargedGB != 4 || mem.PendingGB != 4 {
		t.Fatalf("status lost the orphan charge: %+v", mem)
	}
	r := Result{Execution: Execution{ID: orphan.Job, Attempt: orphan.Attempt}, Machine: orphan.Machine, Session: orphan.Session, ReleaseOnly: true}
	if err := q.Complete(r); err != nil {
		t.Fatal(err)
	}
	if got := assignedJob(machineCheck(t, q, m)); got == nil || got.ID != demand.ID {
		t.Fatal("exact orphan release did not free RAM for the waiting job")
	}
}
