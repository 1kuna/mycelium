package myce

import (
	"errors"
	"testing"
	"time"
)

func recordSaveTimeForTest(t testing.TB, q *Queue, j *Job, seconds float64) {
	t.Helper()
	if err := q.update(func() error {
		currentAttemptCopy(q.touchJob(j.ID)).CheckpointSaveSeconds = seconds
		return nil
	}); err != nil {
		t.Fatal(err)
	}
}

func TestDeviceFaultFencesAttemptAndChargesOnce(t *testing.T) {
	q, clock := fixture(t)
	m := machine("one", "cuda")
	m.Devices = []MachineDevice{{ID: "0", Platform: "cuda", Identity: "GPU-fault", Fingerprint: "fixture", Selector: "0", MemoryMode: "fixed", TotalMemoryGB: 64, BudgetGB: 64, FreeMemoryGB: 64}}
	j := submit(t, q, spec("production"))
	running := assignedJob(machineCheck(t, q, m))
	if running == nil || running.ID != j.ID {
		t.Fatal("missing production attempt", running)
	}
	if err := q.Started(result(running, false)); err != nil {
		t.Fatal(err)
	}
	m.Devices[0].Reason = "device_fault_nvidia_xid"
	clock.Advance(time.Second)
	for range 2 {
		reply := machineCheck(t, q, m, running)
		if len(reply.Attempts) != 1 || !reply.Attempts[0].Kill || reply.Attempts[0].Execution != resultIdentity(running).Execution {
			t.Fatal("fault did not fence the exact execution", reply.Attempts)
		}
	}
	got := job(t, q, j.ID)
	if got.State != "queued" || got.Losses != 1 || got.InfrastructureRetries != 1 || len(got.AttemptHistory) != 1 || got.AttemptHistory[0].DeviceFault == nil {
		t.Fatal("fault changed loss accounting or lost evidence", got)
	}
	if got.Copies[0].ReleaseConfirmed {
		t.Fatal("quarantine was treated as physical release")
	}
	if err := q.Complete(result(running, true)); !errors.Is(err, ErrStale) {
		t.Fatal("faulted result was accepted", err)
	}
}
