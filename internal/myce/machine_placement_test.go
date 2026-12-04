package myce

import (
	"slices"
	"testing"
	"time"
)

func m3Machine() Machine {
	m := cpuMachine("machine", "machine", "fake", 8, 32)
	m.Devices = []MachineDevice{
		{ID: "0", Platform: "fake", Identity: "fake-0", Fingerprint: "fake", Selector: "0", MemoryMode: "fixed", TotalMemoryGB: 8, BudgetGB: 8, FreeMemoryGB: 8},
		{ID: "1", Platform: "fake", Identity: "fake-1", Fingerprint: "fake", Selector: "1", MemoryMode: "fixed", TotalMemoryGB: 8, BudgetGB: 8, FreeMemoryGB: 8},
	}
	return m
}

func machineCheck(t *testing.T, q *Queue, m Machine, jobs ...*Job) Reply {
	t.Helper()
	m.Devices = slices.Clone(m.Devices)
	c := Checkin{Machine: m, period: time.Second, AttemptProtocol: keyedAttemptProtocol} // Current worker timing header.
	for _, j := range jobs {
		// This helper already models each reservation as resident in the card's
		// free counter below. Supply the matching per-attempt sensor evidence;
		// missing/stale/uncertain telemetry tests construct raw reports instead.
		gb := deviceShareGB(j)
		c.Attempts = append(c.Attempts, AttemptReport{Execution: Execution{ID: j.ID, Attempt: j.Attempt, Progress: j.Progress}, Session: j.Session, Started: true, CurrentHostMemory: &CurrentHostMemory{DeviceGB: &gb}})
		for i := range c.Machine.Devices {
			if slices.Contains(j.AllocatedDevices, c.Machine.Devices[i].ID) {
				c.Machine.Devices[i].FreeMemoryGB = max(0, c.Machine.Devices[i].FreeMemoryGB-gb)
			}
		}
	}
	r, err := q.Checkin(c)
	if err != nil {
		t.Fatal(err)
	}
	return r
}

func assignedJob(r Reply) *Job {
	for _, a := range r.Attempts {
		if a.Job != nil {
			return a.Job
		}
	}
	return nil
}

func TestDeviceFaultRetrySkipsHost(t *testing.T) {
	for _, stop := range []string{"running", "yield-result", "yield-release-only", "late-yield-result"} {
		t.Run(stop, func(t *testing.T) {
			q, clock := fixture(t)
			m := m3Machine()
			s := spec("production")
			s.StartWindow = "10m"
			j := submit(t, q, s)
			run := assignedJob(machineCheck(t, q, m))
			if run == nil || run.ID != j.ID || !slices.Equal(run.AllocatedDevices, []string{"0"}) {
				t.Fatalf("first attempt must start on card 0, got %+v", run)
			}
			if err := q.Started(result(run, true)); err != nil {
				t.Fatal(err)
			}
			faultAt := clock.Now().Add(time.Second)
			if stop == "late-yield-result" {
				clock.Advance(3 * time.Second)
			}
			if stop != "running" {
				paused, err := q.PauseJob(j.ID, PauseJobRequest{Reason: "fixture yield", Project: s.Project, Yield: true, IfAttempt: &run.Attempt})
				if err != nil || paused.State != "stopping" {
					t.Fatalf("yield must start stopping the attempt, got %+v, %v", paused, err)
				}
			}
			m.Devices[0].Reason, m.Devices[0].FreeMemoryGB = "device_fault_xe", 0
			m.Devices[0].FaultEvidence = []*FaultEvidence{{Event: "fault", Kind: "device_fault_xe", Device: "0", KernelAt: faultAt, Attempts: []FaultAttempt{faultAttempt(*run)}}}
			if stop != "late-yield-result" {
				clock.Advance(time.Second)
				machineCheck(t, q, m, run)
			}
			if stop == "yield-result" || stop == "yield-release-only" {
				if got := job(t, q, j.ID); got.State != "stopping" || got.ReleaseConfirmed {
					t.Fatalf("fault report must preserve the stop and custody, got %s, released=%t", got.State, got.ReleaseConfirmed)
				}
			}
			if stop == "yield-release-only" {
				q = reopenQueue(t, q, clock)
			}
			release := result(run, false)
			release.Interrupted = true
			release.ReleaseOnly = stop == "running" || stop == "yield-release-only"
			if err := q.Complete(release); err != nil {
				t.Fatal(err)
			}
			settled := job(t, q, j.ID)
			if stop == "running" {
				if settled.State != "queued" || settled.InfrastructureRetries != 1 || settled.Losses != 1 {
					t.Fatalf("fault must queue one infrastructure retry, got %s, retries=%d, losses=%d", settled.State, settled.InfrastructureRetries, settled.Losses)
				}
				clock.Advance(time.Minute) // Beyond the old cooldown with one-second check-ins.
			} else {
				if settled.State != "paused" || settled.InfrastructureRetries != 0 || settled.Losses != 0 {
					t.Fatalf("yield must pause without charging a loss, got %s, retries=%d, losses=%d", settled.State, settled.InfrastructureRetries, settled.Losses)
				}
				if _, err := q.ResumeJob(j.ID, settled.PauseRevision); err != nil {
					t.Fatal(err)
				}
			}
			if retry := assignedJob(machineCheck(t, q, m)); retry != nil {
				t.Fatalf("faulted job was offered attempt %d on cards %v of the same host", retry.Attempt, retry.AllocatedDevices)
			}
			q = reopenQueue(t, q, clock)
			settled = job(t, q, j.ID)
			if len(settled.AttemptHistory) != 1 || settled.AttemptHistory[0].DeviceFault == nil || settled.AttemptHistory[0].DeviceFault.Host != m.HostID || !settled.AttemptHistory[0].DeviceFault.At.Equal(faultAt) {
				t.Fatalf("fault must be recorded on the settled attempt, got %+v", settled.AttemptHistory)
			}
			if events := settled.AttemptHistory[0].FaultEvidence; len(events) != 1 || events[0].Event != "fault" {
				t.Fatalf("expected one retained event for attempt 1, got %+v", events)
			}
			m.Devices[0].FaultEvidence = nil // Placement must use the retained record.
			other := submit(t, q, s)
			if healthy := assignedJob(machineCheck(t, q, m)); healthy == nil || healthy.ID != other.ID || !slices.Equal(healthy.AllocatedDevices, []string{"1"}) {
				t.Fatalf("unrelated job must be offered card 1, got %+v", healthy)
			}
			m.ID, m.HostID, m.Session = "peer", "peer", "peer-session"
			if retry := assignedJob(machineCheck(t, q, m)); retry == nil || retry.ID != j.ID || retry.Attempt != run.Attempt+1 {
				t.Fatalf("faulted job must retry on an eligible peer, got %+v", retry)
			}
		})
	}
}

func TestDeviceFaultRejectsUnmatchedExecution(t *testing.T) {
	for _, mismatch := range []string{"attempt", "machine", "session", "device", "event-device", "before-assignment", "after-release", "unstarted"} {
		t.Run(mismatch, func(t *testing.T) {
			q, clock := fixture(t)
			m := m3Machine()
			s := spec("production")
			s.StartWindow = "10m"
			j := submit(t, q, s)
			run := assignedJob(machineCheck(t, q, m))
			if run == nil || !slices.Equal(run.AllocatedDevices, []string{"0"}) {
				t.Fatalf("expected an offer on card 0, got %+v", run)
			}
			if mismatch != "unstarted" {
				if err := q.Started(result(run, true)); err != nil {
					t.Fatal(err)
				}
			}
			clock.Advance(time.Second)
			e := &FaultEvidence{Event: "fault", Kind: "device_fault_xe", Device: "0", KernelAt: clock.Now(), Attempts: []FaultAttempt{faultAttempt(*run)}}
			r := result(run, true)
			if err := q.Complete(r); err != nil {
				t.Fatal(err)
			}
			clock.Advance(time.Second)
			switch mismatch {
			case "attempt":
				e.Attempts[0].Attempt++
			case "machine":
				m.ID, m.HostID = "peer", "peer"
			case "session":
				e.Attempts[0].Session = "other-session"
			case "device", "event-device":
				e.Device = "1"
			case "before-assignment":
				e.KernelAt = run.AssignedAt.Add(-time.Second)
			case "after-release":
				e.KernelAt = clock.Now()
			}
			card := 0
			if mismatch == "device" {
				card = 1
			}
			m.Devices[card].Reason, m.Devices[card].FreeMemoryGB = "device_fault_xe", 0
			m.Devices[card].FaultEvidence = []*FaultEvidence{e}
			machineCheck(t, q, m)
			settled := job(t, q, j.ID)
			if len(settled.AttemptHistory) != 1 || settled.AttemptHistory[0].DeviceFault != nil || len(settled.AttemptHistory[0].FaultEvidence) != 0 || len(settled.FaultEvidence) != 0 {
				t.Fatalf("unmatched fault changed the job history, got %+v", settled.AttemptHistory)
			}
			if mismatch == "attempt" {
				other := submit(t, q, s)
				healthy := assignedJob(machineCheck(t, q, m))
				if healthy == nil || healthy.ID != other.ID || !slices.Equal(healthy.AllocatedDevices, []string{"1"}) {
					t.Fatalf("unrelated job must be offered card 1, got %+v", healthy)
				}
			}
		})
	}
}

func TestDeviceFaultEvidenceFencesPriorOffer(t *testing.T) {
	q, clock := fixture(t)
	m := m3Machine()
	s := spec("production")
	s.StartWindow = "10m"
	j := submit(t, q, s)
	run := assignedJob(machineCheck(t, q, m))
	if run == nil || !slices.Equal(run.AllocatedDevices, []string{"0"}) {
		t.Fatalf("expected an offer on card 0, got %+v", run)
	}
	if err := q.Started(result(run, true)); err != nil {
		t.Fatal(err)
	}
	clock.Advance(time.Second)
	faultAt := clock.Now()
	if _, err := q.PauseJob(j.ID, PauseJobRequest{Project: s.Project, Reason: "fixture yield", Yield: true, IfAttempt: &run.Attempt}); err != nil {
		t.Fatal(err)
	}
	release := result(run, false)
	release.Interrupted = true
	if err := q.Complete(release); err != nil {
		t.Fatal(err)
	}
	if _, err := q.ResumeJob(j.ID, job(t, q, j.ID).PauseRevision); err != nil {
		t.Fatal(err)
	}
	m.Devices[0].Reason, m.Devices[0].FreeMemoryGB = "device_probe_unavailable", 0
	retry := assignedJob(machineCheck(t, q, m))
	if retry == nil || retry.ID != j.ID || retry.Attempt != run.Attempt+1 || !slices.Equal(retry.AllocatedDevices, []string{"1"}) {
		t.Fatalf("expected a retry offer before evidence reached the queue, got %+v", retry)
	}
	m.Devices[0].Reason = "device_fault_xe"
	m.Devices[0].FaultEvidence = []*FaultEvidence{{Event: "fault", Kind: "device_fault_xe", Device: "0", KernelAt: faultAt, Attempts: []FaultAttempt{faultAttempt(*run)}}}
	if replay := assignedJob(machineCheck(t, q, m)); replay != nil {
		t.Fatalf("reissued the prior offer after accepting evidence: %+v", replay)
	}
	if err := q.Started(result(retry, true)); err != ErrStale {
		t.Fatalf("expected start gate to reject the previously offered retry, got %v", err)
	}
}
