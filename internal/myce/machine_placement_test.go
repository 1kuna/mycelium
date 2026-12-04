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
	for _, stop := range []string{"running", "yield-result", "yield-release-only"} {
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
			if stop != "running" {
				paused, err := q.PauseJob(j.ID, PauseJobRequest{Reason: "fixture yield", Project: s.Project, Yield: true, IfAttempt: &run.Attempt})
				if err != nil || paused.State != "stopping" {
					t.Fatalf("yield must start stopping the attempt, got %+v, %v", paused, err)
				}
			}
			clock.Advance(time.Second)
			m.Devices[0].Reason, m.Devices[0].FreeMemoryGB = "device_fault_xe", 0
			machineCheck(t, q, m, run)
			if stop != "running" {
				if got := job(t, q, j.ID); got.State != "stopping" || got.ReleaseConfirmed {
					t.Fatalf("fault report must preserve the stop and custody, got %s, released=%t", got.State, got.ReleaseConfirmed)
				}
			}
			if stop == "yield-release-only" {
				q = reopenQueue(t, q, clock)
			}
			release := result(run, false)
			release.Interrupted = true
			release.ReleaseOnly = stop != "yield-result"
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
			if len(settled.AttemptHistory) != 1 || settled.AttemptHistory[0].DeviceFault == nil || settled.AttemptHistory[0].DeviceFault.Host != m.HostID {
				t.Fatalf("fault must be recorded on the settled attempt, got %+v", settled.AttemptHistory)
			}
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
