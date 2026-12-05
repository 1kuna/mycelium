package myce

import (
	"context"
	"errors"
	"os"
	"path/filepath"
	"slices"
	"strconv"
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
	for _, stop := range []string{"running", "yield-result", "yield-release-only", "late-yield-result", "late-yield-skew", "late-detached-skew"} {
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
			skew := stop == "late-yield-skew" || stop == "late-detached-skew"
			late := stop == "late-yield-result" || skew
			if late {
				clock.Advance(3 * time.Second)
			}
			if stop != "running" {
				paused, err := q.PauseJob(j.ID, PauseJobRequest{Reason: "fixture yield", Project: s.Project, Yield: true, IfAttempt: &run.Attempt})
				if err != nil || paused.State != "stopping" {
					t.Fatalf("yield must start stopping the attempt, got %+v, %v", paused, err)
				}
			}
			m.Devices[0].Reason, m.Devices[0].FreeMemoryGB = "device_fault_xe", 0
			event := "fault"
			if skew {
				workerClock := &fakeClock{now: faultAt.Add(time.Hour - time.Second)}
				p := &process{job: *run}
				registered := p
				if stop == "late-detached-skew" {
					p.deviceUseID, p.checkpointStopDir = ID(), filepath.Join(t.TempDir(), "attempt")
					dir := custodianDir(p.checkpointStopDir)
					if err := os.Mkdir(dir, 0700); err != nil {
						t.Fatal(err)
					}
					registered = &process{job: *run, custodian: &attemptCustodian{dir: dir, id: p.deviceUseID}}
				}
				control := &processControl{clock: workerClock, processes: map[attemptKey]*process{jobKey(*run): registered}}
				read, gate, err := os.Pipe()
				if err != nil {
					t.Fatal(err)
				}
				defer read.Close()
				defer gate.Close()
				if err := p.openDeviceUseGate(workerClock, gate, "start\n"); err != nil {
					t.Fatal(err)
				}
				workerClock.Advance(time.Second)
				faultAt = workerClock.Now()
				workerClock.Advance(2 * time.Second)
				p.endDeviceUse(workerClock.Now())
				control.remove(*run)
				// The next payload uses the same card. Its later gate must
				// not make it an owner of the earlier event.
				newer := &process{job: *run}
				newer.job.Attempt++
				if err := newer.openDeviceUseGate(workerClock, gate, "start\n"); err != nil {
					t.Fatal(err)
				}
				control.processes[jobKey(newer.job)] = newer
				m = scanFixtureDeviceFault(t, m, workerClock, control, faultAt)
				evidence := m.Devices[0].FaultEvidence
				if len(evidence) != 1 || len(evidence[0].Attempts) != 1 ||
					evidence[0].DeviceAttribution != faultAttributionWorkerCustody || evidence[0].Attempts[0].Attempt != run.Attempt {
					t.Fatalf("worker must attribute the late fault to its released attempt, got %+v", evidence)
				}
				event = evidence[0].Event
			} else {
				m.Devices[0].FaultEvidence = []*FaultEvidence{attributedFixtureFault(run, faultAt)}
			}
			if !late {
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
			if events := settled.AttemptHistory[0].FaultEvidence; len(events) != 1 || events[0].Event != event {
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
	for _, mismatch := range []string{"attempt", "machine", "session", "device", "event-device", "unattributed"} {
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
			if err := q.Started(result(run, true)); err != nil {
				t.Fatal(err)
			}
			clock.Advance(time.Second)
			e := attributedFixtureFault(run, clock.Now())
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
			case "unattributed":
				e.DeviceAttribution = "pci"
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
	for _, phase := range []string{"unreceived", "reserved", "supervisor-started", "authorized", "payload-released", "payload-reported-earlier"} {
		t.Run(phase, func(t *testing.T) {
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
			if phase != "unreceived" {
				ledgerCustody(t, q, retry, "retry-supervisor", "reserved")
			}
			if phase != "unreceived" && phase != "reserved" {
				ledgerCustody(t, q, retry, "retry-supervisor", "started")
			}
			payloadReleased := phase == "payload-released" || phase == "payload-reported-earlier"
			if phase == "authorized" || payloadReleased {
				if err := q.Started(result(retry, true)); err != nil {
					t.Fatal(err)
				}
				// Authorization and native custody leave the local payload gate closed.
			}
			start := result(retry, true)
			if phase == "payload-reported-earlier" {
				at := clock.Now()
				report := AttemptReport{Execution: start.Execution, Session: retry.Session, Started: true,
					LaunchTimings: &LaunchTimings{AssignmentReceivedAt: at, ObservedAt: at, CommandStartAt: &at, CommandStartBoundary: launchGateReleased}}
				if _, err := q.Checkin(Checkin{Machine: m, AttemptProtocol: keyedAttemptProtocol, Attempts: []AttemptReport{report}}); err != nil {
					t.Fatal(err)
				}
			}

			m.Devices[0].Reason = "device_fault_xe"
			m.Devices[0].FaultEvidence = []*FaultEvidence{attributedFixtureFault(run, faultAt)}
			other := submit(t, q, s)
			var reports []*Job
			if phase == "payload-released" {
				reports = append(reports, retry)
			}
			reply := machineCheck(t, q, m, reports...)
			next := assignedJob(reply)
			got := job(t, q, j.ID)
			first := findAttemptOutcome(got, run.Attempt, run.Machine, run.Session)
			if first == nil || first.DeviceFault == nil || first.DeviceFault.Host != hostID(&m) {
				t.Fatalf("the earlier attempt must retain the attributed fault, got %+v", first)
			}
			if err := q.Started(start); err != ErrStale {
				t.Fatalf("expected start gate to reject the previously offered retry, got %v", err)
			}
			attempt := strconv.Itoa(retry.Attempt)
			if err := q.AuthorizeLaunch(HostLaunch{Kind: "batch", Key: retry.ID, Attempt: attempt, Machine: retry.Machine, Session: retry.Session}); !errors.Is(err, ErrStale) {
				t.Fatalf("expected launch authorization to reject the retry, got %v", err)
			}
			if phase != "unreceived" {
				custody := NativeCustodyReport{Execution: start.Execution, Machine: retry.Machine, Session: retry.Session,
					ProcessID: "exec-" + attempt, CustodyID: "retry-supervisor", Phase: "started"}
				if err := q.NativeCustody(custody); err != ErrStale {
					t.Fatalf("expected custody authorization to reject the retry, got %v", err)
				}
			}
			stop := slices.ContainsFunc(reply.Attempts, func(a AttemptDirective) bool {
				return a.Execution == start.Execution && a.Session == retry.Session && a.Stop && a.Kill
			})
			if payloadReleased {
				if got.State != "running" || got.Attempt != retry.Attempt || stop {
					t.Fatalf("confirmed payload must keep running, state=%s attempt=%d stop=%t", got.State, got.Attempt, stop)
				}
				return
			}
			if !stop {
				t.Fatal("fault check-in must return the withdrawn retry's stop directive")
			}
			if phase != "unreceived" {
				if next != nil {
					t.Fatalf("the reserved card must stay charged until exact release, got %+v", next)
				}
				r := result(retry, false)
				r.ReleaseOnly = true
				if err := q.Complete(r); err != nil {
					t.Fatal(err)
				}
				next = assignedJob(machineCheck(t, q, m))
			}
			if next == nil || next.ID != other.ID || !slices.Equal(next.AllocatedDevices, []string{"1"}) {
				t.Fatalf("the released card must be offered to the other job, got %+v", next)
			}
			if got := job(t, q, j.ID); got.State != "queued" || got.InfrastructureRetries != 0 || got.Losses != 0 {
				t.Fatalf("fenced offer must return to the queue without a loss, got %s, retries=%d, losses=%d", got.State, got.InfrastructureRetries, got.Losses)
			}
		})
	}
}

func TestDeviceFaultAfterAuthorizationWithoutExecution(t *testing.T) {
	q, clock := fixture(t)
	m := m3Machine()
	s := spec("production")
	s.StartWindow = "10m"
	j := submit(t, q, s)
	run := assignedJob(machineCheck(t, q, m))
	if run == nil || run.ID != j.ID || !slices.Equal(run.AllocatedDevices, []string{"0"}) {
		t.Fatalf("expected an offer on card 0, got %+v", run)
	}
	if err := q.Started(result(run, true)); err != nil {
		t.Fatal(err)
	}
	// Only the supervisor reached the start gate. No main, sidecar or
	// environment preparation was ever launched by this attempt.
	clock.Advance(time.Second)
	control := &processControl{clock: clock, processes: map[attemptKey]*process{jobKey(*run): {job: *run}}}
	faultAt := clock.Now()
	clock.Advance(2 * time.Second)
	m = scanFixtureDeviceFault(t, m, clock, control, faultAt)
	r := result(run, false)
	r.ExecutionEvidence = unstartedExecution(run.Attempt)
	if err := q.Complete(r); err != nil {
		t.Fatal(err)
	}
	machineCheck(t, q, m)
	got := job(t, q, j.ID)
	if len(got.AttemptHistory) != 1 || got.AttemptHistory[0].ExecutionEvidence == nil || got.AttemptHistory[0].DeviceFault != nil {
		t.Fatalf("attempt with no execution must not own the fault, got %+v", got.AttemptHistory)
	}
	if !deviceFaultReason(m.Devices[0].Reason) {
		t.Fatal("unowned hardware fault must still quarantine the card")
	}
}

func attributedFixtureFault(j *Job, at time.Time) *FaultEvidence {
	return &FaultEvidence{Event: "fault", Kind: "device_fault_xe", Device: "0", KernelAt: at,
		DeviceAttribution: faultAttributionWorkerCustody, Attempts: []FaultAttempt{faultAttempt(*j)}}
}

func scanFixtureDeviceFault(t *testing.T, m Machine, clock Clock, control *processControl, at time.Time) Machine {
	t.Helper()
	worker := Worker{
		Machine: m, Clock: clock, control: control,
		FaultHostSource: func() (map[string]string, []string) { return nil, nil },
		DeviceFaultMatchers: map[string]DeviceFaultMatcher{"fake": func(d MachineDevice, _ string) string {
			if d.ID == "0" {
				return "device_fault_xe"
			}
			return ""
		}},
	}
	worker.DeviceFaultSource = func(context.Context, time.Time) (KernelLogSnapshot, error) {
		return KernelLogSnapshot{BootID: "boot", Lines: []KernelLogLine{{ID: "1", Message: "fixture", At: at}}}, nil
	}
	if err := worker.initDeviceFaults(t.Context(), &workerStore{dir: t.TempDir()}); err != nil {
		t.Fatal(err)
	}
	return worker.Machine
}
