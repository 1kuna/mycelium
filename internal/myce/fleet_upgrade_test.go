package myce

import (
	"slices"
	"strconv"
	"strings"
	"testing"
	"time"
)

func fleetTestProof(clock Clock, session string, pid int, target bool) *FleetRuntimeProof {
	version, hash := "v1.0.0", strings.Repeat("b", 64)
	if target {
		version, hash = "v1.0.1", strings.Repeat("a", 64)
	}
	return &FleetRuntimeProof{Version: version, SHA256: hash, Session: session, PID: pid, ServiceHealthy: true, RunnerSmoke: true, StartGate: startGateProtocol, AttemptProtocol: keyedAttemptProtocol, ObservedAt: clock.Now()}
}

// fleetFixture approves a signed v1.0.1 and starts a queue on queueHost and
// one v1.0.0 worker per host, all with fresh runtime proofs.
func fleetFixture(t *testing.T, queueHost string, hosts ...string) (*Queue, *fakeClock, []Machine) {
	t.Helper()
	q, c := fixture(t)
	signed, key, _ := signedTestRelease(t)
	if err := q.ConfigureEnrollmentRelease(signed, key, "https://publisher.invalid/release"); err != nil {
		t.Fatal(err)
	}
	q.fleetQueue = &fleetQueueRuntime{Host: queueHost, OS: "linux", Arch: "amd64", Proof: fleetTestProof(c, "queue-old", 100, false)}
	var workers []Machine
	for n, host := range hosts {
		m := machine("worker-"+host, "fake", host)
		m.HostMemoryMeasured = true
		m.HostAvailableMemoryGB = 32
		m.Fleet = fleetTestProof(c, m.Session, 200+n, false)
		check(t, q, m, nil)
		workers = append(workers, m)
	}
	return q, c, workers
}
func fleetTick(t *testing.T, q *Queue) {
	t.Helper()
	if err := q.Tick(); err != nil {
		t.Fatal(err)
	}
}
func fleetInstructionFor(t *testing.T, q *Queue) FleetUpdateInstruction {
	t.Helper()
	h := q.fleetActiveHost()
	if h == nil {
		t.Fatal("no active host", q.fleetUpgradeStatus())
	}
	machine, session := h.Machine, ""
	if h.Before != nil {
		session = h.Before.Session
	}
	if h.Phase == "queue_update" {
		machine, session = "@queue", h.QueueBefore.Session
	}
	var i FleetUpdateInstruction
	err := q.update(func() error {
		var err error
		i, err = q.issueFleetInstruction(h.Host, machine, session)
		return err
	})
	if err != nil || i.Operation == "" {
		t.Fatalf("instruction at %s: %+v %v", h.Phase, i, err)
	}
	return i
}

// fleetRestart plays the helper's restart: the service reports a new process
// running proof's release.
func fleetRestart(t *testing.T, q *Queue, c *fakeClock, i FleetUpdateInstruction, target bool) {
	t.Helper()
	if i.Machine == "@queue" {
		q.fleetQueue.Proof = fleetTestProof(c, "queue-new", q.fleetQueue.Proof.PID+1, target)
		return
	}
	m := cloneMachine(q.s.Machines[i.Machine])
	m.Session = "new-" + m.Session
	m.Fleet = fleetTestProof(c, m.Session, m.Fleet.PID+1000, target)
	if _, err := q.Checkin(Checkin{Machine: m, period: time.Second, Fresh: true, PreviousSession: i.Session}); err != nil {
		t.Fatal(err)
	}
}

// fleetActivate updates the active service and waits out its stability window.
func fleetActivate(t *testing.T, q *Queue, c *fakeClock, silent ...string) string {
	t.Helper()
	if h := q.fleetActiveHost(); h != nil && h.Phase == "worker_start" {
		host := h.Host + "/" + h.Machine
		fleetCompleteStartProbe(t, q)
		return host
	}
	i := fleetInstructionFor(t, q)
	if err := q.AckFleetUpgrade(FleetUpgradeAck{Operation: i.Operation, Revision: i.Revision, Host: i.Host, Machine: i.Machine, Session: i.Session, Phase: "restarting"}); err != nil {
		t.Fatal(err)
	}
	fleetRestart(t, q, c, i, true)
	fleetTick(t, q)
	// Deliver proofs often enough to preserve other hosts' running attempts,
	// rather than committing every second or jumping past their loss deadlines.
	remaining := fleetStableFor + time.Second
	for remaining > 0 {
		step := min(remaining, fleetRuntimeFreshFor/2)
		for id := range q.s.Machines {
			step = min(step, q.machineLossTimeout(id)/2)
		}
		c.Advance(step)
		fleetRefresh(t, q, c, silent...)
		remaining -= step
	}
	return i.Host + "/" + i.Machine
}

// fleetRefresh delivers one current check-in from every worker, with its
// running attempts, and fresh proofs, then ticks.
func fleetRefresh(t *testing.T, q *Queue, c *fakeClock, silent ...string) {
	t.Helper()
	for id, m := range q.s.Machines {
		if slices.Contains(silent, id) {
			continue
		}
		if m.Fleet != nil {
			m.Fleet.ObservedAt = c.Now()
		}
		checkin := Checkin{Machine: *m, period: time.Second}
		for _, j := range q.liveJobs() {
			if j.Machine == m.ID && !j.ReleaseConfirmed && (j.State == "running" || j.State == "stopping") {
				checkin.AttemptProtocol = keyedAttemptProtocol
				checkin.Attempts = append(checkin.Attempts, AttemptReport{Execution: Execution{ID: j.ID, Attempt: j.Attempt, Progress: j.Progress}, Session: j.Session, Started: j.StartedAt != nil})
			}
		}
		if _, err := q.Checkin(checkin); err != nil {
			t.Fatal(err)
		}
	}
	if q.fleetQueue != nil && q.fleetQueue.Proof != nil {
		q.fleetQueue.Proof.ObservedAt = c.Now()
	}
	fleetTick(t, q)
	fleetCompleteStartProbe(t, q)
}

func fleetCompleteStartProbe(t *testing.T, q *Queue) {
	t.Helper()
	h := q.fleetActiveHost()
	if h == nil || h.Phase != "worker_start" || q.s.FleetUpgrade.State != "running" {
		return
	}
	j := q.s.Jobs[h.StartProbe]
	if j == nil {
		t.Fatal("missing start probe", h)
	}
	if j.Attempt == 0 {
		q.clock.(*fakeClock).Advance(time.Nanosecond)
		reply := check(t, q, *q.s.Machines[h.Machine], nil)
		// Only a fresh execution can supply the proof. Ignore replays of
		// retained assignments in the check-in reply.
		if offered := reply.Job; offered != nil && offered.ID != j.ID && !slices.Contains(h.StartBefore, runExecution(offered)) {
			if err := q.Started(result(offered, true)); err != nil {
				t.Fatal(err)
			}
			fleetTick(t, q)
			return
		}
	}
	j = q.s.Jobs[h.StartProbe]
	if j.Attempt != 1 || j.Machine != h.Machine || j.State != "running" {
		t.Fatalf("start probe not assigned: state=%s attempt=%d reason=%s", j.State, j.Attempt, job(t, q, j.ID).Reason)
	}
	r := cloneJob(j)
	if err := q.AuthorizeLaunch(HostLaunch{Machine: r.Machine, Session: r.Session, Kind: "batch", Key: r.ID, Attempt: strconv.Itoa(r.Attempt)}); err != nil {
		t.Fatal(err)
	}
	if err := q.Started(result(&r, true)); err != nil {
		t.Fatal(err)
	}
	finish(t, q, &r, true)
	fleetTick(t, q)
}

func fleetRun(t *testing.T, q *Queue, m Machine, s Spec) *Job {
	t.Helper()
	s.AllowedMachines = []string{m.ID}
	j := submit(t, q, s)
	r := check(t, q, m, nil).Job
	if r == nil || r.ID != j.ID {
		t.Fatal("job not assigned", m.ID)
	}
	if err := q.Started(result(r, true)); err != nil {
		t.Fatal(err)
	}
	return r
}

func TestFleetUpgradeDeferredWorkersReturn(t *testing.T) {
	for _, tc := range []struct {
		name, reason string
		selected     bool
	}{
		{"offline", "worker_offline", false},
		{"operator drain with start proof owed", "worker_maintenance", false},
		{"offline after selection", "worker_offline", true},
		{"operator drain after selection", "worker_maintenance", true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			q, c, workers := fleetFixture(t, "q", "a", "b")
			deferred, available := workers[0], workers[1]
			var started *FleetUpgradeStatus
			start := func() {
				t.Helper()
				var err error
				started, err = q.StartFleetUpgrade(FleetUpgradeRequest{})
				if err != nil {
					t.Fatal(err)
				}
				fleetTick(t, q)
			}
			drained := tc.reason == "worker_maintenance"
			if tc.selected {
				q.fleetQueue.Proof = fleetTestProof(c, "queue-new", 101, true)
				if drained {
					deferred.Fleet.Adoption = &WorkerAdoptionProof{Protocol: custodianProtocol}
					check(t, q, deferred, nil)
				}
				start()
				fleetTick(t, q)
				if h := q.fleetActiveHost(); h == nil || h.Host != deferred.HostID || h.Phase != "worker_update" {
					t.Fatalf("worker was not selected before becoming unavailable: %+v", q.fleetUpgradeStatus())
				}
				if _, err := q.authorizeFleetUpdateProof(started.Operation, deferred.HostID, deferred.ID, deferred.Session); err == nil {
					t.Fatal("worker replacement was authorized before the instruction was issued")
				}
			}

			var silent []string
			if !drained {
				silent = []string{deferred.ID}
				if tc.selected {
					c.Advance(fleetStepTimeout + time.Second)
				} else {
					withoutProof := deferred
					withoutProof.Fleet = nil
					check(t, q, withoutProof, nil)
					c.Advance(q.workerArrivalAllowance(q.s.Machines[deferred.ID]))
				}
				fleetRefresh(t, q, c, silent...)
			} else {
				if !tc.selected {
					// The previous rollout installed these bytes before
					// proving assignment launch on this worker.
					deferred.Fleet = fleetTestProof(c, deferred.Session, 300, true)
					check(t, q, deferred, nil)
					q.s.FleetUpgrade = &fleetUpgrade{State: "stopped", Release: *q.s.EnrollmentRelease, Hosts: []*fleetUpgradeHost{
						{FleetHostStatus: FleetHostStatus{Host: deferred.HostID}, StartIdentity: fleetHealthIdentity(deferred.Fleet)},
					}}
				}
				if _, err := q.ChangeHostMaintenance(deferred.HostID, HostMaintenanceRequest{Action: "drain"}); err != nil {
					t.Fatal(err)
				}
			}
			policy := q.s.HostMaintenance[deferred.HostID]
			if !tc.selected {
				start()
				if got := fleetActivate(t, q, c, silent...); got != "q/@queue" {
					t.Fatalf("first replacement = %s", got)
				}
			}
			fleetTick(t, q)
			if h := q.fleetActiveHost(); h == nil || h.Host != available.HostID {
				t.Fatalf("rollout did not advance to the available worker: %+v", q.fleetUpgradeStatus())
			}
			fleetActivate(t, q, c, silent...)
			fleetTick(t, q)
			h := q.s.FleetUpgrade.Hosts[0]
			if q.s.FleetUpgrade.State != "complete" || h.Host != deferred.HostID || h.Outcome != FleetHostDeferred ||
				h.DeferredReason != tc.reason || h.StartProbe != "" || q.s.HostMaintenance[h.Host] != policy {
				t.Fatalf("unavailable worker blocked the rollout or changed policy: %+v", q.fleetUpgradeStatus())
			}
			if drained {
				if _, err := q.ChangeHostMaintenance(deferred.HostID, HostMaintenanceRequest{Action: "resume"}); err != nil {
					t.Fatal(err)
				}
			}
			reply := check(t, q, deferred, nil)
			if drained && !tc.selected {
				fleetCompleteStartProbe(t, q)
			} else {
				if !reply.FleetInstructionWaiting {
					t.Fatal("returning worker did not receive the managed instruction signal")
				}
				if got := fleetActivate(t, q, c); got != deferred.HostID+"/"+deferred.ID {
					t.Fatalf("catch-up replacement = %s", got)
				}
			}
			if u := q.fleetUpgradeStatus(); u.Operation != started.Operation || u.State != "complete" || !h.WorkerDone || h.StartAccepted == "" {
				t.Fatalf("worker did not finish in the original operation: %+v", u)
			}
		})
	}
}
