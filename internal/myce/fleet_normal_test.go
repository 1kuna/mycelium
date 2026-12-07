package myce

import (
	"errors"
	"fmt"
	"testing"
	"time"
)

func runExecution(j *Job) Execution { return Execution{ID: j.ID, Attempt: j.Attempt} }

func TestFleetUpgradeLiveTakeover(t *testing.T) {
	for _, kind := range []string{"normal", "critical", "preparing", "finalizing"} {
		t.Run(kind, func(t *testing.T) {
			q, c, workers := fleetFixture(t, "a", "a")
			m := workers[0]
			s := spec("production")
			s.Needs.HostMemoryGB = 1
			s.Resumable = false
			run := fleetRun(t, q, m, s)
			var waiting *Job
			if kind == "normal" {
				// The next production job needs the retained card and every core.
				// The scheduler keeps its turn even though it cannot start yet.
				s.Needs.CPUCores = m.CapabilityProfile.LogicalCPUs
				s.Needs.MinHostMemoryGB = 1
				waiting = submit(t, q, s)
			}
			urgency := kind
			if kind == "preparing" || kind == "finalizing" {
				urgency = "normal"
			}
			if kind == "preparing" {
				// The assignment exists but the payload has not started. The
				// custodian owns staging and the final launch gate throughout.
				q.s.Jobs[run.ID].StartedAt = nil
			}
			g := &attemptCustodian{observed: true, last: custodianSnapshot{At: c.Now(), Started: kind != "preparing"}}
			a := &attemptSupervisor{job: *run, custodian: g}
			var store *workerStore
			if kind == "finalizing" {
				// The process and helper have exited. The queue still owns the
				// attempt until its worker publishes the durable result.
				spool, id := t.TempDir(), ID()
				store = &workerStore{dir: spool, state: workerState{Job: run, Session: run.Session, Custodian: id}}
				g.dir, g.id = custodianDir(spool), id
				receipt := result(run, true)
				g.last = custodianSnapshot{Protocol: custodianProtocol, ID: id, At: c.Now().Add(-time.Hour), Started: true, Finished: true, State: workerState{Job: run, Session: run.Session, Result: &receipt}}
				a.released = true
				if err := PrepareStateRoots(g.dir); err != nil {
					t.Fatal(err)
				}
				if err := saveWorkerJSON(g.dir, custodianName(id, "snapshot"), g.last); err != nil {
					t.Fatal(err)
				}
			}
			q.s.Machines[m.ID].Fleet.Adoption = workerAdoptionProof(map[attemptKey]*attemptSupervisor{jobKey(*run): a}, c.Now(), time.Second)
			if _, err := q.StartFleetUpgrade(FleetUpgradeRequest{Urgency: urgency}); err != nil {
				t.Fatal(err)
			}
			fleetTick(t, q)
			// The worker shares the queue's host and still owns the running
			// attempt. The queue must activate before this worker can update
			// or run a start proof under any placement policy.
			if i := fleetInstructionFor(t, q); i.Machine != "@queue" || q.fleetTakeoverFence(m.HostID) {
				t.Fatalf("queue did not activate independently of the worker: %+v", q.fleetUpgradeStatus())
			}
			fleetActivate(t, q, c)
			fleetTick(t, q)
			if !q.fleetCurrent(q.fleetQueue.Proof, q.fleetQueue.OS, q.fleetQueue.Arch) {
				t.Fatal("worker replacement preceded queue activation")
			}
			h := q.fleetActiveHost()
			if h == nil || !h.Takeover || h.Phase != "worker_update" || h.Owned || q.maintenanceBlocked(m.HostID) {
				t.Fatalf("live takeover drained or waited: %+v", h)
			}
			if q.machineCapacityReason(q.s.Machines[m.ID]) == "" {
				t.Fatal("new admission not fenced during cutover")
			}
			if q.hostLaunchAllowed(q.s.Machines[m.ID], m.Session) {
				t.Fatal("new launch not fenced")
			}
			// Native-group member restarts belong to the retained attempt, so
			// the brief new-admission fence must leave their exact gates open.
			if err := q.AuthorizeLaunch(HostLaunch{Machine: m.ID, Session: m.Session, Kind: "batch", Key: run.ID, Attempt: fmt.Sprint(run.Attempt)}); err != nil {
				t.Fatalf("cutover refused retained attempt member launch: %v", err)
			}
			i := fleetInstructionFor(t, q)
			if len(h.StopRequests) != 0 || job(t, q, run.ID).State != "running" {
				t.Fatal("takeover stopped work")
			}
			// A replacement process must prove custody under the retained session.
			updated := cloneMachine(q.s.Machines[m.ID])
			// The current worker can admit the CPU probe beside retained GPU
			// work. The pre-upgrade legacy fixture had only one execution slot.
			updated.Devices = m3Machine().Devices[:1]
			updated.Fleet = fleetTestProof(c, m.Session, 777, true)
			updated.Fleet.Adoption = &WorkerAdoptionProof{Protocol: custodianProtocol, Attempts: []Execution{runExecution(run)}}
			if err := q.AckFleetUpgrade(FleetUpgradeAck{Operation: i.Operation, Revision: i.Revision, Host: i.Host, Machine: i.Machine, Session: i.Session, Phase: "restarting"}); err != nil {
				t.Fatal(err)
			}
			var final Result
			if store != nil {
				p, err := (Worker{Clock: c}).adoptCustodian(store)
				if err != nil {
					t.Fatal(err)
				}
				defer p.custodian.detach()
				replacement := &attemptSupervisor{job: *run, custodian: p.custodian, released: true}
				updated.Fleet.Adoption = workerAdoptionProof(map[attemptKey]*attemptSupervisor{jobKey(*run): replacement}, c.Now(), time.Second)
				select {
				case f := <-p.done:
					if f.err != nil {
						t.Fatal(f.err)
					}
					final = f.result
				case <-time.After(testWaitTimeout):
					t.Fatal("replacement did not recover result")
				}
			}
			if _, err := q.Checkin(Checkin{Machine: updated, period: time.Second, AttemptProtocol: keyedAttemptProtocol, Attempts: []AttemptReport{{Execution: runExecution(run), Session: run.Session, Started: kind != "preparing"}}}); err != nil {
				t.Fatal(err)
			}
			fleetTick(t, q)
			for i := 0; i <= int(fleetStableFor/time.Second); i++ {
				c.Advance(time.Second)
				fleetRefresh(t, q, c)
			}
			got := job(t, q, run.ID)
			if got.State != "running" || got.Attempt != run.Attempt || got.Session != run.Session || got.Losses != 0 || got.StopAt != nil {
				t.Fatalf("takeover changed running attempt: %+v", got)
			}
			if !h.WorkerDone {
				t.Fatalf("same-session replacement not verified: %+v", h)
			}
			if waiting != nil {
				if h.StartAccepted == "" || h.StartAccepted != h.StartProbe || job(t, q, waiting.ID).Attempt != 0 {
					t.Fatal("rollout did not verify the probe while consumer work waited")
				}
				if u := q.fleetUpgradeStatus(); u.State != "complete" {
					t.Fatalf("queue-first rollout did not complete: %+v", u)
				}
			}
			if kind == "preparing" && got.StartedAt != nil {
				t.Fatal("upgrade waited for preparation to start the payload")
			}
			if store != nil {
				stale := final
				stale.Attempt++
				if err := q.Complete(stale); !errors.Is(err, ErrStale) {
					t.Fatalf("different attempt was accepted: %v", err)
				}
				for range 2 {
					if err := q.Complete(final); err != nil {
						t.Fatal(err)
					}
				}
				got := job(t, q, run.ID)
				if got.State != "succeeded" || !got.ReleaseConfirmed || got.Attempt != run.Attempt || len(got.AttemptHistory) != 1 {
					t.Fatalf("result was lost or settled more than once: %+v", got)
				}
			}
		})
	}
}

// Replacement is a planned custody transfer, even beyond health/loss timeouts
// and queue restart. A live peer prevents fleet-quiet suppression masking loss.
func TestFleetUpgradeHandoverRetainsExactCustody(t *testing.T) {
	q, c, workers := fleetFixture(t, "q", "a", "peer")
	m, peer := workers[0], workers[1]
	run := fleetRun(t, q, m, spec("experiment"))
	q.s.Machines[m.ID].Fleet.Adoption = &WorkerAdoptionProof{Protocol: custodianProtocol, Attempts: []Execution{runExecution(run)}}
	if _, err := q.StartFleetUpgrade(FleetUpgradeRequest{}); err != nil {
		t.Fatal(err)
	}
	fleetTick(t, q)
	h := q.fleetActiveHost()
	// The idle peer may precede the running host.
	for h != nil && h.Host != m.HostID {
		fleetActivate(t, q, c)
		fleetTick(t, q)
		h = q.fleetActiveHost()
	}
	i := fleetInstructionFor(t, q)
	ack := FleetUpgradeAck{Operation: i.Operation, Revision: i.Revision, Host: i.Host, Machine: i.Machine, Session: i.Session, Phase: "restarting"}
	if err := q.AckFleetUpgrade(ack); err != nil {
		t.Fatal(err)
	}
	oldPID := q.s.WorkerHandovers[m.ID].PID
	if oldPID == 0 {
		t.Fatal("missing durable handover")
	}
	var path string
	if err := q.db.QueryRow("SELECT file FROM pragma_database_list WHERE name='main'").Scan(&path); err != nil {
		t.Fatal(err)
	}
	root, runtime := q.root, q.fleetQueue
	if err := q.Close(); err != nil {
		t.Fatal(err)
	}
	var err error
	q, err = Open(path, root, c)
	if err != nil {
		t.Fatal(err)
	}
	defer q.Close()
	fakeCheckpointAvailability(t, q, true)
	q.fleetQueue = runtime
	// Exceed the complete operation timeout, maintaining only the other host.
	for n := 0; n < 20; n++ {
		c.Advance(time.Minute)
		peer = cloneMachine(q.s.Machines[peer.ID])
		peer.Fleet = fleetTestProof(c, peer.Session, 301, true)
		check(t, q, peer, nil)
		fleetTick(t, q)
	}
	got := job(t, q, run.ID)
	if got.State != "running" || got.Attempt != run.Attempt || got.Losses != 0 || q.s.Machines[m.ID].Gone || q.networkQuiet {
		t.Fatalf("handover lost running work: %+v quiet=%v", got, q.networkQuiet)
	}
	if !q.fleetTakeoverFence(m.HostID) || !q.retainWorkerHandover(q.s.Machines[m.ID]) {
		t.Fatal("health timeout discarded unknown custody")
	}
	wrong := cloneMachine(q.s.Machines[m.ID])
	wrong.Session = "replacement-session"
	wrong.Fleet = fleetTestProof(c, wrong.Session, oldPID+1, true)
	if _, err := q.Checkin(Checkin{Machine: wrong, Fresh: true, PreviousSession: m.Session}); err == nil {
		t.Fatal("fresh session superseded unresolved custody")
	}
	replacement := cloneMachine(q.s.Machines[m.ID])
	replacement.Fleet = fleetTestProof(c, m.Session, oldPID+1, true)
	replacement.Fleet.Adoption = &WorkerAdoptionProof{Protocol: custodianProtocol, Attempts: []Execution{{ID: run.ID, Attempt: run.Attempt + 1}}}
	report := Checkin{Machine: replacement, period: time.Second, AttemptProtocol: keyedAttemptProtocol, Attempts: []AttemptReport{{Execution: runExecution(run), Session: run.Session, Started: true}}}
	if _, err := q.Checkin(report); err != nil {
		t.Fatal(err)
	}
	if !q.retainWorkerHandover(q.s.Machines[m.ID]) {
		t.Fatal("wrong attempt proved adoption")
	}
	replacement.Fleet.Adoption.Attempts = []Execution{runExecution(run)}
	replacement.Fleet.ObservationAgeSeconds = (2 * fleetRuntimeFreshFor).Seconds()
	report.Machine = replacement
	if _, err := q.Checkin(report); err != nil {
		t.Fatal(err)
	}
	if !q.retainWorkerHandover(q.s.Machines[m.ID]) {
		t.Fatal("stale proof cleared custody")
	}
	replacement.Fleet.ObservedAt = c.Now()
	replacement.Fleet.ObservationAgeSeconds = 0
	report.Machine = replacement
	if _, err := q.Checkin(report); err != nil {
		t.Fatal(err)
	}
	if q.retainWorkerHandover(q.s.Machines[m.ID]) {
		t.Fatal("exact adoption did not clear handover")
	}
	got = job(t, q, run.ID)
	if got.Attempt != run.Attempt || got.Losses != 0 || got.State != "running" {
		t.Fatal("adoption changed attempt", got)
	}
}
