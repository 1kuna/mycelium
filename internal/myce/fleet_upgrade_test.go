package myce

import (
	"encoding/json"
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
	if err := q.ConfigureEnrollmentRelease(signed, key, "https://publisher.invalid/release", "", false); err != nil {
		t.Fatal(err)
	}
	q.fleetQueue = &fleetQueueRuntime{Host: queueHost, OS: "linux", Arch: "amd64", Proof: fleetTestProof(c, "queue-old", 100, false)}
	q.fleetQueue.Session = q.fleetQueue.Proof.Session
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
func fleetInstructionFor(t *testing.T, q *Queue, host, machine, session string) FleetUpdateInstruction {
	t.Helper()
	var i FleetUpdateInstruction
	if err := q.update(func() error {
		i = q.issueFleetInstruction(host, machine, session)
		return nil
	}); err != nil || i.Operation == "" {
		t.Fatalf("instruction for %s: %v, status %+v", machine, err, q.fleetUpgradeStatus())
	}
	return i
}

func fleetRestartAck(t *testing.T, q *Queue, i FleetUpdateInstruction) {
	t.Helper()
	if err := q.AckFleetUpgrade(FleetUpgradeAck{Operation: i.Operation, Revision: i.Revision, Host: i.Host, Machine: i.Machine, Session: i.Session, Phase: "restarting"}); err != nil {
		t.Fatal(err)
	}
}

func fleetStartTargetQueue(q *Queue, c *fakeClock) {
	q.fleetQueue.Session = "queue-new"
	q.fleetQueue.Proof = fleetTestProof(c, q.fleetQueue.Session, 101, true)
	q.fleetQueue.healthySince = c.Now().Add(-fleetStableFor)
}

func TestFleetUpgradeConvergesOnApprovedRelease(t *testing.T) {
	for _, previous := range []bool{false, true} {
		name := "new_approval"
		if previous {
			name = "previous_queue_operation"
		}
		t.Run(name, func(t *testing.T) {
			q, c, workers := fleetFixture(t, "queue", "online", "offline", "drained", "resumed")
			online, offline, drained, resumed := workers[0], workers[1], workers[2], workers[3]
			for _, m := range []Machine{drained, resumed} {
				if _, err := q.ChangeHostMaintenance(m.HostID, HostMaintenanceRequest{Action: "drain"}); err != nil {
					t.Fatal(err)
				}
			}

			offline.Release = &RunningRelease{Version: offline.Fleet.Version}
			check(t, q, offline, nil)
			c.Advance(LossAfter + time.Second)
			q.fleetQueue.Proof.ObservedAt = c.Now()
			if previous {
				// Persist the preceding release's wire shape with both kinds
				// of deferred row, then reopen the same database on the target.
				policy, err := json.Marshal(q.s.HostMaintenance[resumed.HostID])
				if err != nil {
					t.Fatal(err)
				}
				legacy := `{"operation":"old-rollout","state":"running","revision":1,"hosts":[` +
					`{"host":"offline","phase":"deferred","outcome":"deferred"},` +
					`{"host":"resumed","phase":"deferred","outcome":"deferred","policy":` + string(policy) + `}]}`
				if _, err := q.db.Exec("UPDATE queue_state SET data=json_set(data,'$.fleet_upgrade',json(?)) WHERE key='state'", legacy); err != nil {
					t.Fatal(err)
				}
				var path string
				if err := q.db.QueryRow("SELECT file FROM pragma_database_list WHERE name='main'").Scan(&path); err != nil {
					t.Fatal(err)
				}
				root, runtime := q.root, q.fleetQueue
				if err := q.Close(); err != nil {
					t.Fatal(err)
				}
				q, err = Open(path, root, c)
				if err != nil {
					t.Fatal(err)
				}
				defer q.Close()
				q.fleetQueue = runtime
				if q.s.RetiredFleetUpgrade != nil || len(q.s.FleetUpdates) != 0 {
					t.Fatal("previous rollout was resumed")
				}
			}

			drain := q.s.HostMaintenance[drained.HostID]
			refresh := func(m Machine) Reply {
				m.Fleet = fleetTestProof(c, m.Session, m.Fleet.PID, false)
				m.Release = &RunningRelease{Version: m.Fleet.Version}
				return check(t, q, m, nil)
			}
			if reply := refresh(online); reply.FleetInstructionWaiting {
				t.Fatal("old queue could gate its own update on a worker")
			}
			if !previous {
				i := fleetInstructionFor(t, q, "queue", "@queue", "queue-old")
				fleetRestartAck(t, q, i)
			}
			fleetStartTargetQueue(q, c)
			q.fleetQueue.healthySince = c.Now()
			if refresh(online).FleetInstructionWaiting {
				t.Fatal("worker signaled before queue health was stable")
			}
			c.Advance(fleetStableFor)
			q.fleetQueue.Proof.ObservedAt = c.Now()

			upgrade := func(m Machine, resume bool) {
				t.Helper()
				if !refresh(m).FleetInstructionWaiting {
					t.Fatalf("no instruction advertised for %s", m.ID)
				}
				i := fleetInstructionFor(t, q, m.HostID, m.ID, m.Session)
				if i.Operation == "old-rollout" {
					t.Fatal("legacy operation still authorizes replacement")
				}
				if resume {
					if _, err := q.ChangeHostMaintenance(m.HostID, HostMaintenanceRequest{Action: "resume"}); err != nil {
						t.Fatal(err)
					}
					if _, err := q.authorizeFleetUpdateProof(i.Operation, i.Host, i.Machine, i.Session); err != nil {
						t.Fatalf("operator resume invalidated the update: %v", err)
					}
				}
				fleetRestartAck(t, q, i)
				m.Fleet = fleetTestProof(c, m.Session, m.Fleet.PID+1000, true)
				if reply := check(t, q, m, nil); reply.FleetInstructionWaiting {
					t.Fatal("current worker was offered another update")
				}
			}
			upgrade(online, false)
			upgrade(drained, false)
			if got := q.s.HostMaintenance[drained.HostID]; got.Mode != "drained" || !got.UpdatedAt.Equal(drain.UpdatedAt) || got.DrainOwner != drain.DrainOwner {
				t.Fatal("upgrade changed the operator's drain")
			}
			snapshot, err := q.Snapshot()
			if err != nil {
				t.Fatal(err)
			}
			status := snapshot.FleetUpgrade
			if status == nil || status.Release != "v1.0.1" || status.Queue.Reason != "" || len(status.Workers) != len(workers) ||
				status.Workers[0].Version != status.Release || status.Workers[1].Version != "v1.0.0" || status.Workers[1].Reason != "waiting_for_worker_checkin" {
				t.Fatalf("status did not expose the target and offline worker: %+v", status)
			}
			upgrade(resumed, true)
			upgrade(offline, false)
			for _, worker := range q.fleetUpgradeStatus().Workers {
				if worker.Version != status.Release || worker.Reason != "" {
					t.Fatalf("worker did not converge: %+v", worker)
				}
			}
		})
	}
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
