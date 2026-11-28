package myce

import (
	"bytes"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"reflect"
	"testing"
	"time"
)

func requestFleetCheckpoint(t *testing.T, q *Queue, operation, host string, code int) *httptest.ResponseRecorder {
	t.Helper()
	mux := newRequestMux()
	API{Queue: q}.registerFleetUpgrade(mux)
	body, err := json.Marshal(map[string]string{"operation": operation, "host": host})
	if err != nil {
		t.Fatal(err)
	}
	w := httptest.NewRecorder()
	mux.ServeHTTP(w, httptest.NewRequest(http.MethodPost, "/api/fleet/upgrade/checkpoint", bytes.NewReader(body)))
	if w.Code != code {
		t.Fatalf("checkpoint response %d, want %d: %s", w.Code, code, w.Body)
	}
	return w
}

func TestFleetUpgradeCheckpointContinuesAfterExactRelease(t *testing.T) {
	q, c, workers := fleetFixture(t, "queue", "worker")
	m := workers[0]
	s := spec("experiment")
	s.Resumable = true
	run := fleetRun(t, q, m, s)
	initial := job(t, q, run.ID)
	if _, err := q.Checkin(Checkin{Machine: m, Running: &Execution{ID: run.ID, Attempt: run.Attempt, Progress: 7}, Started: true}); err != nil {
		t.Fatal(err)
	}
	queued := s
	queued.Name, queued.Project = "later-work", "another-project"
	queued.AllowedMachines = []string{m.ID}
	submit(t, q, queued)
	started, err := q.StartFleetUpgrade(FleetUpgradeRequest{Host: m.HostID})
	if err != nil {
		t.Fatal(err)
	}
	fleetTick(t, q)
	h := q.fleetActiveHost()
	if h == nil || h.Phase != "draining" || !h.Owned || h.Takeover {
		t.Fatal("missing normal natural drain", h)
	}
	policy, release := h.Policy, cloneFleetRelease(q.s.FleetUpgrade.Release)
	requestFleetCheckpoint(t, q, "older-operation", m.HostID, http.StatusConflict)
	requestFleetCheckpoint(t, q, started.Operation, "other-host", http.StatusConflict)
	if got := job(t, q, run.ID); got.State != "running" || got.StopAt != nil {
		t.Fatal("stale checkpoint request interrupted the attempt", got)
	}
	w := requestFleetCheckpoint(t, q, started.Operation, m.HostID, http.StatusOK)
	h = q.fleetActiveHost()
	var accepted FleetUpgradeStatus
	if err := json.Unmarshal(w.Body.Bytes(), &accepted); err != nil {
		t.Fatal(err)
	}
	if accepted.Operation != started.Operation || accepted.Urgency != "normal" || accepted.Release != started.Release || accepted.State != "running" {
		t.Fatal("checkpoint changed the operation", accepted)
	}
	if len(h.StopRequests) != 1 || h.StopRequests[0].ProgressBefore != 7 || !h.StopRequests[0].Resumable {
		t.Fatal("missing exact checkpoint request receipt", h.StopRequests)
	}
	if got := h.StopRequests[0].Obligation.Result; got.ID != run.ID || got.Attempt != run.Attempt || got.Session != run.Session || got.Machine != run.Machine {
		t.Fatal("receipt names the wrong execution", got)
	}
	if !reflect.DeepEqual(policy, q.s.HostMaintenance[m.HostID]) || h.CriticalStopAt != nil {
		t.Fatal("checkpoint changed maintenance or urgency")
	}
	stop := job(t, q, run.ID)
	if stop.State != "stopping" || stop.StopAt == nil {
		t.Fatal("attempt was not stopped", stop.State)
	}
	c.Advance(time.Second)
	requestFleetCheckpoint(t, q, started.Operation, m.HostID, http.StatusOK)
	if got := job(t, q, run.ID); !got.StopAt.Equal(*stop.StopAt) || len(h.StopRequests) != 1 {
		t.Fatal("retry changed the stop deadline or duplicated its receipt", got.StopAt, h.StopRequests)
	}
	reply, err := q.Checkin(Checkin{Machine: m, Running: &Execution{ID: run.ID, Attempt: run.Attempt, Progress: 9}, Started: true})
	if err != nil || !reply.Stop || reply.Kill || reply.GraceSeconds != stop.StopAt.Sub(c.Now()).Seconds() {
		t.Fatal("checkpoint did not use the existing polite stop", reply, err)
	}
	dir := filepath.Join(run.Checkpoint, "attempt-1")
	if err := os.MkdirAll(dir, 0700); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(dir, "checkpoint.json"), []byte(`{"myce_checkpoint":{"generation":9},"value":"saved-before-release"}`), 0600); err != nil {
		t.Fatal(err)
	}
	completion := result(run, false)
	completion.Interrupted, completion.ReleasePending, completion.Progress = true, true, 9
	if err := q.Complete(completion); err != nil {
		t.Fatal(err)
	}
	got := job(t, q, run.ID)
	if got.State != "queued" || got.Progress != 9 || got.Attempt != run.Attempt || got.Losses != initial.Losses || got.InfrastructureRetries != initial.InfrastructureRetries || !got.Queued.Equal(initial.Queued) || got.MaintenanceResume == nil {
		t.Fatal("checkpoint stop lost work, queue position or retry accounting", got)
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
	fakeCheckpointAvailability(t, q, true)
	q.fleetQueue = runtime
	c.Advance(StopGrace + time.Second)
	// A new proof could adopt the old execution but the requested stop still
	// owes cleanup. Neither the timer, a restart, nor a different key releases it.
	m.Fleet = fleetTestProof(c, m.Session, m.Fleet.PID, false)
	m.Fleet.Adoption = &WorkerAdoptionProof{Protocol: custodianProtocol, Attempts: []Execution{runExecution(run)}}
	check(t, q, m, nil)
	fleetRefresh(t, q, c)
	h = q.fleetActiveHost()
	if h == nil || h.Phase != "draining" || len(h.StopRequests) != 1 || !q.fleetPolicyMatches(h) || q.s.FleetUpgrade.Operation != started.Operation || !reflect.DeepEqual(release, q.s.FleetUpgrade.Release) {
		t.Fatal("restart or restored takeover proof lost the active checkpoint fence", h)
	}
	if why := q.fleetAdoptionReason(h); why != "" {
		t.Fatal("restored proof was not sufficient to adopt the pending execution", why)
	}
	ack := result(run, false)
	ack.ReleaseOnly = true
	for _, wrong := range []Result{
		{Execution: Execution{ID: run.ID, Attempt: run.Attempt + 1}, Machine: run.Machine, Session: run.Session, ReleaseOnly: true},
		{Execution: runExecution(run), Machine: run.Machine, Session: "other-session", ReleaseOnly: true},
	} {
		if err := q.Complete(wrong); err != nil {
			t.Fatal(err)
		}
		if i, err := q.fleetInstruction(m.HostID, m.ID, m.Session); err != nil || i.Operation != "" {
			t.Fatal("wrong release or elapsed grace authorized replacement", i, err)
		}
	}
	if err := q.Complete(ack); err != nil {
		t.Fatal(err)
	}
	if i := fleetInstructionFor(t, q); i.Operation != started.Operation || !reflect.DeepEqual(release, i.Release) {
		t.Fatal("exact release did not continue with the same signed operation", i)
	}
	if got := fleetActivate(t, q, c); got != m.HostID+"/"+m.ID {
		t.Fatal("wrong worker updated", got)
	}
	fleetTick(t, q)
	if got := job(t, q, run.ID); got.Attempt != run.Attempt+1 || got.State != "running" || q.s.FleetUpgrade.State != "complete" || q.maintenanceBlocked(m.HostID) {
		t.Fatal("upgraded worker did not resume the same job ahead of later work", got.State, got.Attempt, q.fleetUpgradeStatus())
	}
	resumed := job(t, q, run.ID)
	if !filepath.IsAbs(resumed.Checkpoint) {
		resumed.Checkpoint = filepath.Join(root, resumed.Checkpoint)
	}
	prepared, err := prepareCheckpoint(*resumed)
	if err != nil {
		t.Fatal(err)
	}
	if generation, err := checkpointProgress(prepared); err != nil || generation != 9 {
		t.Fatal("resumed attempt did not restore checkpoint progress", generation, err)
	}
}

func TestFleetUpgradeCheckpointLeavesProtectedWorkAndFencesMaintenanceEdits(t *testing.T) {
	q, c, _ := fleetFixture(t, "queue")
	m := m3Machine()
	m.Fleet = fleetTestProof(c, m.Session, 200, false)
	machineCheck(t, q, m)
	var running []*Job
	for _, mode := range []struct {
		priority  string
		resumable bool
	}{{"production", true}, {"experiment", false}, {"experiment", true}} {
		s := cpuSpec(1, 1)
		s.Priority, s.Resumable = mode.priority, mode.resumable
		if mode.priority == "production" {
			s.StartWindow = "10m"
		}
		j := submit(t, q, s)
		run := assignedJob(machineCheck(t, q, m, running...))
		if run == nil || run.ID != j.ID {
			t.Fatal("missing concurrently running attempt", mode, run)
		}
		if err := q.Started(result(run, true)); err != nil {
			t.Fatal(err)
		}
		running = append(running, run)
	}
	prod, nonResumable, target := running[0], running[1], running[2]
	start, err := q.StartFleetUpgrade(FleetUpgradeRequest{Host: m.HostID})
	if err != nil {
		t.Fatal(err)
	}
	fleetTick(t, q)
	requestFleetCheckpoint(t, q, start.Operation, m.HostID, http.StatusOK)
	h := q.fleetActiveHost()
	if len(h.StopRequests) != 1 || h.StopRequests[0].Obligation.Result.ID != target.ID {
		t.Fatal("checkpoint was not scoped to the eligible attempt", h.StopRequests)
	}
	reply := machineCheck(t, q, m, running...)
	stops := 0
	for _, d := range reply.Attempts {
		if !d.Stop {
			continue
		}
		stops++
		if d.ID != target.ID || d.Attempt != target.Attempt || d.Session != target.Session || d.UserCancel || d.Kill {
			t.Fatal("wrong stop directive", d)
		}
	}
	if stops != 1 {
		t.Fatal("missing keyed stop", reply.Attempts)
	}
	finishInterrupted(t, q, target)
	if h.Phase != "draining" {
		t.Fatal("upgrade did not wait for the remaining work", h)
	}
	for _, run := range []*Job{prod, nonResumable} {
		if j := job(t, q, run.ID); j.State != "running" || j.StopAt != nil || j.Attempt != run.Attempt || j.Session != run.Session || j.Losses != 0 || j.InfrastructureRetries != 0 {
			t.Fatal("checkpoint interrupted protected work", j)
		}
	}
	finish(t, q, nonResumable, true)
	if h.Phase != "draining" {
		t.Fatal("upgrade did not wait for production", h)
	}
	// A real policy replacement, even at the unchanged fake-clock timestamp,
	// is still an ownership change and must stop the original operation.
	operator, err := q.ChangeHostMaintenance(m.HostID, HostMaintenanceRequest{Action: "drain", Reason: "operator maintenance"})
	if err != nil {
		t.Fatal(err)
	}
	if q.s.FleetUpgrade.State != "stopped" || h.Failure != "maintenance_changed" || operator.Policy.DrainOwner != "" || operator.Policy.Reason != "operator maintenance" {
		t.Fatal("unrelated maintenance did not fence the rollout", h, operator.Policy)
	}
	requestFleetCheckpoint(t, q, start.Operation, m.HostID, http.StatusConflict)
	finish(t, q, prod, true)
	for _, run := range []*Job{prod, nonResumable} {
		if got := job(t, q, run.ID); got.State != "succeeded" || len(got.AttemptHistory) != 1 || got.AttemptHistory[0].OperatorStop {
			t.Fatal("protected run did not finish naturally", got.State, got.AttemptHistory)
		}
	}
}

func TestFleetUpgradeCheckpointRefusesOutsideOwnedNaturalDrain(t *testing.T) {
	for _, tc := range []struct {
		mode string
		code string
	}{
		{"operator-owned", "fleet_maintenance_changed"},
		{"takeover", "fleet_checkpoint_not_active"},
		{"checkpoint-unavailable", "fleet_checkpoint_no_eligible_attempts"},
	} {
		t.Run(tc.mode, func(t *testing.T) {
			q, _, workers := fleetFixture(t, "queue", "worker")
			m := workers[0]
			s := spec("experiment")
			s.Resumable = true
			run := fleetRun(t, q, m, s)
			switch tc.mode {
			case "operator-owned":
				if _, err := q.ChangeHostMaintenance(m.HostID, HostMaintenanceRequest{Action: "drain"}); err != nil {
					t.Fatal(err)
				}
			case "takeover":
				m.Fleet.Adoption = &WorkerAdoptionProof{Protocol: custodianProtocol, Attempts: []Execution{runExecution(run)}}
				check(t, q, m, run)
			case "checkpoint-unavailable":
				fakeCheckpointAvailability(t, q, false)
			}
			start, err := q.StartFleetUpgrade(FleetUpgradeRequest{Host: m.HostID})
			if err != nil {
				t.Fatal(err)
			}
			fleetTick(t, q)
			w := requestFleetCheckpoint(t, q, start.Operation, m.HostID, http.StatusConflict)
			var refusal HTTPError
			if err := json.Unmarshal(w.Body.Bytes(), &refusal); err != nil || refusal.Code != tc.code {
				t.Fatal("unexpected checkpoint refusal", w.Body.String(), err)
			}
			if got := job(t, q, run.ID); got.State != "running" || got.StopAt != nil || len(q.fleetActiveHost().StopRequests) != 0 {
				t.Fatal("refused checkpoint changed the attempt", got.State, got.StopAt)
			}
		})
	}
}
