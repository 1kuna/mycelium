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

// Every cause goes through the one move path on a fake clock: a live process
// gets its row's grace and wire reason, then the exact release requeues,
// fails or cancels it with the row's retry accounting, and the old attempt's
// result is stale. Gone executions settle at once.
func TestMovePathCauses(t *testing.T) {
	const save = 10 * time.Second
	urgent := spec("experiment")
	urgent.Project = "urgent"
	inUpdate := func(fn func(q *Queue, j *Job, m Machine)) func(*testing.T, *Queue, *fakeClock, Machine, *Job) {
		return func(t *testing.T, q *Queue, _ *fakeClock, m Machine, j *Job) {
			t.Helper()
			if err := q.update(func() error { fn(q, q.touchJob(j.ID), m); return nil }); err != nil {
				t.Fatal(err)
			}
		}
	}
	for _, tc := range []struct {
		cause   string
		trigger func(*testing.T, *Queue, *fakeClock, Machine, *Job)
		grace   time.Duration // a live process's grace; 0 means the cause settles at once
		end     string
		retries int
		losses  int
		project string
		running bool // the cause must leave the attempt alone
	}{
		{cause: priorityPreemptionCause, grace: save, end: "queued", trigger: inUpdate(func(q *Queue, j *Job, _ Machine) {
			q.stopBatchFor(j, &Job{ID: "demand", Spec: urgent})
		})},
		{cause: "lower tier", project: "urgent", running: true, trigger: inUpdate(func(q *Queue, j *Job, _ Machine) {
			lower := spec("experiment")
			q.moveAttempt(j, moveOrder{cause: priorityPreemptionCause, why: "lower", stop: q.preemption(&Job{ID: "lower", Spec: lower}, j.ID), demand: &lower})
		})},
		{cause: memoryPressureCause, grace: save, end: "queued", trigger: inUpdate(func(q *Queue, j *Job, _ Machine) {
			q.moveAttempt(j, moveOrder{cause: memoryPressureCause, why: memoryPressureCause, asker: "memory pool",
				stop: &PriorityPreemption{Cause: memoryPressureCause, Demand: "host/one", Victim: j.ID, MemoryPool: &MemoryPoolStop{Trigger: "host_pressure"}}})
		})},
		{cause: sharedHostPressureCause, grace: save, end: "queued", trigger: inUpdate(func(q *Queue, j *Job, _ Machine) {
			q.moveAttempt(j, moveOrder{cause: sharedHostPressureCause, why: "shared host memory pressure", asker: "owner",
				stop: &PriorityPreemption{Cause: sharedHostPressureCause, Demand: "owner/one", Victim: j.ID}})
		})},
		{cause: maintenanceStopCause, grace: save, end: "queued", trigger: func(t *testing.T, q *Queue, _ *fakeClock, m Machine, _ *Job) {
			if _, err := q.ChangeHostMaintenance(hostID(&m), HostMaintenanceRequest{Action: "disable", Stop: true}); err != nil {
				t.Fatal(err)
			}
		}},
		{cause: causeLeave, grace: save, end: "queued", retries: 1, trigger: func(t *testing.T, q *Queue, _ *fakeClock, m Machine, _ *Job) {
			if err := q.Leave(m.ID, false); err != nil {
				t.Fatal(err)
			}
		}},
		{cause: causeUpgrade, grace: save, end: "queued", trigger: inUpdate(func(q *Queue, j *Job, _ Machine) {
			deadline := q.clock.Now().Add(StopGrace)
			q.maintainHostObligationFor(HostObligation{Result: resultIdentity(j)}, &deadline, causeUpgrade)
		})},
		{cause: causeCancel, grace: StopGrace, end: "cancelled", trigger: func(t *testing.T, q *Queue, _ *fakeClock, _ Machine, j *Job) {
			if err := q.Cancel(j.ID); err != nil {
				t.Fatal(err)
			}
		}},
		{cause: wallTimeLimit, grace: StopGrace, end: "failed", trigger: func(t *testing.T, q *Queue, c *fakeClock, _ Machine, _ *Job) {
			c.Advance(time.Minute)
			if err := q.Tick(); err != nil {
				t.Fatal(err)
			}
		}},
		{cause: causeDeviceFault, end: "queued", retries: 1, losses: 1, trigger: inUpdate(func(q *Queue, j *Job, m Machine) {
			j.AllocatedDevices = []string{"gpu0"}
			m.Devices = []MachineDevice{{ID: "gpu0", Platform: "cuda", Identity: "uuid-0", Reason: "device_fault_nvidia_xid"}}
			q.quarantineDeviceAttempts(&m)
		})},
		{cause: startupDeviceOOM, end: "queued", trigger: func(t *testing.T, q *Queue, _ *fakeClock, _ Machine, j *Job) {
			r := result(j, false)
			code := 1
			r.Interrupted = true
			r.ExecutionCause = &RuntimeCause{Operation: "command", Class: startupDeviceOOM, Predicate: cudaStartupOOM, ExitCode: &code}
			if err := q.Complete(r); err != nil {
				t.Fatal(err)
			}
		}},
		{cause: causeWorkerLoss, end: "queued", retries: 1, losses: 1, trigger: func(t *testing.T, q *Queue, c *fakeClock, _ Machine, _ *Job) {
			c.Advance(time.Hour) // preemptionPolicy's loss timeout
			check(t, q, observer(), nil)
		}},
		{cause: causeRestart, end: "queued", retries: 1, losses: 1, trigger: func(t *testing.T, q *Queue, _ *fakeClock, m Machine, _ *Job) {
			old := m.Session
			m.Session = "replacement"
			if _, err := q.Checkin(Checkin{Machine: m, Fresh: true, PreviousSession: old}); err != nil {
				t.Fatal(err)
			}
		}},
		{cause: causeInterrupted, end: "queued", retries: 1, losses: 1, trigger: func(t *testing.T, q *Queue, _ *fakeClock, _ Machine, j *Job) {
			finishInterrupted(t, q, j)
		}},
		{cause: causeSleep, end: "queued", trigger: func(t *testing.T, q *Queue, _ *fakeClock, m Machine, _ *Job) {
			if err := q.workerSleeping(t.Context(), workerSleepNotice{Machine: m.ID, Session: m.Session, Epoch: workerPowerEpoch{1, 1}}); err != nil {
				t.Fatal(err)
			}
		}},
	} {
		t.Run(tc.cause, func(t *testing.T) {
			q, clock := fixture(t)
			preemptionPolicy(t, q)
			m := machine("one", "fake")
			s := spec("production")
			if tc.project != "" {
				s.Project = tc.project
			}
			s.WallTime = "1m"
			if tc.cause != wallTimeLimit {
				s.WallTime = ""
			}
			submit(t, q, s)
			run := check(t, q, m, nil).Job
			if err := q.Started(result(run, false)); err != nil {
				t.Fatal(err)
			}
			recordSaveTimeForTest(t, q, run, save.Seconds())
			tc.trigger(t, q, clock, m, run)
			got := job(t, q, run.ID)
			if tc.running {
				if got.State != "running" || got.PreemptionCount != 0 {
					t.Fatalf("lower-tier demand stopped production: %s", got.State)
				}
				return
			}
			c := got.Copies[len(got.Copies)-1]
			if c.StopCause != tc.cause || c.MoveReason != moveCauses[tc.cause].move || c.Recoverable {
				t.Fatalf("copy record: cause=%q move=%q recoverable=%t", c.StopCause, c.MoveReason, c.Recoverable)
			}
			if tc.grace > 0 {
				if got.State != "stopping" || got.StopAt == nil || got.StopAt.Sub(clock.Now()) != tc.grace {
					t.Fatalf("state=%s stop=%v, want stopping with grace %s", got.State, got.StopAt, tc.grace)
				}
				// A move's grace authorizes a kill, never a requeue ahead of the
				// release. A plain stop ends at its deadline; custody stays retained.
				clock.Advance(tc.grace)
				check(t, q, m, run)
				if c.MoveReason != "" {
					if got := job(t, q, run.ID); got.State != "stopping" {
						t.Fatalf("elapsed grace released custody: %s", got.State)
					}
					finishInterrupted(t, q, run)
				}
				got = job(t, q, run.ID)
			}
			if got.State != tc.end || got.InfrastructureRetries != tc.retries || got.Losses != tc.losses {
				t.Fatalf("state=%s reason=%q retries=%d losses=%d", got.State, got.Reason, got.InfrastructureRetries, got.Losses)
			}
			// The old attempt's late result never counts: it is stale, or only a
			// release receipt for a cancelled job.
			if err := q.Complete(result(run, true)); !errors.Is(err, ErrStale) && (tc.end != "cancelled" || err != nil) {
				t.Fatal("old attempt's result", err)
			}
			if late := job(t, q, run.ID); late.State != tc.end || late.Attempt != got.Attempt {
				t.Fatalf("late result changed the job: %s attempt %d", late.State, late.Attempt)
			}
		})
	}
}
