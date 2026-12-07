package myce

import (
	"context"
	"errors"
	"fmt"
	"sync"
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
			demand := &Job{ID: "demand", Spec: urgent}
			q.moveAttempt(j, moveOrder{cause: priorityPreemptionCause, why: priorityPreemptionCause, stop: q.preemption(demand, j.ID), demand: &demand.Spec})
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
		{cause: causeLeave, grace: save, end: "queued", trigger: func(t *testing.T, q *Queue, _ *fakeClock, m Machine, _ *Job) {
			if err := q.Leave(m.ID, true); err != nil {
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
			// The old attempt's late success never counts once the next
			// attempt runs. A cancelled job takes it only as a release receipt.
			if tc.end == "queued" {
				target := machine("two", "fake")
				switch tc.cause {
				case priorityPreemptionCause, memoryPressureCause, causeUpgrade, causeInterrupted:
					// The synthetic stop leaves this route eligible after release.
					target = m
				}
				if next := check(t, q, target, nil).Job; next == nil || next.ID != run.ID || next.Attempt == run.Attempt {
					t.Fatalf("no next attempt: %+v", next)
				}
			}
			want := job(t, q, run.ID)
			if err := q.Complete(result(run, true)); !errors.Is(err, ErrStale) && (tc.end != "cancelled" || err != nil) {
				t.Fatal("old attempt's result", err)
			}
			if late := job(t, q, run.ID); late.State != want.State || late.Attempt != want.Attempt || len(late.AttemptHistory) != len(want.AttemptHistory) || late.OutputRefs != nil {
				t.Fatalf("stale success committed: %s attempt %d, %d endings", late.State, late.Attempt, len(late.AttemptHistory))
			}
		})
	}
}

func TestCancelOverridesPlannedMove(t *testing.T) {
	q, clock := fixture(t)
	m := machine("one", "fake")
	run := startedProduction(t, q, m, spec("production"))
	if _, err := q.ChangeHostMaintenance(m.ID, HostMaintenanceRequest{Action: "disable", Stop: true}); err != nil {
		t.Fatal(err)
	}
	planned := job(t, q, run.ID)
	if planned.State != "stopping" || attemptMove(planned) != moveMaintenance {
		t.Fatalf("maintenance did not request a move: state=%s move=%q", planned.State, attemptMove(planned))
	}
	if err := q.Cancel(run.ID); err != nil {
		t.Fatal(err)
	}
	cancelledJob := job(t, q, run.ID)
	copy := cancelledJob.Copies[len(cancelledJob.Copies)-1]
	if copy.StopCause != causeCancel || copy.MoveReason != "" {
		t.Fatalf("cancel did not supersede planned move: cause=%q move=%q", copy.StopCause, copy.MoveReason)
	}

	clock.Advance(cancelledJob.StopAt.Sub(clock.Now()))
	directive := q.stoppingAttemptDirective(cancelledJob)
	if !directive.Stop || !directive.Kill || !directive.UserCancel || directive.MoveReason != "" || attemptResultMoves(directive, &Result{Error: ownerCheckpointStop, Interrupted: true, PoliteStop: true}) {
		t.Fatalf("cancelled attempt still looked movable: %+v", directive)
	}
}

func startedProduction(t *testing.T, q *Queue, m Machine, s Spec) *Job {
	t.Helper()
	submit(t, q, s)
	run := check(t, q, m, nil).Job
	if run == nil {
		t.Fatal("no assignment")
	}
	if err := q.Started(result(run, false)); err != nil {
		t.Fatal(err)
	}
	return run
}

func TestReleasedSaveKeepsPublicationAcrossCheckins(t *testing.T) {
	for _, m := range []Machine{machine("single-device", "fake"), m3Machine()} {
		t.Run(m.ID, func(t *testing.T) {
			q, clock := fixture(t)
			m.MaxJobs = 1
			m.Capabilities = append(m.Capabilities, localFilesProtocol, saveAndExitCapability)
			s := spec("experiment")
			s.Advanced = &Advanced{Resumable: true, CheckpointPolicy: "local_files"}
			run := startedProduction(t, q, m, s)
			submit(t, q, spec("experiment"))
			clock.Advance(time.Second)
			demand := submit(t, q, spec("experiment"))
			// Drive a scarce-host move so the younger of two equal-rank jobs
			// can claim the slot while the stopped attempt publishes its save.
			if err := q.update(func() error {
				stop := q.preemption(demand, run.ID)
				stop.Cause = scarceHostYieldCause
				if !q.moveAttempt(q.touchJob(run.ID), moveOrder{cause: scarceHostYieldCause, stop: stop, demand: &demand.Spec, why: "yielding"}) {
					return errors.New("save-and-exit was not requested")
				}
				return nil
			}); err != nil {
				t.Fatal(err)
			}
			if next := assignedJob(machineCheck(t, q, m, run)); next != nil {
				t.Fatalf("admitted %s before release", next.ID)
			}
			release := result(run, false)
			release.ReleaseOnly, release.Interrupted = true, true
			if err := q.Complete(release); err != nil {
				t.Fatal(err)
			}
			clock.Advance(time.Second)
			reply, err := q.Checkin(Checkin{Machine: m, period: time.Second, AttemptProtocol: keyedAttemptProtocol,
				Attempts: []AttemptReport{{Execution: runExecution(run), Session: run.Session}}})
			if err != nil {
				t.Fatal(err)
			}
			if next := assignedJob(reply); next == nil || next.ID != demand.ID {
				t.Errorf("released capacity did not go to the job that requested it: offer=%v", next)
			}
			machineCheck(t, q, m) // A snapshot without the publisher proves nothing about its files.
			if pending := job(t, q, run.ID); pending.State != "stopping" || !pending.ReleaseConfirmed {
				t.Fatalf("omission changed file custody: state=%s released=%t", pending.State, pending.ReleaseConfirmed)
			}
		})
	}
}

func TestPriorityReleaseKeepsQueueOrder(t *testing.T) {
	q, clock := fixture(t)
	m := machine("single-device", "fake")
	m.MaxJobs = 1
	run := startedProduction(t, q, m, spec("experiment"))
	demand := submit(t, q, spec("production"))
	clock.Advance(time.Second)
	front := submit(t, q, spec("production"))
	if err := q.update(func() error {
		if stop := priorityStop(testJob(q, run.ID)); stop == nil || stop.Cause != priorityPreemptionCause || stop.Demand != demand.ID {
			return errors.New("the first production job did not request the priority stop")
		}
		q.s.Front++
		q.touchJob(front.ID).Front = q.s.Front
		return nil
	}); err != nil {
		t.Fatal(err)
	}
	release := result(run, false)
	release.ReleaseOnly, release.Interrupted = true, true
	if err := q.Complete(release); err != nil {
		t.Fatal(err)
	}
	if next := assignedJob(machineCheck(t, q, m)); next == nil || next.ID != front.ID {
		t.Fatalf("released capacity did not go to the production job at the front: offer=%v", next)
	}
}

func TestMovePathLeaveAcceptsIndependentSuccess(t *testing.T) {
	for _, mode := range []string{"plain", "stored", "leave-during-verification", "release-before-publication", "local-files-exit-before-signal"} {
		t.Run(mode, func(t *testing.T) {
			q, clock := fixture(t)
			m := machine("one", "fake")
			s := spec("production")
			if mode == "local-files-exit-before-signal" {
				m.Capabilities = append(m.Capabilities, localFilesProtocol, saveAndExitCapability)
				s.Advanced = &Advanced{Resumable: true, CheckpointPolicy: "local_files"}
			}
			var refs FileManifest
			if mode != "plain" {
				if err := q.ConfigureFileStore(t.TempDir(), 1<<20, true); err != nil {
					t.Fatal(err)
				}
				client := deliveryClient(t, q)
				_, input := retentionUpload(t, client, "source input")
				_, output := retentionUpload(t, client, "complete output")
				s.Files = FileManifest{"source": input}
				s.Outputs = map[string]string{"answer.txt": "results"}
				refs = FileManifest{"answer.txt": output}
			}
			run := startedProduction(t, q, m, s)
			if run.storedFileResults() != (refs != nil) {
				t.Fatal("fixture did not select the expected output transport")
			}
			r := result(run, true)
			r.OutputRefs = refs
			if mode == "local-files-exit-before-signal" {
				exited, signalled := clock.Now(), clock.Now().Add(time.Second)
				r.StopTimeline = &AttemptStopTimeline{ExitedAt: &exited, SignalSentAt: &signalled}
			}
			leave := func(ctx context.Context) {
				t.Helper()
				if err := q.Leave(m.ID, true, ctx); err != nil {
					t.Fatal(err)
				}
				if got := job(t, q, run.ID); got.State != "stopping" {
					t.Fatalf("leave did not request a stop: %s", got.State)
				}
			}
			if mode == "leave-during-verification" {
				verifying, resume := make(chan struct{}), make(chan struct{})
				resumeVerification := sync.OnceFunc(func() { close(resume) })
				q.files.SyncDir = func(string) error {
					close(verifying)
					<-resume
					return nil
				}
				ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
				defer cancel()
				done := make(chan struct{})
				var completionErr error
				go func() {
					defer close(done)
					completionErr = q.CompleteContext(ctx, r)
				}()
				defer func() {
					resumeVerification()
					<-done
				}()
				select {
				case <-verifying:
				case <-ctx.Done():
					t.Fatal("completion did not reach output verification")
				}
				leave(ctx)
				resumeVerification()
				<-done
				if completionErr != nil {
					t.Error("verified completion was refused:", completionErr)
				}
			} else {
				leave(t.Context())
				if mode == "stored" {
					_, absent := policyInput(t, "output never uploaded")
					bad := r
					bad.OutputRefs = FileManifest{"answer.txt": absent}
					if err := q.Complete(bad); err == nil {
						t.Fatal("completion accepted an unavailable output during leave")
					}
				}
				if mode == "release-before-publication" {
					release := r
					release.ReleaseOnly, release.OutputRefs = true, nil
					if err := q.Complete(release); err != nil {
						t.Fatal(err)
					}
					if got := job(t, q, run.ID); got.State != "stopping" || !got.ReleaseConfirmed {
						t.Errorf("early release discarded pending success: state=%s released=%t", got.State, got.ReleaseConfirmed)
					}
				}
				if err := q.Complete(r); err != nil {
					t.Error("completion was refused:", err)
				}
			}
			got := job(t, q, run.ID)
			if got.State != "succeeded" || got.Reason != "" || got.InfrastructureRetries != 0 || got.Losses != 0 || got.Attempt != run.Attempt || !got.ReleaseConfirmed {
				t.Fatalf("leave discarded success: state=%s reason=%q retries=%d losses=%d attempt=%d released=%t", got.State, got.Reason, got.InfrastructureRetries, got.Losses, got.Attempt, got.ReleaseConfirmed)
			}
			if refs != nil && got.OutputRefs["answer.txt"] != refs["answer.txt"] {
				t.Fatal("accepted result is missing its verified output")
			}
		})
	}
}

// The previous queue recorded a leave only as what it told the worker. Its
// in-flight leave is still free once this queue takes over.
func TestMovePathPreviousQueueLeaveIsFree(t *testing.T) {
	q, _ := fixture(t)
	run := startedProduction(t, q, machine("one", "fake"), spec("production"))
	if err := q.update(func() error {
		j := q.touchJob(run.ID)
		currentAttemptCopy(j).MoveReason = moveLeave
		at := q.clock.Now().Add(time.Minute)
		j.State, j.Reason, j.StopAt = "stopping", "machine leaving", &at
		return nil
	}); err != nil {
		t.Fatal(err)
	}
	finishInterrupted(t, q, run)
	if got := job(t, q, run.ID); got.State != "queued" || got.InfrastructureRetries != 0 {
		t.Fatalf("previous-queue leave spent a retry: %s retries=%d", got.State, got.InfrastructureRetries)
	}
}

// Repeated departures preserve the original job and leave its retry budget intact.
func TestMovePathRepeatedLeaveIsFree(t *testing.T) {
	for _, mode := range []struct {
		name string
		now  bool
	}{{"cooperative", false}, {"forced", true}} {
		t.Run(mode.name, func(t *testing.T) {
			q, _ := fixture(t)
			s := spec("production")
			s.Resumable = !mode.now
			s.SubmissionKey = "leave-replay"
			submitted := submit(t, q, s)
			var old *Job
			for attempt := 1; attempt <= 4; attempt++ {
				m := machine(fmt.Sprintf("worker-%d", attempt), "fake")
				run := check(t, q, m, nil).Job
				if run == nil || run.ID != submitted.ID || run.Attempt != attempt {
					t.Fatalf("attempt %d assignment: %+v", attempt, run)
				}
				if err := q.Started(result(run, false)); err != nil {
					t.Fatal(err)
				}
				if old != nil {
					if err := q.Complete(result(old, true)); !errors.Is(err, ErrStale) {
						t.Fatalf("stale attempt %d result: %v", old.Attempt, err)
					}
				}
				if err := q.Leave(m.ID, mode.now); err != nil {
					t.Fatal(err)
				}
				finishInterrupted(t, q, run)
				got := job(t, q, submitted.ID)
				if got.State != "queued" || got.InfrastructureRetries != 0 || got.Losses != 0 ||
					got.Spec.SubmissionKey != s.SubmissionKey {
					t.Fatalf("leave %d changed the job outcome: state=%s reason=%q retries=%d losses=%d key=%q",
						attempt, got.State, got.Reason, got.InfrastructureRetries, got.Losses, got.Spec.SubmissionKey)
				}
				old = run
			}
		})
	}
}

// A worker that comes back from a loss keeps its attempt. Its later wall-time
// stop is a terminal cause, not the stale loss, so the release fails the job.
func TestMovePathWallTimeAfterRecoveredLoss(t *testing.T) {
	q, clock := fixture(t)
	m := machine("one", "fake")
	s := spec("experiment")
	s.WallTime = "1h"
	submit(t, q, s)
	run := check(t, q, m, nil).Job
	if err := q.Started(result(run, false)); err != nil {
		t.Fatal(err)
	}
	clock.Advance(LossAfter)
	check(t, q, observer(), nil)
	check(t, q, m, run)
	if got := job(t, q, run.ID); got.State != "running" || got.Attempt != run.Attempt {
		t.Fatalf("worker did not recover its attempt: %s attempt %d", got.State, got.Attempt)
	}
	if err := q.Started(result(run, false)); err != nil {
		t.Fatal(err)
	}
	clock.Advance(time.Hour)
	if err := q.Tick(); err != nil {
		t.Fatal(err)
	}
	r := result(run, false)
	r.ReleaseOnly = true
	if err := q.Complete(r); err != nil {
		t.Fatal(err)
	}
	if got := job(t, q, run.ID); got.State != "failed" {
		t.Fatalf("wall-time stop after a recovered loss ended %s: %s", got.State, got.Reason)
	}
}

// A cancelled XPU attempt keeps its stop deadline: a later leave or preemption
// cannot bring a kill forward into a running kernel.
func TestMovePathKeepsCancelledXPUDeadline(t *testing.T) {
	q, _ := fixture(t)
	preemptionPolicy(t, q)
	m := machine("one", "xpu")
	run := startedProduction(t, q, m, spec("production"))
	recordSaveTimeForTest(t, q, run, 1)
	if err := q.Cancel(run.ID); err != nil {
		t.Fatal(err)
	}
	deadline := *job(t, q, run.ID).StopAt
	if err := q.Leave(m.ID, true); err != nil {
		t.Fatal(err)
	}
	urgent := spec("experiment")
	urgent.Project = "urgent"
	if err := q.update(func() error {
		demand := &Job{ID: "demand", Spec: urgent}
		q.moveAttempt(q.touchJob(run.ID), moveOrder{cause: priorityPreemptionCause, why: priorityPreemptionCause, stop: q.preemption(demand, run.ID), demand: &demand.Spec})
		return nil
	}); err != nil {
		t.Fatal(err)
	}
	if got := job(t, q, run.ID); got.StopAt == nil || !got.StopAt.Equal(deadline) {
		t.Fatalf("XPU cancel deadline moved from %s to %v", deadline, got.StopAt)
	}
}

// The worker's cancel branch is not a stop group, so it carries its own XPU
// floor: a short or killing directive still waits the full stop grace.
func TestWorkerCancelKeepsXPUStopGrace(t *testing.T) {
	now := time.Date(2026, 10, 8, 12, 0, 0, 0, time.UTC)
	var deadlines []time.Time
	p := &process{xpu: true, job: Job{ID: "xpu", Spec: spec("experiment")}, saveStopIntent: func(at *time.Time, _ bool) error {
		deadlines = append(deadlines, *at)
		return nil
	}}
	p.deliver(now, workerStop{grace: time.Second, userCancel: true})
	p.deliver(now.Add(time.Second), workerStop{kill: true})
	if len(deadlines) != 2 || !deadlines[0].Equal(now.Add(StopGrace)) || !deadlines[1].Equal(now.Add(StopGrace)) {
		t.Fatalf("XPU cancel deadlines %v, want both at %s", deadlines, now.Add(StopGrace))
	}
}
