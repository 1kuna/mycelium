package myce

import (
	"slices"
	"testing"
	"time"
)

func attemptDirective(r Reply, j *Job) *AttemptDirective {
	for i := range r.Attempts {
		if a := &r.Attempts[i]; a.ID == j.ID && a.Attempt == j.Attempt {
			return a
		}
	}
	return nil
}

const gib = float64(1 << 30)

func generation(n int64, bytes float64) FileCheckpoint {
	return FileCheckpoint{Generation: n, Files: FileManifest{generationMarker: {SHA256: "accepted", SizeBytes: int64(bytes)}}}
}

// saveStopFixture runs one local-files experiment and asks it to save for a
// waiting production job. edit adjusts the running attempt before the stop.
func saveStopFixture(t *testing.T, edit func(q *Queue, live *Job)) (*Queue, *fakeClock, Machine, *Job, *Job) {
	t.Helper()
	q, clock := fixture(t)
	m := machine("one", "fake")
	m.Capabilities = append(m.Capabilities, localFilesProtocol, saveAndExitCapability)
	s := spec("experiment")
	s.Advanced = &Advanced{Resumable: true, CheckpointPolicy: "local_files"}
	submit(t, q, s)
	run := check(t, q, m, nil).Job
	if run == nil {
		t.Fatal("no assignment")
	}
	if err := q.Started(result(run, false)); err != nil {
		t.Fatal(err)
	}
	q.mu.Lock()
	live := q.s.Jobs[run.ID]
	live.FileCheckpoints = map[int]FileCheckpoint{run.Attempt: generation(3, 1<<20)}
	if edit != nil {
		edit(q, live)
	}
	q.mu.Unlock()
	demand := submit(t, q, spec("production"))
	return q, clock, m, run, demand
}

func requireSaving(t *testing.T, d *AttemptDirective, remaining time.Duration) {
	t.Helper()
	if d == nil || !d.Stop || !d.SaveAndExit || d.Kill || d.SaveDeadline == nil ||
		time.Duration(d.GraceSeconds*float64(time.Second)) != remaining {
		t.Fatalf("want a save with %s left on the queue deadline, got %+v", remaining, d)
	}
}

// saveWorker models a current worker's check-ins for one stopping attempt:
// it holds the first save deadline it receives and echoes it back.
type saveWorker struct {
	q    *Queue
	m    Machine
	run  *Job
	held *time.Time
}

func (w *saveWorker) check(t *testing.T) *AttemptDirective {
	t.Helper()
	gb := deviceShareGB(w.run)
	c := Checkin{Machine: w.m, period: time.Second, AttemptProtocol: keyedAttemptProtocol}
	c.Machine.Devices = slices.Clone(w.m.Devices)
	c.Attempts = []AttemptReport{{Execution: Execution{ID: w.run.ID, Attempt: w.run.Attempt}, Session: w.run.Session,
		Started: true, CurrentHostMemory: &CurrentHostMemory{DeviceGB: &gb}, SaveDeadline: w.held}}
	r, err := w.q.Checkin(c)
	if err != nil {
		t.Fatal(err)
	}
	d := attemptDirective(r, w.run)
	if d != nil && d.SaveDeadline != nil && w.held == nil {
		held := *d.SaveDeadline
		w.held = &held
	}
	return d
}

func requireKill(t *testing.T, d *AttemptDirective, abandon bool) {
	t.Helper()
	if d == nil || !d.Stop || d.SaveAndExit || !d.Kill || d.AbandonFinalSave != abandon {
		t.Fatalf("want a kill (abandon final save %t), got %+v", abandon, d)
	}
}

// requeuedFromLastSave checks a stopped attempt kept its accepted generation,
// spent no retry and let the waiting job start.
func requeuedFromLastSave(t *testing.T, q *Queue, m Machine, run, demand *Job) {
	t.Helper()
	got := job(t, q, run.ID)
	if got.State != "queued" || got.InfrastructureRetries != 0 || got.Losses != 0 ||
		got.FileCheckpoints[run.Attempt].Generation != 3 {
		t.Fatalf("stopped save lost its accepted generation or was charged: state=%s retries=%d losses=%d saves=%+v",
			got.State, got.InfrastructureRetries, got.Losses, got.FileCheckpoints)
	}
	if next := check(t, q, m, nil).Job; next == nil || next.ID != demand.ID {
		t.Fatal("waiting job did not start after the stop", next)
	}
}

// #2653: a local-files payload that ignores save-and-exit is killed once the
// queue's fixed save deadline passes. Before the deadline, and for a payload
// that exits in time, the outcome is main's. Without measurements the window
// is StopGrace plus one control turn; a measured save adds its write and the
// previous generation's acknowledgement (a transfer of the same bytes). A save
// measurement arriving mid-stop never moves the fixed deadline.
func TestSaveAndExitDeadline(t *testing.T) {
	for _, mode := range []string{"ignores-save", "saves-in-time", "measured-save"} {
		t.Run(mode, func(t *testing.T) {
			window := StopGrace + workerEventPollWindow
			q, clock, m, run, demand := saveStopFixture(t, func(_ *Queue, live *Job) {
				if mode == "measured-save" {
					currentAttemptCopy(live).CheckpointSaveSeconds = 300
				}
			})
			if mode == "measured-save" {
				window = StopGrace + 2*300*time.Second + workerEventPollWindow
			}
			w := &saveWorker{q: q, m: m, run: run}
			requireSaving(t, w.check(t), window)
			requireSaving(t, w.check(t), window) // The echo fixes it.
			if err := q.update(func() error {
				currentAttemptCopy(q.touchJob(run.ID)).CheckpointSaveSeconds = 3000
				return nil
			}); err != nil {
				t.Fatal(err)
			}
			clock.Advance(window - time.Second)
			requireSaving(t, w.check(t), time.Second)
			if mode != "saves-in-time" {
				clock.Advance(time.Second)
				requireKill(t, w.check(t), false)
				if got := job(t, q, run.ID); got.State != "stopping" || got.ReleaseConfirmed {
					t.Fatalf("escalation is a stop request, not release: %s", got.State)
				}
			}
			finishInterrupted(t, q, run)
			requeuedFromLastSave(t, q, m, run, demand)
		})
	}
}

// Review finding 2: the deadline is fixed only once the worker has the save.
// A check-in reply can be lost, so until the worker echoes it every reply
// offers a full window from now and the first signal is never KILL.
func TestSaveDeadlineFixedOnlyWhenHeld(t *testing.T) {
	q, clock, m, run, _ := saveStopFixture(t, nil)
	window := StopGrace + workerEventPollWindow
	requireSaving(t, attemptDirective(machineCheck(t, q, m, run), run), window) // Reply lost.
	clock.Advance(10 * time.Minute)
	w := &saveWorker{q: q, m: m, run: run}
	requireSaving(t, w.check(t), window)
	clock.Advance(window - time.Second)
	requireSaving(t, w.check(t), time.Second)
	clock.Advance(time.Second)
	requireKill(t, w.check(t), false)
}

// Review finding 1: the first save of a 41 GiB checkpoint, with no timing for
// this job, is sized by the slowest save rate measured on its host, not given
// the StopGrace floor.
func TestSaveDeadlineSizesLargeFirstSave(t *testing.T) {
	const size = 41 * gib
	q, clock, m, run, _ := saveStopFixture(t, func(q *Queue, live *Job) {
		live.FileCheckpoints = map[int]FileCheckpoint{live.Attempt: generation(3, size)}
		// Another job on this host saved 4 GiB in 10 s.
		q.s.Jobs["measured"] = &Job{ID: "measured", State: "succeeded",
			Copies:          []Copy{{Machine: live.Machine, Session: live.Session, Attempt: 1, CheckpointSaveSeconds: 10}},
			FileCheckpoints: map[int]FileCheckpoint{1: generation(1, 4*gib)}}
	})
	transfer := time.Duration(size / (4 * gib / 10) * float64(time.Second))
	window := StopGrace + 2*transfer + workerEventPollWindow
	if window <= 5*time.Minute {
		t.Fatalf("fixture window %s does not exceed the floor meaningfully", window)
	}
	w := &saveWorker{q: q, m: m, run: run}
	requireSaving(t, w.check(t), window)
	clock.Advance(window - time.Second)
	requireSaving(t, w.check(t), time.Second)
	clock.Advance(time.Second)
	requireKill(t, w.check(t), false)
}

// Review finding 3: after the kill, a final publication that stalls gets the
// time to transfer the generation again plus StopGrace. Then the worker is
// told to abandon it; its release requeues the job from the last accepted
// save and frees the host, and the stale attempt's late upload is refused.
func TestSaveDeadlineAbandonsStalledPublication(t *testing.T) {
	q, clock, m, run, demand := saveStopFixture(t, nil)
	window := StopGrace + workerEventPollWindow
	w := &saveWorker{q: q, m: m, run: run}
	requireSaving(t, w.check(t), window)
	clock.Advance(window)
	requireKill(t, w.check(t), false)
	clock.Advance(StopGrace - time.Second)
	requireKill(t, w.check(t), false)
	clock.Advance(time.Second)
	requireKill(t, w.check(t), true)
	if got := job(t, q, run.ID); !saveAbandoned(got, run.Attempt, run.Machine, run.Session) {
		t.Fatal("abandonment did not fence the attempt")
	}
	release := result(run, false)
	release.ReleaseOnly = true
	if err := q.Complete(release); err != nil {
		t.Fatal(err)
	}
	requeuedFromLastSave(t, q, m, run, demand)
	late := checkpointPublication{Result: Result{Execution: Execution{ID: run.ID, Attempt: run.Attempt}, Machine: run.Machine, Session: run.Session},
		Checkpoint: generation(4, 1<<20)}
	if err := q.publishCheckpoint(t.Context(), late); err == nil {
		t.Fatal("the abandoned attempt's late generation was accepted")
	}
	if got := job(t, q, run.ID); got.FileCheckpoints[run.Attempt].Generation != 3 {
		t.Fatalf("late upload replaced the last accepted save: %+v", got.FileCheckpoints)
	}
}

// Review finding 1, worker side: with the queue's save deadline the worker and
// custodian enforce that deadline, not their own shorter measurement. Without
// it (an older queue) the worker keeps its measured grace, as on main.
func TestWorkerSaveUsesQueueDeadline(t *testing.T) {
	now := time.Date(2026, 12, 2, 12, 0, 0, 0, time.UTC)
	for _, queueDeadline := range []bool{true, false} {
		var deadlines []time.Time
		s := spec("experiment")
		s.CheckpointPolicy = "local_files" // the resolved form a worker receives
		s.Needs.Platform = Platform{Required: []string{"cuda"}}
		p := &process{job: Job{ID: "saver", Spec: s, Copies: []Copy{{CheckpointSaveSeconds: 3}}},
			saveStopIntent: func(at *time.Time, _ bool) error {
				deadlines = append(deadlines, *at)
				return nil
			}}
		var deadline *time.Time
		if queueDeadline {
			at := now.Add(120 * time.Second)
			deadline = &at
		}
		p.deliver(now, workerStop{grace: 120 * time.Second, save: true, saveDeadline: deadline, reason: movePreemption})
		want := now.Add(120 * time.Second)
		if !queueDeadline {
			want = now.Add(3*time.Second + workerEventPollWindow)
		}
		if len(deadlines) == 0 || !deadlines[0].Equal(want) {
			t.Fatalf("queue deadline %t: save deadlines %v, want %s", queueDeadline, deadlines, want)
		}
	}
	var control custodianControl
	control.requestStop(now.Add(8*time.Second), false, false, true, nil, nil, moveLeave) // a local leave timer
	queue := now.Add(120 * time.Second)
	control.requestStop(now.Add(time.Second), false, false, true, &queue, nil, movePreemption)
	if !control.SaveAndExit || control.SaveDeadline == nil || !control.StopAt.Equal(queue) {
		t.Fatalf("the queue's save deadline did not replace the local timer: %+v", control)
	}
	control.requestStop(now.Add(8*time.Second), false, false, true, nil, nil, moveLeave)
	if !control.StopAt.Equal(queue) {
		t.Fatalf("a later local timer moved the queue's deadline to %s", control.StopAt)
	}
	control.requestStop(now.Add(time.Second), true, false, false, nil, nil, movePreemption)
	if control.SaveAndExit || control.SaveDeadline != nil || !control.Kill {
		t.Fatalf("a kill did not supersede the save: %+v", control)
	}
}
