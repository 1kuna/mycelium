package myce

import (
	"context"
	"fmt"
	"os"
	"path/filepath"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"syscall"
	"testing"
	"time"
)

// Worker move scenarios. One real worker per machine runs real commands
// through myce dev; the laptop is fake-1 and its peer fake-2. Each scenario
// asserts only what a consumer or the machine's owner can observe: where the
// job finished, what it resumed from, what it lost, whether the old attempt
// released, and whether anything it started is still alive.

const moveSaveEvery = 20 // counter steps between the job's own periodic saves

// moveJobScript counts, saves every moveSaveEvery steps and saves again when
// asked to stop. Each attempt records its PID, the counter it resumed from and
// the counter when it was asked to stop. A background child shares its
// session, so an orphan after the attempt ends is observable. Attempt numbers
// say nothing about moves: a launch the queue refuses before the command runs
// (stale owner evidence on a loaded host, say) still takes a number.
var moveJobScript = `
import os
import subprocess
import sys
import time
from pathlib import Path
from mycelium import Checkpoint, StopSignal

root = Path(sys.argv[1])
target = int(sys.argv[2])
attempt = os.environ["MYCE_ATTEMPT"]
assert "MYCE_TOKEN" not in os.environ
checkpoint = Checkpoint()
saved = checkpoint.load_files()
n = int((saved / "n").read_text()) if saved is not None else 0
if saved is not None:
    target = n + 5  # a moved job finishes soon after it resumes from its save
child = subprocess.Popen(["sleep", "600"])
(root / ("child-" + attempt)).write_text(str(child.pid))
(root / ("start-" + attempt)).write_text("%d %d" % (os.getpid(), n))

def save():
    with checkpoint.save_files(expected_bytes=64) as folder:
        (folder / "n").write_text(str(n))

with StopSignal() as stop:
    while n < target:
        if stop.requested:
            (root / ("asked-" + attempt)).write_text(str(n))
            save()
            sys.exit(0)
        n += 1
        if n % ` + strconv.Itoa(moveSaveEvery) + ` == 0:
            save()
        time.sleep(0.01)
Path("result.txt").write_text(str(n))
`

type moveFleet struct {
	t     *testing.T
	d     *Dev
	root  string
	ctx   context.Context
	owner map[string]*atomic.Bool // owner input now
	sleep map[string]func(bool)   // each worker's sleep and wake notice
	mu    sync.Mutex
}

func newMoveFleet(t *testing.T, configure ...func(*Worker)) *moveFleet {
	t.Helper()
	root := t.TempDir()
	f := &moveFleet{t: t, root: root, owner: map[string]*atomic.Bool{"fake-1": {}, "fake-2": {}}, sleep: map[string]func(bool){}}
	// The peer starts with its owner present, so the job lands on the laptop.
	f.owner["fake-2"].Store(true)
	f.ctx = t.Context()
	ctx, cancel := context.WithTimeout(t.Context(), testWaitTimeout)
	defer cancel()
	d, err := startTestDev(t, DevConfig{
		Address: "127.0.0.1:0", Database: filepath.Join(root, "queue.db"),
		Checkpoints: filepath.Join(root, "checkpoints"), FileStore: filepath.Join(root, "files"),
		Token: "move-fixture", GPU: "fake", MemoryGB: 8, Workers: 2, Interval: 50 * time.Millisecond,
		EnvironmentCacheLimit: 1 << 30,
		configureWorker: func(w *Worker) {
			id := w.Machine.ID
			w.Machine.HostID = "host-" + id // two machines, not two workers on one host
			owner := f.owner[id]
			w.DailyUse = true
			w.OwnerSignals = func(context.Context) OwnerSignals {
				s := idleSignals()
				if owner.Load() {
					s.IdleSeconds = 0
				}
				return s
			}
			w.sleepSource = func(changed func(bool)) (func(), error) {
				f.mu.Lock()
				f.sleep[id] = changed
				f.mu.Unlock()
				return func() {}, nil
			}
			for _, c := range configure {
				c(w)
			}
		},
	}, func(q *Queue) {
		if _, err := q.SetPriorityPolicy(0, PriorityPolicy{Version: 1, Tiers: []PriorityTier{{Name: "urgent", Selectors: []string{"urgent/*"}}, {Name: "other", Selectors: []string{"*/*"}}}}); err != nil {
			t.Fatal(err)
		}
	})
	if err != nil {
		t.Fatal(err)
	}
	f.d = d
	t.Cleanup(func() {
		if err := d.Close(); err != nil {
			t.Error(err)
		}
	})
	if err := d.WaitReady(ctx); err != nil {
		t.Fatal(err)
	}
	return f
}

func (f *moveFleet) path(name string) string { return filepath.Join(f.root, name) }

func (f *moveFleet) read(name string) (string, bool) {
	data, err := os.ReadFile(f.path(name))
	return strings.TrimSpace(string(data)), err == nil
}

// submitMoving submits the counting job. target is the count at which it
// finishes; a long target keeps it running until a move.
func (f *moveFleet) submitMoving(target int, configure ...func(*Spec)) *Job {
	f.t.Helper()
	module, err := filepath.Abs("../../clients/python/src")
	if err != nil {
		f.t.Fatal(err)
	}
	s := spec("experiment")
	s.Project = "scenarios"
	s.Advanced = &Advanced{Resumable: true, CheckpointPolicy: "local_files"}
	s.Needs = ResourceNeeds{CPUCores: 1, MemoryGB: 1}
	// Declared outputs with a staged input: the result shape of #2685.
	_, input := retentionUpload(f.t, f.d.Client(), "fixture")
	s.Files = FileManifest{"source.txt": input}
	s.Outputs = map[string]string{"result.txt": "results"}
	s.Run.Env = map[string]string{"PYTHONPATH": module, "PYTHONDONTWRITEBYTECODE": "1"}
	s.Run.Command = []string{"python3", "-c", moveJobScript, f.root, strconv.Itoa(target)}
	for _, edit := range configure {
		edit(&s)
	}
	return submit(f.t, f.d.Queue, s)
}

func (f *moveFleet) job(id string) Job { return storedTestJob(f.t, f.d.Queue, id) }

// started waits for attempt n to run its command and returns its PID, its
// background child's PID and the counter it resumed from.
func (f *moveFleet) started(attempt int) (pid, child, from int) {
	f.t.Helper()
	await(f.t, func() bool {
		start, ok := f.read("start-" + strconv.Itoa(attempt))
		kid, childOK := f.read("child-" + strconv.Itoa(attempt))
		if !ok || !childOK {
			return false
		}
		_, err := fmt.Sscanf(start, "%d %d", &pid, &from)
		child, _ = strconv.Atoi(kid)
		return err == nil && child > 0
	})
	return pid, child, from
}

// running waits until the queue shows the job running on machine.
func (f *moveFleet) running(id, machine string) Job {
	f.t.Helper()
	var got Job
	await(f.t, func() bool {
		got = f.job(id)
		if terminal(got.State) {
			f.t.Fatalf("job ended before it moved: %s %s", got.State, got.Reason)
		}
		return got.State == "running" && got.StartedAt != nil && got.Machine == machine
	})
	return got
}

// peerReturns lets the peer lend after its owner leaves, and waits until the
// queue sees it lending.
func (f *moveFleet) peerReturns() {
	f.t.Helper()
	f.owner["fake-2"].Store(false)
	await(f.t, func() bool {
		f.d.Queue.mu.RLock()
		defer f.d.Queue.mu.RUnlock()
		m := f.d.Queue.s.Machines["fake-2"]
		return m != nil && !availabilityBlocked(m)
	})
}

// saved waits until the queue has accepted one of the job's own saves, so a
// move has progress to lose.
func (f *moveFleet) saved(id string) {
	f.t.Helper()
	f.until("an accepted save", func() (bool, string) {
		got := f.job(id)
		return bestFileCheckpoint(&got) != nil, fmt.Sprintf("%s attempt %d on %s local=%d progress=%d reason=%q", got.State, got.Attempt, got.Machine, got.LocalCheckpointGeneration, got.Progress, got.Reason)
	})
}

// until is await with the last observed state in its failure.
func (f *moveFleet) until(what string, ok func() (bool, string)) {
	f.t.Helper()
	deadline := time.Now().Add(testWaitTimeout)
	for {
		done, state := ok()
		if done {
			return
		}
		if time.Now().After(deadline) {
			f.t.Fatalf("no %s within %s; last: %s", what, testWaitTimeout, state)
		}
		time.Sleep(10 * time.Millisecond)
	}
}

func processGone(pid int) bool {
	if pid <= 0 {
		return true
	}
	err := syscall.Kill(pid, 0)
	if err == syscall.ESRCH {
		return true
	}
	// A zombie still answers kill(0); ps reports it as Z until it is reaped.
	state, psErr := processPS("-o", "stat=", "-p", strconv.Itoa(pid))
	return psErr != nil || strings.HasPrefix(strings.TrimSpace(string(state)), "Z")
}

// finished checks the move's promises once the job is done: it finished in a
// later attempt (on the peer when the laptop can't take it back), lost at most
// lostAtMost counter steps, charged no loss or retry, the laptop released the
// old attempt, and nothing the old attempt started survives.
func (f *moveFleet) finished(first Job, pid, child int, lostAtMost int, elsewhere bool) Job {
	f.t.Helper()
	ctx, cancel := context.WithTimeout(f.t.Context(), testWaitTimeout)
	defer cancel()
	done, err := f.d.Client().Wait(ctx, first.ID)
	if err != nil {
		got := f.job(first.ID)
		f.t.Fatalf("%v; %s attempt %d on %s reason=%q", err, got.State, got.Attempt, got.Machine, got.Reason)
	}
	// Launches the queue refuses before a command starts may come between;
	// they run nothing. The attempt that ran must resume from the move's save.
	if done.State != "succeeded" || done.Attempt <= first.Attempt || elsewhere && done.Machine == first.Machine {
		var history []string
		for _, o := range done.AttemptHistory {
			history = append(history, fmt.Sprintf("#%d %s %s", o.Attempt, o.Machine, o.Reason))
		}
		f.t.Fatalf("job did not finish after attempt %d (elsewhere=%t): %s on %s attempt %d (%s); history %q", first.Attempt, elsewhere, done.State, done.Machine, done.Attempt, done.Reason, history)
	}
	if done.Losses != 0 || done.InfrastructureRetries != 0 {
		var history []string
		for _, o := range done.AttemptHistory {
			history = append(history, fmt.Sprintf("#%d %s %s at %s", o.Attempt, o.Machine, o.Reason, o.EndedAt.Format("15:04:05.000")))
		}
		f.t.Fatalf("a move charged the job: losses=%d retries=%d; history %q", done.Losses, done.InfrastructureRetries, history)
	}
	_, _, from := f.started(done.Attempt)
	stoppedAt := from
	if asked, ok := f.read("asked-" + strconv.Itoa(first.Attempt)); ok {
		stoppedAt, _ = strconv.Atoi(asked)
	}
	if stoppedAt-from > lostAtMost || from > stoppedAt {
		f.t.Fatalf("resumed from %d after stopping at %d; at most %d may be lost", from, stoppedAt, lostAtMost)
	}
	released := false
	for _, c := range done.Copies {
		if c.Attempt == first.Attempt && c.Machine == first.Machine {
			released = c.ReleaseConfirmed
		}
	}
	if !released {
		f.t.Fatal("the laptop did not confirm the old attempt's release")
	}
	await(f.t, func() bool { return processGone(pid) && processGone(child) })
	return *done
}

// Every planned stop cause moves a saving job the same way: the job is asked
// to save and exits, and the job continues from that save with nothing lost or
// charged, the old attempt released and nothing it started left running.
func TestScenarioWorkerMove(t *testing.T) {
	queueMove := func(cause string) func(*moveFleet, Job) {
		return func(f *moveFleet, j Job) {
			q := f.d.Queue
			if err := q.update(func() error {
				live := q.touchJob(j.ID)
				urgent := spec("experiment")
				urgent.Project = "urgent"
				demand := &Job{ID: "demand", Spec: urgent}
				switch cause {
				case priorityPreemptionCause:
					q.moveAttempt(live, moveOrder{cause: cause, why: cause, stop: q.preemption(demand, live.ID), demand: &demand.Spec})
				case scarceHostYieldCause:
					stop := q.preemption(demand, live.ID)
					stop.Cause = scarceHostYieldCause
					q.moveAttempt(live, moveOrder{cause: cause, why: cause, stop: stop, demand: &demand.Spec, asker: "urgent"})
				case memoryPressureCause:
					q.moveAttempt(live, moveOrder{cause: cause, why: cause, asker: "memory pool",
						stop: &PriorityPreemption{Cause: cause, Demand: "host/one", Victim: live.ID, MemoryPool: &MemoryPoolStop{Trigger: "host_pressure"}}})
				case causeUpgrade:
					deadline := q.clock.Now().Add(StopGrace)
					q.maintainHostObligationFor(HostObligation{Result: resultIdentity(live)}, &deadline, causeUpgrade)
				default:
					t.Fatalf("no trigger for %s", cause)
				}
				return nil
			}); err != nil {
				t.Fatal(err)
			}
		}
	}
	for _, tc := range []struct {
		cause   string
		trigger func(*moveFleet, Job)
	}{
		{causeLeave, func(f *moveFleet, j Job) {
			if err := f.d.Client().Call(f.ctx, "POST", "/api/workers/"+j.Machine+"/leave", map[string]bool{"now": false}, nil); err != nil {
				f.t.Fatal(err)
			}
		}},
		{priorityPreemptionCause, queueMove(priorityPreemptionCause)},
		{scarceHostYieldCause, queueMove(scarceHostYieldCause)},
		{memoryPressureCause, queueMove(memoryPressureCause)},
		{causeUpgrade, queueMove(causeUpgrade)},
	} {
		t.Run(tc.cause, func(t *testing.T) {
			f := newMoveFleet(t)
			j := f.submitMoving(1 << 30)
			f.saved(j.ID)
			first := f.running(j.ID, "fake-1")
			pid, child, _ := f.started(first.Attempt)
			f.peerReturns()
			tc.trigger(f, first)
			f.finished(first, pid, child, 0, false)
		})
	}
}

// The maintainer's scenario: a long job on a laptop, the owner returns. The
// owner has the CPU back within a second (the job is frozen), and once they
// stay the job saves and finishes on the peer having lost at most one save
// interval.
func TestScenarioWorkerMoveOwnerReturn(t *testing.T) {
	f := newMoveFleet(t)
	j := f.submitMoving(1 << 30)
	f.saved(j.ID)
	first := f.running(j.ID, "fake-1")
	pid, child, _ := f.started(first.Attempt)
	f.peerReturns()
	touched := time.Now()
	f.owner["fake-1"].Store(true)
	await(t, func() bool { return stoppedOwnerProcess(pid) })
	if back := time.Since(touched); back > time.Second {
		t.Fatalf("the owner waited %s for the CPU", back)
	}
	f.finished(first, pid, child, moveSaveEvery, true)
}

// Sleep freezes the job with the machine. The queue continues it from the last
// accepted save at once, without waiting out the lost-machine allowance.
func TestScenarioWorkerMoveSleep(t *testing.T) {
	f := newMoveFleet(t)
	j := f.submitMoving(1 << 30)
	f.saved(j.ID)
	first := f.running(j.ID, "fake-1")
	pid, child, _ := f.started(first.Attempt)
	f.peerReturns()
	f.mu.Lock()
	notify := f.sleep["fake-1"]
	f.mu.Unlock()
	notify(true)                        // the laptop stays asleep: it takes nothing until it wakes
	t.Cleanup(func() { notify(false) }) // wake before the fleet shuts down
	f.finished(first, pid, child, 1<<30, true)
}

// A refused launch reports and releases: it runs nothing and charges nothing,
// the laptop confirms its release, and the job runs once there is room (#2685).
func TestScenarioWorkerLaunchRefusalReleases(t *testing.T) {
	var refuse atomic.Bool
	refuse.Store(true)
	f := newMoveFleet(t, func(w *Worker) {
		if w.Machine.ID != "fake-1" {
			return
		}
		// The laptop reports room at check-in, then its live reading at launch
		// is too small: the prelaunch admission refusal of #2685.
		w.HostMemorySource = func(ctx context.Context) (float64, error) {
			if refuse.Load() && ctx.Value(stagingRecorderKey{}) != nil {
				return 0.5, nil
			}
			return 8, nil
		}
	})
	j := f.submitMoving(5, func(s *Spec) { s.Needs.MinHostMemoryGB = 1 })
	var refused Job
	var attempt int
	await(t, func() bool {
		refused = f.job(j.ID)
		for _, o := range refused.AttemptHistory {
			if o.Machine == "fake-1" && o.ExecutionCause != nil && o.ExecutionCause.Operation == "launch" {
				for _, c := range refused.Copies {
					if c.Attempt == o.Attempt && c.Machine == "fake-1" && c.ReleaseConfirmed {
						attempt = o.Attempt
						return true
					}
				}
			}
		}
		return false
	})
	if _, ok := f.read("start-" + strconv.Itoa(attempt)); ok || refused.Losses != 0 {
		t.Fatalf("a refused launch ran or charged the job: losses=%d", refused.Losses)
	}
	refuse.Store(false)
	done, err := f.d.Client().Wait(f.ctx, j.ID)
	if err != nil {
		t.Fatal(err)
	}
	if done.State != "succeeded" || done.Losses != 0 || done.InfrastructureRetries != 0 {
		t.Fatalf("refused job did not run cleanly afterwards: %s losses=%d retries=%d (%s)", done.State, done.Losses, done.InfrastructureRetries, done.Reason)
	}
}

// When an attempt ends, nothing it started survives: not the command, and not
// a child that outlives it in the same session.
func TestScenarioWorkerEndLeavesNoOrphans(t *testing.T) {
	f := newMoveFleet(t)
	j := f.submitMoving(1 << 30)
	first := f.running(j.ID, "fake-1")
	pid, child, _ := f.started(first.Attempt)
	if err := f.d.Queue.Cancel(j.ID); err != nil {
		t.Fatal(err)
	}
	if _, err := f.d.Client().Wait(f.ctx, j.ID); err != nil {
		t.Fatal(err)
	}
	await(t, func() bool { return processGone(pid) && processGone(child) })
}

// skewClock runs at real time and can jump forward, so a scenario can pass a
// fixed grace without waiting it out while everything else keeps moving.
type skewClock struct{ skew atomic.Int64 }

func (c *skewClock) Now() time.Time          { return time.Now().Add(time.Duration(c.skew.Load())) }
func (c *skewClock) Advance(d time.Duration) { c.skew.Add(int64(d)) }

// A foreground worker restart keeps exact custody: the restarted worker opens
// the same session and publishes what the stopped attempt left, nothing the
// attempt started survives the restart, and the job continues from the save
// the stop asked for: that save never waits on the stopping worker to publish
// the one before it, so the attempt saves and exits instead of being killed in
// the grace. The worker still reports a restart stop as an interruption whose
// cause it does not confirm, and the queue charges that as a loss; the worker
// rewrite (plan item 7b) owns that report, so this scenario records it.
func TestScenarioWorkerRestartAdoptsAttempt(t *testing.T) {
	f := newMoveFleet(t)
	f.owner["fake-1"].Store(true) // both dev machines busy: the job lands on the restarting worker
	state := f.path("laptop")
	if err := PrepareStateRoots(state); err != nil {
		t.Fatal(err)
	}
	clock := &skewClock{}
	laptop := func(restart context.Context) (context.CancelFunc, chan error) {
		w := Worker{sharedCPUDev: true, devEnvironmentSizing: true, EnvironmentLimit: 1 << 30, Clock: clock,
			CPUIsolationProbe: func(context.Context) error { return nil }, StateDir: state, Client: f.d.Client(),
			Machine:  Machine{HostMemoryMeasured: true, HostID: "host-laptop", Device: "0", ID: "laptop", GPU: "fake", FreeMemoryGB: 8},
			Interval: 50 * time.Millisecond, Restart: restart}
		if workerDevProcessMemory != nil {
			w.processMemory = workerDevProcessMemory()
		}
		ctx, cancel := context.WithCancel(context.Background())
		done := make(chan error, 1)
		go func() { done <- w.Run(ctx) }()
		return cancel, done
	}
	restart, restarting := context.WithCancel(context.Background())
	stop, done := laptop(restart)
	defer stop()
	j := f.submitMoving(1 << 30)
	f.saved(j.ID)
	first := f.running(j.ID, "laptop")
	pid, child, _ := f.started(first.Attempt)
	restarting()
	// The command saves and exits on real I/O. Advance only after it exits
	// so scheduler time cannot force the kill before the save finishes.
	await(t, func() bool { return processGone(pid) })
	clock.Advance(StopGrace)
	var runErr error
	await(t, func() bool {
		select {
		case runErr = <-done:
			return true
		default:
			return false
		}
	})
	if runErr != nil {
		t.Fatal(runErr)
	}
	stop()
	if !processGone(pid) || !processGone(child) {
		t.Fatal("a restarted worker left its attempt's processes running")
	}
	f.peerReturns()
	stop, done = laptop(context.Background())
	defer func() { stop(); <-done }()
	ctx, cancel := context.WithTimeout(t.Context(), testWaitTimeout)
	defer cancel()
	finished, err := f.d.Client().Wait(ctx, j.ID)
	if err != nil {
		t.Fatal(err)
	}
	var history []string
	for _, o := range finished.AttemptHistory {
		history = append(history, fmt.Sprintf("#%d %s %s", o.Attempt, o.Machine, o.Reason))
	}
	if finished.State != "succeeded" || finished.Attempt <= first.Attempt || finished.InfrastructureRetries != 0 {
		t.Fatalf("job did not continue after the restart: %s attempt %d retries=%d (%s); history %q", finished.State, finished.Attempt, finished.InfrastructureRetries, finished.Reason, history)
	}
	for _, o := range finished.AttemptHistory {
		if o.Attempt == first.Attempt && strings.Contains(o.Reason, "command_exit") {
			t.Fatalf("the stopped attempt was killed before its save finished; history %q", history)
		}
	}
	asked, _ := f.read("asked-" + strconv.Itoa(first.Attempt))
	if _, _, from := f.started(finished.Attempt); asked == "" || strconv.Itoa(from) != asked {
		t.Fatalf("the job resumed from %d, not the save the stop asked for (%q)", from, asked)
	}
	released := false
	for _, c := range finished.Copies {
		released = released || c.Attempt == first.Attempt && c.Machine == "laptop" && c.ReleaseConfirmed
	}
	if !released {
		t.Fatal("the restarted worker did not release the old attempt")
	}
}
