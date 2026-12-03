package myce

import (
	"context"
	"fmt"
	"os/exec"
	"path/filepath"
	"slices"
	"strconv"
	"strings"
	"sync/atomic"
	"syscall"
	"testing"
	"time"
)

func stoppedOwnerProcess(pid int) bool {
	state, err := processPS("-o", "stat=", "-p", strconv.Itoa(pid))
	return err == nil && strings.HasPrefix(strings.TrimSpace(string(state)), "T")
}

// startOwnerAttempt runs a two-process attempt under a presence monitor and
// returns its control, the attempt, and the group leader and child pids.
func startOwnerAttempt(t *testing.T, clock *workerFakeClock, personal bool) (*availabilityMonitor, *processControl, *process, int, int) {
	t.Helper()
	monitor := newAvailabilityMonitor(clock, true, personal, false, false)
	monitor.sample(idleSignals())
	control := &processControl{clock: clock, availability: monitor}
	cmd := exec.Command("/bin/sh", "-c", "sleep 600 & wait")
	cmd.SysProcAttr = commandProcessAttributes()
	if err := cmd.Start(); err != nil {
		t.Fatal(err)
	}
	pid := cmd.Process.Pid
	t.Cleanup(func() {
		_ = signalWorkerGroup(pid, syscall.SIGKILL)
		_ = cmd.Wait()
		forgetGroupCustody(pid)
	})
	birth, err := processBirth(pid)
	if err != nil {
		t.Fatal(err)
	}
	var child int
	await(t, func() bool {
		members, _ := workerGroupMembers(pid)
		for _, member := range members {
			if member != pid {
				child = member
				return true
			}
		}
		return false
	})
	p := &process{
		job: Job{ID: "park", Attempt: 3, Session: "owner"}, cmd: cmd, birth: birth, clock: clock,
		saveOutcome: func(memberOutcome) error { return nil },
	}
	control.set(p)
	return monitor, control, p, pid, child
}

func TestOwnerFreezeOneTick(t *testing.T) {
	clock := &workerFakeClock{now: time.Date(2026, 11, 29, 0, 0, 0, 0, time.UTC)}
	monitor, control, p, pid, child := startOwnerAttempt(t, clock, false)

	signals := idleSignals()
	signals.IdleSeconds = 0
	clock.Advance(time.Second)
	monitor.sample(signals)
	control.apply() // Exactly one local control tick.
	if !p.frozenForOwner() || p.stopped || p.killed {
		t.Fatalf("first tick did not suspend exact attempt: frozen=%t stopped=%t killed=%t", p.frozenForOwner(), p.stopped, p.killed)
	}
	await(t, func() bool { return stoppedOwnerProcess(pid) && stoppedOwnerProcess(child) })

	for range 20 {
		clock.Advance(time.Second)
		monitor.sample(signals)
		control.apply()
	}
	if !p.frozenForOwner() || !stoppedOwnerProcess(child) {
		t.Fatal("sustained input discarded non-resumable progress")
	}

	clock.Advance(time.Second)
	monitor.sample(idleSignals())
	control.apply()
	if p.frozenForOwner() {
		t.Fatal("idle control did not thaw the same attempt")
	}
	await(t, func() bool { return !stoppedOwnerProcess(pid) && !stoppedOwnerProcess(child) })

	clock.Advance(time.Second)
	monitor.sample(signals)
	control.apply()
	if !p.frozenForOwner() {
		t.Fatal("second return did not park the live attempt")
	}
	clock.Advance(time.Second)
	signals.memoryCritical = true
	monitor.sample(signals)
	control.apply()
	if !p.killed || len(p.outcome.Signals) != 1 || p.outcome.Signals[0].OwnerStop != ownerPressureStop {
		t.Fatalf("critical memory pressure did not record the forced release: %+v", p.outcome.Signals)
	}
}

// A personal machine is lent by its owner's switch (MY-72): sustained owner
// input over many control ticks neither freezes nor moves the attempt.
func TestOwnerFreezePersonalMachineKeepsLentWork(t *testing.T) {
	clock := &workerFakeClock{now: time.Date(2026, 12, 3, 0, 0, 0, 0, time.UTC)}
	monitor, control, p, pid, child := startOwnerAttempt(t, clock, true)
	active := idleSignals()
	active.IdleSeconds = 0
	for range 30 {
		clock.Advance(time.Second)
		monitor.sample(active)
		control.apply()
		if a := monitor.snapshot(); !a.Available {
			t.Fatalf("owner input withdrew a lent machine: %s", a.Reason)
		}
		if p.frozenForOwner() || p.ownerFreezePending || p.ownerStop != "" || p.stopped || p.killed || p.stopAt != nil {
			t.Fatalf("owner input froze or moved lent work: frozen=%t stop=%q stopped=%t killed=%t",
				p.frozenForOwner(), p.ownerStop, p.stopped, p.killed)
		}
	}
	if stoppedOwnerProcess(pid) || stoppedOwnerProcess(child) {
		t.Fatal("owner input suspended the lent attempt's processes")
	}
}

func TestOwnerFreezeDevJourney(t *testing.T) {
	root := t.TempDir()
	var ownerActive, pressure atomic.Bool
	// Leave room for race-instrumented launch receipts to cross the shared
	// queue while an idle probe is fresh. This fixture tests owner transitions.
	d, err := startTestDev(t, DevConfig{
		GPU: "fake", MemoryGB: 16, Workers: 1, Interval: 500 * time.Millisecond,
		Address: "127.0.0.1:0", Token: "test", Database: filepath.Join(root, "queue.db"),
		Checkpoints: filepath.Join(root, "checkpoints"), FileStore: filepath.Join(root, "files"),
		configureWorker: func(w *Worker) {
			w.DailyUse = true
			w.OwnerSignals = func(context.Context) OwnerSignals {
				s := idleSignals()
				if ownerActive.Load() {
					s.IdleSeconds = 0
				}
				s.memoryCritical = pressure.Load()
				return s
			}
		},
	})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() {
		if err := d.Close(); err != nil {
			t.Error(err)
		}
	})
	s := spec("experiment")
	s.Resumable = false
	s.Needs = ResourceNeeds{CPUCores: 1}
	s.Run.Command = []string{"sh", "-c", `echo "payload=$$"; while :; do sleep 1; done`}
	j := submit(t, d.Queue, s)
	t.Cleanup(func() { _ = d.Queue.Cancel(j.ID) })
	var pid int
	await(t, func() bool {
		logs, _ := d.Queue.Logs(j.ID, 0)
		for _, l := range logs {
			if _, e := fmt.Sscanf(l.Text, "payload=%d", &pid); e == nil {
				return true
			}
		}
		return false
	})
	first := job(t, d.Queue, j.ID)
	birth, err := processBirth(pid)
	if err != nil {
		t.Fatal(err)
	}
	assertLife := func(frozen bool) {
		t.Helper()
		await(t, func() bool {
			got := storedTestJob(t, d.Queue, j.ID)
			if terminal(got.State) || got.Attempt != first.Attempt {
				t.Fatalf("owner input changed attempt: %s %s (#%d)", got.State, got.Reason, got.Attempt)
			}
			return got.OwnerFrozen == frozen && (!frozen || got.Reason == ownerFrozenReason) && stoppedOwnerProcess(pid) == frozen
		})
		got := storedTestJob(t, d.Queue, j.ID)
		current, e := processBirth(pid)
		if e != nil || current != birth || got.Attempt != first.Attempt || got.Session != first.Session || got.Losses != first.Losses || got.State != "running" {
			t.Fatalf("process identity or custody changed: state=%s attempt=%d losses=%d process=%v", got.State, got.Attempt, got.Losses, e)
		}
		if frozen {
			var status Job
			if err := d.Client().Call(context.Background(), "GET", "/api/jobs/"+j.ID, nil, &status); err != nil {
				t.Fatal(err)
			}
			if status.Reason != "frozen: owner active" {
				t.Fatalf("job status reason = %q", status.Reason)
			}
			snapshot, err := d.Queue.Snapshot()
			if err != nil || len(snapshot.Machines) != 1 || snapshot.Machines[0].CPUInUseCores != 0 {
				t.Fatalf("frozen command retained a CPU charge: %v (%v)", snapshot.Machines, err)
			}
		}
	}
	ownerActive.Store(true)
	assertLife(true)
	ownerActive.Store(false)
	assertLife(false)
	ownerActive.Store(true)
	assertLife(true)

	// Inject the Darwin kernel's critical reading without pressuring this host.
	pressure.Store(true)
	await(t, func() bool {
		got := storedTestJob(t, d.Queue, j.ID)
		if terminal(got.State) {
			t.Fatalf("pressure produced terminal outcome: %s %s", got.State, got.Reason)
		}
		return got.State == "queued"
	})
	got := storedTestJob(t, d.Queue, j.ID)
	stopped := slices.ContainsFunc(got.AttemptHistory, func(outcome AttemptOutcome) bool {
		return outcome.Attempt == first.Attempt && outcome.Reason == ownerPressureStop
	})
	moved := slices.ContainsFunc(got.Copies, func(copy Copy) bool {
		return copy.Attempt == first.Attempt && copy.Machine == first.Machine && copy.Session == first.Session && copy.MoveReason == moveSharedPressure
	})
	if got.Losses != first.Losses || !stopped || !moved {
		t.Fatalf("critical memory pressure changed loss or missed attempt history: attempt=%d losses=%d before=%d reason=%s history=%+v",
			first.Attempt, got.Losses, first.Losses, got.Reason, got.AttemptHistory)
	}
}
