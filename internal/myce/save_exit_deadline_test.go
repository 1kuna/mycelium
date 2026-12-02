package myce

import (
	"context"
	"os"
	"os/exec"
	"path/filepath"
	"syscall"
	"testing"
	"time"
)

// savePayload starts a session leader that records each SIGTERM in a file.
// With exitOnTerm it exits on TERM; otherwise it ignores the save request.
func savePayload(t *testing.T, exitOnTerm bool) (*exec.Cmd, string, func() error) {
	t.Helper()
	dir := t.TempDir()
	ready, term := filepath.Join(dir, "ready"), filepath.Join(dir, "term")
	cmd := exec.Command("python3", "-c", `
import pathlib, signal, sys
def on_term(*_):
    pathlib.Path(sys.argv[2]).touch()
    if sys.argv[3] == "exit":
        sys.exit(0)
signal.signal(signal.SIGTERM, on_term)
pathlib.Path(sys.argv[1]).touch()
while True: signal.pause()
`, ready, term, map[bool]string{true: "exit", false: "ignore"}[exitOnTerm])
	cmd.SysProcAttr = &syscall.SysProcAttr{Setsid: true}
	if err := cmd.Start(); err != nil {
		t.Fatal(err)
	}
	done := make(chan struct{})
	var waitErr error
	go func() { waitErr = cmd.Wait(); close(done) }()
	t.Cleanup(func() { _ = cmd.Process.Kill(); <-done })
	await(t, func() bool { _, err := os.Stat(ready); return err == nil })
	exited := func() error {
		select {
		case <-done:
			return waitErr
		case <-time.After(5 * time.Second):
			t.Fatal("payload did not exit")
			return nil
		}
	}
	return cmd, term, exited
}

// #2653: the worker bounds a save-and-exit it hands to a local-files payload.
// The detached custodian relays the queue's stop with no grace left, so each
// case delivers grace 0, as the custodian's control loop does.
func TestWorkerSaveAndExitDeadline(t *testing.T) {
	for _, test := range []struct {
		name       string
		exitOnTerm bool
		xpu        bool
		saveSecs   float64
		deadline   time.Duration // 0: cooperative, never killed
	}{
		{name: "ignores-unmeasured", deadline: unmeasuredSaveExitGrace},
		{name: "saves-in-time", exitOnTerm: true, deadline: unmeasuredSaveExitGrace},
		// Main's measured timer, neither replaced by the default nor shortened.
		{name: "measured", saveSecs: 300, deadline: 300*time.Second + workerEventPollWindow},
		{name: "xpu-cooperative", xpu: true},
	} {
		t.Run(test.name, func(t *testing.T) {
			clock := &fakeClock{now: time.Now()}
			cmd, term, exited := savePayload(t, test.exitOnTerm)
			s := spec("experiment")
			s.CheckpointPolicy = "local_files" // the resolved form a worker receives
			s.Needs.Platform = Platform{Required: []string{"cuda"}}
			p := &process{cmd: cmd, clock: clock, xpu: test.xpu,
				job: Job{ID: "saver", Spec: s, Copies: []Copy{{CheckpointSaveSeconds: test.saveSecs}}}}
			start := clock.Now()
			p.deliver(start, workerStop{save: true, reason: movePreemption})
			await(t, func() bool { _, err := os.Stat(term); return err == nil })
			if !p.moveSave {
				t.Fatal("the stop was not handed to the payload as a save")
			}
			p.mu.Lock()
			stopAt := p.stopAt
			p.mu.Unlock()
			if test.deadline == 0 {
				if stopAt != nil {
					t.Fatalf("an XPU save got a force deadline %s", stopAt.Sub(start))
				}
				clock.Advance(24 * time.Hour)
				p.enforceGrace(clock.Now())
				if p.killed {
					t.Fatal("an XPU save was killed")
				}
				return
			}
			if stopAt == nil || !stopAt.Equal(start.Add(test.deadline)) {
				t.Fatalf("save deadline %v, want %s", stopAt, test.deadline)
			}
			if test.exitOnTerm {
				if err := exited(); err != nil {
					t.Fatalf("a payload that saved in time did not exit cleanly: %v", err)
				}
				if p.killed {
					t.Fatal("a payload that saved in time was killed")
				}
				return
			}
			clock.Advance(test.deadline - time.Second)
			p.enforceGrace(clock.Now())
			if p.killed {
				t.Fatal("killed before the save deadline")
			}
			clock.Advance(time.Second)
			p.enforceGrace(clock.Now())
			if !p.killed {
				t.Fatal("not killed at the save deadline")
			}
			err := exited()
			if status, ok := err.(*exec.ExitError); !ok || status.Sys().(syscall.WaitStatus).Signal() != syscall.SIGKILL {
				t.Fatalf("payload exit %v, want SIGKILL", err)
			}
		})
	}
}

// The worker reports that KILL as an interrupted, forced attempt. The queue
// requeues it from its last accepted generation, charges nothing and starts
// the waiting job, as for any stopped save.
func TestKilledSaveRequeuesFromLastAcceptedGeneration(t *testing.T) {
	q, _ := fixture(t)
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
	accepted := FileCheckpoint{Generation: 3, Files: FileManifest{generationMarker: {SHA256: "accepted", SizeBytes: 1 << 20}}}
	if err := q.update(func() error {
		q.touchJob(run.ID).FileCheckpoints = map[int]FileCheckpoint{run.Attempt: accepted}
		return nil
	}); err != nil {
		t.Fatal(err)
	}
	demand := submit(t, q, spec("production"))
	var stop *AttemptDirective
	for _, d := range machineCheck(t, q, m, run).Attempts {
		if d.ID == run.ID && d.Attempt == run.Attempt {
			stop = &d
		}
	}
	if stop == nil || !stop.Stop || !stop.SaveAndExit || stop.Kill {
		t.Fatalf("want a save-and-exit for the waiting job, got %+v", stop)
	}
	killed := result(run, false)
	killed.Interrupted, killed.Forced = true, true
	if err := q.Complete(killed); err != nil {
		t.Fatal(err)
	}
	got := job(t, q, run.ID)
	if got.State != "queued" || got.InfrastructureRetries != 0 || got.Losses != 0 ||
		got.FileCheckpoints[run.Attempt].Generation != 3 {
		t.Fatalf("killed save lost its accepted generation or was charged: state=%s retries=%d losses=%d saves=%+v",
			got.State, got.InfrastructureRetries, got.Losses, got.FileCheckpoints)
	}
	if next := check(t, q, m, nil).Job; next == nil || next.ID != demand.ID {
		t.Fatalf("waiting job did not start after the kill: %+v", next)
	}
}

// A grouped CPU save whose stop deadline cannot be persisted still gets TERM
// first and keeps the deadline in memory; KILL waits for that deadline.
func TestUnmeasuredNativeSaveKeepsTermWhenDeadlineWriteFails(t *testing.T) {
	cmd, term, exited := savePayload(t, false)
	clock := &fakeClock{now: time.Now()}
	dir := t.TempDir()
	identity := ID()
	// Block only the atomic custody write; the stop receipt stays writable.
	if err := os.Mkdir(filepath.Join(dir, "attempt-"+identity+".json.tmp"), 0700); err != nil {
		t.Fatal(err)
	}
	birth, err := processBirth(cmd.Process.Pid)
	if err != nil {
		t.Fatal(err)
	}
	s := spec("experiment")
	s.CheckpointPolicy = "local_files"
	s.Needs.Platform = Platform{Required: []string{"cpu"}}
	p := &process{clock: clock, checkpointStopDir: dir, job: Job{ID: ID(), Attempt: 1, Spec: s, Checkpoint: filepath.Join(dir, "checkpoint")}}
	member := &nativeMember{PID: cmd.Process.Pid, Birth: birth, Name: "main"}
	ctx, cancel := context.WithCancel(t.Context())
	defer cancel()
	p.native = &nativeGroup{p: p, main: member, supervisor: cmd, members: []*nativeMember{member}, worker: Worker{Clock: clock}, dir: dir, identity: identity, ctx: ctx, cancel: cancel}
	first := clock.Now()
	p.deliver(first, workerStop{save: true, reason: movePreemption})
	if p.killed {
		t.Fatalf("killed at hand-off before TERM, signals=%v", p.outcome.Signals)
	}
	if p.stopAt == nil || !p.stopAt.Equal(first.Add(unmeasuredSaveExitGrace)) {
		t.Fatalf("in-memory deadline %v, want %v", p.stopAt, first.Add(unmeasuredSaveExitGrace))
	}
	await(t, func() bool { _, err := os.Stat(term); return err == nil })
	p.enforceGrace(first.Add(unmeasuredSaveExitGrace - time.Second))
	if p.killed || cmd.Process.Signal(syscall.Signal(0)) != nil {
		t.Fatal("killed before the deadline")
	}
	p.enforceGrace(first.Add(unmeasuredSaveExitGrace))
	if !p.killed {
		t.Fatal("not killed at the deadline")
	}
	if exit, ok := exited().(*exec.ExitError); !ok || exit.Sys().(syscall.WaitStatus).Signal() != syscall.SIGKILL {
		t.Fatal("payload not ended by SIGKILL")
	}
}
