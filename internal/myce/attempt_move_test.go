package myce

import (
	"os"
	"os/exec"
	"path/filepath"
	"syscall"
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

func TestLocalFileMoveUsesVerifiedSaveTime(t *testing.T) {
	q, clock := fixture(t)
	if err := q.ConfigureFileStore(q.files.root, 100<<30, true); err != nil {
		t.Fatal(err)
	}
	j, _ := fileGenerationAssignment(t, q)
	writeFileGeneration(t, j, 1)
	w := localWorker(t, q, j)
	if generation, err := w.publishFileCheckpoint(j, t.TempDir()); err != nil || generation != 1 {
		t.Fatalf("publish generation %d: %v", generation, err)
	}
	before := clock.Now()
	if err := q.Leave(j.Machine, false); err != nil {
		t.Fatal(err)
	}
	got := job(t, q, j.ID)
	copy := currentAttemptCopy(got)
	grace := saveDuration(copy.CheckpointSaveSeconds)
	d := q.stoppingAttemptDirective(got)
	if grace <= 0 || got.StopAt.Sub(before) != grace || d.GraceSeconds != grace.Seconds() || d.MoveReason != moveLeave || !d.SaveAndExit || d.Kill {
		t.Fatalf("move lost verified timing or custody: save=%s stop=%v directive=%+v", grace, got.StopAt, d)
	}
}

func TestPlannedXPUMoveWaitsForCooperativeExit(t *testing.T) {
	clock := &workerFakeClock{now: time.Date(2026, 11, 30, 0, 0, 0, 0, time.UTC)}
	root := t.TempDir()
	ready, term, exit := filepath.Join(root, "ready"), filepath.Join(root, "term"), filepath.Join(root, "exit")
	cmd := exec.Command("/bin/sh", "-c", `trap 'touch "$2"' TERM; touch "$1"; while [ ! -f "$3" ]; do sleep .01; done`, "xpu", ready, term, exit)
	cmd.SysProcAttr = commandProcessAttributes()
	if err := cmd.Start(); err != nil {
		t.Fatal(err)
	}
	done := make(chan error, 1)
	go func() { done <- cmd.Wait() }()
	exited := false
	t.Cleanup(func() {
		if !exited {
			_ = signalWorkerGroup(cmd.Process.Pid, syscall.SIGKILL)
			<-done
		}
		forgetGroupCustody(cmd.Process.Pid)
	})
	birth, err := processBirth(cmd.Process.Pid)
	if err != nil {
		t.Fatal(err)
	}
	nativeFile(t, root, "ready")
	p := &process{
		job: Job{ID: "moving", Spec: spec("experiment")}, cmd: cmd, birth: birth,
		xpu: true, clock: clock, saveOutcome: func(memberOutcome) error { return nil },
	}
	p.mu.Lock()
	frozen := p.applyOwnerActionLocked(clock.Now(), ownerFreeze)
	p.mu.Unlock()
	if frozen {
		t.Fatal("owner park froze an XPU attempt without a safe point")
	}
	p.applyStop(clock.Now(), time.Second, false, false, false, movePreemption)
	nativeFile(t, root, "term")
	clock.Advance(time.Hour)
	p.applyStop(clock.Now(), 0, true, false, false, movePreemption)
	p.enforceGrace(clock.Now())
	if p.killed || stoppedOwnerProcess(cmd.Process.Pid) {
		t.Fatal("planned move force-stopped the XPU attempt")
	}
	if err := os.WriteFile(exit, nil, 0600); err != nil {
		t.Fatal(err)
	}
	select {
	case err := <-done:
		exited = true
		if err != nil {
			t.Fatal(err)
		}
	case <-time.After(testWaitTimeout):
		t.Fatal("cooperative exit did not release the XPU attempt")
	}
}
