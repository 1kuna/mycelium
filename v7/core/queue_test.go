package core

import (
	"cmp"
	"context"
	"errors"
	"go/ast"
	"go/parser"
	"go/token"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"sync"
	"testing"
	"time"

	"mycelium/v7/contract"
	"mycelium/v7/store"
)

func code(err error) string {
	var api *contract.APIError
	if errors.As(err, &api) {
		return api.Code
	}
	if errors.Is(err, contract.ErrStale) {
		return contract.CodeRequestStale
	}
	if err != nil {
		return err.Error()
	}
	return ""
}

func TestKeyedSubmitIsIdempotentEvenAfterSuccess(t *testing.T) {
	e := newEnv(t)
	s := spec("echo", "hi")
	s.SubmissionKey = "k1"
	first := e.submit(s)
	if again := e.submit(s); again.ID != first.ID {
		t.Fatalf("repeat made %s, want %s", again.ID, first.ID)
	}
	r := e.start("m1", "s1")
	if err := e.complete("m1", "s1", r, true, "", nil); err != nil {
		t.Fatal(err)
	}
	if j := e.job(first.ID); j.State != contract.StateSucceeded {
		t.Fatalf("state %s", j.State)
	}
	again := e.submit(s)
	if again.ID != first.ID || again.State != contract.StateSucceeded {
		t.Fatalf("finished repeat: %s %s", again.ID, again.State)
	}
	other := spec("echo", "different")
	other.SubmissionKey = "k1"
	if _, err := e.q.Submit(e.ctx, contract.SubmitRequest{Spec: other}); code(err) != contract.CodeSubmissionConflict {
		t.Fatalf("different spec: %v", err)
	}
	if j := e.job(first.ID); j.Spec.Run.Command != nil {
		t.Fatal("job reply echoes run.command")
	}
}

func TestCancelKeyBeforeSubmitReservesIt(t *testing.T) {
	e := newEnv(t)
	c, err := e.q.CancelKey(e.ctx, "p", "later")
	if err != nil || c.JobID != nil || c.State != "absent" || !c.WillNotRun || *c.Release != "not_applicable" {
		t.Fatalf("%+v %v", c, err)
	}
	s := spec("echo")
	s.SubmissionKey = "later"
	j := e.submit(s)
	if j.State != contract.StateCancelled || j.Reason != "cancelled before submission" {
		t.Fatalf("%s %q", j.State, j.Reason)
	}
	if again := e.submit(spec("echo")); again.State != contract.StateQueued {
		t.Fatal("unkeyed submit affected")
	}
	if again := e.submit(s); again.ID != j.ID {
		t.Fatal("reserved key did not keep its job")
	}
}

func TestCancelRunningStaysPendingUntilExactRelease(t *testing.T) {
	e := newEnv(t)
	j := e.submit(spec("sleep", "100"))
	r := e.start("m1", "s1")
	c, err := e.q.Cancel(e.ctx, j.ID[:6])
	if err != nil || !c.WillNotRun || *c.Release != "pending" || c.State != string(contract.StateStopping) {
		t.Fatalf("%+v %v", c, err)
	}
	if d := find(e.checkin("m1", "s1", running(r)), contract.ActStop); d == nil || d.Cause != contract.StopCancel {
		t.Fatalf("no cancel stop directive")
	}
	e.clock.Advance(time.Hour) // elapsed time never confirms release
	e.checkin("m1", "s1", running(r))
	if c, _ := e.q.Cancel(e.ctx, j.ID); *c.Release != "pending" {
		t.Fatal("release confirmed by elapsed time")
	}
	e.checkin("m1", "s1", contract.AttemptReport{Ref: r, Phase: contract.PhaseReleased, Started: true})
	c, _ = e.q.Cancel(e.ctx, j.ID)
	if *c.Release != "confirmed" || c.State != string(contract.StateCancelled) {
		t.Fatalf("%+v", c)
	}
	if obs := e.lastObs(); obs.Outcome != contract.OutcomeCancelled {
		t.Fatalf("cancelled end recorded as %s", obs.Outcome)
	}
}

func TestPauseResumeRevision(t *testing.T) {
	e := newEnv(t)
	j := e.submit(spec("echo"))
	p, err := e.q.Pause(e.ctx, j.ID, contract.PauseJobRequest{Reason: "hold"})
	if err != nil || p.State != contract.StatePaused || p.Hold == nil || p.Hold.Kind != contract.ReasonPaused {
		t.Fatalf("%+v %v", p, err)
	}
	if _, err := e.q.Resume(e.ctx, j.ID, contract.ResumeJobRequest{IfRevision: p.PauseRevision - 1}); code(err) != "job_pause_revision_conflict" {
		t.Fatalf("stale revision: %v", err)
	}
	r, err := e.q.Resume(e.ctx, j.ID, contract.ResumeJobRequest{IfRevision: p.PauseRevision})
	if err != nil || r.State != contract.StateQueued || r.ID != j.ID || !r.Queued.Equal(j.Queued) {
		t.Fatalf("%+v %v", r, err)
	}
	if _, err := e.q.Resume(e.ctx, j.ID, contract.ResumeJobRequest{IfRevision: p.PauseRevision}); err == nil {
		t.Fatal("delayed resume accepted")
	}
}

func TestYieldPausesAfterExactRelease(t *testing.T) {
	e := newEnv(t)
	s := spec("train")
	s.Resumable, s.CheckpointPolicy = true, "local_files"
	j := e.submit(s)
	r := e.start("m1", "s1")
	one := 1
	if _, err := e.q.Pause(e.ctx, j.ID, contract.PauseJobRequest{Reason: "owner", Yield: true, Project: "p", IfAttempt: &one}); err != nil {
		t.Fatal(err)
	}
	d := find(e.checkin("m1", "s1", running(r)), contract.ActStop)
	if d == nil || !d.Save {
		t.Fatal("yield did not stop with save")
	}
	if err := e.complete("m1", "s1", r, false, contract.OutcomePlanned, nil); err != nil {
		t.Fatal(err)
	}
	if got := e.job(j.ID); got.State != contract.StatePaused || got.Losses != 0 {
		t.Fatalf("%s losses=%d", got.State, got.Losses)
	}
}

func TestLossRequeuesFromLastAcceptedSave(t *testing.T) {
	e := newEnv(t)
	s := spec("train")
	s.Resumable, s.CheckpointPolicy = true, "local_files"
	j := e.submit(s)
	r := e.start("m1", "s1")
	e.blobs.add(ref(1), ref(2))
	ack, err := e.q.PublishCheckpoint(e.ctx, contract.CheckpointPublication{Ref: r, Machine: "m1", Session: "s1",
		Checkpoint: contract.FileCheckpoint{Generation: 3, Files: contract.FileManifest{"generation-3/w": ref(1)}}, Marker: ref(2), SaveSeconds: 4})
	if err != nil || !ack.Accepted || ack.Generation != 3 {
		t.Fatalf("%+v %v", ack, err)
	}
	if ack, _ := e.q.PublishCheckpoint(e.ctx, contract.CheckpointPublication{Ref: r, Machine: "m1", Session: "s1",
		Checkpoint: contract.FileCheckpoint{Generation: 2}, Marker: ref(2)}); ack.Accepted || ack.Generation != 3 {
		t.Fatal("older generation accepted")
	}
	e.checkin("m2", "t1")
	// Queue delay alone is never loss: within the allowance nothing moves.
	e.clock.Advance(5 * time.Second)
	e.checkin("m2", "t1")
	e.tick()
	if got := e.job(j.ID); got.State != contract.StateRunning {
		t.Fatalf("requeued inside the allowance: %s", got.State)
	}
	e.clock.Advance(20 * time.Second)
	e.checkin("m2", "t1")
	e.tick()
	got := e.job(j.ID)
	if got.Losses != 1 || got.Attempt < 1 {
		t.Fatalf("losses=%d attempt=%d state=%s", got.Losses, got.Attempt, got.State)
	}
	d := find(e.checkin("m2", "t1"), contract.ActStart)
	if d == nil || d.Launch.Resume == nil || d.Launch.Resume.Generation != 3 || d.Ref.Attempt != r.Attempt+1 {
		t.Fatalf("restart did not resume from generation 3: %+v", d)
	}
	// The lost copy comes back: it is stale and killed.
	e.clock.Advance(time.Second)
	if back := e.checkin("m1", "s1", running(r)); len(back.Stale) != 1 {
		t.Fatalf("lost copy not stale: %+v", back)
	}
}

func TestProductionFailsAfterTwoInfrastructureRequeues(t *testing.T) {
	e := newEnv(t)
	s := spec("serve")
	s.Class = "production"
	j := e.submit(s)
	for i := 0; i < 3; i++ {
		r := e.start("m1", "s1")
		if err := e.complete("m1", "s1", r, false, contract.OutcomeHostFault, nil); err != nil {
			t.Fatal(err)
		}
	}
	got := e.job(j.ID)
	if got.State != contract.StateFailed || got.DiagnosticCode != "infrastructure_retries_exhausted" || got.InfrastructureRetries != 2 {
		t.Fatalf("%s %s retries=%d", got.State, got.DiagnosticCode, got.InfrastructureRetries)
	}
	s2 := spec("exp")
	j2 := e.submit(s2)
	for i := 0; i < 3; i++ {
		r := e.start("m1", "s1")
		e.complete("m1", "s1", r, false, contract.OutcomeHostFault, nil)
	}
	if got := e.job(j2.ID); got.State != contract.StateFailed || got.Losses != 3 {
		t.Fatalf("experiment: %s losses=%d", got.State, got.Losses)
	}
}

func TestPlannedStopsChargeNothing(t *testing.T) {
	e := newEnv(t)
	s := spec("train")
	s.Resumable, s.CheckpointPolicy = true, "local_files"
	j := e.submit(s)
	for i := 0; i < 4; i++ {
		r := e.start("m1", "s1")
		e.planner.stop(contract.Stop{Ref: r, Cause: contract.StopRank, Save: true, Grace: time.Minute})
		e.tick()
		if d := find(e.checkin("m1", "s1", running(r)), contract.ActStop); d == nil || !d.Save || d.Cause != contract.StopRank {
			t.Fatal("no rank stop")
		}
		e.checkin("m1", "s1", contract.AttemptReport{Ref: r, Phase: contract.PhaseReleased, Started: true})
	}
	got := e.job(j.ID)
	if got.Losses != 0 || got.InfrastructureRetries != 0 || got.State == contract.StateFailed {
		t.Fatalf("%+v", got)
	}
	if e.stored(j.ID).PlannedStops != 4 {
		t.Fatal("planned stops not counted for the two-stop guard")
	}
}

func TestGiveUpAtAndStartByFailVisibly(t *testing.T) {
	e := newEnv(t)
	s := spec("x")
	s.Advanced = &contract.Advanced{GiveUpAt: tptr(t0.Add(time.Minute))}
	g := e.submit(s)
	p := spec("y")
	p.Class = "production"
	prod := e.submit(p)
	e.clock.Advance(3 * time.Minute)
	e.tick()
	if got := e.job(g.ID); got.State != contract.StateFailed || got.DiagnosticCode != "give_up_at_reached" {
		t.Fatalf("give_up_at: %s %s", got.State, got.DiagnosticCode)
	}
	if got := e.job(prod.ID); got.State != contract.StateFailed || got.DiagnosticCode != "start_deadline_exceeded" {
		t.Fatalf("start window: %s %s", got.State, got.DiagnosticCode)
	}
}

func TestPausedTimeNeverCountsAgainstStartWindow(t *testing.T) {
	e := newEnv(t)
	p := spec("y")
	p.Class = "production"
	j := e.submit(p)
	paused, _ := e.q.Pause(e.ctx, j.ID, contract.PauseJobRequest{Reason: "wait"})
	e.clock.Advance(10 * time.Minute)
	e.tick()
	e.q.Resume(e.ctx, j.ID, contract.ResumeJobRequest{IfRevision: paused.PauseRevision})
	e.tick()
	if got := e.job(j.ID); got.State == contract.StateFailed {
		t.Fatal("paused time counted against the start window")
	}
}

func TestDependencyReadyOnPieceAcceptance(t *testing.T) {
	e := newEnv(t)
	parent := spec("split")
	parent.Outputs = map[string]string{"out.txt": "out.txt"}
	parent.FanOut = &contract.FanOut{Pieces: []contract.FanOutPiece{{Key: "a", Args: []string{"1"}}, {Key: "b", Args: []string{"2"}}}}
	pj := e.submit(parent)
	if len(pj.FanOut.Children) != 2 {
		t.Fatalf("children %v", pj.FanOut)
	}
	consumer := spec("use")
	consumer.After = &contract.PieceDependency{Job: pj.ID, Piece: "a", Outputs: map[string]string{"in.txt": "out.txt"}}
	cj := e.submit(consumer)
	if got := e.job(cj.ID); got.Dependency == nil || got.Dependency.State != "blocked" {
		t.Fatalf("consumer not blocked: %+v", got.Dependency)
	}
	e.blobs.add(ref(7))
	pieceA := pj.FanOut.Children[0]
	for i := 0; i < 3 && e.job(pj.ID).State != contract.StateSucceeded; i++ {
		r := e.start("m1", "s1")
		if err := e.complete("m1", "s1", r, true, "", contract.FileManifest{"out.txt": ref(7)}); err != nil {
			t.Fatal(err)
		}
		got := e.job(cj.ID)
		if a := e.job(pieceA); (got.Dependency.State == "ready") != (a.State == contract.StateSucceeded) {
			t.Fatalf("consumer %s while piece a is %s", got.Dependency.State, a.State)
		}
		if got.Dependency.State == "ready" && got.Dependency.Files["in.txt"] != ref(7) {
			t.Fatalf("mapped files %+v", got.Dependency.Files)
		}
	}
	if got := e.job(pj.ID); got.State != contract.StateSucceeded || len(got.OutputRefs) != 2 || got.OutputRefs["a/out.txt"] != ref(7) {
		t.Fatalf("parent %s outputs %v", got.State, got.OutputRefs)
	}
}

func TestUpstreamFailureAndCancellationReachConsumers(t *testing.T) {
	e := newEnv(t)
	prod := spec("p")
	prod.Outputs = map[string]string{"o": "o"}
	pj := e.submit(prod)
	c := spec("c")
	c.After = &contract.PieceDependency{Job: pj.ID, Outputs: map[string]string{"i": "o"}}
	cj := e.submit(c)
	r := e.start("m1", "s1")
	e.complete("m1", "s1", r, false, contract.OutcomeJobFault, nil)
	if got := e.job(cj.ID); got.State != contract.StateFailed || got.DiagnosticCode != "upstream_failed" {
		t.Fatalf("%s %s", got.State, got.DiagnosticCode)
	}
	p2 := e.submit(prod)
	c2 := spec("c")
	c2.After = &contract.PieceDependency{Job: p2.ID, Outputs: map[string]string{"i": "o"}}
	cj2 := e.submit(c2)
	e.q.Cancel(e.ctx, p2.ID)
	if got := e.job(cj2.ID); got.State != contract.StateCancelled {
		t.Fatalf("consumer of cancelled producer: %s", got.State)
	}
}

func TestStaleReportsAreRefused(t *testing.T) {
	e := newEnv(t)
	e.submit(spec("x"))
	r := e.start("m1", "s1")
	old := contract.AttemptRef{Job: r.Job, Attempt: r.Attempt + 1}
	if err := e.complete("m1", "s1", old, true, "", nil); !errors.Is(err, contract.ErrStale) {
		t.Fatalf("result for another attempt: %v", err)
	}
	if err := e.complete("m1", "other", r, true, "", nil); !errors.Is(err, contract.ErrStale) {
		t.Fatalf("result from another session: %v", err)
	}
	if _, err := e.q.PublishCheckpoint(e.ctx, contract.CheckpointPublication{Ref: old, Machine: "m1", Session: "s1",
		Checkpoint: contract.FileCheckpoint{Generation: 1}}); !errors.Is(err, contract.ErrStale) {
		t.Fatalf("checkpoint: %v", err)
	}
	if err := e.q.AppendLogs(e.ctx, contract.LogBatch{Machine: "m1", Session: "s1", Chunks: []contract.LogChunk{{Ref: r, Text: "ok\n"}, {Ref: old, Text: "no"}}}); !errors.Is(err, contract.ErrStale) {
		t.Fatalf("logs: %v", err)
	}
	if err := e.q.AppendLogs(e.ctx, contract.LogBatch{Machine: "m1", Session: "s1", Chunks: []contract.LogChunk{{Ref: r, Text: "ok\n"}}}); err != nil {
		t.Fatal(err)
	}
	logs, _ := e.q.Logs(e.ctx, r.Job, 0)
	if len(logs) != 1 || logs[0].Text != "ok\n" {
		t.Fatalf("logs %+v", logs)
	}
	if err := e.complete("m1", "s1", r, true, "", nil); err != nil {
		t.Fatal(err)
	}
	if err := e.complete("m1", "s1", r, true, "", nil); !errors.Is(err, contract.ErrStale) {
		t.Fatalf("second result: %v", err)
	}
	if reply := e.checkin("m1", "s1", contract.AttemptReport{Ref: contract.AttemptRef{Job: "nope", Attempt: 1}, Phase: contract.PhaseRunning}); len(reply.Stale) != 1 {
		t.Fatal("unknown attempt not listed stale")
	}
}

func TestLostReplyResendsStartAndRefusedChargesNothing(t *testing.T) {
	e := newEnv(t)
	j := e.submit(spec("x"))
	e.checkin("m1", "s1")
	e.tick()
	first := find(e.checkin("m1", "s1"), contract.ActStart)
	again := find(e.checkin("m1", "s1"), contract.ActStart) // the first reply was lost
	if first == nil || again == nil || first.Ref != again.Ref {
		t.Fatal("start not re-sent with the same ref")
	}
	reply := e.checkin("m1", "s1", contract.AttemptReport{Ref: first.Ref, Phase: contract.PhaseRefused, Cause: &contract.Cause{Operation: "stage", Class: "input"}})
	if find(reply, contract.ActRelease) == nil {
		t.Fatal("refused attempt not released")
	}
	// Requeued with nothing charged; the coalesced plan pass may already
	// have granted it again, which is the no-timer rule, not a failure.
	got := e.job(j.ID)
	if got.State.Terminal() || got.Losses != 0 || got.InfrastructureRetries != 0 {
		t.Fatalf("%s losses=%d retries=%d", got.State, got.Losses, got.InfrastructureRetries)
	}
	if o := e.lastObs(); o.Outcome != contract.OutcomeHostFault {
		t.Fatal("refusal not learned as a host fault")
	}
}

// A launch refused deterministically (here a failed environment build)
// twice running on the only machine that can run the job fails the job,
// instead of being granted again on every pass (seen live: 862 attempts in
// about a minute).
func TestEnvironmentBuildFailingEverywhereFailsTheJob(t *testing.T) {
	e := newEnv(t)
	j := e.submit(spec("x"))
	e.checkin("m1", "s1")
	refusals := 0
	for i := 0; i < 6 && !e.job(j.ID).State.Terminal(); i++ {
		e.tick()
		if st := find(e.checkin("m1", "s1"), contract.ActStart); st != nil {
			e.checkin("m1", "s1", contract.AttemptReport{Ref: st.Ref, Phase: contract.PhaseRefused,
				Cause: &contract.Cause{Operation: "launch", Class: "host", Code: "environment_failed"}})
			refusals++
		}
	}
	if got := e.job(j.ID); got.State != contract.StateFailed || got.DiagnosticCode != "environment_failed" || refusals != 2 {
		t.Fatalf("%s %q after %d refusals", got.State, got.DiagnosticCode, refusals)
	}
}

func TestRestartWaitsForReportsAndKeepsKeys(t *testing.T) {
	e := newEnv(t)
	s := spec("x")
	s.SubmissionKey = "k"
	j := e.submit(s)
	r := e.start("m1", "s1")
	e.reopen() // the queue process stopped mid-flight
	if v, _ := e.q.View(e.ctx); len(v.Machines) != 1 || v.Machines[0].Silent {
		t.Fatalf("machine silent before the restart grace: %+v", v.Machines) // seen live: alerts for every machine
	}
	e.clock.Advance(30 * time.Second)
	e.tick()
	if got := e.job(j.ID); got.State != contract.StateRunning || got.Losses != 0 {
		t.Fatalf("requeued before the restart grace: %s", got.State)
	}
	if again := e.submit(s); again.ID != j.ID {
		t.Fatal("keyed replay after restart made a new job")
	}
	e.checkin("m1", "s1", running(r)) // the worker reports: nothing moves
	e.clock.Advance(40 * time.Second)
	e.checkin("m1", "s1", running(r))
	e.tick()
	if got := e.job(j.ID); got.State != contract.StateRunning {
		t.Fatalf("reported attempt requeued: %s", got.State)
	}
	// A restarted worker adopts its attempt with previous_session.
	inv := inventory
	reply, err := e.q.Checkin(e.ctx, contract.Checkin{Machine: "m1", Session: "s2", PreviousSession: "s1", Inventory: &inv, Attempts: []contract.AttemptReport{running(r)}})
	if err != nil || len(reply.Stale) != 0 {
		t.Fatalf("%+v %v", reply, err)
	}
	if err := e.complete("m1", "s2", r, true, "", nil); err != nil {
		t.Fatalf("adopted attempt result refused: %v", err)
	}
}

func TestSecondWorkerOnOneMachineIsRefused(t *testing.T) {
	e := newEnv(t)
	e.checkin("m1", "s1")
	inv := inventory
	if _, err := e.q.Checkin(e.ctx, contract.Checkin{Machine: "m1", Session: "s2", Inventory: &inv}); code(err) != "machine_session_conflict" {
		t.Fatalf("second worker: %v", err)
	}
}

func TestBlockedStatNeverBlocksCheckins(t *testing.T) {
	e := newEnv(t)
	e.submit(spec("x"))
	r := e.start("m1", "s1")
	e.blobs.add(ref(1))
	e.blobs.mu.Lock()
	e.blobs.block = make(chan struct{})
	e.blobs.mu.Unlock()
	done := make(chan error, 1)
	go func() { done <- e.complete("m1", "s1", r, true, "", contract.FileManifest{"o": ref(1)}) }()
	for {
		e.blobs.mu.Lock()
		n := e.blobs.stats
		e.blobs.mu.Unlock()
		if n > 0 {
			break
		}
		time.Sleep(time.Millisecond)
	}
	checked := make(chan struct{})
	go func() { e.checkin("m2", "t1"); close(checked) }()
	select {
	case <-checked:
	case <-time.After(5 * time.Second):
		t.Fatal("a check-in waited behind a blocked Stat")
	}
	close(e.blobs.block)
	if err := <-done; err != nil {
		t.Fatal(err)
	}
}

func TestSubmitValidationCodes(t *testing.T) {
	e := newEnv(t)
	two := 2
	for name, c := range map[string]struct {
		mut  func(*contract.Spec)
		code string
	}{
		"checkpoint":  {func(s *contract.Spec) { s.Resumable = true }, contract.CodeCheckpointPolicy},
		"worker_data": {func(s *contract.Spec) { s.Advanced = &contract.Advanced{WorkerData: "keep"} }, "job_worker_data_unsupported"},
		"platform":    {func(s *contract.Spec) { s.Needs.Platform.Required = []string{"tpu"} }, "job_platform_invalid"},
		"pin":         {func(s *contract.Spec) { s.Advanced = &contract.Advanced{Pin: &contract.Pin{Host: "h"}} }, "job_placement_invalid"},
		"execution":   {func(s *contract.Spec) { s.Run.Command = nil }, "job_execution_invalid"},
		"gpu_count":   {func(s *contract.Spec) { s.Needs.GPU = &contract.GPUSelection{Count: &two} }, "gpu_count_unsupported"},
		"key":         {func(s *contract.Spec) { s.SubmissionKey = "bad key" }, contract.CodeSubmissionInvalid},
		"file":        {func(s *contract.Spec) { s.Files = contract.FileManifest{"x": ref(9)} }, contract.CodeArtifactUnknown},
	} {
		s := spec("x")
		c.mut(&s)
		if _, err := e.q.Submit(e.ctx, contract.SubmitRequest{Spec: s}); code(err) != c.code {
			t.Errorf("%s: got %v, want %s", name, err, c.code)
		}
	}
	s := spec("x")
	s.Advanced = &contract.Advanced{Pin: &contract.Pin{Host: "m1", Reason: "data_residency: only box with the dataset"}}
	j := e.submit(s)
	if len(j.Spec.AllowedMachines) != 1 || j.Spec.RequirementReasons["host"] == "" || j.Spec.Advanced != nil {
		t.Fatalf("pin not folded: %+v", j.Spec)
	}
}

func TestCondemnedFileRefusesRacingSubmit(t *testing.T) {
	e := newEnv(t)
	e.blobs.add(ref(5))
	e.blobs.add(ref(6))
	// A live job's stored shared input is held however old (the import dry
	// run found retention deleting these for unfinished jobs).
	shared := spec("y")
	shared.SharedInputs = map[string]contract.SharedInput{"corpus": {SHA256: ref(6).SHA256, SizeBytes: 6}}
	e.submit(shared)
	s := spec("x")
	s.Files = contract.FileManifest{"in": ref(5)}
	j := e.submit(s)
	e.q.Cancel(e.ctx, j.ID)
	e.clock.Advance(73 * time.Hour)
	condemned, err := e.q.CondemnFiles(e.ctx, e.clock.Now().Add(-72*time.Hour))
	if err != nil || len(condemned) != 1 || condemned[0] != ref(5) {
		t.Fatalf("%v %v", condemned, err)
	}
	if _, err := e.q.Submit(e.ctx, contract.SubmitRequest{Spec: s}); code(err) != "file_store_busy" {
		t.Fatalf("racing submit: %v", err)
	}
	e.q.CondemnFiles(e.ctx, time.Time{}) // bytes removed; the window ends
	if _, err := e.q.Submit(e.ctx, contract.SubmitRequest{Spec: s}); err != nil {
		t.Fatalf("re-uploaded file refused: %v", err)
	}
	live, _ := e.q.CondemnFiles(e.ctx, e.clock.Now().Add(time.Hour))
	if len(live) != 0 {
		t.Fatal("a live job's input was condemned")
	}
}

// A result or checkpoint naming bytes stored long ago (an upload the store
// deduplicated) races the sweep: condemnation lands while the queue checks
// the bytes outside its lock. The commit refuses it as retryable instead of
// accepting files the sweep then removes; sent again, it is accepted.
func TestCondemnedFileRefusesRacingResultAndCheckpoint(t *testing.T) {
	e := newEnv(t)
	s := spec("x")
	s.Resumable, s.CheckpointPolicy = true, "local_files"
	e.submit(s)
	r := e.start("m1", "s1")
	stored := func(refs ...contract.FileRef) {
		for _, f := range refs {
			e.blobs.add(f)
			e.q.FileStored(e.ctx, f)
		}
	}
	// race runs write with condemnation landing during its byte check.
	race := func(condemn bool, write func() error) error {
		e.blobs.mu.Lock()
		e.blobs.block, e.blobs.stats = make(chan struct{}), 0
		e.blobs.mu.Unlock()
		done := make(chan error, 1)
		go func() { done <- write() }()
		for e.blobs.mu.Lock(); e.blobs.stats == 0; e.blobs.mu.Lock() {
			e.blobs.mu.Unlock()
			time.Sleep(time.Millisecond)
		}
		block := e.blobs.block
		e.blobs.block = nil
		e.blobs.mu.Unlock()
		if condemn {
			if got, err := e.q.CondemnFiles(e.ctx, e.clock.Now().Add(-72*time.Hour)); err != nil || len(got) == 0 {
				t.Fatalf("condemned %v %v", got, err)
			}
		}
		close(block)
		return <-done
	}
	save := func() error {
		_, err := e.q.PublishCheckpoint(e.ctx, contract.CheckpointPublication{Ref: r, Machine: "m1", Session: "s1", Marker: ref(9),
			Checkpoint: contract.FileCheckpoint{Generation: 1, Files: contract.FileManifest{"generation-1/w": ref(8)}}})
		return err
	}
	result := func() error {
		return e.complete("m1", "s1", r, true, contract.OutcomeAccepted, contract.FileManifest{"out": ref(7)})
	}

	stored(ref(8), ref(9))
	e.clock.Advance(73 * time.Hour)
	if err := race(true, save); code(err) != contract.CodeFileStoreBusy || e.stored(r.Job).Checkpoint != nil {
		t.Fatalf("racing checkpoint: %v", err)
	}
	e.q.CondemnFiles(e.ctx, time.Time{}) // bytes removed; the worker uploads them again
	stored(ref(8), ref(9))
	if err := race(false, save); err != nil {
		t.Fatalf("checkpoint sent again: %v", err)
	}

	stored(ref(7))
	e.clock.Advance(73 * time.Hour)
	if err := race(true, result); code(err) != contract.CodeFileStoreBusy || e.job(r.Job).State.Terminal() {
		t.Fatalf("racing result: %v", err)
	}
	e.q.CondemnFiles(e.ctx, time.Time{})
	stored(ref(7))
	if err := race(false, result); err != nil || e.job(r.Job).State != contract.StateSucceeded {
		t.Fatalf("result sent again: %v", err)
	}
}

func TestWaitWakesOnRevision(t *testing.T) {
	e := newEnv(t)
	j := e.submit(spec("x"))
	got := make(chan contract.WaitReply, 1)
	go func() {
		r, _ := e.q.Wait(context.Background(), contract.WaitRequest{IDs: []string{j.ID}, After: map[string]uint64{j.ID: e.job(j.ID).Revision}, Seconds: 60})
		got <- r
	}()
	time.Sleep(20 * time.Millisecond)
	e.q.Cancel(e.ctx, j.ID)
	select {
	case r := <-got:
		if r.Jobs[0].State != contract.StateCancelled {
			t.Fatalf("%+v", r)
		}
	case <-time.After(5 * time.Second):
		t.Fatal("wait did not wake")
	}
}

func TestEventsReplayFromSequence(t *testing.T) {
	e := newEnv(t)
	j := e.submit(spec("x"))
	ctx, cancel := context.WithCancel(e.ctx)
	defer cancel()
	ch, _ := e.q.Events(ctx, 0)
	select {
	case ev := <-ch:
		if ev.Kind != "job" || ev.Job != j.ID || ev.Seq == 0 {
			t.Fatalf("%+v", ev)
		}
	case <-time.After(5 * time.Second):
		t.Fatal("no replayed event")
	}
}

// A reader that falls more than its buffers behind keeps its stream and
// receives every commit, in order, from the change log, then live ones.
func TestSlowEventReaderCatchesUpWithoutGaps(t *testing.T) {
	e := newEnv(t)
	ctx, cancel := context.WithCancel(e.ctx)
	defer cancel()
	v, _ := e.q.View(ctx)
	ch, err := e.q.Events(ctx, v.Seq)
	if err != nil {
		t.Fatal(err)
	}
	var want []string
	for range 1200 { // more job commits than the live and out buffers hold, while nobody reads
		want = append(want, e.submit(spec("x")).ID)
	}
	next := func() contract.Event {
		t.Helper()
		select {
		case ev, ok := <-ch:
			if !ok {
				t.Fatal("stream closed after falling behind")
			}
			return ev
		case <-time.After(5 * time.Second):
			t.Fatal("no event")
		}
		return contract.Event{}
	}
	var got []string
	seen := map[string]bool{}
	for last := uint64(0); len(got) < len(want); {
		ev := next()
		if ev.Seq < last {
			t.Fatalf("out of order: %d after %d", ev.Seq, last)
		}
		last = ev.Seq
		if ev.Kind == "job" && !seen[ev.Job] {
			seen[ev.Job] = true
			got = append(got, ev.Job)
		}
	}
	if !slices.Equal(got, want) {
		t.Fatal("job events skipped or reordered")
	}
	e.q.Cancel(e.ctx, want[0])
	for ev := next(); ev.Job != want[0] || ev.State != contract.StateCancelled; ev = next() {
	}
}

func TestPolicyRevisionAndLedger(t *testing.T) {
	e := newEnv(t)
	doc := []byte("version: 1\ntiers:\n  - name: all\n    selectors: [\"*/*\"]\nprojects:\n  p: {weight: 2, max_concurrent: 3}\n")
	if _, err := e.q.SetPolicy(e.ctx, doc, 5); code(err) != contract.CodePolicyRevision {
		t.Fatalf("stale revision: %v", err)
	}
	p, err := e.q.SetPolicy(e.ctx, doc, 0)
	if err != nil || p.Revision != 1 || p.Weights["p"] != 2 || p.Limits["p"] != 3 {
		t.Fatalf("%+v %v", p, err)
	}
	if _, err := e.q.SetPolicy(e.ctx, []byte("version: 1\ntiers: []\nbogus: 1\n"), 1); err == nil {
		t.Fatal("unknown field accepted")
	}
	j := e.submit(spec("x"))
	e.q.Cancel(e.ctx, j.ID)
	page, err := e.q.Ledger(e.ctx, j.ID, 0, -1, 10)
	if err != nil || len(page.Entries) < 2 || page.Entries[len(page.Entries)-1].State != string(contract.StateCancelled) {
		t.Fatalf("%+v %v", page, err)
	}
	if err := e.q.SetSetting(e.ctx, "release", []byte(`{"v":1}`)); err != nil {
		t.Fatal(err)
	}
	if v, _ := e.q.Setting(e.ctx, "release"); string(v) != `{"v":1}` {
		t.Fatalf("setting %s", v)
	}
}

func TestHostMaintenanceStopsAndReportsQuiescence(t *testing.T) {
	e := newEnv(t)
	j := e.submit(spec("x"))
	r := e.start("m1", "s1")
	hs, err := e.q.SetHostOff(e.ctx, contract.HostOff{Machine: "m1", Off: true, Stop: true, Reason: "v7 cutover"})
	if err != nil || hs.Off != "v7 cutover" || hs.Quiescent {
		t.Fatalf("%+v %v", hs, err)
	}
	if find(e.checkin("m1", "s1", running(r)), contract.ActStop) == nil {
		t.Fatal("no maintenance stop")
	}
	e.checkin("m1", "s1", contract.AttemptReport{Ref: r, Phase: contract.PhaseReleased, Started: true})
	e.checkin("m1", "s1")
	if hs, _ := e.q.HostState(e.ctx, "m1"); !hs.Quiescent {
		t.Fatalf("%+v", hs)
	}
	if got := e.job(j.ID); got.State != contract.StateQueued || got.Losses != 0 {
		t.Fatalf("%s", got.State)
	}
	e.tick()
	if find(e.checkin("m1", "s1"), contract.ActStart) != nil {
		t.Fatal("work started on a machine that is off")
	}
}

// rankPlanner is fakePlanner in rank order (tier, then ID), with a hook
// that runs while a pass plans, outside the queue lock.
type rankPlanner struct {
	inner  *fakePlanner
	during func(contract.Snapshot)
	limit  bool // hold jobs whose project is at its policy limit
}

func (p *rankPlanner) Plan(s contract.Snapshot) contract.Plan {
	p.during(s)
	if p.limit {
		running := map[string]int{}
		for _, j := range s.Jobs {
			if j.Running != nil {
				running[j.Project]++
			}
		}
		s.Jobs = slices.DeleteFunc(slices.Clone(s.Jobs), func(j contract.JobView) bool {
			limit, ok := s.Policy.Limits[j.Project]
			if ok && j.Running == nil && j.State == contract.StateQueued && running[j.Project] >= limit {
				return true
			}
			return false
		})
	}
	slices.SortStableFunc(s.Jobs, func(a, b contract.JobView) int {
		return cmp.Compare(s.Policy.Tier(a.Project, a.Class), s.Policy.Tier(b.Project, b.Class))
	})
	return p.inner.Plan(s)
}

// MY-70: a production job submitted while a pass plans an experiment onto
// the only free machine is not overtaken by that pass's obsolete plan.
func TestObsoletePlanNeverStartsLowerRankAheadOfProduction(t *testing.T) {
	e := newEnv(t)
	prod := spec("serve")
	prod.Class = "production"
	var mu sync.Mutex
	var prodID string
	var submitErr error
	e.cfg.Planner = &rankPlanner{inner: e.planner, during: func(s contract.Snapshot) {
		mu.Lock()
		defer mu.Unlock()
		if prodID == "" && submitErr == nil && len(s.Jobs) == 1 {
			var j contract.Job
			j, submitErr = e.q.Submit(e.ctx, contract.SubmitRequest{Spec: prod})
			prodID = j.ID
		}
	}}
	e.reopen()
	e.checkin("m1", "s1")
	exp := e.submit(spec("exp"))
	e.tick()
	e.tick()
	mu.Lock()
	if submitErr != nil || prodID == "" {
		t.Fatalf("production submit during the pass: %q %v", prodID, submitErr)
	}
	mu.Unlock()
	d := find(e.checkin("m1", "s1"), contract.ActStart)
	if d == nil || d.Ref.Job != prodID {
		t.Fatalf("start %+v; production %s, experiment %s", d, prodID, exp.ID)
	}
	if got := e.job(exp.ID); got.State != contract.StateQueued {
		t.Fatalf("experiment %s", got.State)
	}
}

// Packages core and store read time only through contract.Clock.
func TestClockLint(t *testing.T) {
	banned := map[string]bool{"Now": true, "Sleep": true, "After": true, "Tick": true, "NewTicker": true, "NewTimer": true, "AfterFunc": true}
	for _, dir := range []string{".", "../store"} {
		files, _ := filepath.Glob(filepath.Join(dir, "*.go"))
		for _, f := range files {
			if strings.HasSuffix(f, "_test.go") {
				continue
			}
			src, err := os.ReadFile(f)
			if err != nil {
				t.Fatal(err)
			}
			file, err := parser.ParseFile(token.NewFileSet(), f, src, 0)
			if err != nil {
				t.Fatal(err)
			}
			ast.Inspect(file, func(n ast.Node) bool {
				if sel, ok := n.(*ast.SelectorExpr); ok {
					if x, ok := sel.X.(*ast.Ident); ok && x.Name == "time" && banned[sel.Sel.Name] {
						t.Errorf("%s uses time.%s", f, sel.Sel.Name)
					}
				}
				return true
			})
		}
	}
}

// A leaving machine is told so on every check-in, so its worker can exit
// once it holds nothing; a new worker session rejoins (the menu-bar On).
func TestLeaveIsToldUntilANewSession(t *testing.T) {
	e := newEnv(t)
	e.checkin("m1", "s1")
	if _, err := e.q.Leave(e.ctx, "m1", true); err != nil {
		t.Fatal(err)
	}
	if r := e.checkin("m1", "s1"); !r.Leaving {
		t.Fatal("a leaving machine was not told")
	}
	e.clock.Advance(time.Minute) // the exited worker's session lapses
	if r := e.checkin("m1", "s2"); r.Leaving {
		t.Fatal("a new worker session is still leaving")
	}
}

// B4: a restarted worker's rebind committed, and it died before custody
// named its session. Its successors name a session the queue replaced; the
// queue still hands them the attempt and accepts its held result.
func TestRestartBeforeCustodyUpdateKeepsTheResult(t *testing.T) {
	e := newEnv(t)
	j := e.submit(spec("x"))
	r := e.start("m1", "s1")
	inv := inventory
	checkin := func(session, prev string, reports ...contract.AttemptReport) (contract.CheckinReply, error) {
		return e.q.Checkin(e.ctx, contract.Checkin{Machine: "m1", Session: session, PreviousSession: prev, Inventory: &inv, Attempts: reports})
	}
	exited := contract.AttemptReport{Ref: r, Phase: contract.PhaseExited, Started: true}
	for _, s := range [][2]string{{"s2", "s1"}, {"s3", "s1"}, {"s4", "s2"}} { // each dies before its custody update
		reply, err := checkin(s[0], s[1], exited)
		if err != nil || len(reply.Stale) != 0 {
			t.Fatalf("%s after %s: %+v %v", s[0], s[1], reply, err)
		}
		if s[0] == "s3" {
			e.reopen()
		}
	}
	if err := e.complete("m1", "s4", r, true, "", nil); err != nil {
		t.Fatalf("held result refused: %v", err)
	}
	if got := e.job(j.ID); got.State != contract.StateSucceeded {
		t.Fatalf("%s", got.State)
	}
	// Custody names s4 once it checks in without a previous session: the
	// replaced sessions no longer pass for this machine's worker.
	if _, err := checkin("s4", ""); err != nil {
		t.Fatal(err)
	}
	if _, err := checkin("s5", "s1"); code(err) != "machine_session_conflict" {
		t.Fatalf("a settled lineage still admitted: %v", err)
	}
}

// An active fan-out parent holds its finished pieces' outputs: a piece that
// finished longer than retention ago still reaches the parent's result.
func TestActiveParentHoldsFinishedPieceOutputs(t *testing.T) {
	e := newEnv(t)
	parent := spec("split")
	parent.Outputs = map[string]string{"out.txt": "out.txt"}
	parent.FanOut = &contract.FanOut{Pieces: []contract.FanOutPiece{{Key: "a", Args: []string{"1"}}, {Key: "b", Args: []string{"2"}}}}
	pj := e.submit(parent)
	e.blobs.add(ref(7), ref(8))
	first := e.start("m1", "s1")
	if err := e.complete("m1", "s1", first, true, "", contract.FileManifest{"out.txt": ref(7)}); err != nil {
		t.Fatal(err)
	}
	e.reopen() // the hold survives a queue restart
	e.clock.Advance(73 * time.Hour)
	condemned, err := e.q.CondemnFiles(e.ctx, e.clock.Now().Add(-72*time.Hour))
	if err != nil || slices.Contains(condemned, ref(7)) {
		t.Fatalf("a finished piece's output condemned under its active parent: %v %v", condemned, err)
	}
	second := e.start("m1", "s1")
	if err := e.complete("m1", "s1", second, true, "", contract.FileManifest{"out.txt": ref(8)}); err != nil {
		t.Fatal(err)
	}
	got := e.job(pj.ID)
	if got.State != contract.StateSucceeded || len(got.OutputRefs) != 2 {
		t.Fatalf("parent %s outputs %v", got.State, got.OutputRefs)
	}
	if live, _ := e.q.CondemnFiles(e.ctx, e.clock.Now().Add(-72*time.Hour)); slices.Contains(live, ref(7)) {
		t.Fatal("the finished parent's result lost its retention")
	}
}

// A production job's relative start window pauses while it waits for the
// release of work stopped for it: a three-minute save does not fail it. The
// window binds again from the grant.
func TestProductionWindowPausesWhileItsPreemptionSaves(t *testing.T) {
	e := newEnv(t)
	e.cfg.Planner = &rankPlanner{inner: e.planner, during: func(contract.Snapshot) {}}
	e.reopen()
	exp := spec("train")
	exp.Resumable, exp.CheckpointPolicy = true, "local_files"
	e.submit(exp)
	r := e.start("m1", "s1")
	p := spec("serve")
	p.Class = "production"
	prod := e.submit(p)
	e.planner.stop(contract.Stop{Ref: r, Cause: contract.StopPreempt, Save: true, Grace: 15 * time.Minute, For: prod.ID})
	e.tick()
	if find(e.checkin("m1", "s1", running(r)), contract.ActStop) == nil {
		t.Fatal("no preemption stop")
	}
	for range 6 { // the save takes three minutes
		e.clock.Advance(30 * time.Second)
		e.checkin("m1", "s1", running(r))
		e.tick()
	}
	if got := e.job(prod.ID); got.State != contract.StateQueued {
		t.Fatalf("production %s %s while its preemption saved", got.State, got.DiagnosticCode)
	}
	e.checkin("m1", "s1", contract.AttemptReport{Ref: r, Phase: contract.PhaseReleased, Started: true})
	e.tick()
	if d := find(e.checkin("m1", "s1"), contract.ActStart); d == nil || d.Ref.Job != prod.ID {
		t.Fatalf("start %+v, want production", d)
	}
	for range 6 { // granted, never started: the window binds again
		e.clock.Advance(30 * time.Second)
		e.checkin("m1", "s1")
		e.tick()
	}
	if got := e.job(prod.ID); got.State != contract.StateFailed || got.DiagnosticCode != "start_deadline_exceeded" {
		t.Fatalf("a granted production job that never started: %s %s", got.State, got.DiagnosticCode)
	}
}

// hookPlanner is fakePlanner with a hook that runs while a pass plans,
// outside the queue lock, and one that edits the plan.
type hookPlanner struct {
	inner  *fakePlanner
	during func(contract.Snapshot)
	edit   func(*contract.Plan)
}

func (p *hookPlanner) Plan(s contract.Snapshot) contract.Plan {
	p.during(s)
	out := p.inner.Plan(s)
	p.edit(&out)
	return out
}

// The plan commit refuses a start on a device an operator took off after
// the snapshot.
func TestPlanCommitRefusesStartOnDeviceTakenOff(t *testing.T) {
	e := newEnv(t)
	var once sync.Once
	e.cfg.Planner = &hookPlanner{inner: e.planner,
		during: func(s contract.Snapshot) {
			if len(s.Jobs) > 0 {
				once.Do(func() { e.q.SetHostOff(e.ctx, contract.HostOff{Machine: "m1", Device: "gpu0", Off: true}) })
			}
		},
		edit: func(p *contract.Plan) {
			for i := range p.Starts {
				p.Starts[i].Devices = []string{"gpu0"}
			}
		}}
	e.reopen()
	e.checkin("m1", "s1")
	j := e.submit(spec("x"))
	e.tick()
	if d := find(e.checkin("m1", "s1"), contract.ActStart); d != nil {
		t.Fatalf("started on a device taken off: %+v", d)
	}
	if got := e.job(j.ID); got.State != contract.StateQueued {
		t.Fatalf("%s", got.State)
	}
}

// The plan commit drops a preemption whose production job was cancelled
// after the snapshot: nothing waits for the room it would free.
func TestPlanCommitDropsPreemptionForCancelledJob(t *testing.T) {
	e := newEnv(t)
	var mu sync.Mutex
	var victim contract.AttemptRef
	var prodID string
	cancelled := false // this pass cancelled the production job while it planned
	e.cfg.Planner = &hookPlanner{inner: e.planner,
		during: func(contract.Snapshot) {
			mu.Lock()
			id := prodID
			mu.Unlock()
			if id != "" {
				_, err := e.q.Cancel(e.ctx, id)
				mu.Lock()
				cancelled = err == nil
				mu.Unlock()
			}
		},
		edit: func(p *contract.Plan) {
			mu.Lock()
			defer mu.Unlock()
			if cancelled {
				cancelled = false
				p.Stops = append(p.Stops, contract.Stop{Ref: victim, Cause: contract.StopPreempt, Save: true, Grace: time.Minute, For: prodID})
			}
		}}
	e.reopen()
	exp := spec("train")
	exp.Resumable, exp.CheckpointPolicy = true, "local_files"
	ej := e.submit(exp)
	r := e.start("m1", "s1")
	p := spec("serve")
	p.Class = "production"
	mu.Lock()
	victim = r
	mu.Unlock()
	pj := e.submit(p)
	mu.Lock()
	prodID = pj.ID
	mu.Unlock()
	e.tick()
	if d := find(e.checkin("m1", "s1", running(r)), contract.ActStop); d != nil {
		t.Fatalf("stopped for a cancelled job: %+v", d)
	}
	if got := e.job(ej.ID); got.State != contract.StateRunning {
		t.Fatalf("experiment %s", got.State)
	}
}

// Log pruning reads only what it deletes: the reviewer's case of 100,000
// recent rows for a finished job costs nothing, an old job's logs go in
// bounded batches, and the cursor survives a restart.
func TestPruneLogsIsBoundedByWhatItDeletes(t *testing.T) {
	e := newEnv(t)
	old := e.submit(spec("x"))
	e.q.Cancel(e.ctx, old.ID)
	e.clock.Advance(time.Hour)
	recent := e.submit(spec("y"))
	e.q.Cancel(e.ctx, recent.ID)
	appendLogs := func(job string, n int) {
		at := *e.stored(job).FinishedAt
		if _, err := e.q.db.Write(func(tx *store.Tx) error {
			for i := range n {
				if _, err := tx.Append(store.Logs, store.LogRow{Job: job, At: at, Text: "line"}, job, at.Add(-time.Duration(i)).UnixNano()); err != nil {
					return err
				}
			}
			return nil
		}); err != nil {
			t.Fatal(err)
		}
	}
	appendLogs(old.ID, 2*pruneBatch+500)
	appendLogs(recent.ID, 100_000)
	logs := func(job string) (n int) {
		e.q.db.Read(func(tx *store.Tx) (err error) { n, err = tx.Count(store.Logs, "job = ?", job); return })
		return n
	}
	// The old job finished past retention; the recent one inside it.
	e.clock.Advance(e.cfg.FileRetention - 30*time.Minute)
	var writes []store.Commit
	e.q.db.Subscribe(func(c store.Commit) { writes = append(writes, c) })
	if err := e.q.prune(); err != nil {
		t.Fatal(err)
	}
	if n := logs(old.ID); n != 0 {
		t.Fatalf("old job keeps %d log rows", n)
	}
	if n := logs(recent.ID); n != 100_000 {
		t.Fatalf("recent job has %d log rows, want 100000", n)
	}
	if len(writes) != 3 { // 1000 + 1000 + the last 500 with the cursor
		t.Fatalf("%d prune writes, want 3", len(writes))
	}
	writes = nil
	if err := e.q.prune(); err != nil || len(writes) != 0 {
		t.Fatalf("a pass with nothing past retention wrote %d times: %v", len(writes), err)
	}
	e.reopen()
	e.clock.Advance(time.Hour)
	if err := e.q.prune(); err != nil {
		t.Fatal(err)
	}
	if n := logs(recent.ID); n != 0 {
		t.Fatalf("recent job keeps %d log rows once past retention", n)
	}
	var cur logCursor
	e.q.db.Read(func(tx *store.Tx) error { _, err := tx.Get(store.Settings, logCursorSetting, &cur); return err })
	if cur.Job != recent.ID {
		t.Fatalf("cursor %+v", cur)
	}
}

// A stored job the variant compiler now refuses (here: an imported r6.77 job
// whose locked environment arrived without its files, found by the cutover
// dry run) waits with the compiler's refusal as its reason, never a bare
// cant_run_anywhere.
func TestRefusedSpecWaitsWithTheRefusal(t *testing.T) {
	e := newEnv(t)
	j := e.submit(spec("x"))
	e.cfg.Variants = func(contract.Spec, *contract.Extension) ([]contract.Variant, error) {
		return nil, &contract.APIError{Status: 400, Code: "job_environment_invalid", Message: "environment.lock_file must travel with the job"}
	}
	e.reopen()
	e.tick()
	got := e.job(j.ID)
	if got.Hold == nil || got.Hold.Kind != contract.ReasonCantRunAnywhere || !strings.Contains(got.Hold.Detail, "job_environment_invalid") {
		t.Fatalf("hold %+v", got.Hold)
	}
}

// limitPlanner is rankPlanner that also holds a job whose project is at its
// policy limit, as the planner does (MY-70's admission input).
func limitPlanner(inner *fakePlanner, during func(contract.Snapshot)) contract.Planner {
	return &rankPlanner{inner: inner, during: during, limit: true}
}

// MY-30/MY-70: a production job held by its project limit becomes eligible
// while a pass plans; that pass's start of lower-tier work on the
// production job's only machine does not stand.
func TestObsoletePlanNeverStartsLowerTierWhenALimitOpens(t *testing.T) {
	e := newEnv(t)
	var mu sync.Mutex
	var held, done bool
	var holder contract.AttemptRef
	var exp string
	e.cfg.Planner = limitPlanner(e.planner, func(s contract.Snapshot) {
		mu.Lock()
		defer mu.Unlock()
		if done || exp == "" {
			return
		}
		for _, j := range s.Jobs {
			if j.ID == exp && j.State == contract.StateQueued && j.Running == nil {
				done = true
				held = e.complete("m1", "s1", holder, true, "", nil) == nil
			}
		}
	})
	e.reopen()
	doc := []byte("version: 1\ntiers:\n  - name: prod\n    selectors: [\"prod/*\"]\n  - name: rest\n    selectors: [\"*/*\"]\nprojects:\n  prod: {max_concurrent: 1}\n")
	if _, err := e.q.SetPolicy(e.ctx, doc, 0); err != nil {
		t.Fatal(err)
	}
	e.checkin("m2", "s2")
	a := spec("a")
	a.Project, a.AllowedMachines = "prod", []string{"m1"}
	e.submit(a)
	r := e.start("m1", "s1")
	p := spec("p")
	p.Project, p.Class, p.AllowedMachines = "prod", "production", []string{"m2"}
	prod := e.submit(p)
	x := spec("x")
	x.Project = "exp"
	mu.Lock()
	holder = r
	exp = e.submit(x).ID
	mu.Unlock()
	e.tick()
	e.tick()
	mu.Lock()
	if !held {
		t.Fatal("the production project's running job did not finish during the pass")
	}
	mu.Unlock()
	d := find(e.checkin("m2", "s2"), contract.ActStart)
	if d == nil || d.Ref.Job != prod.ID {
		t.Fatalf("start %+v; production %s, experiment %s", d, prod.ID, exp)
	}
}

// MY-30/MY-70: a policy edit that reverses tier order while a pass plans
// voids that pass's stop for a beneficiary now ranked below its victim.
func TestObsoletePlanNeverStopsForANowLowerTier(t *testing.T) {
	e := newEnv(t)
	first := []byte("version: 1\ntiers:\n  - name: a\n    selectors: [\"a/*\"]\n  - name: rest\n    selectors: [\"*/*\"]\n")
	second := []byte("version: 1\ntiers:\n  - name: v\n    selectors: [\"v/*\"]\n  - name: rest\n    selectors: [\"*/*\"]\n")
	var mu sync.Mutex
	var armed bool
	var edit error
	e.cfg.Planner = &rankPlanner{inner: e.planner, during: func(s contract.Snapshot) {
		mu.Lock()
		defer mu.Unlock()
		if armed {
			armed = false
			_, edit = e.q.SetPolicy(e.ctx, second, s.Policy.Revision)
		}
	}}
	e.reopen()
	if _, err := e.q.SetPolicy(e.ctx, first, 0); err != nil {
		t.Fatal(err)
	}
	v := spec("v")
	v.Project = "v"
	e.submit(v)
	r := e.start("m1", "s1")
	b := spec("b")
	b.Project, b.AllowedMachines = "a", []string{"m1"}
	ben := e.submit(b)
	e.tick()
	mu.Lock()
	armed = true
	mu.Unlock()
	e.planner.stop(contract.Stop{Ref: r, Cause: contract.StopRank, Save: true, For: ben.ID})
	e.tick()
	mu.Lock()
	if edit != nil || armed {
		t.Fatalf("policy edit during the pass: armed %v, %v", armed, edit)
	}
	mu.Unlock()
	if d := find(e.checkin("m1", "s1", running(r)), contract.ActStop); d != nil {
		t.Fatalf("stale stop applied: %+v", d)
	}
}

// §3.5: a save in the Python helper's PyTorch format (generation-N/
// myce-torch.pt alone beside its verified marker) resumes on any eligible
// target; any other save stays on the target that wrote it unless
// resume_compatibility lists more (#2853 blocker 9).
func TestPortableHelperSaveResumesOnAnyTarget(t *testing.T) {
	e := newEnv(t)
	writer := contract.ExecutionTarget{OS: "linux", Arch: "amd64", Platform: "cuda"}
	save := func(files contract.FileManifest) []contract.ExecutionTarget {
		j := &store.Job{ID: "j", Spec: spec("train"), State: contract.StateQueued,
			Checkpoint: &store.Checkpoint{Generation: 3, Files: files, Target: writer}}
		e.q.mu.Lock()
		defer e.q.mu.Unlock()
		return e.q.jobView(j, nil).ResumeTargets
	}
	if got := save(contract.FileManifest{"generation-3/myce-torch.pt": ref(1)}); got != nil {
		t.Fatalf("portable helper save held to %v", got)
	}
	for _, files := range []contract.FileManifest{
		{"generation-3/model.bin": ref(1)},
		{"generation-3/myce-torch.pt": ref(1), "generation-3/rng.bin": ref(2)},
		{"generation-2/myce-torch.pt": ref(1)},
	} {
		if got := save(files); len(got) != 1 || got[0] != writer {
			t.Fatalf("%v resumes on %v, want only its writer", files, got)
		}
	}
}
