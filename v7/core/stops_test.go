package core

import (
	"testing"
	"time"

	"mycelium/v7/contract"
)

func TestOrdinaryStopFaultSettlement(t *testing.T) {
	for _, tc := range []struct {
		name    string
		outcome contract.Outcome
		fault   *contract.Cause
		want    string
		losses  int
	}{
		{name: "undelivered exit 2 remains a command failure", outcome: contract.OutcomeJobFault,
			fault: &contract.Cause{Operation: "command", Class: "command_exit"}, want: "command_failed"},
		{name: "undelivered wall limit retains its cause", outcome: contract.OutcomeJobFault,
			fault: &contract.Cause{Operation: "run", Class: "job", Code: "wall_time_exceeded"}, want: "wall_time_exceeded"},
		{name: "old report charges a repeating launcher fault", outcome: contract.OutcomeHostFault,
			fault: &contract.Cause{Operation: "launch", Class: "host", Code: "launcher_failed"}, want: "infrastructure_retries_exhausted", losses: 3},
		{name: "delivered stop preserves typed repeating launcher fault", outcome: contract.OutcomePlanned,
			fault: &contract.Cause{Operation: "launch", Class: "host", Code: "launcher_failed"}, want: "infrastructure_retries_exhausted", losses: 3},
		{name: "delivered stop preserves a repeating output store fault", outcome: contract.OutcomePlanned,
			fault: &contract.Cause{Operation: "outputs", Class: "host", Code: "output_upload"}, want: "infrastructure_retries_exhausted", losses: 3},
		{name: "delivered stop preserves an independent forced exit", outcome: contract.OutcomePlanned,
			fault: &contract.Cause{Operation: "command", Class: "job", Code: "command_failed"}, want: "command_failed"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			e := newEnv(t)
			j := e.submit(spec("job"))
			for n := 0; n < max(tc.losses, 1); n++ {
				r := e.start("m1", "s1")
				e.planner.stop(contract.Stop{Ref: r, Cause: contract.StopMemory})
				e.tick()
				exit := 2
				res := contract.AttemptResult{Ref: r, Machine: "m1", Session: "s1", Released: true,
					Outcome: tc.outcome, ExitCode: &exit, Run: time.Second}
				if tc.outcome == contract.OutcomePlanned {
					res.Cause = &contract.Cause{Operation: "stop", Class: "planned", Code: string(contract.StopMemory)}
					res.ExitFault = tc.fault
				} else {
					res.Cause = tc.fault
				}
				if err := e.q.Complete(e.ctx, res); err != nil {
					t.Fatal(err)
				}
				// A RAM stop keeps the host fenced until a subsequent sample.
				e.clock.Advance(time.Second)
			}
			got := e.job(j.ID)
			if got.State != contract.StateFailed || got.DiagnosticCode != tc.want || got.Losses != tc.losses {
				t.Fatalf("state %s, diagnostic %q, losses %d", got.State, got.DiagnosticCode, got.Losses)
			}
			at := got.MemoryAttempts[len(got.MemoryAttempts)-1].Stop
			if at == nil || at.Outcome != tc.outcome {
				t.Fatalf("stop history = %+v", at)
			}
			if tc.outcome == contract.OutcomePlanned && (at.ExitFault == nil || at.ExitFault.Code != tc.fault.Code) {
				t.Fatalf("missing independent exit fault: %+v", at)
			}
		})
	}
}

func TestOrdinaryCancelClosesPublication(t *testing.T) {
	for _, tc := range []struct {
		name       string
		during     bool
		checkpoint bool
	}{
		{name: "cancel before checkpoint", checkpoint: true},
		{name: "cancel during checkpoint verification", checkpoint: true, during: true},
		{name: "cancel before result"},
		{name: "cancel during result verification", during: true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			e := newEnv(t)
			s := spec("job")
			s.Resumable, s.CheckpointPolicy = true, "local_files"
			j := e.submit(s)
			r := e.start("m1", "s1")
			if tc.checkpoint {
				for _, file := range []contract.FileRef{ref(1), ref(2)} {
					e.blobs.add(file)
					if err := e.q.FileStored(e.ctx, file); err != nil {
						t.Fatal(err)
					}
				}
			}
			cancel := func() {
				t.Helper()
				if _, err := e.q.Cancel(e.ctx, j.ID); err != nil {
					t.Fatal(err)
				}
			}
			publish := func() error {
				if tc.checkpoint {
					_, err := e.q.PublishCheckpoint(e.ctx, contract.CheckpointPublication{Ref: r, Machine: "m1", Session: "s1",
						Marker: ref(1), Checkpoint: contract.FileCheckpoint{Generation: 1,
							Files: contract.FileManifest{"generation-1/save": ref(2)}}})
					return err
				}
				return e.q.Complete(e.ctx, contract.AttemptResult{Ref: r, Machine: "m1", Session: "s1", Released: true,
					Outcome: contract.OutcomeAccepted, Success: true, Outputs: contract.FileManifest{"out": ref(3)},
					Kept: contract.FileManifest{"log": ref(4)}})
			}
			var err error
			if tc.during {
				block, entered := make(chan struct{}), make(chan struct{})
				e.blobs.mu.Lock()
				e.blobs.block, e.blobs.statEntered = block, entered
				e.blobs.mu.Unlock()
				done := make(chan error, 1)
				go func() { done <- publish() }()
				<-entered
				cancel()
				close(block)
				err = <-done
			} else {
				cancel()
				err = publish()
			}
			if tc.checkpoint {
				if code(err) != contract.CodeCheckpointCancelled || e.stored(j.ID).Checkpoint != nil {
					t.Fatalf("checkpoint after cancel = %v", err)
				}
				if err := e.complete("m1", "s1", r, false, contract.OutcomeCancelled, nil); err != nil {
					t.Fatal(err)
				}
			} else if err != nil {
				t.Fatal(err)
			}
			if got := e.stored(j.ID); got.State != contract.StateCancelled || got.Losses != 0 || len(got.Outputs) != 0 {
				t.Fatalf("cancelled job settled as %s with %d losses and %+v outputs", got.State, got.Losses, got.Outputs)
			}
		})
	}
}

func TestRefusalBeforeStopDeliveryRetainsCause(t *testing.T) {
	e := newEnv(t)
	j := e.submit(spec("job"))
	r := e.start("m1", "s1")
	e.planner.stop(contract.Stop{Ref: r, Cause: contract.StopRank})
	e.tick()
	e.checkin("m1", "s1", contract.AttemptReport{Ref: r, Phase: contract.PhaseRefused,
		Cause: &contract.Cause{Operation: "start", Class: "job", Code: "start_deadline_exceeded"}})
	if got := e.job(j.ID); got.State != contract.StateFailed || got.DiagnosticCode != "start_deadline_exceeded" || got.Losses != 0 {
		t.Fatalf("state %s diagnostic %q losses %d", got.State, got.DiagnosticCode, got.Losses)
	}
}

func TestEscalatedStopQueuePolicy(t *testing.T) {
	t.Run("three planned preemptions requeue with no loss", func(t *testing.T) {
		e := newEnv(t)
		j := e.submit(spec("job"))
		for range 3 {
			r := e.start("m1", "s1")
			e.planner.stop(contract.Stop{Ref: r, Cause: contract.StopPreempt})
			e.tick()
			if err := e.q.Complete(e.ctx, contract.AttemptResult{
				Ref: r, Machine: "m1", Session: "s1", Released: true,
				Outcome:  contract.OutcomePlanned,
				StopKind: contract.StopPreempt,
				Cause:    &contract.Cause{Operation: "stop", Class: "planned", Code: string(contract.StopPreempt)},
				Run:      time.Second,
			}); err != nil {
				t.Fatal(err)
			}
		}
		got := e.stored(j.ID)
		if got.State != contract.StateQueued || got.Losses != 0 || got.Preemptions != 3 {
			t.Fatalf("state=%s losses=%d preemptions=%d", got.State, got.Losses, got.Preemptions)
		}
	})

	t.Run("RAM-protection stop over fleet fails first time with memory_exceeds_fleet and capacity record", func(t *testing.T) {
		e := newEnv(t)
		j := e.submit(spec("job"))
		r := e.start("m1", "s1")
		const expected, overFleet = 8 << 30, 129 << 30
		if err := e.q.Complete(e.ctx, contract.AttemptResult{
			Ref: r, Machine: "m1", Session: "s1", Released: true,
			Outcome:      contract.OutcomePlanned,
			StopKind:     contract.StopMemory,
			MemoryStopAt: e.clock.Now(),
			Cause: &contract.Cause{
				Operation: "memory", Class: "planned",
				Code: contract.CauseMemoryOverExpected, RAMAtReserve: true,
			},
			Peaks: map[string]contract.PoolPeak{
				"ram": {Bytes: overFleet, Expected: expected, OverE: true},
			},
			Run: time.Second,
		}); err != nil {
			t.Fatal(err)
		}
		got := e.job(j.ID)
		if got.State != contract.StateFailed || got.Attempt != 1 || got.DiagnosticCode != "memory_exceeds_fleet" || got.Losses != 0 {
			t.Fatalf("state=%s attempt=%d diagnostic=%q losses=%d", got.State, got.Attempt, got.DiagnosticCode, got.Losses)
		}
		misses, err := e.q.CapacityHistory(e.clock.Now().Add(-time.Minute), e.clock.Now().Add(time.Minute))
		if err != nil {
			t.Fatal(err)
		}
		found := false
		for _, m := range misses {
			if m.Job == j.ID && m.Cause == contract.CapacityMemory {
				found = true
				break
			}
		}
		if !found {
			t.Fatalf("capacity misses = %+v, want CapacityMemory for %s", misses, j.ID)
		}
	})
}
