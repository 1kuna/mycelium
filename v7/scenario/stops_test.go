package scenario

import (
	"slices"
	"testing"
	"time"

	"mycelium/v7/contract"
)

func TestIntentionalStopsKeepCustodyAndPreserveOutcome(t *testing.T) {
	for _, tc := range []struct {
		kind  contract.StopCause
		apply string
	}{
		{contract.StopDrain, "drain"},
		{contract.StopMemory, "worker"},
		{contract.StopPreempt, "worker"},
		{contract.StopRank, "worker"},
		{contract.StopInteractiveTurn, "worker"},
		{contract.StopYield, "worker"},
		{contract.StopOwner, "worker"},
		{contract.StopLeave, "worker"},
		{contract.StopOff, "maintenance"},
		{contract.StopPause, "pause"},
		{contract.StopCancel, "cancel"},
	} {
		for _, resident := range []bool{false, true} {
			if tc.kind == contract.StopDrain && !resident {
				continue
			}
			name := "job"
			if resident {
				name = "resident"
			}
			t.Run(string(tc.kind)+"/"+name, func(t *testing.T) {
				f := newFleet(t, xpuHost)
				m := f.m[f.order[0]]
				stage := sized(gpu("resident", 4), 2)
				stage.Needs.Platform.Required = []string{"xpu"}
				stage.ExclusiveDevice = true
				var stalled contract.AttemptRef
				var task *contract.PipelineLease
				if resident {
					f.submit(pipelineSpec(1, stage, nil))
					f.until("first resident", func() bool { return len(m.running()) == 1 })
					stalled = m.running()[0]
					batch := m.pullPipeline(stalled)
					if len(batch.Tasks) != 1 {
						t.Fatalf("the first resident did not lease a task: %+v", batch)
					}
					task = &batch.Tasks[0]
				} else {
					s := stage
					s.Resumable, s.CheckpointPolicy = true, "local_files"
					j := f.submit(s)
					f.until("first job", m.runsAny(j.ID))
					stalled = m.attempt(j.ID).ref
				}
				second := pipelineSpec(1, stage, nil)
				second.SubmissionKey = "second-pipeline"
				f.submit(second)
				f.until("healthy resident on alternate card", func() bool { return len(m.running()) == 2 })
				healthy := m.running()[0]
				if healthy == stalled {
					healthy = m.running()[1]
				}
				alternate := m.attempt(healthy.Job).launch.Devices[0]
				held := m.attempt(stalled.Job)
				card := held.launch.Devices[0]
				setCardOff := func(off, stop bool) {
					t.Helper()
					if _, err := f.node.Queue.SetHostOff(f.ctx, contract.HostOff{Machine: m.id, Device: card, Off: off, Stop: stop}); err != nil {
						t.Fatal(err)
					}
				}

				stopAt := f.clock.Now()
				switch tc.apply {
				case "drain":
					m.completePipeline(stalled, *task, f.put("output"), true)
					if !m.pullPipeline(stalled).Drain {
						t.Fatal("finished stage did not drain")
					}
				case "maintenance":
					setCardOff(true, true)
					setCardOff(false, false)
				case "pause":
					if _, err := f.node.Queue.Pause(f.ctx, stalled.Job, contract.PauseJobRequest{
						Yield: true, ConfirmRestart: true, Project: stage.Project, IfAttempt: &stalled.Attempt, Reason: "pause",
					}); err != nil {
						t.Fatal(err)
					}
				case "cancel":
					if _, err := f.c.Cancel(f.ctx, stalled.Job); err != nil {
						t.Fatal(err)
					}
				case "worker":
					held.localStop, held.localStopAt = tc.kind, stopAt
					f.clock.Advance(5 * time.Second) // the worker had already started stopping before this check-in
				}
				m.checkin()
				window := contract.FirstSaveWindow
				if tc.apply != "worker" {
					stop := m.stopped(stalled.Job)
					if stop == nil || stop.Cause != tc.kind || stop.Action != contract.ActStop {
						t.Fatalf("stopping XPU grant got directive %+v", stop)
					}
					window = stop.Grace
				}

				production := stage
				production.Name, production.Class = "urgent", "production"
				job := f.submit(production)
				f.tick()
				m.checkin()
				if m.runs(job.ID) || m.stopped(healthy.Job) != nil {
					t.Fatal("production ignored the stopping card inside its save window")
				}
				f.clock.Advance(stopAt.Add(window - time.Nanosecond).Sub(f.clock.Now()))
				m.checkin()
				f.restart()
				m.checkin()
				f.tick()
				m.checkin()
				if m.runs(job.ID) || m.stopped(healthy.Job) != nil {
					t.Fatal("queue restart lost the remaining save window")
				}

				f.clock.Advance(time.Nanosecond)
				m.checkin()
				f.tick()
				m.checkin()
				if stop := m.stopped(healthy.Job); stop == nil || stop.Cause != contract.StopPreempt || stop.Action != contract.ActStop {
					t.Fatalf("production did not ask the other resident to yield after the save window: %+v", stop)
				}
				if m.runs(job.ID) || !m.runs(stalled.Job) || f.job(stalled.Job).ReleaseConfirmed {
					t.Fatal("a stopping holder lost its grant before exact exit")
				}
				if err := m.exit(healthy.Job, 1, nil); err != nil {
					t.Fatal(err)
				}
				f.until("production on the released alternate card", m.runsAny(job.ID))
				if !slices.Equal(m.attempt(job.ID).launch.Devices, []string{alternate}) || !m.runs(stalled.Job) {
					t.Fatal("production used a card that had not released")
				}

				// Use the prior worker's encoding of a confirmed fault alongside its stop.
				// Keep this card off after exit so the queue state can be inspected.
				setCardOff(true, false)
				const peak = 12 * gib
				if err := m.c.Complete(f.ctx, contract.AttemptResult{Ref: stalled, Machine: m.id, Session: m.session,
					StartedAt: held.began, Released: true, StopKind: tc.kind, Outcome: contract.OutcomeJobFault,
					Cause: &contract.Cause{Operation: "run", Class: "job", Code: "memory_killed"},
					Peaks: map[string]contract.PoolPeak{"ram": {Bytes: peak, OverE: true, Killed: true}},
				}); err != nil {
					t.Fatal(err)
				}
				held.phase = contract.PhaseExited
				outcome, state := contract.OutcomePlanned, contract.StateQueued
				switch tc.kind {
				case contract.StopCancel:
					outcome, state = contract.OutcomeCancelled, contract.StateCancelled
				case contract.StopPause:
					state = contract.StatePaused
				}
				got := f.job(stalled.Job)
				if tc.kind != contract.StopDrain && got.State != state || got.Losses != 0 || got.InfrastructureRetries != 0 {
					t.Fatalf("stop settled as %s (%s), losses %d, retries %d", got.State, got.DiagnosticCode, got.Losses, got.InfrastructureRetries)
				}
				if len(got.MemoryAttempts) != 1 {
					t.Fatalf("attempt history = %+v", got.MemoryAttempts)
				}
				history := got.MemoryAttempts[0]
				if stop := history.Stop; stop == nil || stop.Kind != tc.kind || stop.Outcome != outcome ||
					stop.Fault == nil || stop.Fault.Code != "memory_killed" || history.MemoryPeak == nil || history.MemoryPeak.HostGB != 12 {
					t.Fatalf("attempt history lost the stop or its OOM evidence: stop %+v, peak %+v", history.Stop, history.MemoryPeak)
				}
				if task != nil {
					want := contract.StateQueued
					if tc.kind == contract.StopDrain {
						want = contract.StateSucceeded
					}
					if got := f.job(task.Ref.Job); got.State != want || got.Losses != 0 || got.InfrastructureRetries != 0 || !got.ReleaseConfirmed {
						t.Fatalf("resident stop settled task as %s (%s), losses %d, retries %d, release %t",
							got.State, got.DiagnosticCode, got.Losses, got.InfrastructureRetries, got.ReleaseConfirmed)
					}
				}
				if !resident && tc.kind == contract.StopMemory {
					setCardOff(false, false)
					f.until("memory move starts a replacement", func() bool {
						a := m.attempt(stalled.Job)
						return a != nil && a.ref.Attempt > stalled.Attempt
					})
					if got := m.attempt(stalled.Job).launch.Expected["ram"]; got != 2*peak {
						t.Fatalf("the replacement was charged %d bytes, want %d from the kernel peak", got, 2*peak)
					}
				}
			})
		}
	}
}
