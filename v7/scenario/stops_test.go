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
		t.Run(string(tc.kind), func(t *testing.T) {
			f := newFleet(t, xpuHost)
			m := f.m[f.order[0]]
			stage := sized(gpu("resident", 4), 2)
			stage.Needs.Platform.Required = []string{"xpu"}
			stage.ExclusiveDevice = true
			f.submit(pipelineSpec(1, stage, nil))
			f.until("first resident", func() bool { return len(m.running()) == 1 })
			stalled := m.running()[0]
			batch := m.pullPipeline(stalled)
			if len(batch.Tasks) != 1 {
				t.Fatalf("the first resident did not lease a task: %+v", batch)
			}
			task := batch.Tasks[0]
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
				m.completePipeline(stalled, task, f.put("output"), true)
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
			want := contract.StateQueued
			if tc.kind == contract.StopDrain {
				want = contract.StateSucceeded
			}
			if got := f.job(task.Ref.Job); got.State != want || got.Losses != 0 || got.InfrastructureRetries != 0 || !got.ReleaseConfirmed {
				t.Fatalf("resident stop settled task as %s (%s), losses %d, retries %d, release %t",
					got.State, got.DiagnosticCode, got.Losses, got.InfrastructureRetries, got.ReleaseConfirmed)
			}
		})
	}
}

func TestUndeliveredXPUStopKeepsCommandFailure(t *testing.T) {
	f := newFleet(t, xpuHost)
	m := f.m[f.order[0]]
	spec := gpu("command", 4)
	spec.Needs.Platform.Required = []string{"xpu"}
	job := f.submit(spec)
	f.until("command running", m.runsAny(job.ID))
	if _, err := f.node.Queue.SetHostOff(f.ctx, contract.HostOff{Machine: m.id, Off: true, Stop: true}); err != nil {
		t.Fatal(err)
	}
	if m.stopped(job.ID) != nil {
		t.Fatal("the worker already received the stop")
	}
	if err := m.exit(job.ID, 2, nil); err != nil {
		t.Fatal(err)
	}
	if got := f.job(job.ID); got.State != contract.StateFailed || got.ExitCode == nil || *got.ExitCode != 2 ||
		got.DiagnosticCode != "command_failed" {
		t.Fatalf("command failure settled as %s (%s), exit code %v", got.State, got.DiagnosticCode, got.ExitCode)
	}
}

func TestOrdinaryLocalMemoryStopFaultSpendsRetry(t *testing.T) {
	f := newFleet(t, xpuHost)
	m := f.m[f.order[0]]
	spec := gpu("command", 4)
	spec.Class = "production"
	spec.Needs.Platform.Required = []string{"xpu"}
	job := f.submit(spec)
	for n := 1; n <= 3; n++ {
		f.until("next ordinary attempt", func() bool {
			a := m.attempt(job.ID)
			return a != nil && a.ref.Attempt == n
		})
		a := m.attempt(job.ID)
		a.localStop, a.localStopAt = contract.StopMemory, f.clock.Now()
		m.checkin()
		if err := m.c.Complete(f.ctx, contract.AttemptResult{Ref: a.ref, Machine: m.id, Session: m.session,
			StartedAt: a.began, Released: true, StopKind: contract.StopMemory, Outcome: contract.OutcomeHostFault,
			Cause: &contract.Cause{Operation: "launch", Class: "host", Code: "supervisor_failed"},
		}); err != nil {
			t.Fatal(err)
		}
		a.phase = contract.PhaseExited
		if got := f.job(job.ID); got.Losses != n || got.InfrastructureRetries != min(n, 2) {
			t.Fatalf("attempt %d charged %d losses and %d retries", n, got.Losses, got.InfrastructureRetries)
		}
	}
	if got := f.job(job.ID); got.State != contract.StateFailed || got.DiagnosticCode != "infrastructure_retries_exhausted" {
		t.Fatalf("repeat fault settled as %s (%s)", got.State, got.DiagnosticCode)
	}
}

func TestPipelineRepeatedStopFaultSpendsRetryAtSameReservation(t *testing.T) {
	f := newFleet(t, xpuHost)
	m := f.m[f.order[0]]
	stage := sized(gpu("resident", 4), 2)
	stage.Needs.Platform.Required = []string{"xpu"}
	spec := pipelineSpec(1, stage, nil)
	spec.Class = "production"
	f.submit(spec)
	var first contract.AttemptRef
	var expected uint64
	for n := 1; n <= 4; n++ {
		f.until("same resident running its next attempt", func() bool {
			if first.Job == "" {
				return len(m.running()) == 1
			}
			a := m.attempt(first.Job)
			return a != nil && a.ref.Attempt == n
		})
		if first.Job == "" {
			first = m.running()[0]
			expected = m.attempt(first.Job).launch.Expected["ram"]
		}
		a := m.attempt(first.Job)
		if got := a.launch.Expected["ram"]; got != expected {
			t.Fatalf("attempt %d reserved %d RAM, want the original %d", n, got, expected)
		}
		batch := m.pullPipeline(a.ref)
		if len(batch.Tasks) != 1 {
			t.Fatalf("attempt %d did not lease the task: %+v", n, batch)
		}
		task := batch.Tasks[0].Ref.Job
		a.localStop, a.localStopAt = contract.StopMemory, f.clock.Now()
		m.checkin()
		if err := m.c.Complete(f.ctx, contract.AttemptResult{Ref: a.ref, Machine: m.id, Session: m.session,
			StartedAt: a.began, Released: true, StopKind: contract.StopMemory, Outcome: contract.OutcomePlanned,
			Cause: &contract.Cause{Operation: "stop", Class: "planned", Code: string(contract.StopMemory)},
			Fault: &contract.Cause{Operation: "launch", Class: "host", Code: "supervisor_failed"},
		}); err != nil {
			t.Fatal(err)
		}
		a.phase = contract.PhaseExited
		for _, id := range []string{first.Job, task} {
			if got := f.job(id); got.Losses != n-1 || got.InfrastructureRetries != min(n-1, 2) {
				t.Fatalf("attempt %d of %s charged %d losses and %d retries", n, id, got.Losses, got.InfrastructureRetries)
			}
			if n == 4 && f.state(id) != contract.StateFailed {
				t.Fatalf("%s still retrying after exhausting its budget", id)
			}
		}
		if n == 1 {
			f.restart()
			m.checkin()
		}
	}
}

func TestPipelineCancelPreservesOriginalPlacementWindow(t *testing.T) {
	f, m, stalled, busy, production := overduePipelineFixture(t, 2)
	began := f.clock.Now()
	if !m.pullPipeline(stalled).Drain {
		t.Fatal("finished resident did not drain")
	}
	m.checkin()
	f.clock.Advance(time.Minute)
	m.checkin()
	if _, err := f.c.Cancel(f.ctx, stalled.Job); err != nil {
		t.Fatal(err)
	}
	m.checkin()
	job := f.submit(production)
	for range 6 {
		f.clock.Advance(30 * time.Second)
		m.checkin()
	}
	f.restart()
	m.checkin()
	f.tick()
	m.checkin()
	if m.stopped(busy[0].Job) != nil || m.runs(job.ID) {
		t.Fatal("cancellation shortened the original placement window")
	}
	f.clock.Advance(began.Add(contract.FirstSaveWindow).Sub(f.clock.Now()))
	m.checkin()
	f.tick()
	m.checkin()
	if m.stopped(busy[0].Job) == nil || m.runs(job.ID) {
		t.Fatal("the original window did not expire with the resident still charged")
	}
}

func TestPipelineOverdueDrainOrdersOneAlternateYield(t *testing.T) {
	f, m, stalled, busy, production := overduePipelineFixture(t, 3)
	if !m.pullPipeline(stalled).Drain {
		t.Fatal("finished resident did not drain")
	}
	m.checkin()
	for remaining := contract.FirstSaveWindow; remaining > 0; {
		step := min(remaining, 30*time.Second)
		f.clock.Advance(step)
		m.checkin()
		remaining -= step
	}
	job := f.submit(production)
	f.tick()
	m.checkin()

	first, other := busy[0], busy[1]
	if m.stopped(first.Job) == nil {
		first, other = other, first
	}
	if m.stopped(first.Job) == nil || m.stopped(other.Job) != nil || m.runs(job.ID) {
		t.Fatal("an overdue drain should ask exactly one alternate to yield")
	}
	card := m.attempt(first.Job).launch.Devices[0]
	if _, err := f.node.Queue.SetHostOff(f.ctx, contract.HostOff{Machine: m.id, Device: card, Off: true}); err != nil {
		t.Fatal(err)
	}
	f.restart()
	m.checkin()
	f.tick()
	m.checkin()
	if m.stopped(other.Job) != nil {
		t.Fatal("a route change caused a second yield while the first was outstanding")
	}
	f.clock.Advance(contract.FirstSaveWindow)
	m.checkin()
	f.tick()
	m.checkin()
	if m.stopped(other.Job) == nil || m.runs(job.ID) {
		t.Fatalf("after the first window: stop %+v, production %s (%s), reason %s, first grace %s", m.stopped(other.Job), f.state(job.ID), f.job(job.ID).DiagnosticCode, f.reason(job.ID), m.stopped(first.Job).Grace)
	}
	if err := m.exit(other.Job, 1, nil); err != nil {
		t.Fatal(err)
	}
	f.until("production on the released alternate", m.runsAny(job.ID))
	if !m.runs(first.Job) || !m.runs(stalled.Job) {
		t.Fatal("an unreleased resident lost its card")
	}
}

// Keep the first replica live after completing its only item. Give each
// other replica a live lease, so only an explicit stop can free its card.
func overduePipelineFixture(t *testing.T, cards int) (*fleet, *machine, contract.AttemptRef, []contract.AttemptRef, contract.Spec) {
	t.Helper()
	host := xpuHost
	if cards == 3 {
		host.devices = append(slices.Clone(host.devices), contract.Device{ID: "xpu:2", Platform: "xpu", Selector: "2", Fingerprint: "x2", MemoryBytes: 24 * gib})
	}
	f := newFleet(t, host)
	m := f.m[f.order[0]]
	stage := sized(gpu("resident", 4), 2)
	stage.Needs.Platform.Required = []string{"xpu"}
	stage.ExclusiveDevice = true
	f.submit(pipelineSpec(1, stage, nil))
	f.until("first resident", func() bool { return len(m.running()) == 1 })
	stalled := m.running()[0]
	batch := m.pullPipeline(stalled)
	if len(batch.Tasks) != 1 {
		t.Fatalf("first resident did not lease an item: %+v", batch)
	}
	m.completePipeline(stalled, batch.Tasks[0], f.put("output"), true)
	second := pipelineSpec(cards-1, stage, nil)
	second.SubmissionKey = "busy-pipeline"
	f.submit(second)
	f.until("all cards in use", func() bool { return len(m.running()) == cards })
	var busy []contract.AttemptRef
	for _, ref := range m.running() {
		if ref != stalled {
			if b := m.pullPipeline(ref); len(b.Tasks) != 1 {
				t.Fatalf("alternate has no live lease: %+v", b)
			}
			busy = append(busy, ref)
		}
	}
	production := stage
	production.Name, production.Class = "urgent", "production"
	return f, m, stalled, busy, production
}
