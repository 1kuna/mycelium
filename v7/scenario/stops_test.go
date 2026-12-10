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

			f.clock.Advance(stopAt.Add(window + time.Second).Sub(f.clock.Now()))
			m.checkin()
			f.restart()
			m.checkin()
			f.tick()
			for _, d := range m.checkin().Directives {
				if d.Ref == stalled && d.Action == contract.ActKill {
					t.Fatal("a stopping XPU resident received a kill directive")
				}
			}
			if !m.runs(stalled.Job) || f.job(stalled.Job).ReleaseConfirmed {
				t.Fatal("a stopping holder lost its grant before exact exit")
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

func TestPipelineCancelPreservesWorkerDrainGrace(t *testing.T) {
	for _, platform := range []string{"cuda", "xpu"} {
		t.Run(platform, func(t *testing.T) {
			host := smallGPU
			if platform == "xpu" {
				host = xpuHost
				host.devices = host.devices[:1]
			}
			f := newFleet(t, host)
			m := f.m[f.order[0]]
			stage := sized(gpu("resident", 4), 2)
			stage.Needs.Platform.Required = []string{platform}
			f.submit(pipelineSpec(1, stage, nil))
			f.until("resident running", func() bool { return len(m.running()) == 1 })
			resident := m.running()[0]
			a := m.attempt(resident.Job)
			began := f.clock.Now()
			a.localStop, a.localStopAt = contract.StopDrain, began
			m.checkin()
			if m.stopped(resident.Job) != nil {
				t.Fatal("the drain must originate on the worker")
			}
			if _, err := f.c.Cancel(f.ctx, resident.Job); err != nil {
				t.Fatal(err)
			}
			m.checkin()
			a.localStop = contract.StopCancel
			m.checkin() // the worker acknowledged cancel while keeping the original stop time
			assertAction := func(want contract.DirectiveAction) {
				t.Helper()
				for _, d := range m.checkin().Directives {
					if d.Ref == resident {
						if d.Action != want || d.Cause != contract.StopCancel {
							t.Fatalf("at %s, directive %+v, want %s after cancel", f.clock.Now().Sub(began), d, want)
						}
						return
					}
				}
				t.Fatal("missing resident stop directive")
			}
			for range 8 {
				f.step()
			}
			assertAction(contract.ActStop)
			f.restart()
			m.checkin()
			for f.clock.Now().Before(began.Add(contract.FirstSaveWindow)) {
				f.clock.Advance(min(15*time.Second, began.Add(contract.FirstSaveWindow).Sub(f.clock.Now())))
				m.checkin()
			}
			f.tick()
			assertAction(contract.ActStop)
			f.clock.Advance(time.Minute)
			f.tick()
			if platform == "xpu" {
				assertAction(contract.ActStop)
			} else {
				assertAction(contract.ActKill)
			}
		})
	}
}

func TestPipelineProductionFencesThreeCardsWhileStopsRelease(t *testing.T) {
	host := xpuHost
	host.devices = append(slices.Clone(host.devices),
		contract.Device{ID: "xpu:2", Platform: "xpu", Selector: "2", Fingerprint: "x2", MemoryBytes: 24 * gib},
		contract.Device{ID: "xpu:3", Platform: "xpu", Selector: "3", Fingerprint: "x3", MemoryBytes: 24 * gib})
	f := newFleet(t, host)
	m := f.m[f.order[0]]
	stage := sized(gpu("resident", 4), 2)
	stage.Needs.Platform.Required = []string{"xpu"}
	stage.ExclusiveDevice = true
	f.submit(pipelineSpec(1, stage, nil))
	f.until("first resident", func() bool { return len(m.running()) == 1 })
	draining := m.running()[0]
	m.completePipeline(draining, m.pullPipeline(draining).Tasks[0], f.put("output"), true)
	for _, key := range []string{"busy-1", "busy-2"} {
		spec := pipelineSpec(1, stage, nil)
		spec.SubmissionKey = key
		f.submit(spec)
	}
	f.until("one free card remains", func() bool { return len(m.running()) == 3 })
	for _, ref := range m.running() {
		if ref != draining && len(m.pullPipeline(ref).Tasks) != 1 {
			t.Fatal("a busy resident must hold a task lease")
		}
	}
	if !m.pullPipeline(draining).Drain {
		t.Fatal("finished resident did not drain")
	}
	m.checkin()
	for remaining := contract.FirstSaveWindow; remaining > 0; {
		step := min(remaining, 15*time.Second)
		f.clock.Advance(step)
		m.checkin()
		remaining -= step
	}
	production := stage
	production.Name, production.Class = "urgent", "production"
	production.Needs.MinDeviceMemoryGB = 60
	production.Needs.GPU = &contract.GPUSelection{Shardable: true}
	head := f.submit(production)
	f.step()
	var stopped contract.AttemptRef
	for _, ref := range m.running() {
		if stop := m.stopped(ref.Job); ref != draining && stop != nil && stop.Cause == contract.StopPreempt {
			stopped = ref
		}
	}
	if stopped.Job == "" || m.runs(head.ID) {
		t.Fatal("production must request preemption and wait for exact release")
	}
	view, err := f.node.Queue.View(f.ctx)
	if err != nil {
		t.Fatal(err)
	}
	fenced := 0
	for _, fence := range view.Plan.Fences {
		if fence.Head == head.ID && slices.ContainsFunc(host.devices, func(d contract.Device) bool { return d.ID == fence.Pool }) {
			fenced++
		}
	}
	if fenced != 3 {
		t.Fatalf("production fenced %d GPU cards while awaiting release, want three", fenced)
	}
	tail := f.submit(keyed(stage, "lower-priority"))
	f.step()
	if m.runs(tail.ID) {
		t.Fatal("a lower-priority start took the free card while production waited for three cards")
	}
	if err := m.exit(stopped.Job, 1, nil); err != nil {
		t.Fatal(err)
	}
	f.step()
	if m.runs(head.ID) || m.runs(tail.ID) {
		t.Fatal("the partial release cannot start production or make room for lower-priority work")
	}
	if err := m.exit(draining.Job, 1, nil); err != nil {
		t.Fatal(err)
	}
	f.until("production starts after both exact releases", m.runsAny(head.ID))
	if got := m.attempt(head.ID).launch.Devices; len(got) != 3 {
		t.Fatalf("production received %v, want three cards", got)
	}
}
