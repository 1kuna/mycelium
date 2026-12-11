package worker

import (
	"os"
	"path/filepath"
	"testing"
	"time"

	"mycelium/v7/contract"
	"mycelium/v7/files"
)

func TestOrdinaryStopExitEvidence(t *testing.T) {
	for _, tc := range []struct {
		name          string
		cause         string
		before        bool
		badJournal    bool
		noCommandExit bool
		output        bool
		missing       bool
		reject        bool
		xpu           bool
		exit          contract.Exit
		want          contract.Outcome
		fault         string
	}{
		{name: "command failure predates delivery", before: true, exit: contract.Exit{Code: 2}, want: contract.OutcomeJobFault},
		{name: "failed journal prevents delivery", badJournal: true, exit: contract.Exit{Code: 2}, want: contract.OutcomeJobFault},
		{name: "unknown exit without escalation settles as host fault", noCommandExit: true, exit: contract.Exit{Code: -1, Signaled: true, Cause: &contract.Cause{Operation: "run", Class: "host", Code: contract.CauseExitUnknown}}, want: contract.OutcomeHostFault, cause: contract.CauseExitUnknown},
		{name: "nonzero command status after delivery", exit: contract.Exit{Code: 2}, want: contract.OutcomePlanned},
		{name: "success before delivery", before: true, output: true, want: contract.OutcomeAccepted},
		{name: "zero exit after delivery resumes without accepting outputs", output: true, want: contract.OutcomePlanned},
		{name: "zero exit without accepted outputs after delivery", output: true, missing: true, want: contract.OutcomePlanned},
		{name: "output rejection for a command completed before delivery", before: true, output: true, reject: true, want: contract.OutcomeHostFault, cause: "output_upload"},
		{name: "independent XPU kill survives delivery", xpu: true, exit: contract.Exit{Code: 137, Killed: true, Signaled: true}, want: contract.OutcomePlanned, fault: "command_failed"},
		{name: "SIGSEGV after TERM keeps stop outcome and crash fault", exit: contract.Exit{Code: 139, Signaled: true}, want: contract.OutcomePlanned, fault: "command_failed"},
		{name: "SIGABRT after TERM keeps stop outcome and crash fault", exit: contract.Exit{Code: 134, Signaled: true}, want: contract.OutcomePlanned, fault: "command_failed"},
		{name: "Windows access violation after TERM keeps stop outcome and crash fault", exit: contract.Exit{Code: 0xc0000005}, want: contract.OutcomePlanned, fault: "command_failed"},
		{name: "SIGTERM exit after delivery carries no fault", exit: contract.Exit{Code: 143, Signaled: true}, want: contract.OutcomePlanned},
		{name: "kernel OOM evidence survives delivery", exit: contract.Exit{Signaled: true, OOM: true, RAMPeak: 7 << 30}, want: contract.OutcomePlanned, fault: "memory_killed"},
		{name: "confirmed OOM takes precedence over a sampled cap", exit: contract.Exit{Signaled: true, OOM: true, CapExceeded: true, RAMPeak: 7 << 30}, want: contract.OutcomePlanned, fault: "memory_killed"},
		{name: "authored cap evidence is distinct", exit: contract.Exit{Signaled: true, CapExceeded: true, RAMPeak: 7 << 30}, want: contract.OutcomePlanned, fault: "memory_cap_exceeded"},
		{name: "earlier sidecar failure is the cause despite later command exit", before: true, exit: contract.Exit{Code: 125, Cause: &contract.Cause{Class: "job", Code: "sidecar_failed"}}, want: contract.OutcomeJobFault, cause: "sidecar_failed"},
		{name: "earlier sidecar failure persisted before escalation keeps its cause", before: true, noCommandExit: true, exit: contract.Exit{Code: 125, Cause: &contract.Cause{Class: "job", Code: "sidecar_failed"}}, want: contract.OutcomeJobFault, cause: "sidecar_failed"},
		{name: "sidecar fault evidence survives delivery", exit: contract.Exit{Code: 125, Cause: &contract.Cause{Class: "job", Code: "sidecar_failed"}}, want: contract.OutcomePlanned, fault: "sidecar_failed"},
		{name: "sidecar fault persisted after delivery without main exit keeps stop outcome and fault", noCommandExit: true, exit: contract.Exit{Code: 125, Cause: &contract.Cause{Class: "job", Code: "sidecar_failed"}}, want: contract.OutcomePlanned, fault: "sidecar_failed"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			h := newHarness(t)
			if tc.reject {
				h.xfer.mu.Lock()
				h.xfer.refuse = &contract.APIError{Status: 409, Code: "file_upload_conflict"}
				h.xfer.mu.Unlock()
			}
			h.api.push(contract.CheckinReply{Directives: []contract.Directive{start(ref1, func(l *contract.Launch) {
				if tc.output {
					l.Outputs = map[string]string{"out.txt": "out.txt"}
				}
				if tc.xpu {
					l.Variant.Target.Platform, l.Variant.Cards = "xpu", 1
				}
			})}})
			h.cycle()
			h.until(h.phase(ref1, contract.PhaseRunning), false)
			p := h.runner.proc(0)
			if tc.output && !tc.missing {
				if err := os.WriteFile(filepath.Join(h.runner.spec(0).Dirs.Work, "out.txt"), []byte("complete"), 0o600); err != nil {
					t.Fatal(err)
				}
			}
			if tc.badJournal {
				if err := os.Mkdir(recordPath(h.root, ref1)+".tmp", 0o700); err != nil {
					t.Fatal(err)
				}
			}
			h.api.push(contract.CheckinReply{Directives: []contract.Directive{
				{Ref: ref1, Action: contract.ActStop, Cause: contract.StopPreempt, Grace: time.Minute},
			}})
			h.cycle()
			if term, _, _, _ := p.state(); (term > 0) == tc.badJournal {
				t.Fatalf("signalled %d, failed journal %t", term, tc.badJournal)
			}
			if term, kill, _, _ := p.state(); tc.xpu && (term != 1 || kill != 0) {
				t.Fatalf("XPU stop sent TERM %d times and KILL %d times", term, kill)
			}
			exit := tc.exit
			exit.At = h.clock.Now().Add(time.Second)
			if !tc.noCommandExit {
				exit.CommandExitAt = exit.At
			}
			if tc.before {
				if exit.Cause != nil && exit.Cause.Code == "sidecar_failed" {
					exit.At = h.clock.Now().Add(-time.Second)
				} else {
					exit.CommandExitAt = h.clock.Now().Add(-time.Second)
				}
			}
			p.exit(exit)
			h.until(func() bool { _, ok := h.api.result(); return ok }, false)
			res, _ := h.api.result()
			if res.Outcome != tc.want {
				t.Fatalf("outcome = %s, want %s, cause = %+v", res.Outcome, tc.want, res.Cause)
			}
			if tc.cause != "" && (res.Cause == nil || res.Cause.Code != tc.cause) {
				t.Fatalf("cause = %+v, want %s", res.Cause, tc.cause)
			}
			if tc.want == contract.OutcomePlanned && (res.Success || len(res.Outputs) != 0) {
				t.Fatalf("planned result published final outputs: %+v", res)
			}
			if tc.want == contract.OutcomeAccepted && (!res.Success || len(res.Outputs) != 1) {
				t.Fatalf("accepted result = %+v", res)
			}
			if tc.fault == "" && res.ExitFault != nil {
				t.Fatalf("unexpected exit fault = %+v", res.ExitFault)
			}
			if tc.fault != "" && (res.ExitFault == nil || res.ExitFault.Code != tc.fault || res.Peaks["ram"].Killed != exit.OOM && exit.RAMPeak != 0) {
				t.Fatalf("exit fault = %+v, peaks = %+v", res.ExitFault, res.Peaks)
			}
		})
	}
}

func TestOrdinaryStopAdoption(t *testing.T) {
	for _, tc := range []struct {
		name       string
		xpu        bool
		failSignal bool
	}{
		{name: "cancel before first report keeps original save grace"},
		{name: "XPU retries SIGTERM through the same stop", xpu: true, failSignal: true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			h := newHarness(t)
			h.api.push(contract.CheckinReply{Directives: []contract.Directive{start(ref1, resumable, func(l *contract.Launch) {
				l.SaveTime = 54 * time.Second
				if tc.xpu {
					l.Variant.Target.Platform, l.Variant.Cards = "xpu", 1
				}
			})}})
			h.cycle()
			h.until(h.phase(ref1, contract.PhaseRunning), false)
			p := h.runner.proc(0)
			if tc.failSignal {
				p.mu.Lock()
				p.termErrors = 1
				p.mu.Unlock()
			}
			h.w.mu.Lock()
			h.w.haltLocked(h.w.attempts[ref1], stopReq{cause: contract.StopOwner, save: true, window: 6 * time.Second})
			h.w.mu.Unlock()
			if tc.failSignal {
				h.cycle()
				h.cycle()
			}
			h.clock.Advance(12 * time.Second)
			h.runner.adopt[ref1] = p
			h.restart()
			h.api.push(contract.CheckinReply{Directives: []contract.Directive{
				{Ref: ref1, Action: contract.ActStop, Cause: contract.StopCancel, Grace: 6 * time.Second},
			}})
			h.cycle()
			r, ok := h.report(ref1)
			if !ok || !r.StopDelivered || r.StopKind != contract.StopOwner || r.StopTiming == nil ||
				!r.StopTiming.Local || r.StopTiming.Grace != time.Minute || r.StopTiming.Elapsed != 12*time.Second {
				t.Fatalf("adopted stop report = %+v, timing = %+v", r, r.StopTiming)
			}
			h.clock.Advance(47 * time.Second)
			h.cycle()
			wantTerm := 1
			if tc.failSignal {
				wantTerm++
			}
			if term, kill, _, _ := p.state(); term != wantTerm || kill != 0 {
				t.Fatalf("within first deadline: TERM=%d KILL=%d", term, kill)
			}
			h.clock.Advance(time.Second)
			if tc.xpu {
				h.cycle()
				if term, kill, _, _ := p.state(); term != wantTerm || kill != 0 {
					t.Fatalf("past first XPU deadline: TERM=%d KILL=%d", term, kill)
				}
				p.exit(contract.Exit{Code: 143, Signaled: true, CommandExitAt: h.clock.Now()})
			}
			h.until(func() bool { _, ok := h.api.result(); return ok }, false)
			if res, _ := h.api.result(); res.Outcome != contract.OutcomeCancelled || res.StopKind != contract.StopOwner {
				t.Fatalf("cancel result = %+v", res)
			}
		})
	}
}

func TestOwnEscalationSettlesAsStopOutcome(t *testing.T) {
	for _, tc := range []struct {
		name        string
		hard        bool
		prior       bool
		badJournal  bool
		killExit    func(now func() time.Time) contract.Exit
		wantOutcome contract.Outcome
		wantCause   string
		wantFault   string
		wantRAMStop bool
	}{
		{
			name:        "first shutdown deadline",
			wantOutcome: contract.OutcomePlanned,
			wantCause:   string(contract.StopPreempt),
		},
		{
			name:        "immediate RAM protection",
			hard:        true,
			wantOutcome: contract.OutcomePlanned,
			wantCause:   contract.CauseMemoryOverExpected,
			wantRAMStop: true,
		},
		{
			name:        "hard RAM protection during preemption retains its evidence",
			hard:        true,
			prior:       true,
			wantOutcome: contract.OutcomePlanned,
			wantCause:   contract.CauseMemoryOverExpected,
			wantRAMStop: true,
		},
		{
			name: "launcher killed by own escalation settles as stop outcome",
			killExit: func(now func() time.Time) contract.Exit {
				return contract.Exit{
					Code: 137, Signaled: true, Killed: true, At: now(),
					Cause: &contract.Cause{Operation: "launch", Class: "host", Code: "launcher_failed"},
				}
			},
			wantOutcome: contract.OutcomePlanned,
			wantCause:   string(contract.StopPreempt),
		},
		{
			name: "command killed by own escalation settles as stop outcome",
			killExit: func(now func() time.Time) contract.Exit {
				return contract.Exit{Code: 137, Signaled: true, Killed: true, At: now(), CommandExitAt: now()}
			},
			wantOutcome: contract.OutcomePlanned,
			wantCause:   string(contract.StopPreempt),
		},
		{
			name: "SIGSEGV racing escalation still records crash fault",
			killExit: func(now func() time.Time) contract.Exit {
				return contract.Exit{Code: 139, Signaled: true, At: now(), CommandExitAt: now()}
			},
			wantOutcome: contract.OutcomePlanned,
			wantCause:   string(contract.StopPreempt),
			wantFault:   "command_failed",
		},
		{
			name: "kernel OOM during escalation keeps OOM evidence",
			killExit: func(now func() time.Time) contract.Exit {
				return contract.Exit{
					Code: -1, Signaled: true, OOM: true, RAMPeak: 7 << 30, At: now(),
					Cause: &contract.Cause{Operation: "run", Class: "host", Code: contract.CauseExitUnknown},
				}
			},
			wantOutcome: contract.OutcomePlanned,
			wantCause:   string(contract.StopPreempt),
			wantFault:   "memory_killed",
		},
		{
			name:        "untracked kill without escalation journal settles as host fault",
			hard:        true,
			badJournal:  true,
			wantOutcome: contract.OutcomeHostFault,
			wantCause:   contract.CauseExitUnknown,
		},
	} {
		t.Run(tc.name, func(t *testing.T) {
			h := newHarness(t)
			h.api.push(contract.CheckinReply{Directives: []contract.Directive{start(ref1)}})
			h.cycle()
			h.until(h.phase(ref1, contract.PhaseRunning), false)
			p := h.runner.proc(0)
			if tc.killExit != nil {
				p.mu.Lock()
				p.killExit = func() contract.Exit { return tc.killExit(h.clock.Now) }
				p.mu.Unlock()
			}
			if tc.badJournal {
				if err := os.Mkdir(recordPath(h.root, ref1)+".tmp", 0o700); err != nil {
					t.Fatal(err)
				}
			}
			cause := contract.StopPreempt
			if tc.hard {
				cause = contract.StopMemory
			}
			h.w.mu.Lock()
			a := h.w.attempts[ref1]
			wantKind := cause
			if tc.prior {
				wantKind = contract.StopPreempt
				h.w.haltLocked(a, stopReq{cause: wantKind, grace: time.Minute})
			}
			at := a.stopFirst.Deadline
			h.w.haltLocked(a, stopReq{cause: cause, kill: tc.hard, grace: 6 * time.Second, ramAtReserve: tc.hard})
			unchanged := a.stopFirst.Deadline.Equal(at)
			h.w.mu.Unlock()
			if tc.prior && !unchanged {
				t.Fatal("hard RAM protection reset the first window")
			}
			h.clock.Advance(6 * time.Second)
			h.until(func() bool { _, ok := h.api.result(); return ok }, false)
			res, _ := h.api.result()
			_, kills, _, _ := p.state()
			if kills != 1 || res.Outcome != tc.wantOutcome || res.Cause == nil || res.Cause.Code != tc.wantCause || res.StopKind != wantKind {
				t.Fatalf("escalated %d times, result = %+v, cause = %+v", kills, res, res.Cause)
			}
			if tc.wantFault == "" && res.ExitFault != nil {
				t.Fatalf("unexpected exit fault = %+v", res.ExitFault)
			}
			if tc.wantFault != "" && (res.ExitFault == nil || res.ExitFault.Code != tc.wantFault) {
				t.Fatalf("exit fault = %+v, want %s", res.ExitFault, tc.wantFault)
			}
			if tc.wantRAMStop && (!res.Cause.RAMAtReserve || res.MemoryStopAt.IsZero()) {
				t.Fatalf("RAM protection evidence = %+v, memory stop at %s", res.Cause, res.MemoryStopAt)
			}
		})
	}
}

func TestFinalCheckpointCancellationStillReportsRelease(t *testing.T) {
	h := newHarness(t)
	h.publish = func(ref contract.AttemptRef, dir, session string) Publisher {
		return files.NewPublisher(h.xfer, h.api, "node-a", session, dir, ref)
	}
	h.restart()
	h.api.push(contract.CheckinReply{Directives: []contract.Directive{start(ref1, resumable)}})
	h.cycle()
	h.until(h.phase(ref1, contract.PhaseRunning), false)
	h.api.push(contract.CheckinReply{Directives: []contract.Directive{
		{Ref: ref1, Action: contract.ActStop, Cause: contract.StopPreempt, Grace: time.Minute, Save: true},
	}})
	h.cycle()
	h.api.mu.Lock()
	h.api.cancelCheckpoint = true
	h.api.mu.Unlock()
	writeGeneration(t, h, h.runner.spec(0).Dirs.Checkpoint, 1, []byte(`{"step":1}`))
	h.runner.proc(0).exit(contract.Exit{Code: 143, Signaled: true, CommandExitAt: h.clock.Now().Add(time.Second)})
	h.until(func() bool { _, ok := h.api.result(); return ok }, false)
	if res, _ := h.api.result(); !res.Released || len(h.saves()) != 0 {
		t.Fatalf("result = %+v, accepted checkpoints = %d", res, len(h.saves()))
	}
}

func TestTransientTermFailureKeepsFullGrace(t *testing.T) {
	for _, tc := range []struct {
		name  string
		local bool
	}{
		{name: "queue-ordered interactive preemption"},
		{name: "local stop keeps queue timing anchored to first request", local: true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			h := newHarness(t)
			h.api.push(contract.CheckinReply{Directives: []contract.Directive{start(ref1, func(l *contract.Launch) {
				l.Class = "interactive"
			})}})
			h.cycle()
			h.until(h.phase(ref1, contract.PhaseRunning), false)
			p := h.runner.proc(0)
			p.mu.Lock()
			p.termErrors = 1
			p.mu.Unlock()

			const grace = 6 * time.Second
			if tc.local {
				h.w.mu.Lock()
				h.w.haltLocked(h.w.attempts[ref1], stopReq{cause: contract.StopOwner, grace: grace, window: 3 * time.Second})
				h.w.mu.Unlock()
			} else {
				h.api.push(contract.CheckinReply{Directives: []contract.Directive{{
					Ref: ref1, Action: contract.ActStop, Cause: contract.StopPreempt, Grace: grace,
				}}})
				h.cycle()
			}
			if term, kill, _, _ := p.state(); term != 1 || kill != 0 {
				t.Fatalf("after failed first TERM: TERM=%d KILL=%d", term, kill)
			}
			// Retry succeeds 5 s later: worker must still give the full 6 s grace
			// from successful delivery, while reporting elapsed time from the
			// original stop request so the queue forecast does not shift.
			h.clock.Advance(5 * time.Second)
			h.cycle()
			h.cycle()
			if term, kill, _, _ := p.state(); term != 2 || kill != 0 {
				t.Fatalf("after retry TERM: TERM=%d KILL=%d", term, kill)
			}
			r, ok := h.report(ref1)
			if !ok || !r.StopDelivered || r.StopTiming == nil || r.StopTiming.Elapsed != 5*time.Second || r.StopTiming.Grace != grace {
				t.Fatalf("report after retry delivery = %+v, timing = %+v", r, r.StopTiming)
			}
			h.clock.Advance(time.Second)
			time.Sleep(20 * time.Millisecond)
			if _, kill, _, _ := p.state(); kill != 0 {
				t.Fatal("killed 1 s after successful delivery instead of waiting full 6 s grace")
			}
			h.clock.Advance(grace - time.Second - time.Nanosecond)
			time.Sleep(20 * time.Millisecond)
			if _, kill, _, _ := p.state(); kill != 0 {
				t.Fatal("killed before full 6 s grace elapsed from delivery")
			}
			h.clock.Advance(time.Nanosecond)
			h.until(func() bool { _, kill, _, _ := p.state(); return kill == 1 }, false)
			h.until(func() bool { _, ok := h.api.result(); return ok }, false)
			res, _ := h.api.result()
			if res.Outcome != contract.OutcomePlanned || res.ExitFault != nil {
				t.Fatalf("result after full-grace escalation = %+v", res)
			}
		})
	}
}
