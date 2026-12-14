package core

import (
	"fmt"
	"strings"
	"syscall"
	"testing"
	"time"

	"mycelium/v7/contract"
	"mycelium/v7/plan"
	"mycelium/v7/store"
)

// During a rolling upgrade an older stager reports only the storage class.
// New workers also have the allocation error at the point of refusal.
func TestStorageRefusalAlwaysCarriesHeadroom(t *testing.T) {
	for _, errno := range []error{nil, syscall.ENOSPC, syscall.EDQUOT} {
		t.Run(fmt.Sprint(errno), func(t *testing.T) {
			e := newEnv(t)
			e.cfg.Planner = plan.New()
			e.reopen()
			j := e.submit(spec("x"))
			e.checkin("m1", "s1")
			e.tick()
			first := find(e.checkin("m1", "s1"), contract.ActStart)
			if first == nil {
				t.Fatal("missing offer")
			}
			cause := &contract.Cause{Operation: "input_staging", Class: "storage_full"}
			if errno != nil {
				cause = (&contract.Cause{Operation: "launch", Class: "host", Code: "launch_failed"}).Headroom(fmt.Errorf("setup: %w", errno))
				if cause == nil || cause.Code != contract.CauseDiskHeadroom {
					t.Fatalf("untyped launch refusal: %+v", cause)
				}
			}
			e.checkin("m1", "s1", contract.AttemptReport{Ref: first.Ref, Phase: contract.PhaseRefused, Cause: cause})
			e.reopen()
			e.checkin("m1", "s1")
			e.tick()
			got := e.job(j.ID)
			if got.State != contract.StateQueued || got.Losses != 0 || got.ExecutionCause == nil ||
				got.ExecutionCause.Code != contract.CauseDiskHeadroom || got.Hold == nil || got.Hold.Scope != "m1" ||
				got.Hold.By == nil {
				t.Fatalf("disk refusal after restart: state %s, losses %d, cause %+v, hold %+v", got.State, got.Losses, got.ExecutionCause, got.Hold)
			}
		})
	}
}

// A launch can fail before the worker takes custody (refusal) or after
// (exit). The same host condition must lead to the same retry decision.
func TestLaunchFailureBackoff(t *testing.T) {
	for _, via := range []string{"refusal", "exit"} {
		for _, code := range []string{"launch_busy", "launch_unavailable", "launcher_failed", "supervisor_failed", contract.CauseDiskHeadroom, contract.CauseMemoryHeadroom} {
			t.Run(via+"/"+code, func(t *testing.T) {
				e := newEnv(t)
				e.cfg.Planner = plan.New()
				e.reopen()
				s := spec("x")
				s.Class = "production"
				j := e.submit(s)
				e.checkin("m1", "s1")
				e.tick()
				first := find(e.checkin("m1", "s1"), contract.ActStart)
				if first == nil {
					t.Fatal("missing first offer")
				}
				cause := &contract.Cause{Operation: "launch", Class: "host", Code: code, Reason: "launch could not proceed"}
				if via == "refusal" {
					e.checkin("m1", "s1", contract.AttemptReport{Ref: first.Ref, Phase: contract.PhaseRefused, Cause: cause})
				} else {
					err := e.q.Complete(e.ctx, contract.AttemptResult{Ref: first.Ref, Machine: "m1", Session: "s1",
						Released: true, Outcome: contract.OutcomeHostFault, Cause: cause})
					if err != nil {
						t.Fatal(err)
					}
				}
				e.reopen()
				e.checkin("m1", "s1")
				e.tick()
				if retry := find(e.checkin("m1", "s1"), contract.ActStart); retry != nil {
					t.Fatalf("immediate reoffer after restart: %+v", retry.Ref)
				}
				losses, outcome := 1, contract.OutcomeHostFault
				if code == contract.CauseDiskHeadroom || code == contract.CauseMemoryHeadroom || code == contract.CauseLaunchBusy {
					losses, outcome = 0, contract.OutcomePlanned
				}
				got := e.job(j.ID)
				if got.State != contract.StateQueued || got.InfrastructureRetries != losses || got.Losses != losses ||
					got.ExecutionCause == nil || *got.ExecutionCause != *cause || e.lastObs().Outcome != outcome {
					t.Fatalf("state %s, losses %d, retries %d, cause %+v, outcome %s", got.State, got.Losses, got.InfrastructureRetries, got.ExecutionCause, e.lastObs().Outcome)
				}
				e.checkin("m2", "s2")
				e.tick()
				retry := find(e.checkin("m2", "s2"), contract.ActStart)
				if retry == nil || retry.Ref.Job != j.ID {
					t.Fatal("backoff blocked a healthy peer")
				}
				e.clock.Advance(time.Second)
				second := &contract.Cause{Operation: "launch", Class: "host", Code: contract.CauseDiskHeadroom, Reason: "worker disk is full"}
				e.checkin("m2", "s2", contract.AttemptReport{Ref: retry.Ref, Phase: contract.PhaseRefused, Cause: second})
				e.reopen()
				e.checkin("m2", "s2")
				e.tick()
				got = e.job(j.ID)
				if got.Hold == nil || got.Hold.Scope != "m1" || !strings.Contains(got.Hold.Detail, cause.Reason) ||
					got.ExecutionCause == nil || *got.ExecutionCause != *second {
					t.Fatalf("mixed up the next worker and the last failure: hold %+v, cause %+v", got.Hold, got.ExecutionCause)
				}
				// m1 has not reported since its fault; its next report ends the wait.
				e.checkin("m1", "s1")
				e.tick()
				if again := find(e.checkin("m1", "s1"), contract.ActStart); again == nil || again.Ref.Job != j.ID {
					t.Fatalf("m1 was not offered the job after it reported again: %+v", again)
				}
			})
		}
	}
}

func TestUpgradeKeepsExistingHeadroomDelay(t *testing.T) {
	e := newEnv(t)
	e.cfg.Planner = plan.New()
	// The old row has a deadline alone, without per-worker reasons.
	j := e.stored(e.submit(spec("x")).ID)
	j.RetryAfterReport = map[string]time.Time{"m1": t0.Add(time.Minute)}
	if err := e.q.write(func(tx *store.Tx) error { return tx.PutJob(&j) }); err != nil {
		t.Fatal(err)
	}
	e.reopen()
	e.checkin("m1", "s1")
	e.tick()
	if first := find(e.checkin("m1", "s1"), contract.ActStart); first != nil {
		t.Fatal("upgrade dropped the existing wait")
	}
	e.clock.Advance(time.Minute + time.Second)
	e.checkin("m1", "s1")
	e.tick()
	first := find(e.checkin("m1", "s1"), contract.ActStart)
	if first == nil || first.Ref.Job != j.ID {
		t.Fatal("upgrade stranded the delayed job")
	}
	cause := &contract.Cause{Operation: "launch", Class: "job", Code: "command_not_started", Reason: "missing command"}
	e.checkin("m1", "s1", contract.AttemptReport{Ref: first.Ref, Phase: contract.PhaseRefused, Cause: cause})
	if got := e.job(j.ID); got.State != contract.StateFailed || got.DiagnosticCode != cause.Code || got.Losses != 0 {
		t.Fatalf("command error settled as %s (%s), losses %d", got.State, got.DiagnosticCode, got.Losses)
	}
}

// A launcher fault is the machine's, not the job's: however often it
// repeats, the job waits for the worker's next report and is never failed
// for it. Each loss is still counted in the job's history.
func TestRepeatedLaunchRefusalNeverFailsTheJob(t *testing.T) {
	e := newEnv(t)
	e.cfg.Planner = plan.New()
	e.reopen()
	s := spec("x")
	s.Class = "production"
	j := e.submit(s)
	const refusals = 5
	for n := 1; n <= refusals; n++ {
		e.checkin("m1", "s1")
		e.tick()
		start := find(e.checkin("m1", "s1"), contract.ActStart)
		if start == nil || start.Ref.Attempt != n {
			t.Fatalf("expected offer %d, got %+v (job %s %s)", n, start, e.job(j.ID).State, e.job(j.ID).DiagnosticCode)
		}
		refusal := contract.AttemptReport{Ref: start.Ref, Phase: contract.PhaseRefused,
			Cause: &contract.Cause{Operation: "launch", Class: "host", Code: "launch_unavailable"}}
		e.checkin("m1", "s1", refusal)
		e.tick()
		if retry := find(e.checkin("m1", "s1", refusal), contract.ActStart); retry != nil {
			t.Fatalf("refusal loop on attempt %d", n)
		}
		e.clock.Advance(time.Second)
	}
	e.reopen()
	if got := e.job(j.ID); got.State != contract.StateQueued || got.Losses != refusals || got.Starts != 0 {
		t.Fatalf("unexpected final state %s (%s), losses %d, starts %d", got.State, got.DiagnosticCode, got.Losses, got.Starts)
	}
}
