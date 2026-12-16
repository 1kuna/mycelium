package core

import (
	"fmt"
	"slices"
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
				got.Hold.By == nil || !got.Hold.By.Equal(t0.Add(contract.EnvironmentRetryDelay)) {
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
				e.checkin("m1", "s1")
				e.checkin("m2", "s2")
				e.tick()
				got = e.job(j.ID)
				if got.Hold == nil || got.Hold.Scope != "m1" || !strings.Contains(got.Hold.Detail, cause.Reason) ||
					got.ExecutionCause == nil || *got.ExecutionCause != *second {
					t.Fatalf("mixed up the next worker and the last failure: hold %+v, cause %+v", got.Hold, got.ExecutionCause)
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
	j.EnvironmentHeadroomUntil = map[string]time.Time{"m1": t0.Add(contract.EnvironmentRetryDelay)}
	if err := e.q.write(func(tx *store.Tx) error { return tx.PutJob(&j) }); err != nil {
		t.Fatal(err)
	}
	e.reopen()
	e.checkin("m1", "s1")
	e.tick()
	if first := find(e.checkin("m1", "s1"), contract.ActStart); first != nil {
		t.Fatal("upgrade dropped the existing wait")
	}
	e.clock.Advance(contract.EnvironmentRetryDelay)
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

func TestRepeatedLaunchRefusalUsesInfrastructureBudget(t *testing.T) {
	e := newEnv(t)
	e.cfg.Planner = plan.New()
	e.reopen()
	s := spec("x")
	s.Class = "production"
	j := e.submit(s)
	for n := 1; n <= 3; n++ {
		e.checkin("m1", "s1")
		e.tick()
		start := find(e.checkin("m1", "s1"), contract.ActStart)
		if start == nil || start.Ref.Attempt != n {
			t.Fatalf("expected offer %d, got %+v", n, start)
		}
		refusal := contract.AttemptReport{Ref: start.Ref, Phase: contract.PhaseRefused,
			Cause: &contract.Cause{Operation: "launch", Class: "host", Code: "launch_unavailable"}}
		e.checkin("m1", "s1", refusal)
		e.tick()
		if retry := find(e.checkin("m1", "s1", refusal), contract.ActStart); retry != nil {
			t.Fatalf("refusal loop on attempt %d", n)
		}
		e.clock.Advance(contract.EnvironmentRetryDelay)
	}
	e.reopen()
	if got := e.job(j.ID); got.State != contract.StateFailed || got.DiagnosticCode != "infrastructure_retries_exhausted" ||
		got.Losses != 3 || got.InfrastructureRetries != 2 || got.Starts != 0 {
		t.Fatalf("unexpected final state %s (%s), losses %d, retries %d, starts %d", got.State, got.DiagnosticCode, got.Losses, got.InfrastructureRetries, got.Starts)
	}
}

// A machine whose staging fails for a host reason (its NAS mount is gone)
// refuses the same job again on every offer. It waits out the retry delay
// while a healthy machine takes the job, and the job keeps its retries.
func TestRefusedStagingDefersTheMachine(t *testing.T) {
	e := newEnv(t)
	e.cfg.Planner = plan.New()
	e.reopen()
	j := e.submit(spec("x"))
	e.checkin("m1", "s1")
	e.tick()
	first := find(e.checkin("m1", "s1"), contract.ActStart)
	if first == nil {
		t.Fatal("missing first offer")
	}
	cause := &contract.Cause{Operation: "input_staging", Class: "storage_unavailable", Reason: `shared input "data"`}
	e.checkin("m1", "s1", contract.AttemptReport{Ref: first.Ref, Phase: contract.PhaseRefused, Cause: cause})
	e.reopen()
	for range 3 {
		e.checkin("m1", "s1")
		e.tick()
		if again := find(e.checkin("m1", "s1"), contract.ActStart); again != nil {
			t.Fatalf("regranted to the refusing machine: %+v", again.Ref)
		}
	}
	got := e.job(j.ID)
	if got.State != contract.StateQueued || got.Losses != 0 || got.InfrastructureRetries != 0 ||
		got.Hold == nil || got.Hold.Scope != "m1" || !strings.Contains(got.Hold.Detail, cause.Reason) {
		t.Fatalf("state %s, losses %d, retries %d, hold %+v", got.State, got.Losses, got.InfrastructureRetries, got.Hold)
	}
	history, err := e.q.Ledger(e.ctx, j.ID, 0, -1, 100)
	if err != nil || !slices.ContainsFunc(history.Entries, func(entry contract.LedgerEntry) bool {
		return entry.Reason == `host_fault: input_staging storage_unavailable: shared input "data"`
	}) {
		t.Fatalf("history does not name the input: %+v, %v", history.Entries, err)
	}
	e.checkin("m2", "s2")
	e.tick()
	if next := find(e.checkin("m2", "s2"), contract.ActStart); next == nil || next.Ref.Job != j.ID {
		t.Fatal("a healthy machine did not take the job")
	}
}

// A grant the queue takes back before delivery says why in the job's history.
func TestWithdrawnGrantNamesWhy(t *testing.T) {
	e := newEnv(t)
	e.cfg.Planner = plan.New()
	e.reopen()
	j := e.submit(spec("x"))
	e.checkin("m1", "s1")
	e.tick()
	if _, err := e.q.SetHostOff(e.ctx, contract.HostOff{Machine: "m1", Off: true, Stop: true}); err != nil {
		t.Fatal(err)
	}
	e.checkin("m1", "s1")
	history, err := e.q.Ledger(e.ctx, j.ID, 0, -1, 100)
	if err != nil || !slices.ContainsFunc(history.Entries, func(entry contract.LedgerEntry) bool {
		return entry.State == "queued" && entry.Attempt == 1 && entry.Reason == "planned: queue stop maintenance"
	}) {
		t.Fatalf("withdrawal without a named cause: %+v, %v", history.Entries, err)
	}
	for _, entry := range history.Entries {
		if strings.Contains(entry.Reason, "no cause reported") {
			t.Fatalf("unnamed withdrawal: %+v", entry)
		}
	}
}
