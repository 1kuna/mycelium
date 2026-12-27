package core

import (
	"testing"
	"time"

	"mycelium/v7/contract"
)

func TestAuditCompletionAfterTwoQueueRestarts(t *testing.T) {
	e := newEnv(t)
	j := e.submit(spec("fixture"))
	ref := e.start("original", "initial")
	for range 2 {
		e.clock.Advance(machineLossGrace - time.Second)
		e.reopen()
		e.q.StartServing()
	}
	e.clock.Advance(machineLossGrace - time.Second)
	e.checkin("peer", "peer")
	e.tick()
	if d := find(e.checkin("peer", "peer"), contract.ActStart); d != nil {
		t.Fatalf("started a replacement during the second queue's grace: %+v", d)
	}
	report := contract.AttemptReport{Ref: ref, Phase: contract.PhaseExited, Started: true, StartedAt: &t0}
	if got := e.checkin("original", "initial", report); len(got.Stale) != 0 || find(got, contract.ActStart) != nil {
		t.Fatalf("queue refused the held result or issued a start: %+v", got)
	}
	must(t, e.complete("original", "initial", ref, true, "", nil))
	if got := e.job(j.ID); got.State != contract.StateSucceeded || got.Attempt != ref.Attempt || got.Starts != 1 || got.Losses != 0 {
		t.Fatalf("recovered job %+v", got)
	}
}

func TestAuditClockWithoutMonotonicReading(t *testing.T) {
	e := newEnv(t)
	j := e.submit(spec("fixture"))
	ref := e.start("original", "initial")
	e.clock.Advance(-time.Hour)
	e.checkin("peer", "peer")
	e.tick()
	if got := e.job(j.ID); got.State != contract.StateRunning || got.Attempt != ref.Attempt {
		t.Fatalf("backward jump changed the grant: %+v", got)
	}
	e.clock.Advance(2 * time.Hour)
	e.checkin("peer", "peer")
	e.tick()
	if got := find(e.checkin("peer", "peer"), contract.ActStart); got == nil || got.Ref.Job != j.ID || got.Ref.Attempt != ref.Attempt+1 {
		t.Fatalf("forward jump did not produce the expected expiry and replacement: %+v", got)
	}
}

func TestAuditLeaveReplyLostBeforeTwoQueueRestarts(t *testing.T) {
	e := newEnv(t)
	j := e.submit(spec("fixture"))
	ref := e.start("original", "initial")
	if waiting, err := e.q.Leave(e.ctx, "original", false); err != nil || !waiting {
		t.Fatalf("initial leave: waiting %v, %v", waiting, err)
	}
	e.reopen()
	e.reopen()
	report := running(ref)
	report.LiveTree = true
	if reply := e.checkin("original", "initial", report); len(reply.Stale) != 0 || find(reply, contract.ActStop) != nil {
		t.Fatalf("restart changed the wait-for-finish decision: %+v", reply)
	}
	if waiting, err := e.q.Leave(e.ctx, "original", false); err != nil || !waiting {
		t.Fatalf("replayed leave: waiting %v, %v", waiting, err)
	}
	must(t, e.complete("original", "initial", ref, true, "", nil))
	e.submit(spec("next"))
	e.checkin("original", "initial")
	e.tick()
	if d := find(e.checkin("original", "initial"), contract.ActStart); d != nil {
		t.Fatalf("leaving machine got a new grant after restart: %+v", d)
	}
	if got := e.job(j.ID); got.State != contract.StateSucceeded || got.Starts != 1 {
		t.Fatalf("leaving machine's job: %+v", got)
	}
}
