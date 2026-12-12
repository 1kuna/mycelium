package core

import (
	"context"
	"errors"
	"slices"
	"testing"
	"testing/synctest"
	"time"

	"mycelium/v7/contract"
	"mycelium/v7/store"
)

func workerRound(round uint64) contract.Checkin {
	inv := inventory
	return contract.Checkin{
		Machine: "worker", Session: "first", Ledger: "ledger", LedgerComplete: true, Round: round,
		Inventory: &inv, Sample: contract.Sample{At: t0, FreeCPUs: 8,
			Pools: []contract.Pool{{Name: "ram", CapacityBytes: inv.RAMBytes, FreeBytes: 30 << 30}}},
	}
}

func (v *voters) checkin(l *Leader, c contract.Checkin, replay bool) contract.CheckinReply {
	v.t.Helper()
	got, err := drive(v, func() (contract.CheckinReply, error) { return l.Checkin(v.t.Context(), c) })
	want := contract.CheckinBinding{Cluster: "test", Term: l.term, Machine: c.Machine, Ledger: c.Ledger, Session: c.Session, Round: c.Round, Replayed: replay}
	if err != nil || got.Binding == nil || *got.Binding != want {
		v.t.Fatalf("check-in binding: %+v, want %+v, err %v", got.Binding, want, err)
	}
	if replay && (len(got.Directives)+len(got.Stale) != 0 || got.PrepareKey != "" || got.Release != nil) {
		v.t.Fatalf("duplicate issued actions: %+v", got)
	}
	return got
}

func (v *voters) rejectCheckin(l *Leader, c contract.Checkin) {
	v.t.Helper()
	before := l.applied
	got, err := drive(v, func() (contract.CheckinReply, error) { return l.Checkin(v.t.Context(), c) })
	want := contract.CodeMachineSessionConflict
	if c.Round == 0 {
		want = contract.CodeRequestInvalid
		var invalid *contract.APIError
		if !errors.As(err, &invalid) || invalid.Field != "checkin" {
			v.t.Fatalf("zero round bypassed check-in validation: %v", err)
		}
	}
	if code(err) != want || got.Binding != nil || len(got.Directives) != 0 || before != l.applied {
		v.t.Fatalf("accepted stale or conflicting inventory from %s round %d: %+v, %v", c.Session, c.Round, got, err)
	}
}

// Stop ticking the original leader and let the other two voters elect.
func (v *voters) failover(cfg Config) *Leader {
	v.t.Helper()
	for range 50 {
		for _, d := range v.drivers[2:] {
			if err := d.Tick(); err != nil {
				v.t.Fatal(err)
			}
			v.drain()
			if term := d.LeaderTerm(); term != 0 {
				l, err := drive(v, func() (*Leader, error) { return loadLeader(v.t.Context(), cfg, d, term) })
				if err != nil {
					v.t.Fatal(err)
				}
				return l
			}
		}
	}
	v.t.Fatal("no successor elected")
	return nil
}

func TestLeaderCheckinOffer(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		e := newEnv(t)
		c := workerRound(10)
		if _, err := e.q.Checkin(t.Context(), c); err != nil {
			t.Fatal(err)
		}
		j := e.submit(spec("run"))
		e.tick()
		synctest.Wait()
		v := newVoters(t, e)
		l := v.open(e.cfg)
		base := l.applied
		ref := contract.AttemptRef{Job: j.ID, Attempt: 1}
		id := store.AttemptID(ref)
		ctx, cancel := context.WithCancel(t.Context())
		defer cancel()
		done := make(chan error, 1)
		go func() { _, err := l.Checkin(ctx, c); done <- err }()
		v.holdProposal()
		if !l.q.mu.TryLock() {
			t.Fatal("check-in held the queue mutex through quorum wait")
		}
		if len(done) != 0 || l.applied != base || !l.q.attempts[id].Unsent || !l.q.machines[c.Machine].lastSeen.IsZero() {
			t.Fatal("check-in published before commit")
		}
		l.q.mu.Unlock()
		cancel()
		if err := <-done; !errors.Is(err, context.Canceled) {
			t.Fatalf("lost reply: %v", err)
		}
		c.Sample.Pools[0].FreeBytes = 0
		v.drain()
		c = workerRound(10)
		if a := l.q.attempts[id]; a.Unsent || a.Ledger != c.Ledger || l.applied != base+1 ||
			l.q.machines[c.Machine].sample.Pools[0].FreeBytes != c.Sample.Pools[0].FreeBytes {
			t.Fatal("cancelled caller lost custody or changed the applied sample")
		}
		v.checkin(l, c, true)
		conflict := c
		conflict.Ready = []string{"different"}
		v.rejectCheckin(l, conflict)
		if l.applied != base+1 {
			t.Fatal("duplicate consumed a sequence")
		}

		// A fresh inventory can resend the same offer. Even with no row
		// changes it must wait for its own committed receipt.
		next := workerRound(11)
		var got contract.CheckinReply
		go func() {
			var err error
			got, err = l.Checkin(t.Context(), next)
			done <- err
		}()
		v.holdProposal()
		if len(done) != 0 || l.applied != base+1 {
			t.Fatal("resend escaped before commit")
		}
		v.drain()
		if err := <-done; err != nil || len(got.Directives) != 1 || got.Directives[0].Action != contract.ActStart || got.Directives[0].Ref != ref || l.applied != base+2 {
			t.Fatalf("resend changed offer or skipped receipt: %+v %v", got, err)
		}
		l = v.failover(e.cfg)
		if _, err := drive(v, func() (contract.Cancellation, error) {
			return l.Cancel(WithOperationID(t.Context(), "cancel"), j.ID)
		}); err != nil {
			t.Fatal(err)
		}
		v.checkin(l, next, true)
		v.rejectCheckin(l, c)
		if a := l.q.attempts[id]; a == nil || a.Stop == nil || a.Released {
			t.Fatal("delayed empty inventory released the cancelled offer")
		}
		release := workerRound(12)
		release.Attempts = []contract.AttemptReport{{Ref: ref, Phase: contract.PhaseReleased}}
		for _, replay := range []bool{false, true} {
			if got := v.checkin(l, release, replay); !slices.Equal(got.ReleaseAcks, []contract.AttemptRef{ref}) || l.q.attempts[id] != nil {
				t.Fatalf("lost release acknowledgement: %+v", got)
			}
		}
	})
}

func TestLeaderCheckinRetryBeforeCommit(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		e := newEnv(t)
		c := workerRound(1)
		if _, err := e.q.Checkin(t.Context(), c); err != nil {
			t.Fatal(err)
		}
		j := e.submit(spec("waiting"))
		e.tick()
		synctest.Wait()
		v := newVoters(t, e)
		l := v.open(e.cfg)
		id := store.AttemptID(contract.AttemptRef{Job: j.ID, Attempt: 1})
		c.Retry = true // first transmission never reached a voter
		got := v.checkin(l, c, false)
		if len(got.Directives) != 0 || !l.q.attempts[id].Unsent || !l.q.machines[c.Machine].sample.MemoryStale {
			t.Fatal("retry authorized a start or published old capacity as fresh")
		}
		c.Retry = false
		v.checkin(l, c, true) // original delivery arrived late
		c.Round++
		got = v.checkin(l, c, false)
		if len(got.Directives) != 1 || got.Directives[0].Action != contract.ActStart {
			t.Fatal("fresh capacity failed to release the waiting offer")
		}
		c.Retry = true
		v.checkin(l, c, true) // committed reply was lost
		c.Sample.Pools[0].FreeBytes--
		v.rejectCheckin(l, c)
	})
}

func TestLeaderCheckinSuccession(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		e := newEnv(t)
		v := newVoters(t, e)
		l := v.open(e.cfg)
		v.rejectCheckin(l, workerRound(0))
		first := workerRound(8)
		collide := func() {
			ctx := WithOperationID(t.Context(), checkinPrefix+first.Machine)
			_, err := drive(v, func() (bool, error) { return false, l.SetSetting(ctx, "key", []byte("true")) })
			if code(err) != contract.CodeRequestInvalid {
				t.Fatalf("ordinary write claimed worker receipt ID: %v", err)
			}
		}
		collide()
		v.checkin(l, first, false)
		collide()
		next := workerRound(1)
		next.PreviousSession, next.Session = first.Session, "second"
		v.checkin(l, next, false)
		l = v.open(e.cfg)
		v.checkin(l, next, true)
		// The second session still names the first in its custody handoff.
		// Only the second session can be the next worker's predecessor.
		skipped := workerRound(1)
		skipped.Session, skipped.PreviousSession = "third", first.Session
		v.rejectCheckin(l, skipped)
		next.Round, next.PreviousSession = 2, ""
		v.checkin(l, next, false)
		l = v.failover(e.cfg)
		e.clock.Advance(3 * machineLossGrace)
		before := l.q.lossDeadlines(e.clock.Now())[first.Machine]
		first.Round = 99
		v.rejectCheckin(l, first)
		first.PreviousSession = next.Session
		v.rejectCheckin(l, first)
		wrong := workerRound(1)
		wrong.Session, wrong.PreviousSession, wrong.Ledger = "third", next.Session, "replacement"
		v.rejectCheckin(l, wrong)
		if after := l.q.lossDeadlines(e.clock.Now())[first.Machine]; after != before {
			t.Fatal("retired or unbound worker refreshed contact")
		}
		wrong.Ledger = next.Ledger
		v.checkin(l, wrong, false)
	})
}

func TestLeaderCheckinArrival(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		e := newEnv(t)
		v := newVoters(t, e)
		l := v.open(e.cfg)
		v.checkin(l, workerRound(1), false)
		c := workerRound(2)
		e.clock.Advance(time.Second)
		first := e.clock.Now()
		for range 2 {
			ctx, cancel := context.WithCancel(t.Context())
			done := make(chan error, 1)
			go func() { _, err := l.Checkin(ctx, c); done <- err }()
			synctest.Wait()
			arrived := l.q.lossDeadlines(e.clock.Now())[c.Machine].contact
			cancel()
			if err := <-done; !errors.Is(err, context.Canceled) || !arrived.Equal(first) {
				t.Fatalf("expected first arrival while quorum stalled, got %v %v", arrived, err)
			}
			v.drain()
			e.clock.Advance(time.Second)
		}
		v.checkin(l, c, false)
		e.clock.Advance(time.Second)
		v.checkin(l, c, true)
		if !l.q.lossDeadlines(e.clock.Now())[c.Machine].contact.Equal(first) || !l.q.machines[c.Machine].lastSeen.Equal(first) {
			t.Fatal("duplicate extended contact")
		}
	})
}

func TestLeaderCheckinRetainedRelease(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		e := newEnv(t)
		s := spec("late")
		cutoff := t0.Add(defaultStartWindow)
		s.Class, s.StartBy = "production", &cutoff
		j := e.submit(s)
		c := workerRound(1)
		if _, err := e.q.Checkin(t.Context(), c); err != nil {
			t.Fatal(err)
		}
		e.tick()
		synctest.Wait()
		v := newVoters(t, e)
		l := v.open(e.cfg)
		start := find(v.checkin(l, c, false), contract.ActStart)
		if start == nil || start.Ref.Job != j.ID {
			t.Fatal("missing start")
		}
		c.Round++
		report := running(start.Ref)
		began := cutoff.Add(time.Second)
		report.StartedAt = &began
		c.Attempts = []contract.AttemptReport{report}
		v.checkin(l, c, false)
		if l.q.jobs[j.ID] != nil || l.q.attempts[store.AttemptID(start.Ref)] == nil {
			t.Fatal("expected a terminal job with unresolved custody")
		}
		c.Round++
		c.Attempts = []contract.AttemptReport{{Ref: start.Ref, Phase: contract.PhaseReleased}}
		v.checkin(l, c, false)
		got, err := drive(v, func() (contract.Job, error) { return l.Job(t.Context(), j.ID) })
		if err != nil || got.State != contract.StateFailed || got.DiagnosticCode != "start_deadline_exceeded" ||
			l.q.attempts[store.AttemptID(start.Ref)] != nil || len(l.q.obs) != 1 {
			t.Fatalf("release lost terminal job or observation: %+v %v", got, err)
		}
	})
}

func TestLeaderCheckinDeletionReceipt(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		e := newEnv(t)
		c := workerRound(1)
		s := spec("private")
		s.WorkerData = contract.WorkerDataEphemeral
		e.submit(s)
		ref := e.start(c.Machine, c.Session)
		if err := e.complete(c.Machine, c.Session, ref, true, contract.OutcomeAccepted, nil); err != nil {
			t.Fatal(err)
		}
		synctest.Wait()
		v := newVoters(t, e)
		l := v.open(e.cfg)
		c.Attempts = []contract.AttemptReport{{
			Ref: ref, Phase: contract.PhaseReleased, PrivateData: true,
			Deletion: &contract.DeletionReceipt{Machine: c.Machine, Verified: true, At: t0,
				Removed: []string{"attempt_tree", "custody_payload"}},
		}}
		got := v.checkin(l, c, false)
		if !slices.Equal(got.DeletionAcks, []contract.AttemptRef{ref}) {
			t.Fatalf("missing deletion acknowledgement: %+v", got)
		}
		l = v.failover(e.cfg)
		if replay := v.checkin(l, c, true); !slices.Equal(replay.DeletionAcks, got.DeletionAcks) {
			t.Fatalf("lost committed deletion acknowledgement: %+v", replay)
		}
	})
}
