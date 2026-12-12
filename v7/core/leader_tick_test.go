package core

import (
	"context"
	"errors"
	"testing"
	"testing/synctest"
	"time"

	"mycelium/v7/contract"
	"mycelium/v7/plan"
	"mycelium/v7/store"
)

func (v *voters) tickQueue(l *Leader) {
	v.t.Helper()
	if _, err := drive(v, func() (bool, error) { return false, l.Tick(v.t.Context()) }); err != nil {
		v.t.Fatal(err)
	}
}

func (v *voters) offer(l *Leader, round uint64, want contract.AttemptRef) {
	v.t.Helper()
	r := v.checkin(l, workerRound(round), false)
	if len(r.Directives) != 1 || r.Directives[0].Action != contract.ActStart || r.Directives[0].Ref != want {
		v.t.Fatalf("expected offer for %v, got %+v", want, r.Directives)
	}
}

func TestLeaderPlanPublication(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		e := newEnv(t)
		job := e.submit(spec("run"))
		synctest.Wait()
		v := newVoters(t, e)
		l := v.open(e.cfg)
		for _, id := range []string{schedulerID, completePrefix + job.ID + "/1"} {
			_, err := drive(v, func() (bool, error) {
				return false, l.SetSetting(WithOperationID(t.Context(), id), contract.SettingRelease, nil)
			})
			if code(err) != contract.CodeRequestInvalid {
				t.Fatalf("unreserved internal receipt %q: %v", id, err)
			}
		}
		v.checkin(l, workerRound(1), false)
		base := l.applied
		ctx, cancel := context.WithCancel(t.Context())
		defer cancel()
		done := make(chan error, 1)
		go func() { done <- l.Tick(ctx) }()
		v.holdProposal() // expiry
		for range len(v.wire) {
			v.deliver(<-v.wire)
		}
		v.holdProposal() // plan, with no expired history
		if !l.q.mu.TryLock() {
			t.Fatal("plan held queue lock during replication")
		}
		if l.applied != base+1 || len(l.q.attempts) != 0 || !l.q.plan.At.IsZero() || len(done) != 0 {
			t.Fatal("plan escaped before commit or empty pruning proposed")
		}
		l.q.mu.Unlock()
		cancel()
		if err := <-done; !errors.Is(err, context.Canceled) {
			t.Fatal(err)
		}
		v.drain()
		first := contract.AttemptRef{Job: job.ID, Attempt: 1}
		a := l.q.attempts[store.AttemptID(first)]
		if a == nil || !a.Unsent || l.applied != base+2 || len(l.q.plan.Starts) != 1 {
			t.Fatal("missing committed grant or plan after cancellation")
		}
		v.offer(l, 2, first)
		c := workerRound(3)
		c.Attempts = []contract.AttemptReport{{Ref: first, Phase: contract.PhaseRefused,
			Cause: &contract.Cause{Class: "host", Operation: "launch", Code: contract.CauseMemoryHeadroom}}}
		v.checkin(l, c, false)
		if j := l.q.jobs[job.ID]; j.State != contract.StateQueued || j.Losses != 0 || j.Starts != 0 || len(l.q.obs) != 1 || l.q.obs[0].Outcome != contract.OutcomePlanned {
			t.Fatal("RAM refusal charged a start or retry")
		}
		l = v.failover(e.cfg)
		misses, err := drive(v, func() ([]contract.CapacityMiss, error) { return l.CapacityHistory(t0, t0) })
		if err != nil || len(misses) != 1 || misses[0].Cause != contract.CapacityMemory || misses[0].Refusal != "launch" {
			t.Fatalf("lost RAM refusal on failover: %+v %v", misses, err)
		}
		v.tickQueue(l)
		if len(l.q.attempts) != 0 {
			t.Fatal("placed without a fresh inventory after election")
		}
		v.checkin(l, workerRound(4), false)
		v.tickQueue(l)
		v.offer(l, 5, contract.AttemptRef{Job: job.ID, Attempt: 2})
	})
}

func TestLeaderReservationRecovery(t *testing.T) {
	for _, stale := range []bool{false, true} {
		synctest.Test(t, func(t *testing.T) {
			e := newEnv(t)
			s := spec("run")
			s.Class, s.StartWindow = "production", "30s"
			job := e.submit(s)
			synctest.Wait()
			e.cfg.Planner = plan.New()
			v := newVoters(t, e)
			l := v.open(e.cfg)
			c := workerRound(1)
			c.Sample.Sequence = 7
			v.checkin(l, c, false)
			v.tickQueue(l)
			l = v.failover(e.cfg)
			c.Round, c.Sample.Sequence = 2, 9
			offer := find(v.checkin(l, c, false), contract.ActStart)
			if offer == nil || offer.Launch.PlannedOn != (contract.PlanSample{Session: c.Session, Sequence: 7}) {
				t.Fatalf("lost the original plan sample across election: %+v", offer)
			}
			e.clock.Advance(5 * time.Second)
			c.Round, c.Sample.Sequence = 3, 11
			c.Sample.At, c.Sample.MemoryStale = e.clock.Now(), stale
			c.Attempts = []contract.AttemptReport{{Ref: offer.Ref, Phase: contract.PhaseRefused, Cause: &contract.ErrLaunchRAM.Cause}}
			v.checkin(l, c, false)
			if stale {
				if l.q.jobs[job.ID].State != contract.StateQueued || !l.q.plan.At.IsZero() {
					t.Fatal("replanned against pre-refusal capacity")
				}
				c.Round++
				c.Sample.MemoryStale = false
				c.Sample.Sequence++
				c.Attempts = nil
				v.checkin(l, c, false)
			}
			// No tick or clock advance. The first recovered reading must
			// produce a committed replacement inside the original window.
			planned := c.Sample.Sequence
			c.Round++
			c.Sample.Sequence++
			c.Attempts = nil
			retry := find(v.checkin(l, c, false), contract.ActStart)
			if retry == nil || retry.Ref.Job != job.ID || retry.Ref.Attempt != 2 || retry.Launch.PlannedOn.Sequence != planned {
				t.Fatalf("no immediate replacement on recovered RAM (stale=%t): %+v", stale, retry)
			}
			if by := retry.Launch.StartBy; by == nil || !by.After(e.clock.Now()) || by.After(t0.Add(30*time.Second)) {
				t.Fatalf("lost the original start window: %v", by)
			}
			c.Round++
			now := e.clock.Now()
			c.Attempts = []contract.AttemptReport{{Ref: retry.Ref, Phase: contract.PhaseRunning, Started: true, StartedAt: &now}}
			v.checkin(l, c, false)
			if j := l.q.jobs[job.ID]; j.Starts != 1 || j.Losses != 0 || j.InfraRetries != 0 || j.State != contract.StateRunning {
				t.Fatalf("recovery charged for the refused reservation: %+v", j)
			}
		})
	}
}

func TestLeaderReservationStorm(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		e := newEnv(t)
		j := e.submit(spec("run"))
		synctest.Wait()
		e.cfg.Planner = plan.New()
		v := newVoters(t, e)
		l := v.open(e.cfg)
		c := workerRound(1)
		c.Sample.Sequence = 7
		v.checkin(l, c, false)
		v.tickQueue(l)
		c.Round++
		first := find(v.checkin(l, c, false), contract.ActStart)
		if first == nil {
			t.Fatal("missing first grant")
		}
		c.Round++
		c.Sample.Sequence = 8
		c.Attempts = []contract.AttemptReport{{Ref: first.Ref, Phase: contract.PhaseRefused, RefusedSequence: 8, Cause: &contract.ErrLaunchRAM.Cause}}
		before := l.scheduler.Round
		v.checkin(l, c, false)
		if l.scheduler.Round != before {
			t.Fatal("replanned on the invalidating sample")
		}
		v.tickQueue(l)
		if len(l.q.attempts) != 0 {
			t.Fatal("tick reused the invalidating sample")
		}
		before = l.scheduler.Round
		c.Round++
		c.Sample.Sequence++
		v.checkin(l, c, false)
		if l.scheduler.Round != before+1 {
			t.Fatal("missed the fresh sample after refusal")
		}
		// The worker can still be cleaning up the first reservation.
		// Every heartbeat names the retired ref alongside fresh capacity.
		var second *contract.Directive
		for range 6 {
			c.Round++
			c.Sample.Sequence++
			second = find(v.checkin(l, c, false), contract.ActStart)
		}
		if l.scheduler.Round != before+1 || second == nil || second.Ref.Attempt != 2 {
			t.Fatal("retired refusal triggered another pass")
		}
		// Good readings alternate with a loss right at release. An
		// election must preserve the per-job limit on immediate retries.
		l = v.failover(e.cfg)
		c.Round++
		c.Sample.Sequence += 2
		c.Attempts = []contract.AttemptReport{{Ref: second.Ref, Phase: contract.PhaseRefused, RefusedSequence: c.Sample.Sequence - 1, Cause: &contract.ErrLaunchRAM.Cause}}
		v.checkin(l, c, false)
		if l.scheduler.Round != 0 || l.q.jobs[j.ID].State != contract.StateQueued {
			t.Fatal("alternating RAM caused another immediate grant")
		}
		e.clock.Advance(busyPeriod)
		c.Round++
		c.Sample.Sequence++
		c.Sample.At = e.clock.Now()
		c.Attempts = nil
		v.checkin(l, c, false)
		v.tickQueue(l)
		c.Round++
		third := find(v.checkin(l, c, false), contract.ActStart)
		if third == nil || third.Ref != (contract.AttemptRef{Job: j.ID, Attempt: 3}) {
			t.Fatal("regular scheduler did not resume the job")
		}
	})
}

func TestLeaderCoalescesReplans(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		e := newEnv(t)
		v := newVoters(t, e)
		l := v.open(e.cfg)
		l.q.mu.Lock()
		for range 20 {
			l.requestReplan()
		}
		l.q.mu.Unlock()
		// Deliver Raft messages while the planner runs. If coalescing breaks,
		// extra planners block on planMu, which prevents synctest.Wait
		// from returning until the first proposal has committed.
		idle := make(chan struct{})
		go func() {
			synctest.Wait()
			close(idle)
		}()
		for {
			select {
			case p := <-v.wire:
				v.deliver(p)
			case <-idle:
				if l.scheduler.Round != 1 || l.replanPending {
					t.Fatalf("pending requests did not share a planner pass: %d rounds", l.scheduler.Round)
				}
				return
			}
		}
	})
}

func runningResult(t *testing.T) (*env, *voters, *Leader, contract.AttemptResult) {
	t.Helper()
	e := newEnv(t)
	j := e.submit(spec("run"))
	synctest.Wait()
	v := newVoters(t, e)
	l := v.open(e.cfg)
	v.checkin(l, workerRound(1), false)
	v.tickQueue(l)
	r := contract.AttemptResult{Ref: contract.AttemptRef{Job: j.ID, Attempt: 1}, Machine: "worker", Session: "first",
		StartedAt: tptr(t0), Success: true, Released: true, Run: time.Second, Outputs: contract.FileManifest{"out": ref(1)}}
	v.offer(l, 2, r.Ref)
	e.blobs.add(ref(1))
	return e, v, l, r
}

func (v *voters) complete(l *Leader, r contract.AttemptResult) error {
	_, err := drive(v, func() (bool, error) { return false, l.Complete(v.t.Context(), r) })
	return err
}

func TestLeaderPlannedStop(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		e, v, l, r := runningResult(t)
		e.planner.stop(contract.Stop{Ref: r.Ref, Cause: contract.StopRank, Grace: time.Minute})
		v.tickQueue(l)
		l = v.failover(e.cfg)
		c := workerRound(3)
		c.Attempts = []contract.AttemptReport{{Ref: r.Ref, Phase: contract.PhaseRunning, StartedAt: r.StartedAt, LiveTree: true}}
		reply := v.checkin(l, c, false)
		if len(reply.Directives) != 1 || reply.Directives[0].Action != contract.ActStop || reply.Directives[0].Cause != contract.StopRank {
			t.Fatalf("planned stop lost on election: %+v", reply.Directives)
		}
		r.Success, r.Outputs = false, nil
		if err := v.complete(l, r); err != nil {
			t.Fatal(err)
		}
		if j := l.q.jobs[r.Ref.Job]; j == nil || j.State != contract.StateQueued || j.PlannedStops != 1 || j.Losses != 0 {
			t.Fatalf("planned stop settled incorrectly: %+v", j)
		}
	})
}

func TestLeaderComplete(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		e, v, l, r := runningResult(t)
		r.Kept = contract.FileManifest{"kept": ref(2)}
		if err := v.complete(l, r); code(err) != contract.CodeArtifactUnknown {
			t.Fatalf("accepted missing kept file: %v", err)
		}
		e.blobs.add(ref(2))
		base := l.applied
		ctx, cancel := context.WithCancel(t.Context())
		defer cancel()
		done := make(chan error, 1)
		go func() { done <- l.Complete(ctx, r) }()
		v.holdProposal()
		if !l.q.mu.TryLock() {
			t.Fatal("result held queue lock during replication")
		}
		if l.applied != base || len(l.q.obs) != 0 || len(l.q.attempts) != 1 || len(done) != 0 {
			t.Fatal("result escaped before commit")
		}
		l.q.mu.Unlock()
		cancel()
		if err := <-done; !errors.Is(err, context.Canceled) {
			t.Fatal(err)
		}
		r.Outputs["out"] = ref(3)
		v.drain()
		if l.applied != base+1 || len(l.q.obs) != 1 || len(l.q.attempts) != 0 {
			t.Fatal("committed result lost after cancellation")
		}
		for _, d := range v.drivers[1:] {
			if err := d.LocalSnapshot(func(tx *store.Tx) error {
				job, err := tx.Job(r.Ref.Job)
				if err != nil || job == nil || job.State != contract.StateSucceeded || job.Starts != 1 || job.Outputs["out"] != ref(1) {
					t.Fatalf("wrong durable completion: %+v %v", job, err)
				}
				return nil
			}); err != nil {
				t.Fatal(err)
			}
		}
		l = v.failover(e.cfg)
		stats := e.blobs.stats
		e.blobs.expire(ref(1), ref(2))
		if err := v.complete(l, r); !errors.Is(err, contract.ErrStale) {
			t.Fatalf("accepted conflicting result: %v", err)
		}
		r.Outputs["out"] = ref(1)
		if err := v.complete(l, r); err != nil || e.blobs.stats != stats || l.applied != base+1 || len(l.q.obs) != 1 || l.q.usage["p"].Seconds != 1 {
			t.Fatalf("result replay lost receipt or charged twice: %v", err)
		}
	})
}

func TestLeaderCompleteFence(t *testing.T) {
	for _, rebind := range []bool{false, true} {
		synctest.Test(t, func(t *testing.T) {
			e, v, l, r := runningResult(t)
			block := make(chan struct{})
			e.blobs.block = block
			done := make(chan error, 1)
			go func() { done <- l.Complete(t.Context(), r) }()
			v.drain()
			if e.blobs.stats != 1 || !l.q.mu.TryLock() {
				t.Fatal("result verification blocked queue or never started")
			}
			if !rebind {
				l.q.epoch++
				l.q.fence[ref(1).SHA256] = l.q.epoch
			}
			l.q.mu.Unlock()
			c := workerRound(3)
			if rebind {
				c.PreviousSession, c.Session, c.Round = c.Session, "next", 1
			}
			c.Attempts = []contract.AttemptReport{{Ref: r.Ref, Phase: contract.PhaseExited}}
			v.checkin(l, c, false)
			close(block)
			v.drain()
			err := <-done
			if rebind && !errors.Is(err, contract.ErrStale) || !rebind && code(err) != contract.CodeFileStoreBusy || len(l.q.obs) != 0 {
				t.Fatalf("published through changed custody or file fence: %v", err)
			}
		})
	}
}

func TestLeaderExpirySettlement(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		e, v, l, r := runningResult(t)
		e.clock.Advance(2 * machineLossGrace)
		v.tickQueue(l)
		if !l.q.machines[r.Machine].lost || code(v.complete(l, r)) != contract.CodeCustodyPending || len(l.q.obs) != 0 {
			t.Fatal("lost recovery window after expiry")
		}
		e.clock.Advance(machineLossGrace)
		if err := v.complete(l, r); !errors.Is(err, contract.ErrStale) || len(l.q.obs) != 1 || e.blobs.stats != 0 {
			t.Fatalf("overdue publication did not settle before stale: %v", err)
		}
		l = v.failover(e.cfg)
		if err := v.complete(l, r); !errors.Is(err, contract.ErrStale) || len(l.q.obs) != 1 || l.q.jobs[r.Ref.Job].Losses != 0 {
			t.Fatalf("expiry replay changed settlement: %v", err)
		}
	})
}

func TestLeaderLearnAgain(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		_, v, l, r := runningResult(t)
		block := make(chan struct{})
		learned := -1
		l.q.cfg.Learn = func(obs []contract.Observation, _ time.Time) contract.Estimator {
			learned = len(obs)
			<-block
			return nil
		}
		done := make(chan error, 1)
		go func() { done <- l.Tick(t.Context()) }()
		v.drain()
		if learned != 0 || !l.q.mu.TryLock() {
			t.Fatal("learning blocked the queue or never started")
		}
		l.q.mu.Unlock()
		if err := v.complete(l, r); err != nil {
			t.Fatal(err)
		}
		close(block)
		v.drain()
		if err := <-done; err != nil || learned != 1 || len(l.q.plan.Starts) != 0 {
			t.Fatalf("planned with stale observations: %v", err)
		}
	})
}

func TestLeaderPrune(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		e := newEnv(t)
		job := e.submit(spec("done"))
		if _, err := e.q.Cancel(t.Context(), job.ID); err != nil {
			t.Fatal(err)
		}
		synctest.Wait()
		if _, err := e.q.db.Write(func(tx *store.Tx) error {
			for range pruneBatch + 1 {
				if _, err := tx.Append(store.Logs, store.LogRow{Job: job.ID, At: t0, Text: "line"}, job.ID, t0.UnixNano()); err != nil {
					return err
				}
			}
			return appendCapacity(tx, contract.CapacityMiss{At: t0, Job: job.ID})
		}); err != nil {
			t.Fatal(err)
		}
		e.clock.Advance(max(e.cfg.FileRetention, contract.CapacityWindow) + time.Hour)
		v := newVoters(t, e)
		l := v.open(e.cfg)
		v.tickQueue(l)
		for _, d := range v.drivers[1:] {
			if err := d.LocalSnapshot(func(tx *store.Tx) error {
				for _, table := range []string{store.Logs, store.CapacityMisses, "changes"} {
					if n, err := tx.Count(table, "at <= ?", t0.UnixNano()); err != nil || n != 0 {
						t.Fatalf("expired %s on voter: %d %v", table, n, err)
					}
				}
				var cur logCursor
				if ok, err := tx.Get(store.Settings, logCursorSetting, &cur); err != nil || !ok || cur.Job != job.ID {
					t.Fatalf("missing replicated log cursor: %+v %v", cur, err)
				}
				if n, err := tx.Count("receipts", ""); err != nil || n != 1 {
					t.Fatalf("scheduler leaked receipts: %d %v", n, err)
				}
				return nil
			}); err != nil {
				t.Fatal(err)
			}
		}
	})
}
