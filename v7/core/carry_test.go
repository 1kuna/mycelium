package core

import (
	"context"
	"slices"
	"testing"
	"time"

	"mycelium/v7/contract"
	"mycelium/v7/store"
)

func (e *env) viewOf(id string) contract.JobView {
	e.t.Helper()
	e.q.mu.Lock()
	defer e.q.mu.Unlock()
	for _, j := range e.q.snapshot().Jobs {
		if j.ID == id {
			return j
		}
	}
	e.t.Fatalf("no view of %s", id)
	return contract.JobView{}
}

func movable() contract.Spec {
	s := spec("sh", "-c", "work")
	s.Resumable, s.CheckpointPolicy = true, "local_files"
	return s
}

// A grant names the reading it was planned on. A worker that has dropped file cache since
// takes a launch without one to be served by that, so it would never drop any again.
func TestAGrantNamesItsReading(t *testing.T) {
	e := newEnv(t)
	e.submit(movable())
	in := contract.Checkin{Machine: "a", Session: "s1", Inventory: &inventory, SupportsSharedHost: true,
		Sample: contract.Sample{Sequence: 7, At: e.clock.Now(), FreeCPUs: 8, Pools: []contract.Pool{{Name: "ram", CapacityBytes: inventory.RAMBytes, FreeBytes: 30 << 30}}}}
	if _, err := e.q.Checkin(e.ctx, in); err != nil {
		t.Fatal(err)
	}
	e.tick()
	in.Sample.Sequence, in.Sample.At = 8, e.clock.Now()
	r, err := e.q.Checkin(e.ctx, in)
	if err != nil {
		t.Fatal(err)
	}
	if d := find(r, contract.ActStart); d == nil || d.Launch.PlannedOn != (contract.PlanSample{Session: "s1", Sequence: 7}) {
		t.Fatalf("granted %+v", d)
	}
}

// A launch the worker refuses for want of RAM waits for that much more room than the plan
// had counted, and only until it starts there.
func TestARefusedLaunchWaitsForWhatItLacked(t *testing.T) {
	const gib = 1 << 30
	for _, tc := range []struct{ short, want uint64 }{{7 * gib, 38 * gib}, {0, 0}} {
		e := newEnv(t)
		id := e.submit(movable()).ID
		e.checkin("a", "s1")
		e.planner.mu.Lock()
		e.planner.aside = 12 * gib
		e.planner.mu.Unlock()
		e.tick()
		d := find(e.checkin("a", "s1"), contract.ActStart)
		if d == nil {
			t.Fatal("not granted")
		}
		e.q.wg.Wait()
		e.q.mu.Lock()
		e.q.planning = true // or the plan this refusal asks for may grant it again before the test looks
		e.q.mu.Unlock()
		cause := contract.ErrLaunchRAM.Cause
		e.checkin("a", "s1", contract.AttemptReport{Ref: d.Ref, Phase: contract.PhaseRefused, Cause: &cause, RefusedSequence: 1,
			RefusedRAM: &contract.RAMRetry{At: e.clock.Now(), Usable: 43 * gib, Short: tc.short}})
		if v := e.viewOf(id); v.State != contract.StateQueued || v.RAMRetries["a"].Launch != tc.want {
			t.Fatalf("%d short: %s, %+v", tc.short, v.State, v.RAMRetries)
		}
	}
}

// A move the worker finds impossible is taken back: the attempt runs on, nothing orders it
// again, and the planner is told why it stays.
func TestAMoveThatCantBeSavedIsWithdrawn(t *testing.T) {
	e := newEnv(t)
	id := e.submit(movable()).ID
	ref := e.start("a", "s1")
	r := running(ref)
	r.CanMove = contract.MoveProgram
	e.checkin("a", "s1", r)
	e.planner.stops = []contract.Stop{{Ref: ref, Cause: contract.StopMove, Save: true, To: "b"}}
	e.tick()
	if d := find(e.checkin("a", "s1", r), contract.ActStop); d == nil || !d.Save {
		t.Fatalf("stop %+v", d)
	}
	if v := e.viewOf(id); v.Running.StopTo != "b" || !v.Running.Stopping {
		t.Fatalf("while stopping: %+v", v.Running)
	}
	r.CanMove, r.StaysWhy = "", "it uses io_uring"
	if d := find(e.checkin("a", "s1", r), contract.ActStop); d != nil {
		t.Fatalf("still ordered: %+v", d)
	}
	v := e.viewOf(id)
	if v.State != contract.StateRunning || v.CarryTo != "" || v.Running.Stopping || v.Running.Resumable || v.Running.StaysWhy != "it uses io_uring" {
		t.Fatalf("after: %+v %+v", v, v.Running)
	}
	if err := e.complete("a", "s1", ref, true, contract.OutcomeAccepted, nil); err != nil {
		t.Fatal(err)
	}
	if j := e.job(id); j.State != contract.StateSucceeded || j.Attempt != 1 {
		t.Fatalf("%s after %d attempts", j.State, j.Attempt)
	}
}

// The planner is told when a frozen program should be gone, which is long before the worker
// would end it, and later again while its save still grows.
func TestAFrozenProgramIsExpectedSoon(t *testing.T) {
	e := newEnv(t)
	id := e.submit(movable()).ID
	ref := e.start("a", "s1")
	r := running(ref)
	r.CanMove = contract.MoveProgram
	e.checkin("a", "s1", r)
	e.planner.stops = []contract.Stop{{Ref: ref, Cause: contract.StopMove, Save: true, Grace: contract.FirstSaveGrace, To: "b"}}
	e.tick()
	d := find(e.checkin("a", "s1", r), contract.ActStop)
	if d == nil || d.Grace != contract.FirstSaveGrace {
		t.Fatalf("stop %+v", d)
	}
	if by := e.viewOf(id).Running.ReleaseBy.Sub(e.clock.Now()); by < contract.FreezeTime(0) || by > time.Minute {
		t.Fatalf("expected gone in %v", by)
	}
	e.clock.Advance(2 * time.Minute)
	r.Phase, r.Stopping, r.SaveProgress = contract.PhaseSaving, true, contract.SaveProgress{Generation: 0, Written: 1 << 30}
	e.checkin("a", "s1", r)
	if by := e.viewOf(id).Running.ReleaseBy; !by.After(e.clock.Now()) {
		t.Fatalf("late by %v though it still saves", e.clock.Now().Sub(by))
	}
}

// A destination that has no room when the grant reaches it has not been reached: the program
// is still on its way there, so nothing sends it back only to order it away again.
func TestAGrantTakenBackKeepsWhereTheProgramWasGoing(t *testing.T) {
	e := newEnv(t)
	id := e.submit(movable()).ID
	from := e.start("b", "s1")
	r := running(from)
	r.CanMove = contract.MoveProgram
	e.checkin("b", "s1", r)
	e.checkin("a", "s1")
	e.planner.stop(contract.Stop{Ref: from, Cause: contract.StopMove, Save: true, To: "a"})
	e.tick()
	e.checkin("b", "s1", r)
	if err := e.complete("b", "s1", from, false, contract.OutcomePlanned, nil); err != nil {
		t.Fatal(err)
	}
	e.tick()
	if j := e.stored(id); j.Attempt != 2 || j.CarryTo != "" {
		t.Fatalf("not granted: %+v", j)
	}
	e.planner.rest(true)
	full := func(free uint64) *contract.Directive {
		e.clock.Advance(time.Second)
		c, err := e.q.Checkin(e.ctx, contract.Checkin{Machine: "a", Session: "s1", Inventory: &inventory, SupportsSharedHost: true,
			Sample: contract.Sample{At: e.clock.Now(), Pools: []contract.Pool{{Name: "ram", CapacityBytes: inventory.RAMBytes, FreeBytes: free}}, FreeCPUs: 8}})
		if err != nil {
			t.Fatal(err)
		}
		return find(c, contract.ActStart)
	}
	if d := full(1 << 20); d != nil {
		t.Fatalf("started without room: %+v", d)
	}
	if v := e.viewOf(id); v.State != contract.StateQueued || v.CarryTo != "a" {
		t.Fatalf("after the grant was taken back: %s, going to %q", v.State, v.CarryTo)
	}
	blob := ref(1)
	e.blobs.add(blob)
	j := e.stored(id)
	j.Checkpoint = &store.Checkpoint{Generation: 1, Target: contract.ExecutionTarget{OS: "linux", Arch: "amd64", Platform: "cpu"},
		Files: contract.FileManifest{"generation-1/" + contract.CheckpointProgramFile: blob}}
	if err := e.q.write(func(tx *store.Tx) error { return tx.PutJob(&j) }); err != nil {
		t.Fatal(err)
	}
	e.reopen()
	if v := e.viewOf(id); v.CarryTo != "a" {
		t.Fatalf("after a restart, going to %q", v.CarryTo)
	}
	e.checkin("a", "s1")
	e.planner.rest(false)
	e.tick()
	if d := full(30 << 30); d == nil {
		t.Fatal("never carried on")
	}
	if j := e.stored(id); j.CarryTo != "" {
		t.Fatalf("arrived, still going to %q", j.CarryTo)
	}
}

// A whole save holds what the program had in memory, so only work that may be saved that
// way is, and its bytes go at the next sweep once a newer save or the job's end replaces it.
func TestAWholeSaveIsKeptNoLongerThanItsJob(t *testing.T) {
	t.Parallel()
	eachEngine(t, func(t *testing.T, r *rig) {
		w := r.station("worker")
		w.report(t)
		for i, c := range []struct {
			name string
			spec func(*contract.Spec)
			kept bool
		}{
			{"plain", func(*contract.Spec) {}, true},
			{"production", func(s *contract.Spec) { s.Class = "production" }, false},
			{"private", func(s *contract.Spec) { s.WorkerData = contract.WorkerDataEphemeral }, false},
		} {
			base := 1000 * (i + 1)
			s := spec("sh", "-c", c.name)
			c.spec(&s)
			j := r.queue(t, s)
			r.plan(t)
			at := w.start(t)
			w.report(t, running(at))
			save := func(n int) error {
				p := contract.CheckpointPublication{Ref: at, Machine: w.Machine, Session: w.Session, Marker: ref(base + 100 + n),
					Checkpoint: contract.FileCheckpoint{Generation: int64(n), Files: contract.FileManifest{contract.ProgramPart(int64(n), 0): ref(base + n)}}}
				if n == 3 { // what changed since the one before, on top of it
					p.Checkpoint.Files = contract.FileManifest{contract.ProgramPart(3, 0): ref(base + 2), contract.ProgramPart(3, 1): ref(base + 3)}
				}
				r.blobs.add(refs(checkpointFiles(p))...)
				_, err := r.Queue.PublishCheckpoint(t.Context(), p)
				return err
			}
			swept := func(of ...int) (n int) {
				count := func(f contract.FileRef) {
					for _, i := range of {
						if f == ref(base+i) {
							n++
						}
					}
				}
				if m, ok := r.Queue.(*Member); ok {
					must(t, m.ExpireFiles(t.Context(), r.clock.Now()))
					must(t, m.ReclaimFiles(t.Context(), func(_ context.Context, f SweepTarget) error { count(f.Ref); return nil }))
					return n
				}
				files, err := r.Queue.(contract.FileSweep).CondemnFiles(t.Context(), r.clock.Now())
				must(t, err)
				for _, f := range files {
					count(f)
				}
				return n
			}
			if err := save(1); c.kept && err != nil || !c.kept && code(err) != contract.CodeCheckpointPolicy {
				t.Fatalf("%s: saved whole: %v", c.name, err)
			}
			if c.kept {
				if n := swept(1); n != 0 {
					t.Fatal("a sweep took the save of a running job")
				}
				must(t, save(2))
				if n := swept(1, 2); n != 1 {
					t.Fatalf("%d saves swept after a newer one, want the old one", n)
				}
				must(t, save(3))
				if n := swept(2, 3); n != 0 {
					t.Fatal("a sweep took what the newest save still needs")
				}
			}
			exit := 0
			w.finish(t, contract.AttemptResult{Ref: at, Released: true, Success: true, ExitCode: &exit, Run: 1e9})
			if got := r.read(t, j.ID); got.State != contract.StateSucceeded {
				t.Fatalf("%s: %s", c.name, got.State)
			}
			if n := swept(2, 3); c.kept && n != 2 {
				t.Fatal("the save outlived its job")
			}
		}
	})
}

// Nothing reports that a guest that failed is mended, so its route rests before it is tried
// again. Without that one job failed nineteen times in thirty seconds.
func TestAFailedGuestRestsItsRoute(t *testing.T) {
	e := newEnv(t)
	id := e.submit(movable()).ID
	ref := e.start("a", "s1")
	e.checkin("a", "s1", running(ref))
	exit := contract.AttemptResult{Machine: "a", Session: "s1", Ref: ref, Released: true, Outcome: contract.OutcomeHostFault,
		Cause: &contract.Cause{Operation: "follow", Class: "host", Code: "guest_failed"}}
	if err := e.q.Complete(e.ctx, exit); err != nil {
		t.Fatal(err)
	}
	holds := e.viewOf(id).LaunchFailures["a"]
	if len(holds) != 1 {
		t.Fatalf("holds %+v", holds)
	}
	for _, h := range holds {
		if h.Until == nil || h.Until.Sub(e.clock.Now()) != contract.EnvironmentRetryDelay {
			t.Fatalf("held until %v", h.Until)
		}
	}
}

// No machine moves jobs here. A job that keeps its own saves happens to call its
// one file program.zst, and must go on from it as it does from any other name.
func TestAJobsOwnSaveMayHaveAnyName(t *testing.T) {
	for _, name := range []string{"state.zst", "program.zst"} {
		t.Run(name, func(t *testing.T) {
			e := newEnv(t)
			s := spec("sh", "-c", "work")
			s.Resumable, s.CheckpointPolicy = true, "local_files"
			id := e.submit(s).ID
			at := e.start("a", "s1")
			p := contract.CheckpointPublication{Ref: at, Machine: "a", Session: "s1", Marker: ref(101),
				Checkpoint: contract.FileCheckpoint{Generation: 1, Files: contract.FileManifest{"generation-1/" + name: ref(1)}}}
			e.blobs.add(refs(checkpointFiles(p))...)
			if ack, err := e.q.PublishCheckpoint(e.ctx, p); err != nil || !ack.Accepted {
				t.Fatal(ack, err)
			}
			if err := e.complete("a", "s1", at, false, contract.OutcomeHostFault, nil); err != nil {
				t.Fatal(err)
			}
			e.clock.Advance(time.Hour)
			e.checkin("a", "s1")
			e.tick()
			if got := e.stored(id); got.State != contract.StateRunning {
				t.Errorf("the job never starts again: %s, %+v", got.State, got.LastHold)
			}
		})
	}
}

// A job woken from a whole save then meets something a guest can't give it. Its
// save is dropped, and nothing of it may stay for the ordinary retention.
func TestAnUnsuitedJobsWholeSaveGoesAtOnce(t *testing.T) {
	eachEngine(t, func(t *testing.T, r *rig) {
		w := r.station("worker")
		w.report(t)
		r.queue(t, spec("sh", "-c", "plain"))
		r.plan(t)
		at := w.start(t)
		w.report(t, running(at))
		p := contract.CheckpointPublication{Ref: at, Machine: w.Machine, Session: w.Session, Marker: ref(101),
			Checkpoint: contract.FileCheckpoint{Generation: 1, Files: contract.FileManifest{"generation-1/program.zst": ref(1)}}}
		r.blobs.add(refs(checkpointFiles(p))...)
		_, err := r.Queue.PublishCheckpoint(t.Context(), p)
		must(t, err)
		// Another copy was on its way when it ended.
		_, err = r.Queue.PublishCheckpoint(t.Context(), contract.CheckpointPublication{Ref: at, Machine: w.Machine, Session: w.Session,
			Checkpoint: contract.FileCheckpoint{Generation: 2}, Sending: []contract.FileRef{ref(102), ref(2)}})
		must(t, err)
		w.finish(t, contract.AttemptResult{Ref: at, Released: true, Outcome: contract.OutcomeHostFault,
			Cause: &contract.Cause{Operation: "follow", Class: "host", Code: contract.CauseGuestUnsuited, Reason: "closed"}})
		got := map[contract.FileRef]bool{}
		if m, ok := r.Queue.(*Member); ok {
			must(t, m.ExpireFiles(t.Context(), r.clock.Now()))
			must(t, m.ReclaimFiles(t.Context(), func(_ context.Context, f SweepTarget) error { got[f.Ref] = true; return nil }))
		} else {
			files, err := r.Queue.(contract.FileSweep).CondemnFiles(t.Context(), r.clock.Now())
			must(t, err)
			for _, f := range files {
				got[f] = true
			}
		}
		if !got[ref(1)] || !got[ref(101)] || !got[ref(2)] || !got[ref(102)] {
			t.Errorf("after the drop only %v are swept", got)
		}
	})
}

// A worker that started while a job was being put away may take the end it was told
// to come to for the job's own.
func TestAJobPutAwayWhileItsWorkerRestartsIsQueued(t *testing.T) {
	e := newEnv(t)
	id := e.submit(spec("sh", "-c", "work")).ID
	at := e.start("a", "s1")
	r := running(at)
	r.CanMove = contract.MoveProgram
	e.checkin("a", "s1", r)
	if _, err := e.q.Leave(e.ctx, "a", true); err != nil {
		t.Fatal(err)
	}
	if d := find(e.checkin("a", "s1", r), contract.ActStop); d == nil || !d.Save {
		t.Fatalf("stop %+v", d)
	}
	exit := 75
	if err := e.q.Complete(e.ctx, contract.AttemptResult{Machine: "a", Session: "s1", Ref: at, Released: true, ExitCode: &exit, Run: time.Minute,
		Outcome: contract.OutcomeJobFault, Cause: &contract.Cause{Operation: "command", Class: "command_exit", ExitCode: &exit}}); err != nil {
		t.Fatal(err)
	}
	if j := e.job(id); j.State != contract.StateQueued {
		t.Errorf("a job that was put away is %s", j.State)
	}
}

// Saving a job whole takes a guest, which would lose what it writes on the machine.
func TestAnUnsandboxedJobIsNotSavedWhole(t *testing.T) {
	eachEngine(t, func(t *testing.T, r *rig) {
		w := r.station("worker")
		inv := *w.Inventory
		inv.Sandbox = append(slices.Clone(inv.Sandbox), contract.SandboxMoves)
		w.Inventory = &inv
		w.report(t)
		s := spec("sh", "-c", "work")
		s.Isolation, s.Reason = "unsandboxed", "writes to the machine's own folders"
		r.queue(t, s)
		r.plan(t)
		d := find(w.exchange(t), contract.ActStart)
		if d == nil {
			t.Fatal("no start")
		}
		if l := w.launch(t, d); l.SavesWhole {
			t.Errorf("isolation %q, and it may be saved whole", l.Variant.Isolation)
		}
	})
}

// What a job loses to stops for other work adds up until it saves.
func TestWhatStopsThrowAwayAddsUp(t *testing.T) {
	e := newEnv(t)
	id := e.submit(movable()).ID
	e.blobs.add(ref(7), ref(8))
	for n, want := range []time.Duration{time.Hour, 2 * time.Hour, 0} {
		at := e.start("a", "s1")
		e.checkin("a", "s1", running(at))
		e.clock.Advance(time.Hour)
		if n == 2 {
			if _, err := e.q.PublishCheckpoint(e.ctx, contract.CheckpointPublication{Ref: at, Machine: "a", Session: "s1", Marker: ref(8),
				Checkpoint: contract.FileCheckpoint{Generation: 1, Files: contract.FileManifest{"generation-1/state": ref(7)}}}); err != nil {
				t.Fatal(err)
			}
		}
		e.checkin("a", "s1", running(at))
		e.planner.stop(contract.Stop{Ref: at, Cause: contract.StopRank, Save: true})
		e.tick()
		if err := e.complete("a", "s1", at, false, contract.OutcomePlanned, nil); err != nil {
			t.Fatal(err)
		}
		if got := e.viewOf(id).Thrown; (got - want).Abs() > time.Minute {
			t.Fatalf("after stop %d: %v thrown away, want %v", n+1, got, want)
		}
	}
}
