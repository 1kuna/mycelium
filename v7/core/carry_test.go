package core

import (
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

// A move the worker finds impossible is taken back: the attempt runs on, nothing orders it
// again, and the planner is told why it stays.
func TestAMoveThatCantBeSavedIsWithdrawn(t *testing.T) {
	e := newEnv(t)
	id := e.submit(movable()).ID
	ref := e.start("a", "s1")
	r := running(ref)
	r.CanPause, r.CanMove = true, contract.MoveProgram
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

// Pause is a wanted state: ordered until the worker reports it, kept through a queue
// restart, and undone when a plan leaves it out.
func TestPauseIsOrderedUntilItHolds(t *testing.T) {
	e := newEnv(t)
	id := e.submit(movable()).ID
	ref := e.start("a", "s1")
	r := running(ref)
	r.CanPause = true
	e.checkin("a", "s1", r)
	e.planner.paused = map[contract.AttemptRef]string{ref: "big"}
	e.tick()
	for range 2 {
		if find(e.checkin("a", "s1", r), contract.ActPause) == nil {
			t.Fatal("no pause")
		}
	}
	r.Phase = contract.PhaseFrozen
	if reply := e.checkin("a", "s1", r); len(reply.Directives) != 0 {
		t.Fatalf("orders for a paused attempt: %+v", reply.Directives)
	}
	if !e.viewOf(id).Running.Paused {
		t.Fatal("the planner can't see the pause")
	}
	e.reopen()
	if reply := e.checkin("a", "s1", r); len(reply.Directives) != 0 {
		t.Fatalf("a restart changed it: %+v", reply.Directives)
	}
	e.planner.paused = nil
	e.tick()
	if find(e.checkin("a", "s1", r), contract.ActResume) == nil {
		t.Fatal("not resumed")
	}
}

// A whole frozen program resumes under any system on the same processor, unlike a save
// whose format only its author knows.
func TestWhereAFrozenProgramResumes(t *testing.T) {
	e := newEnv(t)
	mac := contract.ExecutionTarget{OS: "darwin", Arch: "arm64", Platform: "cpu"}
	for name, others := range map[string]int{contract.CheckpointProgramFile: 2, "own-format.bin": 0} {
		c := &store.Checkpoint{Generation: 1, Target: mac, Files: contract.FileManifest{"generation-1/" + name: {SizeBytes: 1}}}
		got := e.q.resumeTargets(&store.Job{Checkpoint: c}, nil)
		if len(got) != 1+others || got[0] != mac {
			t.Fatalf("%s: %+v", name, got)
		}
		for _, g := range got {
			if g.Arch != "arm64" || g.Platform != "cpu" {
				t.Fatalf("%s: %+v", name, g)
			}
		}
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
