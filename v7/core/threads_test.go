package core

import (
	"testing"
	"time"

	"mycelium/v7/contract"
	"mycelium/v7/pour"
)

// An ordinary command was told one core on every machine, used one, was
// measured at one, and so was told one for ever.
func TestThreadsFollowSpareCores(t *testing.T) {
	t.Parallel()
	e := newEnv(t)
	e.cfg.Planner = pour.New()
	e.cfg.Variants = sizedVariants
	e.reopen()
	inv := inventory
	inv.LogicalCPUs = 10
	free := 10.0
	checkin := func(reports ...contract.AttemptReport) contract.CheckinReply {
		t.Helper()
		c := contract.Checkin{Machine: "m1", Session: "s1", Inventory: &inv, Attempts: reports,
			Sample: contract.Sample{At: e.clock.Now(), FreeCPUs: free,
				Pools: []contract.Pool{{Name: "ram", CapacityBytes: inv.RAMBytes, FreeBytes: 30 << 30}}}}
		for _, r := range reports {
			c.Sample.Attempts = append(c.Sample.Attempts, contract.AttemptReading{Ref: r.Ref})
		}
		reply, err := e.q.Checkin(e.ctx, c)
		if err != nil {
			t.Fatal(err)
		}
		return reply
	}
	var live []contract.AttemptReport
	grant := func(s contract.Spec) (contract.AttemptReport, int) {
		t.Helper()
		e.submit(s)
		checkin(live...)
		e.tick()
		d := find(checkin(live...), contract.ActStart)
		if d == nil {
			t.Fatal("not started")
		}
		r := running(d.Ref)
		now := e.clock.Now()
		r.StartedAt = &now
		live = append(live, r)
		return r, max(d.Launch.Threads, 1)
	}
	first, threads := grant(spec("compute"))
	if threads != 5 { // its own core and half of the nine nobody uses
		t.Fatalf("told %d threads on an idle machine, want 5", threads)
	}
	// Nothing has measured the first command yet, so its threads are taken.
	if _, threads := grant(spec("next")); threads != 3 {
		t.Fatalf("told %d threads beside a new command, want 3", threads)
	}
	declared := spec("declared")
	declared.Needs.CPUCores = 2
	if _, threads := grant(declared); threads != 2 {
		t.Fatalf("told %d threads, declared 2", threads)
	}
	e.clock.Advance(time.Minute)
	production := spec("production")
	production.Class = "production"
	if _, threads := grant(production); threads != 1 {
		t.Fatalf("production was told %d threads, want its charge", threads)
	}
	e.clock.Advance(time.Minute)
	free = 0.5
	if err := e.q.Complete(e.ctx, contract.AttemptResult{Ref: first.Ref, Machine: "m1", Session: "s1", ExitCode: new(int), Released: true,
		Outcome: contract.OutcomeAccepted, Run: 10 * time.Second, CPUCores: 5.5}); err != nil {
		t.Fatal(err)
	}
	if got := e.lastObs().CPUCores; got != 1 {
		t.Fatalf("learned that it needs %v cores from cores it was lent", got)
	}
}

// Production is lent nothing, so what it used is what it needs: capping it
// changed its thread count from run to run.
func TestProductionLearnsTheCoresItUses(t *testing.T) {
	t.Parallel()
	e := newEnv(t)
	s := spec("production")
	s.Class = "production"
	e.submit(s)
	ref := e.start("m1", "s1")
	if err := e.q.Complete(e.ctx, contract.AttemptResult{Ref: ref, Machine: "m1", Session: "s1", ExitCode: new(int), Released: true,
		Outcome: contract.OutcomeAccepted, Run: 10 * time.Second, CPUCores: 1.8}); err != nil {
		t.Fatal(err)
	}
	if got := e.lastObs().CPUCores; got != 1.8 {
		t.Fatalf("learned %v cores from a production run that used 1.8", got)
	}
}
