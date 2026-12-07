package myce

import (
	"path/filepath"
	"testing"
	"time"
)

func TestFleetRecoveryEpochSurvivesQueueRestart(t *testing.T) {
	path := filepath.Join(t.TempDir(), "queue.db")
	root := t.TempDir()
	c := &fakeClock{now: time.Date(2026, 10, 19, 0, 0, 0, 0, time.UTC)}
	q, err := Open(path, root, c)
	if err != nil {
		t.Fatal(err)
	}
	for _, id := range []string{"live", "dead"} {
		check(t, q, machine(id, "fake"), nil)
	}
	last := q.s.Machines["dead"].LastSeen
	c.Advance(10 * time.Minute)
	if err = q.Tick(); err != nil {
		t.Fatal(err)
	}
	check(t, q, machine("live", "fake"), nil)
	epoch := q.s.NetworkRecoveryAt
	if epoch.IsZero() {
		t.Fatal("missing recovery epoch")
	}
	if err = q.Close(); err != nil {
		t.Fatal(err)
	}
	c.Advance(30 * time.Second)
	q, err = Open(path, root, c)
	if err != nil {
		t.Fatal(err)
	}
	defer q.Close()
	q.SetRestartGrace(10 * time.Second)
	if !q.s.NetworkRecoveryAt.Equal(epoch) || !q.s.Machines["dead"].LastSeen.Equal(last) {
		t.Fatal("restart rewrote outage/heartbeat history")
	}
	check(t, q, machine("live", "fake"), nil)
	c.Advance(10 * time.Second)
	if err = q.Tick(); err != nil {
		t.Fatal(err)
	}
	if !q.s.Machines["dead"].Gone {
		t.Fatal("outage epoch extended queue restart grace")
	}
}

func TestFleetReconnectBeforeTickPreservesRunningAttempt(t *testing.T) {
	q, c := fixture(t)
	runner := machine("runner", "fake")
	s := spec("experiment")
	s.AllowedMachines = []string{runner.ID}
	s.RequirementReasons = map[string]string{"host": "architecture: exercise the selected physical test target"}
	j := submit(t, q, s)
	assigned := check(t, q, runner, nil).Job
	if err := q.Started(result(assigned, true)); err != nil {
		t.Fatal(err)
	}
	peer := machine("peer", "fake")
	check(t, q, peer, nil)
	check(t, q, machine("other", "fake"), nil)
	last := q.s.Machines[runner.ID].LastSeen

	// The first request after fleet silence can be a heartbeat, without a Tick
	// or status request having detected the outage first.
	c.Advance(10 * time.Minute)
	check(t, q, peer, nil)
	if got := testJob(q, j.ID); got.State != "running" || got.Losses != 0 {
		t.Fatalf("first reconnect charged healthy attempt: state=%s losses=%d", got.State, got.Losses)
	}
	if !q.s.Machines[runner.ID].LastSeen.Equal(last) {
		t.Fatal("peer reconnect rewrote actual heartbeat")
	}
	check(t, q, runner, assigned)

	// A later isolated worker still expires once, despite the earlier outage.
	for elapsed := time.Second; elapsed <= LossAfter; elapsed += time.Second {
		c.Advance(time.Second)
		check(t, q, peer, nil)
	}
	if got := testJob(q, j.ID); got.State != "queued" || got.Losses != 1 {
		t.Fatalf("single isolation: state=%s losses=%d, want queued with one loss", got.State, got.Losses)
	}
}
