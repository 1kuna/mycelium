package core

import (
	"reflect"
	"testing"
	"time"

	"mycelium/v7/contract"
	"mycelium/v7/internal/paged"
)

func TestReliabilitySeparatesFaultsFromPolicyStops(t *testing.T) {
	t.Parallel()
	e := newEnv(t)
	released := func(ref contract.AttemptRef) contract.AttemptReport {
		return contract.AttemptReport{Ref: ref, Phase: contract.PhaseReleased, Started: true, StartedAt: &t0}
	}
	cancel := func(id string) {
		t.Helper()
		_, err := e.q.Cancel(e.ctx, id)
		must(t, err)
	}
	yield := func(machine string, used bool) {
		t.Helper()
		ref := e.start(machine, "s")
		waiter := e.submit(spec("waiter"))
		e.planner.stop(contract.Stop{Ref: ref, Cause: contract.StopYield, For: waiter.ID, Grace: time.Minute})
		e.tick()
		if find(e.checkin(machine, "s", running(ref)), contract.ActStop) == nil {
			t.Fatal("no yield directive")
		}
		if !used {
			cancel(waiter.ID)
		}
		e.clock.Advance(time.Minute)
		e.checkin(machine, "s", released(ref))
		cancel(ref.Job)
		if used {
			must(t, e.complete(machine, "s", e.start(machine, "s"), true, contract.OutcomeAccepted, nil))
		}
		_, err := e.q.SetHostOff(e.ctx, contract.HostOff{Machine: machine, Off: true})
		must(t, err)
	}
	from := e.clock.Now()

	// One job succeeds and one is lost by its host.
	e.submit(spec("good"))
	must(t, e.complete("m1", "s", e.start("m1", "s"), true, contract.OutcomeAccepted, nil))
	bad := e.submit(spec("bad"))
	must(t, e.complete("m1", "s", e.start("m1", "s"), false, contract.OutcomeHostFault, nil))
	cancel(bad.ID)
	_, err := e.q.SetHostOff(e.ctx, contract.HostOff{Machine: "m1", Off: true})
	must(t, err)

	// One stop frees a machine for a job that then runs there, the other for
	// a job that never comes.
	e.submit(spec("stopped for a waiter"))
	yield("m2", true)
	e.submit(spec("stopped for nothing"))
	yield("m3", false)
	through := e.clock.Now()

	got, err := e.q.Reliability(from, through)
	must(t, err)
	want := contract.Reliability{Ran: 5, Affected: 2, Interrupted: 2,
		Faults: []contract.AttemptTally{{Cause: "no_cause_reported", Jobs: 1, Attempts: 1}, {Cause: "unused_scarce_yield", Jobs: 1, Attempts: 1, Hours: 1.0 / 60}},
		Yields: &contract.AttemptTally{Cause: string(contract.StopYield), Jobs: 1, Attempts: 1, Hours: 1.0 / 60}}
	if !reflect.DeepEqual(got, want) {
		t.Errorf("reliability %+v, want %+v", got, want)
	}
	if later, err := e.q.Reliability(through.Add(time.Second), through.Add(time.Hour)); err != nil || later.Ran != 0 {
		t.Errorf("a later period counted %+v, %v", later, err)
	}
	replica, _, _ := migrateCommands(t, e)
	must(t, replica.data.Read(t.Context(), func(v *paged.View) error {
		if member, err := (queueView{pin: v}).reliability(from, through); err != nil || !reflect.DeepEqual(member, want) {
			t.Errorf("the paged read %+v, %v", member, err)
		}
		return nil
	}))
}
