package core

import (
	"slices"
	"testing"
	"time"

	"mycelium/v7/api"
	"mycelium/v7/contract"
	"mycelium/v7/store"
)

func TestAlertViewMatchesFleetAlerts(t *testing.T) {
	e := newEnv(t)
	e.q.mu.Lock()
	e.q.planning = true // keep the fixture's plan in place
	e.q.mu.Unlock()
	waiting := e.submit(spec("waiting"))
	retained := e.submit(spec("retained"))
	e.clock.Advance(time.Second)
	_, err := e.q.Cancel(e.ctx, retained.ID)
	must(t, err)

	e.clock.Advance(time.Second)
	finished := e.clock.Now()
	e.clock.Advance(time.Second)
	e.checkin("one", "session")
	e.q.mu.Lock()
	e.q.plan = contract.Plan{
		At:      e.clock.Now(),
		Idle:    []contract.IdleSlot{{Machine: "one", Slot: "cpu", Job: waiting.ID}},
		Reasons: map[string]contract.Reason{retained.ID: {Code: contract.ReasonStorageDown}},
	}
	// A visible finish can still hold a machine until the attempt is
	// released. Its placement supplies slot history and host fault counts.
	for _, id := range []string{"fault-1", "fault-2"} {
		ref := contract.AttemptRef{Job: id, Attempt: 1}
		e.q.jobs[id] = &store.Job{ID: id, Spec: spec("failed"), State: contract.StateFailed, Attempt: 1,
			FinishedAt: &finished, Cause: &contract.Cause{Class: string(contract.OutcomeHostFault)}}
		e.q.attempts[store.AttemptID(ref)] = &store.Attempt{Ref: ref, Machine: "one", Session: "session", EndedAt: &finished}
	}
	e.q.mu.Unlock()

	light, err := e.q.AlertView(t.Context())
	must(t, err)
	full, err := e.q.View(t.Context())
	must(t, err)
	if full.Retained != 1 || retained.WaitingSince.IsZero() {
		t.Fatalf("fixture lost the retained wait: %d retained, queued at %v", full.Retained, retained.WaitingSince)
	}
	got, want := api.Alerts(light), api.Alerts(full)
	if !slices.Equal(got, want) {
		t.Fatalf("alert view: %+v; fleet view: %+v", got, want)
	}
	for _, expect := range []struct {
		code  string
		since time.Time
	}{{"storage_unavailable", retained.WaitingSince}, {"idle_while_waiting", finished}, {"host_faults", finished}} {
		if !slices.ContainsFunc(got, func(a contract.Alert) bool { return a.Code == expect.code && a.Since.Equal(expect.since) }) {
			t.Errorf("missing %s since %v in %+v", expect.code, expect.since, got)
		}
	}
}
