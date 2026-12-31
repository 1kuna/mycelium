package machine

import (
	"context"
	"errors"
	"testing"

	"mycelium/v7/contract"
)

func TestRestartRequiresTheOnlyMaintenanceHold(t *testing.T) {
	own := contract.MaintenanceHold{ID: "restart", Reason: restartHold}
	for _, tc := range []struct {
		name string
		st   contract.HostState
		want bool
	}{
		{"old queue", contract.HostState{Off: restartHold}, true},
		{"only own hold", contract.HostState{Off: restartHold, Maintenance: []contract.MaintenanceHold{own}}, true},
		{"another hold", contract.HostState{Off: restartHold, Maintenance: []contract.MaintenanceHold{
			own, {ID: "repair", Owner: "agent", Reason: "disk repair"},
		}}, false},
		{"same reason from another owner", contract.HostState{Off: restartHold, Maintenance: []contract.MaintenanceHold{
			{ID: "repair", Owner: "agent", Reason: restartHold},
		}}, false},
		{"device held", contract.HostState{Off: restartHold, DevicesOff: map[string]string{"gpu": "repair"}}, false},
		{"timed hold", contract.HostState{Off: restartHold, Holds: contract.HostHolds{{ID: "timed", Reason: "repair"}}}, false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			if got := restartHoldAlone(tc.st); got != tc.want {
				t.Fatalf("restartHoldAlone = %v, want %v", got, tc.want)
			}
		})
	}
}

func TestReconcileRepairsDriftAndNamesWhatNeedsAPerson(t *testing.T) {
	sleep, restarted := false, false
	items := []Item{
		{Name: "sleep", Check: func(context.Context) error {
			if !sleep {
				return errors.New("sleeps")
			}
			return nil
		}, Repair: func(context.Context) error { sleep = true; return nil }},
		// A tool that reports success without changing anything.
		{Name: "login", Check: func(context.Context) error { return errors.New("off") },
			Repair: func(context.Context) error { return nil }, Person: "run setup again"},
		{Name: "disk access", Check: func(context.Context) error { return errors.New("denied") }, Person: "turn on myce"},
		{Name: "network", Check: func(context.Context) error {
			if !restarted {
				return ErrRestart
			}
			return nil
		}, Repair: func(context.Context) error { t.Fatal("rewrote a setting that waits for a restart"); return nil }},
		{Name: "share", Check: func(context.Context) error { return errors.New("not mounted: no NAS") }},
		{Name: "sound", Check: func(context.Context) error { return advisory("use the display's controls") }},
	}
	want := []State{Repaired, Person, Person, Restart, Failed, Note}
	for i, f := range Reconcile(t.Context(), items) {
		if f.State != want[i] {
			t.Errorf("%s: %s, want %s", f.Name, f.State, want[i])
		}
	}
	restarted = true
	got := Summary(Reconcile(t.Context(), items))
	if got != "needs a person: login (run setup again); needs a person: disk access (turn on myce); share: not mounted: no NAS; sound: use the display's controls" {
		t.Error(got)
	}
}
