package machine

import (
	"context"
	"errors"
	"testing"
)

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
	}
	want := []State{Repaired, Person, Person, Restart, Failed}
	for i, f := range Reconcile(t.Context(), items) {
		if f.State != want[i] {
			t.Errorf("%s: %s, want %s", f.Name, f.State, want[i])
		}
	}
	restarted = true
	got := Summary(Reconcile(t.Context(), items))
	if got != "needs a person: login (run setup again); needs a person: disk access (turn on myce); share: not mounted: no NAS" {
		t.Error(got)
	}
}
