package myce

import (
	"context"
	"testing"
	"time"
)

func TestWorkerAwakeFollowsAvailabilityAndMembership(t *testing.T) {
	clock := &fakeClock{now: time.Unix(1, 0)}
	stop, leave := context.WithCancel(t.Context())
	defer leave()
	a := &workerAwake{
		stop: stop, availability: newAvailabilityMonitor(clock, true, false, false),
		set: func(wanted bool) bool { return wanted },
	}
	assertHeld := func(want bool) {
		t.Helper()
		if got := a.report(); got == nil || *got != want {
			t.Fatalf("assertion report = %v, want held=%t", got, want)
		}
	}
	signals := idleSignals()
	sample := func() { a.availability.sample(signals); a.refresh() }
	sample()
	assertHeld(false) // No accepted check-in.
	a.permit(true)
	assertHeld(true)
	signals.Power = "battery"
	sample()
	assertHeld(false)
	signals.Power = "unknown"
	sample()
	assertHeld(false)
	signals.Power = "ac"
	sample()
	assertHeld(true)
	signals.IdleSeconds = 0
	sample()
	assertHeld(false)
	signals.IdleSeconds = 300
	sample()
	assertHeld(true)
	a.permit(false) // Not now (paused by the queue).
	assertHeld(false)
	sample() // A power refresh cannot re-enable lending.
	assertHeld(false)
	a.permit(true)
	assertHeld(true)
	leave()
	a.refresh()
	assertHeld(false)
	a.permit(true) // An in-flight queue response cannot undo leave.
	assertHeld(false)
}

func TestWorkerAwakeDesktopAndStalePower(t *testing.T) {
	clock := &fakeClock{now: time.Unix(1, 0)}
	a := &workerAwake{
		stop: t.Context(), availability: newAvailabilityMonitor(clock, false, false, false),
		set: func(wanted bool) bool { return wanted },
	}
	a.permit(true)
	if *a.report() {
		t.Fatal("unknown power held assertion")
	}
	a.availability.sample(OwnerSignals{Power: "desktop"})
	a.refresh()
	if !*a.report() {
		t.Fatal("AC desktop did not hold assertion")
	}
	clock.Advance(signalMaxAge)
	a.refresh()
	if *a.report() {
		t.Fatal("stale desktop power held assertion")
	}
}
