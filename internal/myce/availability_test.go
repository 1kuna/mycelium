package myce

import (
	"testing"
	"time"
)

func idleSignals() OwnerSignals {
	return OwnerSignals{IdleKnown: true, IdleSeconds: 300, Power: "ac", Laptop: true, Heat: "nominal"}
}

// On a personal machine (MY-72) the owner's switch decides lending: owner
// input and unknown idle never hold work, while power and heat still do.
func TestPersonalMachineIgnoresOwnerPresence(t *testing.T) {
	clock := &workerFakeClock{now: time.Date(2026, 12, 3, 0, 0, 0, 0, time.UTC)}
	policy := availabilityPolicy{clock: clock, daily: true, personal: true}
	active := idleSignals()
	active.IdleSeconds = 0
	unknown := idleSignals()
	unknown.IdleKnown = false
	for i := range 20 {
		clock.Advance(time.Second)
		s := active
		if i%2 == 1 {
			s = unknown
		}
		if a := policy.evaluate(s); !a.Available || a.freezeForOwner() {
			t.Fatalf("tick %d: owner presence held a lent machine: %+v", i, a)
		}
	}
	battery := active
	battery.Power = "battery"
	if a := policy.evaluate(battery); a.Available || a.Reason != "on battery" {
		t.Fatalf("battery did not hold a lent laptop: %+v", a)
	}
	hot := active
	hot.Heat = "serious"
	if a := policy.evaluate(hot); a.Available || a.Reason != "cooling down" {
		t.Fatalf("heat did not hold a lent machine: %+v", a)
	}

	shared := availabilityPolicy{clock: clock, daily: true}
	if a := shared.evaluate(active); a.Available || !a.freezeForOwner() {
		t.Fatalf("a daily-use machine stopped holding work for its owner: %+v", a)
	}
}
