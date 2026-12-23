package core

import (
	"testing"
	"time"

	"mycelium/v7/contract"
)

// A check-in that reached the queue but waits for its decision keeps the
// machine fresh in a member view.
func TestHeardFromCountsArrivedCheckins(t *testing.T) {
	t.Parallel()
	now := time.Unix(1_800_000_000, 0).UTC()
	q := queueImage(Config{Clock: contract.NewFakeClock(now)})
	q.machines["m1"] = &machine{period: time.Second, lastSeen: now.Add(-10 * time.Second)}
	q.machines["m2"] = &machine{period: time.Second, lastSeen: now.Add(-10 * time.Second)}
	contact := queueImage(Config{Clock: contract.NewFakeClock(now)})
	contact.contacts["m1"] = machineContact{arrived: now.Add(-500 * time.Millisecond)}
	q.heardFrom(contact)
	if v := q.machineView(q.machines["m1"], now, nil); v.Silent || !v.Fresh {
		t.Fatalf("arrived check-in still silent: %+v", v)
	}
	if v := q.machineView(q.machines["m2"], now, nil); !v.Silent {
		t.Fatalf("machine with no arrival not silent: %+v", v)
	}
}
