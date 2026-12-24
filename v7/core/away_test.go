package core

import (
	"testing"
	"time"

	"mycelium/v7/contract"
)

func TestAMachineThatStopsAskingIsAway(t *testing.T) {
	at := time.Unix(1e9, 0)
	h := checkinHints{now: func() time.Time { return at }}
	id := contract.WorkerSession{Machine: "m", Session: "s"}
	away := func(want bool, why string) {
		t.Helper()
		if h.away("m", "s", time.Time{}, at) != want {
			t.Fatalf("%s: away should be %v", why, want)
		}
	}
	away(false, "it never asked")
	for range 5 { // each request is answered, and the next one comes at once
		_, stop := h.WatchCheckin(id)
		at = at.Add(contract.CheckinHintWait)
		away(false, "it waits")
		stop()
		at = at.Add(100 * time.Millisecond)
		away(false, "it was just answered")
	}
	at = at.Add(awayAfter)
	away(true, "it did not ask again")
	if h.away("m", "s", at.Add(-time.Second), at) {
		t.Fatal("it was heard from another way")
	}
	at = at.Add(time.Second)
	_, stop := h.WatchCheckin(id)
	away(false, "it is back")
	stop()
	at = at.Add(awayAfter + time.Second)
	away(false, "it was that late before")
	at = at.Add(awayAfter + 2*time.Second)
	away(true, "it is later than ever")
}
