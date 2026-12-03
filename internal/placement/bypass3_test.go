package placement

import (
	"slices"
	"testing"
	"time"
)

// #2677 bypass 3: a lower-ranked job must not take the card a waiting
// higher-ranked job needs (MY-70). The cases are Sol's from the #2674 round-3
// review and both #2680 review rounds, whose failure modes the planner's
// heads avoid: a head that can start now reserves nothing, a head reserves
// only from when it can use the card, and heads take what they need in rank
// order, so two heads never count one release. Each plan also passes
// CheckRank.

// xpuHost has 8 GiB XPU cards; used is each card's resident attempt memory.
func xpuHost(id string, used ...float64) Machine {
	m := Machine{ID: id, Session: "s-" + id, OS: "linux", Arch: "amd64", Cores: 16, MemoryTotal: 64, RAM: Pool{Free: 60, Capacity: 64}}
	for i, u := range used {
		free := 8 - u
		m.Cards = append(m.Cards, Card{ID: string(rune('0' + i)), Backend: "xpu", Pool: Pool{Free: free, Reading: &free, Capacity: 8, Usage: map[AttemptKey]Usage{}}})
	}
	return m
}

// runningOn is a learned XPU job of gb per card on one card of m, started
// before the queued jobs (t0+40s) so that it ends after left (zero: no
// measured duration).
func runningOn(m *Machine, id, card string, gb float64, left time.Duration) Job {
	now := time.Time(at)
	took, started := time.Duration(0), now.Add(-20*time.Second)
	if left > 0 {
		took = left + 20*time.Second
	}
	for i := range m.Cards {
		if m.Cards[i].ID == card {
			m.Cards[i].Usage[AttemptKey{id, 1}] = use(gb)
		}
	}
	j := learnedCard(id, "low", "experiment", "xpu", gb, took, t0)
	j.Attempts = []Attempt{{Number: 1, Machine: m.ID, Session: m.Session, Platform: xpuCard, Devices: []string{card}, Cores: 1, RAM: 1, Card: gb, Started: started, Live: true}}
	return j
}

// queued is a learned XPU job of gb per card and the given duration.
func queued(id, project string, gb float64, took time.Duration, pin string) Job {
	j := learnedCard(id, project, "experiment", "xpu", gb, took, t0.Add(40*time.Second))
	j.Needs.Pin.Device = pin
	return j
}

var weights = Policy{Projects: map[string]Project{"w4": {Weight: 4}, "w3": {Weight: 3}, "low": {Weight: 1}}}

func plan(t *testing.T, machines []Machine, jobs ...Job) Plan {
	t.Helper()
	s := Snapshot{Machines: machines, Jobs: jobs, Policy: weights}
	p := Place(s, at)
	if v := CheckRank(s, p.Starts, p.Prepares, at); len(v) > 0 {
		t.Errorf("rank property: %v", v)
	}
	return p
}

func started(p Plan, job string) []string {
	for _, s := range p.Starts {
		if s.Job == job {
			return s.Devices
		}
	}
	return nil
}

func TestBypass3(t *testing.T) {
	t.Run("the head's card is kept; a flexible backfill takes the idle card", func(t *testing.T) {
		for _, left := range []time.Duration{time.Minute, 0} {
			m := xpuHost("h", 4, 0)
			holder := runningOn(&m, "holder", "0", 4, left)
			head := queued("head", "w4", 6, time.Minute, "0")
			back := queued("back", "low", 3, 2*time.Minute, "") // It outlasts the holder.
			if got := plan(t, []Machine{m}, holder, head, back); !slices.Equal(started(got, "back"), []string{"1"}) {
				t.Fatalf("holder end known %t: %+v", left > 0, got)
			}
			back.Needs.Pin.Device = "0"
			if got := plan(t, []Machine{m}, holder, head, back); len(got.Starts) != 0 {
				t.Fatalf("holder end known %t: a backfill joined the head's card: %+v", left > 0, got.Starts)
			}
		}
	})
	t.Run("two heads take two releases in rank order", func(t *testing.T) {
		// #2680 round 1, finding 3: weight 4 takes card 0 at 60 s and runs
		// past 120 s, so weight 3 needs card 1 at 120 s; a 180 s backfill
		// there would delay it. (A weight 4 run ending at 120 s frees card 0
		// for weight 3 then, and the backfill may run.)
		m := xpuHost("h", 4, 4)
		h0, h1 := runningOn(&m, "h0", "0", 4, time.Minute), runningOn(&m, "h1", "1", 4, 2*time.Minute)
		back := queued("back", "low", 3, 3*time.Minute, "1")
		jobs := []Job{h0, h1, queued("w4", "w4", 6, 2*time.Minute, ""), queued("w3", "w3", 6, time.Minute, ""), back}
		if got := plan(t, []Machine{m}, jobs...); len(got.Starts) != 0 {
			t.Fatalf("a backfill took weight 3's release: %+v", got.Starts)
		}
		// Ending before weight 3's turn, it runs.
		jobs[4].History[0].Took = 100 * time.Second
		if got := plan(t, []Machine{m}, jobs...); !slices.Equal(started(got, "back"), []string{"1"}) {
			t.Fatalf("a backfill that ends first waited: %+v", got)
		}
	})
	t.Run("heads that share one release reserve nothing else", func(t *testing.T) {
		// #2680 round 2, finding 1: both heads fit card 0 at 60 s (2 + 6 of
		// 8 GiB), so card 1 is concurrent room.
		m := xpuHost("h", 7, 4)
		h0, h1 := runningOn(&m, "h0", "0", 7, time.Minute), runningOn(&m, "h1", "1", 4, 2*time.Minute)
		got := plan(t, []Machine{m}, h0, h1, queued("w4", "w4", 2, time.Minute, "0"), queued("w3", "w3", 6, time.Minute, ""),
			queued("back", "low", 3, 3*time.Minute, "1"))
		if !slices.Equal(started(got, "back"), []string{"1"}) {
			t.Fatalf("a false reservation kept card 1 idle: %+v", got)
		}
	})
	t.Run("an idle peer counts once", func(t *testing.T) {
		// #2680 round 2, finding 2: weight 4 starts on the idle peer and
		// runs on, so weight 3 needs the busy host at 60 s; a 90 s backfill
		// there waits.
		busy, peer := xpuHost("busy", 4), xpuHost("peer", 0)
		holder := runningOn(&busy, "holder", "0", 4, time.Minute)
		got := plan(t, []Machine{busy, peer}, holder, queued("w4", "w4", 6, time.Hour, ""), queued("w3", "w3", 6, time.Minute, ""),
			pinned(queued("back", "low", 3, 90*time.Second, ""), "busy"))
		if started(got, "w4") == nil || started(got, "back") != nil {
			t.Fatalf("%+v", got)
		}
	})
	t.Run("a head that can start now reserves nothing", func(t *testing.T) {
		// #2680 round 1, finding 1.
		busy, peer := xpuHost("busy", 4), xpuHost("peer", 0)
		holder := runningOn(&busy, "holder", "0", 4, time.Minute)
		got := plan(t, []Machine{busy, peer}, holder, queued("w4", "w4", 6, time.Minute, ""), pinned(queued("back", "low", 3, 3*time.Minute, ""), "busy"))
		if started(got, "w4") == nil || started(got, "back") == nil {
			t.Fatalf("%+v", got)
		}
	})
	t.Run("a head reserves from when it can use the card", func(t *testing.T) {
		// #2680 round 1, finding 2: a device-exclusive head waits for both
		// holders (120 s); a 60 s backfill ends first.
		m := xpuHost("h", 5)
		a, b := runningOn(&m, "a", "0", 4, 30*time.Second), runningOn(&m, "b", "0", 1, 2*time.Minute)
		m.Cards[0].Usage[AttemptKey{"a", 1}], m.Cards[0].Usage[AttemptKey{"b", 1}] = use(4), use(1)
		head := queued("head", "w4", 6, time.Minute, "")
		head.Needs.Exclusive = "device"
		if got := plan(t, []Machine{m}, a, b, head, queued("back", "low", 3, time.Minute, "")); started(got, "back") == nil {
			t.Fatalf("%+v", got)
		}
	})
	t.Run("a holder past its measured end may release at any moment", func(t *testing.T) {
		// MY-71 difference: the queue let a 10 s backfill join; with no known
		// end left, the head's turn is the holder's release, which the
		// backfill would outlast if it came now (MY-70).
		m := xpuHost("h", 4)
		holder := runningOn(&m, "holder", "0", 4, 0)
		holder.History[0].Took = 15 * time.Second
		if got := plan(t, []Machine{m}, holder, queued("head", "w4", 6, time.Minute, ""), queued("back", "low", 3, 10*time.Second, "")); len(got.Starts) != 0 {
			t.Fatalf("%+v", got)
		}
	})
}

func pinned(j Job, machine string) Job {
	j.Needs.Pin.Machine = machine
	return j
}
