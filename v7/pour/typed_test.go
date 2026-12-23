package pour

import (
	"strings"
	"testing"
	"time"

	"mycelium/v7/contract"
)

func TestATypedCommandStaysWhileItsMachineHasRoom(t *testing.T) {
	away := func(home contract.MachineView) string {
		other := box("other", 16, 64, "linux")
		for _, m := range []*contract.MachineView{&home, &other} {
			m.Inventory.Sandbox = []string{contract.SandboxGuest}
		}
		w := newWorld(home, other)
		c := work("c", time.Minute, 1, 1, "linux")
		c.v.Typed = &contract.Typed{Call: "c", Machine: "home"}
		w.submit(c)
		w.step(t, time.Second)
		if c.on == nil {
			return ""
		}
		return c.on.Machine
	}
	home := box("home", 16, 64, "linux")
	home.SetupPermits = 1
	if on := away(home); on != "home" {
		t.Fatalf("it ran on %q with its own machine free", on)
	}
	home.Fresh = false
	if on := away(home); on != "other" {
		t.Fatalf("it ran on %q with its own machine gone", on)
	}
}

func TestOnlyCoresNoJobWantsAreSpare(t *testing.T) {
	busy, idle := box("busy", 8, 64, "linux"), box("idle", 8, 64, "linux")
	w := newWorld(busy, idle)
	if p := w.step(t, time.Second); p.Spare["busy"] != 8 || p.Spare["idle"] != 8 {
		t.Fatalf("spare with no jobs: %v", p.Spare)
	}
	for _, id := range strings.Split("abcdefgh", "") {
		w.submit(work(id, time.Hour, 5, 1, "linux"))
	}
	w.step(t, time.Second)
	if p := w.step(t, time.Second); len(p.Spare) != 0 {
		t.Fatalf("spare while jobs wait: %v", p.Spare)
	}
}

// A run away includes fetching files over the network, so a slow one is no
// reason to expect the command to be slow where it was typed.
func TestASlowRunAwayDoesNotKeepACommandAway(t *testing.T) {
	home, other := box("home", 16, 64, "linux"), box("other", 16, 64, "linux")
	for _, m := range []*contract.MachineView{&home, &other} {
		m.Inventory.Sandbox = []string{contract.SandboxGuest}
	}
	w := newWorld(home, other)
	for _, id := range strings.Split("LMNOabcdefg", "") {
		c := work(id, time.Second, 4, 1, "linux")
		c.v.Typed = &contract.Typed{Call: id, Machine: "home"}
		w.submit(c)
	}
	s := w.snapshot()
	for i := range s.Jobs {
		on, took := "home", 2*time.Second
		switch id := s.Jobs[i].ID; {
		case id == "a":
			on, took = "other", 50*time.Second
		case id < "a": // these fill it for a while
			took = 30 * time.Second
		}
		s.Jobs[i].Estimates = map[contract.RouteKey]contract.Estimate{{Machine: on}: {Duration: took, Spread: took / 10, Setup: 0, SaveTime: contract.Unknown, Success: 1, Samples: 1, Cores: 4}}
	}
	for _, st := range New().Plan(s).Starts {
		if st.Job == "a" && st.Machine != "home" {
			t.Fatalf("it went to %q again: %s", st.Machine, st.Why)
		}
	}
}
