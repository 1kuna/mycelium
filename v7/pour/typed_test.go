package pour

import (
	"slices"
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

// Nobody knows how much memory or time a new command takes. It runs at home
// even while other programs keep the processors busy, else where most memory is
// free, and one that ran out away from home does not leave it again.
func TestWhereANewCommandGoes(t *testing.T) {
	const gb = 1 << 30
	where := func(n int, homeFree, awayFree uint64, source contract.MemorySource, ran time.Duration) (on []string) {
		home, small, large := box("home", 4, 64, "linux"), box("a-small", 16, 16, "linux"), box("large", 16, 128, "linux")
		for _, m := range []*contract.MachineView{&home, &small, &large} {
			m.Inventory.Sandbox = []string{contract.SandboxGuest}
		}
		w := newWorld(home, small, large)
		for _, id := range strings.Split("abcdefgh", "")[:n] {
			c := work(id, time.Minute, 1, 1, "linux")
			c.v.Typed = &contract.Typed{Call: id, Machine: "home"}
			w.submit(c)
		}
		s := w.snapshot()
		for i := range s.Machines {
			m, free := &s.Machines[i], awayFree
			if m.ID == "home" {
				m.Sample.FreeCPUs, free = 0, homeFree
			}
			for j := range m.Sample.Pools {
				p := &m.Sample.Pools[j]
				p.FreeBytes = min(p.FreeBytes, p.AdmissionReserve()+free)
			}
		}
		for i := range s.Jobs {
			s.Jobs[i].Estimates = nil
			if source == "" && ran == 0 {
				continue
			}
			s.Jobs[i].Estimates = map[contract.RouteKey]contract.Estimate{}
			for _, m := range s.Machines {
				e := contract.Estimate{Duration: contract.Unknown, Spread: contract.Unknown, Setup: contract.Unknown, SaveTime: contract.Unknown, Success: 1, PeakHost: 2 * gb, HostSource: source}
				if ran > 0 {
					e.Duration, e.Spread, e.PeakHost, e.HostSource = ran, ran/10, gb/4, contract.MemoryLearned
				}
				s.Jobs[i].Estimates[contract.RouteKey{Machine: m.ID}] = e
			}
		}
		for _, st := range New().Plan(s).Starts {
			on = append(on, st.Machine)
		}
		slices.Sort(on)
		return on
	}
	for _, c := range []struct {
		name       string
		n          int
		home, away uint64
		source     contract.MemorySource
		ran        time.Duration
		want       string
	}{
		{"home's processors are busy", 1, 32 * gb, 200 * gb, "", 0, "home"},
		{"home has no memory", 1, 0, 200 * gb, "", 0, "large"},
		{"nowhere has memory", 1, 0, 0, "", 0, ""},
		{"it ran out of memory away", 1, 0, 200 * gb, contract.MemoryDoubled, 0, ""},
		{"a long command and a busy home", 1, 32 * gb, 200 * gb, "", time.Hour, "a-small"},
		{"a long command and no room but a busy home", 1, 32 * gb, 0, "", time.Hour, "home"},
		{"a quick command and a busy home", 1, 32 * gb, 200 * gb, "", 100 * time.Millisecond, "home"},
	} {
		if on := strings.Join(where(c.n, c.home, c.away, c.source, c.ran), " "); on != c.want {
			t.Errorf("%s: it went to %q, not %q", c.name, on, c.want)
		}
	}
	if on := where(8, 60*gb, 0, "", 0); len(on) != 4 { // as many as home has cores, however busy
		t.Errorf("of 8 commands these began: %q", on)
	}
}
