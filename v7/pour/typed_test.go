package pour

import (
	"strings"
	"testing"
	"time"

	"mycelium/v7/contract"
)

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

// The second copy of a typed command goes where most memory is free when
// nobody knows what it takes, never to the machine the first one is on, and
// nowhere once one like it ran out of memory.
func TestWhereASecondCopyGoes(t *testing.T) {
	const gb = 1 << 30
	where := func(free uint64, source contract.MemorySource) string {
		home, small, large := box("home", 4, 256, "linux"), box("a-small", 16, 16, "linux"), box("large", 16, 128, "linux")
		for _, m := range []*contract.MachineView{&home, &small, &large} {
			m.Inventory.Sandbox = []string{contract.SandboxGuest}
		}
		w := newWorld(home, small, large)
		c := work("c", time.Minute, 1, 1, "linux")
		c.v.Typed = &contract.Typed{Call: "c", Machine: "home"}
		w.submit(c)
		s := w.snapshot()
		for i := range s.Machines {
			m := &s.Machines[i]
			for j := range m.Sample.Pools {
				p := &m.Sample.Pools[j]
				p.FreeBytes = min(p.FreeBytes, p.AdmissionReserve()+free)
			}
		}
		s.Jobs[0].Estimates = nil
		if source != "" {
			s.Jobs[0].Estimates = map[contract.RouteKey]contract.Estimate{}
			for _, m := range s.Machines {
				s.Jobs[0].Estimates[contract.RouteKey{Machine: m.ID}] = contract.Estimate{Duration: contract.Unknown, Spread: contract.Unknown, Setup: contract.Unknown, SaveTime: contract.Unknown, Success: 1, PeakHost: 2 * gb, HostSource: source}
			}
		}
		for _, st := range New().Plan(s).Starts {
			return st.Machine
		}
		return ""
	}
	if on := where(200*gb, ""); on != "large" {
		t.Errorf("a new command went to %q", on)
	}
	if on := where(0, ""); on != "" {
		t.Errorf("with no memory free it went to %q", on)
	}
	if on := where(200*gb, contract.MemoryDoubled); on != "" {
		t.Errorf("after running out of memory it went to %q", on)
	}
}
