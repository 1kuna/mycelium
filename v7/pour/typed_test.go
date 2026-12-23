package pour

import (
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
