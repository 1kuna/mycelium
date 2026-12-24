package install

import "testing"

func TestDiscoveryReadsAppleOutput(t *testing.T) {
	const add = "22:14:32.056  Add        2  15 local.               _mycelium._tcp.      mycelium-my queue host"
	if got := browsedInstance(add); got != "mycelium-my queue host" {
		t.Errorf("instance %q", got)
	}
	for _, line := range []string{"DATE: ---Tue 22 Dec 2026---", "Timestamp     A/R    Flags  if Domain               Service Type         Instance Name",
		"22:14:40.000  Rmv        0  15 local.               _mycelium._tcp.      mycelium-gone"} {
		if got := browsedInstance(line); got != "" {
			t.Errorf("%q gave %q", line, got)
		}
	}
	host, port := resolvedTarget("22:20:01.123  mycelium-a._mycelium._tcp.local. can be reached at queue.local.:7332 (interface 15)")
	if host != "queue.local." || port != "7332" {
		t.Errorf("target %q %q", host, port)
	}
}
