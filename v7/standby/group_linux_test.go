package standby

import (
	"net"
	"os"
	"os/exec"
	"testing"
	"time"
)

// Linux keeps the address of a port whose cable is out. Nobody reaches this
// machine there.
func TestAnAddressWithoutACableIsNone(t *testing.T) {
	const inside = "MYCE_TEST_CABLE"
	if os.Getenv(inside) == "" {
		if out, err := exec.Command("unshare", "-Urn", "ip", "link").CombinedOutput(); err != nil {
			t.Skipf("no network to try it in: %v %s", err, out)
		}
		c := exec.Command("unshare", "-Urn", os.Args[0], "-test.run=^TestAnAddressWithoutACableIsNone$")
		c.Env = append(os.Environ(), inside+"=1")
		if out, err := c.CombinedOutput(); err != nil {
			t.Fatalf("%v\n%s", err, out)
		}
		return
	}
	ip := func(args ...string) {
		t.Helper()
		if out, err := exec.Command("ip", args...).CombinedOutput(); err != nil {
			t.Fatalf("ip %v: %v %s", args, err, out)
		}
	}
	ip("link", "add", "here", "type", "veth", "peer", "name", "there")
	ip("addr", "add", "192.0.2.1/24", "dev", "here")
	ip("link", "set", "here", "up")
	awaitLink := func(running bool) {
		t.Helper()
		deadline := time.Now().Add(30 * time.Second)
		for {
			port, err := net.InterfaceByName("here")
			if err != nil {
				t.Fatal(err)
			}
			if port.Flags&net.FlagUp != 0 && (port.Flags&net.FlagRunning != 0) == running {
				return
			}
			if time.Now().After(deadline) {
				t.Fatalf("expected an up interface with running=%t, got flags %s", running, port.Flags)
			}
			time.Sleep(10 * time.Millisecond)
		}
	}
	awaitLink(false)
	if has("192.0.2.1:7333") {
		t.Error("the cable is out, and it has the address")
	}
	ip("link", "set", "there", "up")
	awaitLink(true)
	if !has("192.0.2.1:7333") {
		t.Error("the cable is in, and it doesn't have the address")
	}
	ip("link", "set", "there", "down")
	awaitLink(false)
	if has("192.0.2.1:7333") {
		t.Error("the cable was taken out, and it still has the address")
	}
}
