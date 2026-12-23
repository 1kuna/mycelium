package body

import "testing"

// On a virtual machine's disk (major 254) every file once looked like one that
// only the guest has, so jobs ran without their environment.
func TestNoDeviceLooksLikeAGuestsOwnFile(t *testing.T) {
	for _, dev := range []uint64{0xfe01, 0x10302, 0x801, 0xfffff} {
		if n := onDevice(188973, dev); n>>62 != 0 || n == onDevice(188973, dev+1) {
			t.Errorf("device %x: %x", dev, n)
		}
	}
}
