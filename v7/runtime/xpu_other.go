//go:build !linux && !windows

package runtime

// endAroundXPU waits for a tree that may hold a card. Setup is not told
// apart from the command here: no worker outside Linux has an XPU.
func endAroundXPU(g group, _ bool) error { return waitForDeviceExit(g) }
