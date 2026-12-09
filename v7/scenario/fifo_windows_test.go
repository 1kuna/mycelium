package scenario

import "testing"

func makeTestFIFO(t *testing.T, _ string) {
	t.Helper()
	t.Skip("the blocked-mount fixture uses a Unix FIFO in the filesystem")
}
