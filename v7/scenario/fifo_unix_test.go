//go:build darwin || linux

package scenario

import (
	"syscall"
	"testing"
)

func makeTestFIFO(t *testing.T, path string) {
	t.Helper()
	if err := syscall.Mkfifo(path, 0o600); err != nil {
		t.Fatal(err)
	}
}
