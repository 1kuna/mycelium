//go:build !windows

package client

import (
	"net"
	"os"
	"syscall"
	"testing"
)

// A wait once ended because the queue's computer was restarting.
func TestHostDownIsTransient(t *testing.T) {
	err := &net.OpError{Op: "dial", Err: os.NewSyscallError("connect", syscall.EHOSTDOWN)}
	if !transientSocketError(err) || transientSocketError(syscall.EACCES) {
		t.Fatal("a queue that is down for a moment must be retried, a refusal must not")
	}
}
