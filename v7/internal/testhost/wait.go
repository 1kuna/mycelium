package testhost

import (
	"context"
	"testing"
	"time"
)

// LastCall fires shortly before the test binary times out, or never if it has
// no limit. A wait on a real process uses it to fail with its own message: how
// long the machine takes to run that process says nothing about the code.
func LastCall(t *testing.T) <-chan time.Time {
	end, ok := t.Deadline()
	if !ok {
		return nil
	}
	return time.After(time.Until(end) - 10*time.Second)
}

// Context is LastCall for calls that take a context. It leaves time to collect
// evidence from the processes a failed test started.
func Context(t *testing.T) (context.Context, context.CancelFunc) {
	if end, ok := t.Deadline(); ok {
		return context.WithDeadline(t.Context(), end.Add(-30*time.Second))
	}
	return context.WithCancel(t.Context())
}
