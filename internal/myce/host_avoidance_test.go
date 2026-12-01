package myce

import (
	"testing"
)

func advanceHostCooldown(t *testing.T, q *Queue, clock *fakeClock, id string, m *Machine) {
	t.Helper()
	if h := q.hostCooldown(job(t, q, id), m); h != nil {
		clock.Advance(h.Expires.Sub(clock.Now()))
	}
}
