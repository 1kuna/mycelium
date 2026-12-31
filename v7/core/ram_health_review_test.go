package core

import (
	"slices"
	"testing"
	"time"

	"mycelium/v7/contract"
)

func TestRAMReadingFaultLifecycle(t *testing.T) {
	assertAlert := func(t *testing.T, e *env, want bool) {
		t.Helper()
		v, err := e.q.View(t.Context())
		must(t, err)
		if got := slices.ContainsFunc(v.Alerts, func(a contract.Alert) bool {
			return a.Code == contract.AlertMemoryUnreadable
		}); got != want {
			t.Errorf("RAM alert = %v, want %v. Alerts: %+v", got, want, v.Alerts)
		}
	}
	setup := func(t *testing.T) (*env, *contract.Checkin, func(bool), func(bool)) {
		t.Helper()
		e := newEnv(t)
		c := &contract.Checkin{Machine: "fixture", Session: "first",
			Inventory: &contract.Inventory{Kind: contract.MachineKind{OS: "linux", Arch: "arm64", Platforms: []string{"cpu"}}},
			Sample:    contract.Sample{At: e.clock.Now(), Sequence: 1}}
		send := func(want bool) {
			t.Helper()
			_, err := e.q.Checkin(t.Context(), *c)
			must(t, err)
			assertAlert(t, e, want)
		}
		advance := func(want bool) {
			t.Helper()
			e.clock.Advance(contract.MachineLossGrace)
			c.Sample.At = e.clock.Now()
			c.Sample.Sequence++
			send(want)
		}
		send(false)
		return e, c, send, advance
	}
	t.Run("worker_restart", func(t *testing.T) {
		_, c, send, advance := setup(t)
		c.Session, c.PreviousSession = "second", c.Session
		advance(false) // the first completed reading in the successor's session
		advance(true)
		c.Session, c.PreviousSession = "third", c.Session
		c.Sample = contract.Sample{MemoryStale: true}
		send(true) // a startup report cannot close a confirmed Linux fault
		c.Sample.Pools = []contract.Pool{{Name: "ram", CapacityBytes: 1 << 30}}
		c.Sample.MemoryStale = false
		advance(false)
	})
	t.Run("queue_restart", func(t *testing.T) {
		e, _, send, advance := setup(t)
		e.reopen()
		send(false) // replay of the first bad sample
		advance(true)
		e.reopen()
		send(true) // confirmed fault survives reload
	})
	t.Run("worker_clock_forward", func(t *testing.T) {
		_, c, send, _ := setup(t)
		c.Sample.At = c.Sample.At.Add(time.Hour)
		c.Sample.Sequence++
		send(false) // the queue observed both readings at the same time
	})
	t.Run("worker_clock_backward", func(t *testing.T) {
		e, c, send, _ := setup(t)
		e.clock.Advance(contract.MachineLossGrace)
		c.Sample.At = c.Sample.At.Add(-time.Hour)
		c.Sample.Sequence++
		send(true) // a newer sequence still corroborates the earlier reading
	})
	t.Run("queue_clock_backward", func(t *testing.T) {
		e, c, send, advance := setup(t)
		e.clock.Advance(-contract.MachineLossGrace)
		c.Sample.Sequence++
		send(false)
		advance(false)
		advance(true)
	})
	t.Run("old_ram_replayed", func(t *testing.T) {
		e, c, send, advance := setup(t)
		advance(true)
		c.Sample.At = e.clock.Now().Add(-2 * contract.MachineLossGrace)
		c.Sample.Sequence = 1
		c.Sample.Pools = []contract.Pool{{Name: "ram", CapacityBytes: 1 << 30}}
		send(true)
	})
	t.Run("older_sample_after_queue_restart", func(t *testing.T) {
		e, c, send, advance := setup(t)
		advance(true)
		c.Sample.Sequence += 2
		send(true) // accepted sequence 4 after the alert opened on sequence 2
		e.reopen()
		c.Sample.Sequence--
		c.Sample.Pools = []contract.Pool{{Name: "ram", CapacityBytes: 1 << 30}}
		send(true)    // sequence 3 cannot close the alert after restart
		advance(true) // sequence 4 was already seen
		advance(false)
	})
	t.Run("timestamp_only_worker", func(t *testing.T) {
		e, c, send, _ := setup(t)
		c.Session, c.PreviousSession = "legacy", c.Session
		c.Sample.Sequence = 0
		send(false)
		e.clock.Advance(contract.MachineLossGrace)
		send(false) // a second receipt of the same sample cannot confirm
		c.Sample.At = e.clock.Now()
		send(true)
		c.Sample.Pools = []contract.Pool{{Name: "ram", CapacityBytes: 1 << 30}}
		send(true) // a good reading with the same timestamp cannot clear
		c.Sample.At = c.Sample.At.Add(time.Second)
		send(false)
	})
	t.Run("maintenance", func(t *testing.T) {
		e, c, _, advance := setup(t)
		advance(true)
		_, err := e.q.SetHostOff(t.Context(), contract.HostOff{Machine: c.Machine, Off: true})
		must(t, err)
		assertAlert(t, e, false)
		advance(false)
		_, err = e.q.SetHostOff(t.Context(), contract.HostOff{Machine: c.Machine})
		must(t, err)
		advance(false)
		advance(true)
	})
	t.Run("retired", func(t *testing.T) {
		e, c, _, advance := setup(t)
		advance(true)
		_, err := e.q.Leave(t.Context(), c.Machine, false)
		must(t, err)
		assertAlert(t, e, false)
		e.clock.Advance(10 * contract.MachineLossGrace)
		_, err = e.q.Leave(t.Context(), c.Machine, false)
		must(t, err)
		v, err := e.q.View(t.Context())
		must(t, err)
		if slices.ContainsFunc(v.Alerts, func(a contract.Alert) bool { return a.Code == contract.AlertMemoryUnreadable }) {
			t.Fatal("forgotten machine still has an alert")
		}
	})
	t.Run("different_system", func(t *testing.T) {
		_, c, _, advance := setup(t)
		advance(true)
		c.Session, c.PreviousSession = "replacement", c.Session
		c.Inventory.Kind.OS = "darwin"
		c.Sample.Pools = []contract.Pool{{Name: "ram", CapacityBytes: 1 << 30}}
		advance(false)
	})
}
