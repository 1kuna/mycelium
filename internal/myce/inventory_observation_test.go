package myce

import (
	"strings"
	"testing"
	"time"
)

func TestInventoryObservationRestartAdmission(t *testing.T) {
	for _, state := range []string{"pending", "failed", "stale"} {
		t.Run(state, func(t *testing.T) {
			q, clock := fixture(t)
			m := m3Machine()
			m.Devices = m.Devices[:1]
			// Retained capacities are deliberately healthy: contact and saved devices
			// cannot substitute for a completed observation in this new session.
			m.Session = "restarted-worker"
			m.InventoryProbe = &InventoryObservation{State: state}
			gpu := submit(t, q, spec("experiment"))
			cpu := submit(t, q, cpuSpec(1, 1))
			run := assignedJob(machineCheck(t, q, m))
			if run == nil || run.ID != cpu.ID {
				t.Fatal("CPU backfill stopped with device probe", run)
			}
			finish(t, q, run, true)
			for i := 0; i < 3; i++ {
				clock.Advance(5 * time.Minute)
				if a := assignedJob(machineCheck(t, q, m)); a != nil {
					t.Fatal("GPU assigned without fresh inventory", a)
				}
			}
			got := job(t, q, gpu.ID)
			if got.State != "queued" || got.Attempt != 0 || !strings.Contains(got.Reason, "fresh accelerator inventory") {
				t.Fatalf("wrong inventory wait: state=%s attempt=%d reason=%s", got.State, got.Attempt, got.Reason)
			}
			m.InventoryProbe = &InventoryObservation{At: clock.Now(), State: "ready", Probe: &ProbeObservation{PeriodSeconds: 1, CostSeconds: .1, ValidSeconds: 2}}
			a := assignedJob(machineCheck(t, q, m))
			if a == nil || a.ID != gpu.ID || a.Attempt != 1 {
				t.Fatal("fresh probe did not recover first GPU assignment", a)
			}
		})
	}
}
