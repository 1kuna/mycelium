package myce

import (
	"strings"
	"testing"
	"time"
)

func TestDeviceFaultRetryOnAnotherHost(t *testing.T) {
	q, clock := fixture(t)
	m, j := deviceFaultStartBudgetFixture(t, q, clock, spec("production"), true)
	if got := assignedJob(machineCheck(t, q, m)); got != nil {
		t.Fatal("reassigned before cooldown expired", got)
	}
	other := m3Machine()
	other.ID, other.HostID = "other", "other"
	got := assignedJob(machineCheck(t, q, other))
	if got == nil || got.ID != j.ID || got.Attempt != j.Attempt+1 {
		t.Fatal("fault retry did not take a compatible idle device", got)
	}
}

func TestDeviceRecoveryReceiptDoesNotRenewOnReplay(t *testing.T) {
	q, clock := fixture(t)
	m := m3Machine()
	m.Devices[1].Reason = "device_fault_xe"
	machineCheck(t, q, m)
	clock.Advance(time.Second)
	m.Devices[1].Reason = ""
	m.Devices[1].Recovery = &DeviceRecovery{FaultEvent: strings.Repeat("a", 64), HealthySince: clock.Now().Add(-25 * time.Hour), ClearedAt: clock.Now().Add(-24 * time.Hour), ObservationSeconds: 1, Probe: "vendor health"}
	machineCheck(t, q, m)
	oldReceipt := q.s.Machines[m.ID].Devices[1].Recovery.ObservedAt
	if !oldReceipt.Equal(clock.Now()) {
		t.Fatal("recovery receipt did not use queue time", oldReceipt)
	}
	oldProof := m.Devices[1].Recovery
	m.Devices[1].Reason, m.Devices[1].Recovery = "device_fault_xe", nil
	machineCheck(t, q, m)
	clock.Advance(time.Second)
	m.Devices[1].Reason, m.Devices[1].Recovery = "", oldProof
	machineCheck(t, q, m)
	if q.s.Machines[m.ID].Devices[1].Recovery.ObservedAt != oldReceipt {
		t.Fatal("omission and replay renewed historical recovery authority")
	}
}
