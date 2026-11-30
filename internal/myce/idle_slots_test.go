package myce

import (
	"net/url"
	"slices"
	"testing"
	"time"
)

func TestIdleSlotMaintenanceExclusionAndDisplacedCapture(t *testing.T) {
	q, clock := fixture(t)
	q.evidenceMaintenance.capacity = idleTestCapacity
	setStatusTestCapacity(q)
	if err := q.Tick(); err != nil {
		t.Fatal(err)
	}
	m := m3Machine()
	machineCheck(t, q, m)
	start := clock.Now()
	revision := uint64(0)
	if _, err := q.ChangeDeviceMaintenance(m.HostID, DeviceMaintenanceRequest{
		Action: "disable", Platform: m.Devices[0].Platform, Identity: m.Devices[0].Identity, IfRevision: &revision,
	}); err != nil {
		t.Fatal(err)
	}
	clock.Advance(10 * time.Second)
	if _, err := q.ChangeComponentExclusion(ComponentExclusionRequest{
		Action: "add", Selector: "host=" + m.HostID + ";devices=" + m.Devices[1].Identity, SetBy: "fixture", IfRevision: &revision,
	}); err != nil {
		t.Fatal(err)
	}

	// Model a superseded capture between observed commits.
	q.mu.Lock()
	q.idleRevision++
	q.mu.Unlock()
	clock.Advance(10 * time.Second)
	if err := q.Tick(); err != nil {
		t.Fatal(err)
	}
	clock.Advance(10 * time.Second)
	if err := q.Tick(); err != nil {
		t.Fatal(err)
	}

	report := readStatusOptions(t, q, "?sections=idle&idle_intervals=true&idle_since="+url.QueryEscape(start.Format(time.RFC3339))).Idle.Slots
	if len(report.Cards) != 3 {
		t.Fatalf("expected two accelerators and a CPU pool: %+v", report.Cards)
	}
	const step = 10.0 / 3600
	for _, c := range report.Cards {
		held, idle, state := 0.0, 0.0, cardHeld
		switch c.Device {
		case "0":
			held = 2 * step
		case "1":
			held, idle = step, step
		case "cpu":
			idle, state = 2*step, cardIdleNoDemand
		default:
			t.Fatalf("unexpected device: %+v", c)
		}
		if c.Current != state || c.HeldByReason["drain_maintenance"] != held ||
			c.Hours[cardIdleNoDemand] != idle || c.UnknownByReason[idleDisplacedCapture] != step {
			t.Fatalf("device policy or unknown coverage lost: %+v", c)
		}
	}
	for _, device := range []string{"0", "1"} {
		if !slices.ContainsFunc(report.Intervals, func(row SlotIdleInterval) bool {
			return row.Device == device && row.State == cardHeld && row.Predicate == predicateDeviceAdmission && row.Source == "policy"
		}) {
			t.Fatalf("no device-labelled policy evidence for %s: %+v", device, report.Intervals)
		}
	}
}
