package myce

import (
	"strings"
	"testing"
	"time"
)

func storeExclusions(t *testing.T, q *Queue, exclusions ...ComponentExclusion) {
	t.Helper()
	if err := q.update(func() error {
		q.s.ComponentExclusions = map[string]ComponentExclusion{}
		for _, p := range exclusions {
			p.Active, p.SetBy, p.Reason, p.Revision = true, "operator", "bad card", 1
			q.s.ComponentExclusions[p.Selector] = p
		}
		return nil
	}); err != nil {
		t.Fatal(err)
	}
}

func exclusionHolds(t *testing.T, q *Queue) map[string]Hold {
	t.Helper()
	s, err := q.Snapshot()
	if err != nil {
		t.Fatal(err)
	}
	out := map[string]Hold{}
	for _, h := range s.Holds {
		if h.Kind == "component_exclusion" {
			out[h.Scope] = h
		}
	}
	return out
}

// Exclusions stored by the previous release stay enforced after the upgrade,
// show in status, and clear only through host on where they name a host or
// card. A fleet-wide one has no host or card and stays.
func TestStoredCardExclusionStaysEnforcedUntilHostOn(t *testing.T) {
	q, c := fixture(t)
	m := m3Machine()
	machineCheck(t, q, m)
	storeExclusions(t, q,
		ComponentExclusion{Selector: "host=machine;devices=fake-0", Host: "machine", Devices: []ExclusionDevice{{Platform: "fake", Identity: "fake-0"}}},
		ComponentExclusion{Selector: "platform=xpu", Platform: "xpu"})
	q = reopenQueue(t, q, c)
	a := submit(t, q, spec("experiment"))
	first := assignedJob(machineCheck(t, q, m))
	if first == nil || first.ID != a.ID || len(first.AllocatedDevices) != 1 || first.AllocatedDevices[0] != "1" {
		t.Fatal("work reached the excluded card", first)
	}
	submit(t, q, spec("experiment"))
	if next := assignedJob(machineCheck(t, q, m, first)); next != nil {
		t.Fatal("excluded card offered work", next.AllocatedDevices)
	}
	holds := exclusionHolds(t, q)
	if h := holds["host=machine;devices=fake-0"]; !strings.Contains(h.Next, "myce host on machine --device fake-0") || !strings.Contains(h.Detail, "no new ones can be added") {
		t.Fatal("card exclusion not shown with its clear", h)
	}
	if h := holds["platform=xpu"]; !strings.Contains(h.Clears, "every host") {
		t.Fatal("fleet-wide exclusion not shown", h)
	}
	switchDevice(t, q, "machine", m.Devices[0], "enable")
	if next := assignedJob(machineCheck(t, q, m, first)); next == nil || next.AllocatedDevices[0] != "0" {
		t.Fatal("host on --device did not clear the card exclusion", next)
	}
	if holds := exclusionHolds(t, q); len(holds) != 1 || holds["platform=xpu"].Kind == "" {
		t.Fatal("holds after host on --device", holds)
	}
	if _, err := q.ChangeHostMaintenance("machine", HostMaintenanceRequest{Action: "resume"}); err != nil {
		t.Fatal(err)
	}
	if holds := exclusionHolds(t, q); holds["platform=xpu"].Kind == "" {
		t.Fatal("host on dropped a fleet-wide exclusion")
	}
}

// A host's stored kind=gpu exclusion keeps GPU work off it; production waits
// rather than fail, and host on clears it.
func TestStoredHostKindExclusionClearsWithHostOn(t *testing.T) {
	q, c := fixture(t)
	m := m3Machine()
	machineCheck(t, q, m)
	storeExclusions(t, q, ComponentExclusion{Selector: "host=machine;kind=gpu", Host: "machine", Kind: "gpu"})
	q = reopenQueue(t, q, c)
	p := submit(t, q, spec("production"))
	for range 3 * int(MaxProductionStartWindow/time.Minute) {
		c.Advance(time.Minute)
		if r := machineCheck(t, q, m); assignedJob(r) != nil {
			t.Fatal("excluded GPUs offered work")
		}
	}
	if got := job(t, q, p.ID); got.State != "queued" {
		t.Fatal("production failed on a stored exclusion", got.State, got.Reason)
	}
	if h := exclusionHolds(t, q)["host=machine;kind=gpu"]; !strings.Contains(h.Next, "myce host on machine") {
		t.Fatal("host exclusion not shown with its clear", h)
	}
	if _, err := q.ChangeHostMaintenance("machine", HostMaintenanceRequest{Action: "resume"}); err != nil {
		t.Fatal(err)
	}
	if run := assignedJob(machineCheck(t, q, m)); run == nil || run.ID != p.ID {
		t.Fatal("host on did not clear the kind exclusion", run)
	}
	if holds := exclusionHolds(t, q); len(holds) != 0 {
		t.Fatal("cleared exclusion still shown", holds)
	}
}
