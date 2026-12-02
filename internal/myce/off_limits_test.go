package myce

import (
	"fmt"
	"testing"
	"time"
)

// Paired with main (single-path item 10): these use only the requests main's
// host disable/resume and device disable/enable sent, which host off|on now
// send, so the same file runs on both and records the same decisions.

func offLimitsDecision(t *testing.T, q *Queue, ids ...string) string {
	t.Helper()
	out := ""
	for _, id := range ids {
		j := job(t, q, id)
		if j.State == "queued" {
			out += fmt.Sprintf("%s=queued/%d;", id, j.Attempt)
			continue
		}
		out += fmt.Sprintf("%s=%s/%d/%s/%v;", id, j.State, j.Attempt, j.Machine, j.AllocatedDevices)
	}
	return out
}

// Taking a machine off withdraws its unstarted offer and never stops its
// started attempt; turning it on offers the work again.
func TestHostOffKeepsStartedWorkAndWithdrawsOffers(t *testing.T) {
	q, _ := fixture(t)
	m := m3Machine()
	a := submit(t, q, spec("experiment"))
	ja := assignedJob(machineCheck(t, q, m))
	if ja == nil || ja.ID != a.ID {
		t.Fatal("first offer", ja)
	}
	b := submit(t, q, spec("experiment"))
	jb := assignedJob(machineCheck(t, q, m, ja)) // a reports Started.
	if jb == nil || jb.ID != b.ID {
		t.Fatal("second offer", jb)
	}
	if _, err := q.ChangeHostMaintenance(hostID(&m), HostMaintenanceRequest{Action: "disable", Reason: "card swap"}); err != nil {
		t.Fatal(err)
	}
	// The delivered offer waits for the worker to let it go, then requeues.
	if got, want := offLimitsDecision(t, q, a.ID, b.ID), fmt.Sprintf("%s=running/1/machine/%v;%s=stopping/1/machine/%v;", a.ID, ja.AllocatedDevices, b.ID, jb.AllocatedDevices); got != want {
		t.Fatalf("host off decisions\n got %s\nwant %s", got, want)
	}
	if r := machineCheck(t, q, m, ja); assignedJob(r) != nil || !r.AdmissionBlocked || r.HostMaintenance != "disabled" {
		t.Fatal("host off still offers work", r.HostMaintenance, r.AdmissionBlocked)
	}
	finishInterrupted(t, q, jb) // The worker lets the unstarted offer go.
	if got, want := offLimitsDecision(t, q, a.ID, b.ID), fmt.Sprintf("%s=running/1/machine/%v;%s=queued/1;", a.ID, ja.AllocatedDevices, b.ID); got != want {
		t.Fatalf("withdrawn offer after release\n got %s\nwant %s", got, want)
	}
	if _, err := q.ChangeHostMaintenance(hostID(&m), HostMaintenanceRequest{Action: "resume"}); err != nil {
		t.Fatal(err)
	}
	if again := assignedJob(machineCheck(t, q, m, ja)); again == nil || again.ID != b.ID || again.Attempt != 2 {
		t.Fatal("host on did not offer the withdrawn job again", again)
	}
}

// Production whose only host is off waits past its start window instead of
// failing (#2599). An explicit start_by still applies, as on main.
func TestHostOffProductionWaits(t *testing.T) {
	q, c := fixture(t)
	m := m3Machine()
	machineCheck(t, q, m)
	if _, err := q.ChangeHostMaintenance(hostID(&m), HostMaintenanceRequest{Action: "disable"}); err != nil {
		t.Fatal(err)
	}
	p := submit(t, q, spec("production"))
	for range 3 * int(MaxProductionStartWindow/(10*time.Minute)) {
		if err := q.Tick(); err != nil {
			t.Fatal(err)
		}
		c.Advance(10 * time.Minute)
		machineCheck(t, q, m)
		if err := q.Tick(); err != nil {
			t.Fatal(err)
		}
	}
	if j := job(t, q, p.ID); j.State != "queued" || j.Attempt != 0 {
		t.Fatal("production failed fast on a host that is off", j.State, j.Reason)
	}
	if _, err := q.ChangeHostMaintenance(hostID(&m), HostMaintenanceRequest{Action: "resume"}); err != nil {
		t.Fatal(err)
	}
	if run := assignedJob(machineCheck(t, q, m)); run == nil || run.ID != p.ID {
		t.Fatal("production did not start once the host was on", run)
	}
}

func switchDevice(t *testing.T, q *Queue, host string, d MachineDevice, action string) {
	t.Helper()
	q.mu.Lock()
	revision := q.s.DeviceMaintenance[host][deviceMaintenanceKey(d.Platform, d.Identity)].Revision
	q.mu.Unlock()
	if _, err := q.ChangeDeviceMaintenance(host, DeviceMaintenanceRequest{Action: action, Platform: d.Platform, Identity: d.Identity, IfRevision: &revision}); err != nil {
		t.Fatal(err)
	}
}

// One card can be off while the other serves. Turning a card off withdraws
// its unstarted offer and leaves its started attempt running.
func TestDeviceOffOneCardServesTheOther(t *testing.T) {
	q, _ := fixture(t)
	m := m3Machine()
	host := hostID(&m)
	card := map[string]MachineDevice{"0": m.Devices[0], "1": m.Devices[1]}
	a := submit(t, q, spec("experiment"))
	first := assignedJob(machineCheck(t, q, m))
	if first == nil || len(first.AllocatedDevices) != 1 {
		t.Fatal("first offer", first)
	}
	x := first.AllocatedDevices[0]
	y := map[string]string{"0": "1", "1": "0"}[x]
	switchDevice(t, q, host, card[x], "disable")
	if got, want := offLimitsDecision(t, q, a.ID), fmt.Sprintf("%s=stopping/1/machine/[%s];", a.ID, x); got != want {
		t.Fatalf("card off kept an unstarted offer\n got %s\nwant %s", got, want)
	}
	finishInterrupted(t, q, first)
	moved := assignedJob(machineCheck(t, q, m))
	if moved == nil || moved.ID != a.ID || len(moved.AllocatedDevices) != 1 || moved.AllocatedDevices[0] != y {
		t.Fatal("the other card did not serve", moved)
	}
	machineCheck(t, q, m, moved) // Started on card y.
	switchDevice(t, q, host, card[y], "disable")
	if got, want := offLimitsDecision(t, q, a.ID), fmt.Sprintf("%s=running/2/machine/[%s];", a.ID, y); got != want {
		t.Fatalf("card off stopped started work\n got %s\nwant %s", got, want)
	}
	switchDevice(t, q, host, card[x], "enable")
	b := submit(t, q, spec("experiment"))
	next := assignedJob(machineCheck(t, q, m, moved))
	if next == nil || next.ID != b.ID || len(next.AllocatedDevices) != 1 || next.AllocatedDevices[0] != x {
		t.Fatal("card on did not serve", next)
	}
}
