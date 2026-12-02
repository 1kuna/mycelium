package myce

import (
	"context"
	"os"
	"path/filepath"
	"reflect"
	"testing"
	"time"
)

// A driver fault is the device switch's other setter. Turning the card on
// sends the worker the fault events it had reported; once the worker reports
// the card healthy, the queue stops sending them.
func TestHostOnClearsDeviceFaultThroughCheckin(t *testing.T) {
	q, _ := fixture(t)
	m := m3Machine()
	faulted := &m.Devices[0]
	faulted.Reason, faulted.FreeMemoryGB = "device_fault_nvidia_xid", 0
	faulted.FaultEvidence = []*FaultEvidence{{Event: "e1", Kind: "device_fault_nvidia_xid", Device: "0"}}
	if r := machineCheck(t, q, m); r.DeviceFaultClears != nil {
		t.Fatal("clear sent before the operator turned the card on", r.DeviceFaultClears)
	}
	switchDevice(t, q, hostID(&m), *faulted, "enable")
	want := []DeviceFaultClear{{Device: "fake:fake-0", Events: []string{"e1"}}}
	if r := machineCheck(t, q, m); !reflect.DeepEqual(r.DeviceFaultClears, want) {
		t.Fatal("clear", r.DeviceFaultClears)
	}
	faulted.Reason, faulted.FreeMemoryGB = "", 8
	if r := machineCheck(t, q, m); r.DeviceFaultClears != nil {
		t.Fatal("clear sent after the card recovered", r.DeviceFaultClears)
	}
}

// The worker releases an escalated quarantine (which its probe never clears)
// only for a fault event the operator saw.
func TestWorkerAppliesQueueFaultClearForSeenEventOnly(t *testing.T) {
	root := &workerStore{dir: t.TempDir()}
	key := "cuda:uuid-0"
	if err := saveWorkerJSON(root.dir, deviceFaultFile, deviceQuarantine{BootID: "boot", Devices: map[string]deviceFault{key: {Reason: "device_fault_nvidia_xid", Event: "e1", RepeatedTeardown: true}}}); err != nil {
		t.Fatal(err)
	}
	w := &Worker{
		Machine: Machine{Devices: []MachineDevice{{ID: "0", Platform: "cuda", Identity: "uuid-0", FreeMemoryGB: 8}}},
		Clock:   &workerFakeClock{now: time.Date(2026, 12, 2, 12, 0, 0, 0, time.UTC)},
		DeviceFaultSource: func(context.Context, time.Time) (KernelLogSnapshot, error) {
			return KernelLogSnapshot{BootID: "boot"}, nil
		},
		DeviceHealthProbe: func(context.Context, MachineDevice) (bool, error) { return false, nil },
	}
	ctx := context.Background()
	if err := w.initDeviceFaults(ctx, root); err != nil {
		t.Fatal(err)
	}
	reason := func() string { return w.Machine.Devices[0].Reason }
	if reason() != "device_fault_nvidia_xid" {
		t.Fatal("quarantine not restored", reason())
	}
	w.faultClears = []DeviceFaultClear{{Device: key, Events: []string{"e0"}}}
	if err := w.refreshDeviceFaults(ctx, root); err != nil || reason() == "" {
		t.Fatal("cleared a fault the operator never saw", err)
	}
	w.faultClears = []DeviceFaultClear{{Device: key, Events: []string{"e0", "e1"}}}
	if err := w.refreshDeviceFaults(ctx, root); err != nil || reason() != "" {
		t.Fatal("seen fault not cleared", err, reason())
	}
	var saved deviceQuarantine
	data, err := os.ReadFile(filepath.Join(root.dir, deviceFaultFile))
	if err == nil {
		err = decodeWorkerJSON(data, &saved)
	}
	if err != nil || saved.Devices[key].Reason != "" {
		t.Fatal("clear not saved", err, saved.Devices)
	}
}
