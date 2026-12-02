package myce

import (
	"context"
	"encoding/json"
	"io"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"reflect"
	"strings"
	"sync/atomic"
	"testing"
	"time"
)

// A driver fault is the device switch's other setter. Turning the card on
// clears only the exact fault (event and boot) the operator saw; a newer
// fault, or the same event id on a later boot, stays.
func TestHostOnClearsOnlyTheSeenDeviceFault(t *testing.T) {
	q, _ := fixture(t)
	m := m3Machine()
	faulted := &m.Devices[0]
	seen := FaultIdentity{Event: "seen", BootID: "boot-1"}
	faulted.Reason, faulted.FreeMemoryGB, faulted.Fault = "device_fault_nvidia_xid", 0, &seen
	if r := machineCheck(t, q, m); r.DeviceFaultClears != nil || r.DeviceFaultClearProtocol != deviceFaultClearProtocol {
		t.Fatal("clear sent before the operator turned the card on", r.DeviceFaultClears, r.DeviceFaultClearProtocol)
	}
	switchDevice(t, q, hostID(&m), *faulted, "enable") // The previous CLI's enable names no fault.
	if r := machineCheck(t, q, m); r.DeviceFaultClears != nil {
		t.Fatal("enable without a seen fault cleared it", r.DeviceFaultClears)
	}
	c := Client{URL: "http://queue.invalid", Token: "test", HTTP: &http.Client{Transport: apiTransport(q)}}
	if _, err := c.SwitchDevice(context.Background(), hostID(&m), faulted.ID, false, ""); err != nil {
		t.Fatal(err)
	}
	want := []DeviceFaultClear{{Device: "fake:fake-0", Fault: seen}}
	if r := machineCheck(t, q, m); !reflect.DeepEqual(r.DeviceFaultClears, want) {
		t.Fatal("clear", r.DeviceFaultClears)
	}
	for _, later := range []FaultIdentity{{Event: "newer", BootID: "boot-1"}, {Event: "seen", BootID: "boot-2"}} {
		faulted.Fault = &later
		if r := machineCheck(t, q, m); r.DeviceFaultClears != nil {
			t.Fatal("clear sent for a fault the operator never saw", later, r.DeviceFaultClears)
		}
	}
	faulted.Reason, faulted.FreeMemoryGB, faulted.Fault = "", 8, nil
	if r := machineCheck(t, q, m); r.DeviceFaultClears != nil {
		t.Fatal("clear sent after the card recovered", r.DeviceFaultClears)
	}
}

// The card's fault changes between the CLI's read and its write: the write
// still names the fault the read showed, so the newer fault stays.
func TestHostOnReadWriteRaceKeepsNewerFault(t *testing.T) {
	q, _ := fixture(t)
	m := m3Machine()
	d := &m.Devices[0]
	d.Reason, d.FreeMemoryGB, d.Fault = "device_fault_nvidia_xid", 0, &FaultIdentity{Event: "seen", BootID: "boot-1"}
	machineCheck(t, q, m)
	api := apiTransport(q)
	c := Client{URL: "http://queue.invalid", Token: "test", HTTP: &http.Client{Transport: fetchTransport(func(r *http.Request) (*http.Response, error) {
		res, err := api(r)
		if r.Method == http.MethodGet {
			d.Fault = &FaultIdentity{Event: "newer", BootID: "boot-1"}
			machineCheck(t, q, m)
		}
		return res, err
	})}}
	if _, err := c.SwitchDevice(context.Background(), hostID(&m), d.ID, false, ""); err != nil {
		t.Fatal(err)
	}
	if r := machineCheck(t, q, m); r.DeviceFaultClears != nil {
		t.Fatal("the write cleared a fault its read never showed", r.DeviceFaultClears)
	}
}

func apiTransport(q *Queue) fetchTransport {
	h := API{Queue: q, Token: "test"}.Handler()
	return func(r *http.Request) (*http.Response, error) {
		recorder := httptest.NewRecorder()
		h.ServeHTTP(recorder, r)
		return recorder.Result(), nil
	}
}

// The worker sends the quarantine identity only to a queue that advertised
// it, and drops it again when a strict predecessor refuses it.
func TestWorkerSendsFaultIdentityOnlyWhenAdvertised(t *testing.T) {
	var sent []bool
	strict := false
	transport := fetchTransport(func(r *http.Request) (*http.Response, error) {
		body, _ := io.ReadAll(r.Body)
		hasFault := strings.Contains(string(body), `"fault":{`)
		sent = append(sent, hasFault)
		if strict && hasFault {
			return jsonResponse(http.StatusBadRequest, `{"code":"request_invalid","error":"unknown field"}`), nil
		}
		protocol := ""
		if !strict {
			protocol = deviceFaultClearProtocol
		}
		return jsonResponse(http.StatusOK, `{"attempt_protocol":"`+keyedAttemptProtocol+`","device_fault_clear_protocol":"`+protocol+`","hold":false,"checkpoint_root":"","stop":false,"kill":false,"leave":false,"grace_seconds":0}`), nil
	})
	w := Worker{Clock: &workerFakeClock{now: time.Date(2026, 12, 2, 12, 0, 0, 0, time.UTC)}, faultClearWire: &atomic.Bool{},
		Client: Client{URL: "http://queue.invalid", Token: "test", HTTP: &http.Client{Transport: transport}}}
	m := machine("one", "cuda")
	m.Devices = []MachineDevice{{ID: "0", Platform: "cuda", Identity: "uuid-0", Reason: "device_fault_nvidia_xid", Fault: &FaultIdentity{Event: "e", BootID: "b"}}}
	for range 2 {
		if _, err := w.checkin(context.Background(), Checkin{Machine: m}); err != nil {
			t.Fatal(err)
		}
	}
	strict = true // The queue was rolled back.
	if _, err := w.checkin(context.Background(), Checkin{Machine: m}); err != nil {
		t.Fatal(err)
	}
	if _, err := w.checkin(context.Background(), Checkin{Machine: m}); err != nil {
		t.Fatal(err)
	}
	if want := []bool{false, true, true, false, false}; !reflect.DeepEqual(sent, want) {
		t.Fatal("fault identity sent", sent, "want", want)
	}
	if m.Devices[0].Fault == nil {
		t.Fatal("stripping changed the caller's devices")
	}
}

func jsonResponse(status int, body string) *http.Response {
	return &http.Response{StatusCode: status, Header: http.Header{"Content-Type": []string{"application/json"}}, Body: io.NopCloser(strings.NewReader(body))}
}

// The worker releases an escalated quarantine (which its probe never clears)
// only for the exact fault the operator saw, on this boot.
func TestWorkerAppliesQueueFaultClearForSeenFaultOnly(t *testing.T) {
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
	if reason() != "device_fault_nvidia_xid" || !reflect.DeepEqual(w.Machine.Devices[0].Fault, &FaultIdentity{Event: "e1", BootID: "boot"}) {
		t.Fatal("quarantine not restored with its identity", reason(), w.Machine.Devices[0].Fault)
	}
	for _, other := range []FaultIdentity{{Event: "e0", BootID: "boot"}, {Event: "e1", BootID: "earlier-boot"}} {
		w.faultClears = []DeviceFaultClear{{Device: key, Fault: other}}
		if err := w.refreshDeviceFaults(ctx, root); err != nil || reason() == "" {
			t.Fatal("cleared a fault the operator never saw", other, err)
		}
	}
	w.faultClears = []DeviceFaultClear{{Device: key, Fault: FaultIdentity{Event: "e1", BootID: "boot"}}}
	if err := w.refreshDeviceFaults(ctx, root); err != nil || reason() != "" || w.Machine.Devices[0].Fault != nil {
		t.Fatal("seen fault not cleared", err, reason())
	}
	var saved deviceQuarantine
	data, err := os.ReadFile(filepath.Join(root.dir, deviceFaultFile))
	if err == nil {
		err = json.Unmarshal(data, &saved)
	}
	if err != nil || saved.Devices[key].Reason != "" {
		t.Fatal("clear not saved", err, saved.Devices)
	}
}
