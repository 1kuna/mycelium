package myce

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"runtime"
	"slices"
	"strings"
	"sync"
	"syscall"
	"testing"
	"time"
)

// This protocol harness is deliberately independent of queue admission. The
// real queue remains capped at one in M2; every payload is a real CPU process.
type machineHarness struct {
	mu         sync.Mutex
	jobs       []Job
	issued     bool
	reports    []Checkin
	results    []Result
	controls   map[string]AttemptDirective
	blockLog   string
	logEntered chan struct{}
	unblock    chan struct{}
	once       sync.Once
}

func (h *machineHarness) serve(w http.ResponseWriter, r *http.Request) {
	switch r.URL.Path {
	case "/api/workers/checkin":
		var c Checkin
		if err := json.NewDecoder(r.Body).Decode(&c); err != nil {
			http.Error(w, err.Error(), 400)
			return
		}
		h.mu.Lock()
		h.reports = append(h.reports, c)
		reply := Reply{AttemptProtocol: keyedAttemptProtocol}
		if !h.issued {
			h.issued = true
			for _, j := range h.jobs {
				j.Machine, j.Session = c.Machine.ID, c.Machine.Session
				j = fixtureOffer(Worker{Machine: c.Machine}, j)
				reply.Attempts = append(reply.Attempts, AttemptDirective{Execution: Execution{ID: j.ID, Attempt: j.Attempt}, Session: j.Session, Job: &j})
			}
		} else {
			for _, a := range c.Attempts {
				d := h.controls[a.ID]
				d.Execution, d.Session = a.Execution, a.Session
				reply.Attempts = append(reply.Attempts, d)
			}
		}
		h.mu.Unlock()
		_ = json.NewEncoder(w).Encode(reply)
	case "/api/workers/complete":
		var result Result
		_ = json.NewDecoder(r.Body).Decode(&result)
		h.mu.Lock()
		h.results = append(h.results, result)
		h.mu.Unlock()
		_ = json.NewEncoder(w).Encode(map[string]bool{"ok": true})
	case "/api/workers/log":
		var chunk LogChunk
		_ = json.NewDecoder(r.Body).Decode(&chunk)
		if chunk.ID == h.blockLog {
			h.once.Do(func() { close(h.logEntered) })
			select {
			case <-h.unblock:
			case <-r.Context().Done():
				return
			}
		}
		_ = json.NewEncoder(w).Encode(map[string]bool{"ok": true})
	default:
		if strings.HasSuffix(r.URL.Path, "/events") {
			select {
			case <-r.Context().Done():
				return
			case <-time.After(10 * time.Millisecond):
			}
			_ = json.NewEncoder(w).Encode(WorkerEvent{})
			return
		}
		_ = json.NewEncoder(w).Encode(map[string]any{"ok": true, "start_gate": startGateProtocol})
	}
}
func fakeMachineDevices() []MachineDevice {
	return []MachineDevice{
		{ID: "0", Platform: "cuda", Identity: "GPU-fake-a", Fingerprint: "fixture-driver", Selector: "GPU-fake-a", MemoryMode: "fixed", TotalMemoryGB: 8, BudgetGB: 8, FreeMemoryGB: 8},
		{ID: "1", Platform: "xpu", Identity: "fixture-xpu-uuid", Fingerprint: "fixture-driver", Selector: "3", MemoryMode: "fixed", TotalMemoryGB: 8, BudgetGB: 8, FreeMemoryGB: 8},
	}
}

// These fixtures run CPU payloads with synthetic accelerator bindings. Resolve
// only their explicit identities to no GPU nodes; keep real native confinement.
func syntheticNativeGPUDeviceProbe(devices ...MachineDevice) func(Worker, map[string]string) ([]string, error) {
	return func(w Worker, env map[string]string) ([]string, error) {
		if w.cpuIsolation && w.Machine.GPU == "cpu" && env["CUDA_VISIBLE_DEVICES"] == "" && env["ONEAPI_DEVICE_SELECTOR"] == "!*:*" {
			return nil, nil
		}
		selector := w.DeviceBinding
		if selector == "" {
			selector = w.Machine.Device
		}
		for _, d := range devices {
			if (d.Platform != "cuda" && d.Platform != "xpu") || w.Machine.GPU != d.Platform || w.Machine.Device != d.ID || selector != d.Selector {
				continue
			}
			selected := w.selectedDevice
			if (d.Identity != "" || d.Platform == "cuda") && selected == nil {
				continue
			}
			if selected != nil && (selected.ID != d.ID || selected.Platform != d.Platform || selected.Identity != d.Identity || selected.Selector != d.Selector || selected.pciBusAddress() != d.pciBusAddress() || selected.pciFact != nil) {
				continue
			}
			mask := d.Selector
			if d.Platform == "cuda" {
				mask = selected.cudaOrdinal
			}
			for key, value := range selectedDeviceEnv(d.Platform, mask) {
				if env[key] != value {
					return nil, fmt.Errorf("synthetic native GPU binding mismatch: %s=%q", key, env[key])
				}
			}
			return nil, nil
		}
		return nil, fmt.Errorf("unexpected synthetic native GPU device: %s/%s/%s", w.Machine.GPU, w.Machine.Device, selector)
	}
}

func harnessWorker(t *testing.T, h *machineHarness) Worker {
	t.Helper()
	server := httptest.NewServer(http.HandlerFunc(h.serve))
	t.Cleanup(server.Close)
	m := machine("machine", "fake", "machine")
	m.Devices = fakeMachineDevices()
	m.HostMemoryBudgetGB = 32
	return Worker{devEnvironmentSizing: true, nativeGPUDeviceProbe: syntheticNativeGPUDeviceProbe(fakeMachineDevices()...), Machine: m, StateDir: newTestStateRoot(t), Interval: 10 * time.Millisecond, Clock: RealClock{}, Client: Client{URL: server.URL, Token: "harness-token"}, InventoryProbe: func(context.Context) ([]MachineDevice, error) { return fakeMachineDevices(), nil }, CPUIsolationProbe: func(context.Context) error { return nil }, HostMemorySource: func(context.Context) (float64, error) { return 64, nil }}
}
func harnessJob(t *testing.T, id, device, command string) Job {
	t.Helper()
	s := spec("experiment")
	s.Resumable = false
	s.Needs.HostMemoryGB = 1
	s.Run.Command = []string{"sh", "-c", command}
	j := Job{ID: id, Spec: s, Attempt: 1, Checkpoint: filepath.Join(t.TempDir(), "checkpoint")}
	if device != "" {
		j.AllocatedDevices = []string{device}
	} else {
		j.Spec = cpuSpec(1, 1)
		j.Spec.Resumable = false
		j.Spec.Run.Command = s.Run.Command
		if err := normalizeResources(&j.Spec); err != nil {
			t.Fatal(err)
		}
	}
	return j
}
func startHarness(t *testing.T, w Worker, h *machineHarness) (context.CancelFunc, <-chan error) {
	t.Helper()
	ctx, cancel := context.WithCancel(context.Background())
	done := make(chan error, 1)
	go func() { done <- w.Run(ctx) }()
	t.Cleanup(func() {
		for _, j := range h.jobs {
			h.stop(j.ID)
		}
		cancel()
		select {
		case err := <-done:
			if err != nil {
				t.Error(err)
			}
		case <-time.After(testWaitTimeout):
			t.Error("machine worker did not stop")
		}
	})
	return cancel, done
}
func (h *machineHarness) stop(id string) {
	h.mu.Lock()
	h.controls[id] = AttemptDirective{Stop: true, Kill: true}
	h.mu.Unlock()
}
func (h *machineHarness) completed(id string) bool {
	h.mu.Lock()
	defer h.mu.Unlock()
	for _, r := range h.results {
		if r.ID == id {
			return true
		}
	}
	return false
}
func (h *machineHarness) result(id string) Result {
	h.mu.Lock()
	defer h.mu.Unlock()
	for _, r := range h.results {
		if r.ID == id {
			return r
		}
	}
	return Result{}
}
func awaitFile(t *testing.T, path string) {
	t.Helper()
	await(t, func() bool { _, err := os.Stat(path); return err == nil })
}

func TestMachineWorkerConcurrentDevicesCPUAndNeighborStop(t *testing.T) {
	t.Run("host-device-view", func(t *testing.T) { checkMachineWorkerDeviceLaunch(t, "", "1") })
	t.Run("isolated-device-view", func(t *testing.T) {
		if runtime.GOOS != "linux" {
			t.Skip("CUDA device-node isolation requires Linux")
		}
		checkMachineWorkerDeviceLaunch(t, "sandboxed", "0")
	})
	t.Run("second-assigned-ordinal-changed", func(t *testing.T) {
		devices := make([]MachineDevice, 4)
		for i := range devices {
			d := fakeMachineDevices()[0]
			d.ID, d.Selector, d.pciAddress = fmt.Sprint(i), fmt.Sprintf("GPU-fixture-%d", i), fmt.Sprintf("0000:%02x:00.0", i+1)
			d.Identity = d.Selector
			devices[i] = d
		}
		probes := 0
		w := Worker{Machine: Machine{Devices: devices}, InventoryProbe: func(context.Context) ([]MachineDevice, error) {
			probes++
			return devices, nil
		}}
		bound, err := w.forCards([]string{"0", "2"})
		if err != nil {
			t.Fatal(err)
		}
		env, err := bound.deviceEnvironment()
		if err != nil || env["CUDA_VISIBLE_DEVICES"] != "0,2" {
			t.Fatalf("initial CUDA binding = %v, %v", env, err)
		}
		// Removing the unassigned card between the two assigned cards leaves
		// the first ordinal unchanged and makes the second point at a neighbor.
		devices = slices.Delete(slices.Clone(devices), 1, 2)
		err = bound.verifyDevice()
		var refusal *rejectionError
		if !errors.As(err, &refusal) || refusal.code != "device_identity_mismatch" || probes != 2 {
			t.Fatalf("expected stale-binding refusal and one probe per verification, got %v after %d probes", err, probes)
		}
	})
}

func checkMachineWorkerDeviceLaunch(t *testing.T, isolation, mask string) {
	t.Helper()
	t.Setenv("MYCE_TOKEN", "must-not-reach-payload")
	t.Setenv("CUDA_DEVICE_ORDER", "FASTEST_FIRST")
	command := func(name, checks string) string {
		return checks + `; echo $$ > {work}/` + name + `; echo ready; while :; do sleep 1; done`
	}
	h := &machineHarness{controls: map[string]AttemptDirective{}}
	h.jobs = []Job{
		harnessJob(t, "cuda", "0", command("cuda", `test "$CUDA_VISIBLE_DEVICES" = `+mask+` && test "$CUDA_DEVICE_ORDER" = PCI_BUS_ID && test "$ZE_AFFINITY_MASK" = 2147483647 && test "$ONEAPI_DEVICE_SELECTOR" = '!*:*' && test "$ZE_ENABLE_PCI_ID_DEVICE_ORDER" = 1 && test -z "$MYCE_TOKEN" || exit 42`)),
		harnessJob(t, "xpu", "1", command("xpu", `test -z "$CUDA_VISIBLE_DEVICES" && test "$ZE_AFFINITY_MASK" = 3 && test "$ONEAPI_DEVICE_SELECTOR" = level_zero:0 && test "$ZE_ENABLE_PCI_ID_DEVICE_ORDER" = 1 && test -z "$MYCE_TOKEN" || exit 42`)),
		harnessJob(t, "cpu", "", `test -z "$CUDA_VISIBLE_DEVICES" && test "$ZE_AFFINITY_MASK" = 2147483647 && test "$ONEAPI_DEVICE_SELECTOR" = '!*:*' && test "$ZE_ENABLE_PCI_ID_DEVICE_ORDER" = 1 && test -z "$MYCE_TOKEN" && touch {work}/cpu`),
	}
	h.jobs[0].Spec.Isolation = isolation
	w := harnessWorker(t, h)
	devices := w.Machine.Devices
	devices[0].pciAddress = "00000000:42:00.0"
	// A card outside the worker's advertised allowance still occupies host ordinal 0.
	neighbor := devices[0]
	neighbor.ID, neighbor.Identity, neighbor.Selector, neighbor.pciAddress = "2", "GPU-fake-b", "GPU-fake-b", "0000:08:00.0"
	w.Machine.Device = "GPU-fake-a,fixture-xpu-uuid"
	w.InventoryProbe = func(context.Context) ([]MachineDevice, error) {
		return append(slices.Clone(devices), neighbor), nil
	}
	w.nativeGPUDeviceProbe = syntheticNativeGPUDeviceProbe(devices...)
	startHarness(t, w, h)
	for _, name := range []string{"cuda", "xpu", "cpu"} {
		awaitFile(t, filepath.Join(w.StateDir, "job-files", name, "1", name))
	}
	h.mu.Lock()
	seen := false
	for _, c := range h.reports {
		if len(c.Attempts) >= 2 && len(c.Machine.Devices) == 2 {
			seen = true
		}
	}
	h.mu.Unlock()
	if !seen {
		await(t, func() bool {
			h.mu.Lock()
			defer h.mu.Unlock()
			for _, c := range h.reports {
				if len(c.Attempts) >= 2 && len(c.Machine.Devices) == 2 {
					return true
				}
			}
			return false
		})
	}
	h.stop("cuda")
	await(t, func() bool { return h.completed("cuda") })
	data, _ := os.ReadFile(filepath.Join(w.StateDir, "job-files", "xpu", "1", "xpu"))
	var pid int
	_, _ = fmt.Sscan(string(data), &pid)
	if pid <= 0 || syscall.Kill(pid, 0) != nil || h.completed("xpu") {
		t.Fatal("stopping CUDA touched XPU neighbor")
	}
	h.stop("xpu")
	await(t, func() bool { return h.completed("xpu") && h.completed("cpu") })
	if !h.result("cpu").Success {
		t.Fatal("CPU select-none helper failed")
	}
}

func TestMachineWorkerRestartReplaysEveryBufferedResult(t *testing.T) {
	h := &machineHarness{issued: true, controls: map[string]AttemptDirective{}}
	w := harnessWorker(t, h)
	root, err := w.openStore()
	if err != nil {
		t.Fatal(err)
	}
	root.state.Session = "saved-session"
	if err = root.save(); err != nil {
		t.Fatal(err)
	}
	for i := 0; i < 2; i++ {
		j := harnessJob(t, fmt.Sprint("saved-", i), fmt.Sprint(i), "exit 0")
		j.Machine, j.Session = w.Machine.ID, root.state.Session
		s, err := newAttemptStore(root, j)
		if err != nil {
			t.Fatal(err)
		}
		r := Result{Machine: j.Machine, Session: j.Session, Execution: Execution{ID: j.ID, Attempt: j.Attempt}, Success: true}
		s.state.Identity = ID()
		if err = saveWorkerJSON(s.dir, s.state.Identity+".result.json", r); err != nil {
			t.Fatal(err)
		}
		if err = s.save(); err != nil {
			t.Fatal(err)
		}
	}
	root.close()
	startHarness(t, w, h)
	await(t, func() bool { return h.completed("saved-0") && h.completed("saved-1") })
	for i := 0; i < 2; i++ {
		r := h.result(fmt.Sprint("saved-", i))
		if !r.Success || r.Session != "saved-session" || r.Attempt != 1 {
			t.Fatal("buffered result lost exact custody")
		}
	}
	h.mu.Lock()
	defer h.mu.Unlock()
	if !slices.ContainsFunc(h.reports, func(c Checkin) bool { return c.Machine.Session == "saved-session" && len(c.Attempts) == 2 }) {
		t.Fatal("restart omitted saved attempts")
	}
}
