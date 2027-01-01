package probe

import (
	"fmt"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"mycelium/v7/contract"
)

func TestLinuxPressureNotification(t *testing.T) {
	if f, err := os.OpenFile("/proc/pressure/memory", os.O_RDWR, 0); err == nil {
		f.Close()
	} else {
		t.Skipf("kernel PSI is unavailable to this process: %v", err)
	}
	pressure := openPressure()
	if pressure.file == nil {
		t.Fatal("kernel did not accept the full memory pressure notification")
	}
	defer pressure.file.Close()
	pressure.read(time.Now()) // an idle host and a host with an actual PSI event both work
}

// The kernel notifies once per window. Readings between two notifications of
// one continuous stall must not reopen admission.
func TestLinuxStallLastsItsWindow(t *testing.T) {
	f, err := os.Open(os.DevNull) // never reports POLLPRI
	if err != nil {
		t.Fatal(err)
	}
	defer f.Close()
	now := time.Now()
	pressure := pressureReading{file: f, until: now.Add(pressureWindow)}
	if !pressure.read(now.Add(pressureWindow/2)) || pressure.read(now.Add(pressureWindow)) {
		t.Fatal("a stall must stay current for exactly its notification window")
	}
}

func TestNVIDIAQuerySkipsIncompleteRows(t *testing.T) {
	dir := t.TempDir()
	t.Setenv("PATH", dir)
	cmd := "#!/bin/sh\nprintf '%s\n' '00000000:12:00.0, incomplete' '00000000:13:00.0, GPU-1, Device, 4096, 1.0'\n"
	if err := os.WriteFile(filepath.Join(dir, "nvidia-smi"), []byte(cmd), 0700); err != nil {
		t.Fatal(err)
	}
	rows, err := nvidiaQuery(t.Context(), "pci.bus_id,uuid,name,memory.total,driver_version")
	if err != nil || len(rows) != 1 || len(rows["0000:13:00.0"]) != 5 {
		t.Fatalf("NVIDIA inventory rows %v, error %v", rows, err)
	}
}

func TestNVIDIADeviceVisibility(t *testing.T) {
	const first, second = "0000:12:00.0", "0000:13:00.0"
	gpus := []pciGPU{{addr: first}, {addr: second}}
	const secondRow = "printf '%s\\n' '00000000:13:00.0, GPU-second, Device, 4096, 1.0'"
	dir := t.TempDir()
	t.Setenv("PATH", dir)
	driverGPUs := filepath.Join(dir, "gpus")
	write := func(path, text string) {
		t.Helper()
		if err := os.WriteFile(path, []byte(text), 0o700); err != nil {
			t.Fatal(err)
		}
	}
	for addr, minor := range map[string]string{first: "7", second: "3"} {
		path := filepath.Join(driverGPUs, addr)
		if err := os.MkdirAll(path, 0o700); err != nil {
			t.Fatal(err)
		}
		write(filepath.Join(path, "information"), "Device Minor: "+minor+"\n")
	}
	for _, tc := range []struct {
		name, command, node string
		native, unknown     bool
		want                []contract.Device
	}{
		{name: "partial healthy", command: secondRow, node: "nvidia3",
			want: []contract.Device{{Identity: second, Selector: "GPU-second"}}},
		{name: "all hidden", command: "exit 1"},
		{name: "all hidden with unknown minors", command: "exit 1", unknown: true},
		{name: "partial driver failure", command: "exit 1", node: "nvidia3",
			want: []contract.Device{{Identity: second, Fault: "driver_unavailable"}}},
		{name: "partial missing row", command: "exit 0", node: "nvidia3",
			want: []contract.Device{{Identity: second, Fault: "not_seen_by_driver"}}},
		{name: "unknown assignment", command: "exit 1", node: "nvidia3", unknown: true,
			want: []contract.Device{{Identity: first, Fault: "driver_unavailable"}, {Identity: second, Fault: "driver_unavailable"}}},
		{name: "native keeps PCI selectors", command: secondRow, native: true,
			want: []contract.Device{{Identity: first, Selector: "0", Fault: "not_seen_by_driver"}, {Identity: second, Selector: "1"}}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			write(filepath.Join(dir, "nvidia-smi"), "#!/bin/sh\n"+tc.command+"\n")
			dev := t.TempDir()
			if tc.node != "" {
				write(filepath.Join(dev, tc.node), "")
			}
			if tc.native {
				dev = ""
			}
			proc := driverGPUs
			if tc.unknown {
				proc += "-unavailable"
			}
			got := nvidiaDevices(t.Context(), gpus, dev, proc)
			if len(got) != len(tc.want) {
				t.Fatalf("got %+v, want %+v", got, tc.want)
			}
			for i, want := range tc.want {
				if g := got[i]; g.Identity != want.Identity || g.Fault != want.Fault ||
					want.Selector != "" && g.Selector != want.Selector {
					t.Errorf("device %d = %+v, want %+v", i, g, want)
				}
			}
		})
	}
}

func TestUnrelatedMalformedMeminfoDoesNotRemoveHostMemory(t *testing.T) {
	const reading = "MemTotal: 64000 kB\nMemAvailable: 32000 kB\nMemFree: 16000 kB\nCommitLimit: invalid kB\n"
	m, err := readMeminfo(strings.NewReader(reading))
	if err != nil || m["MemAvailable"] != 32000<<10 {
		t.Fatalf("usable admission memory was lost: %v, %v", m, err)
	}
}

func TestMalformedProcMemoryIsNotZeroMemory(t *testing.T) {
	m, err := readMeminfo(strings.NewReader("MemTotal: 64000 kB\nMemAvailable: invalid kB\nMemFree: 0 kB\n"))
	if _, present := m["MemAvailable"]; err != nil || present || m["MemTotal"] != 64000<<10 {
		t.Fatalf("invalid availability hid the usable total: %v, %v", m, err)
	}
	m, err = readMeminfo(strings.NewReader("MemTotal: invalid kB\nMemAvailable: 16000 kB\nMemFree: 0 kB\n"))
	if _, present := m["MemTotal"]; err != nil || present || m["MemAvailable"] != 16000<<10 {
		t.Fatalf("invalid total hid the usable availability: %v, %v", m, err)
	}
	valid := "MemTotal: 64000 kB\nMemAvailable: 0 kB\nMemFree: 0 kB\nHugePages_Total: 0\n"
	if m, err := readMeminfo(strings.NewReader(valid)); err != nil || m["MemTotal"] != 64000<<10 || m["MemAvailable"] != 0 {
		t.Fatalf("valid memory counters: %v, %v", m, err)
	}
}

func TestMalformedProcCPUIsNotZeroTicks(t *testing.T) {
	if _, _, err := readCPUTicks([]byte("cpu 10 2 invalid 20 5 3 2 0\n")); err == nil {
		t.Fatal("malformed CPU counter was accepted")
	}
	if busy, total, err := readCPUTicks([]byte("cpu 10 2 1 20 5 3 2 0 0 0\n")); err != nil || busy != 18 || total != 43 {
		t.Fatalf("valid CPU counters: %d/%d, %v", busy, total, err)
	}
}

func TestBadCPUTicksDoNotDiscardDiskReading(t *testing.T) {
	root := t.TempDir()
	p := &local{
		cfg: contract.NodeConfig{StateRoot: root, CacheRoot: root},
		inv: &contract.Inventory{LogicalCPUs: 8},
		cpu: cpuMeter{last: 0.5},
	}
	bad := func() (uint64, uint64, error) {
		return readCPUTicks([]byte("cpu 10 2 invalid 20 5 3 2 0\n"))
	}
	s, err := p.sample(t.Context(), nil, func(contract.Sample) {}, bad)
	if err != nil || s.DiskStale || len(s.Disk) == 0 || s.FreeCPUs != 4 {
		t.Fatalf("CPU error discarded usable host data: %+v, %v", s, err)
	}
}

func TestMalformedCacheAccountingKeepsAdmissionMemory(t *testing.T) {
	for _, dirty := range []string{"", "Dirty: invalid kB\n", "Dirty: 123 bytes\n"} {
		t.Run(dirty, func(t *testing.T) {
			const reading = "MemTotal: 64000 kB\nMemAvailable: 32000 kB\nMemFree: 16000 kB\nActive(file): 8000 kB\nInactive(file): 8000 kB\nMapped: 0 kB\nWriteback: 0 kB\n"
			m, err := readMeminfo(strings.NewReader(reading + dirty))
			if err != nil || m["MemAvailable"] != 32000<<10 {
				t.Fatalf("usable admission memory was lost: %v, %v", m, err)
			}
			if clean, measured := cleanCache(m); measured || clean != 0 {
				t.Fatalf("claimed %d bytes of clean cache with an unavailable Dirty reading", clean)
			}
		})
	}
}

func TestDamagedMemoryTotalKeepsBothReserves(t *testing.T) {
	defer func(path string) { procMeminfo = path }(procMeminfo)
	procMeminfo = filepath.Join(t.TempDir(), "meminfo")
	p := &local{cfg: contract.NodeConfig{ReserveGB: 4}, inv: &contract.Inventory{RAMBytes: 64 << 30}}
	for _, test := range []struct {
		availableGB     uint64
		worker, desktop bool // at the worker's reserve, at the interactive one
	}{{1, true, true}, {4, true, true}, {6, false, true}, {8, false, true}, {20, false, false}} {
		reading := fmt.Sprintf("MemTotal: invalid kB\nMemAvailable: %d kB\nMemFree: 0 kB\n", test.availableGB<<20)
		if err := os.WriteFile(procMeminfo, []byte(reading), 0600); err != nil {
			t.Fatal(err)
		}
		s, err := p.Memory(t.Context(), nil)
		if err != nil || len(s.Pools) != 1 {
			t.Fatalf("%d GB available: %+v, %v", test.availableGB, s.Pools, err)
		}
		ram, desktop := s.Pools[0], s.WithInteractiveReserve(8).Pools[0]
		if ram.CapacityBytes != 64<<30 || ram.AtAdmissionReserve() != test.worker || desktop.AtAdmissionReserve() != test.desktop {
			t.Fatalf("%d GB available: %+v, interactive %+v", test.availableGB, ram, desktop)
		}
	}
}
