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

func TestRunnableTasksUsesCurrentCount(t *testing.T) {
	if got := runnableTasks([]byte("2.11 1.69 2.33 14/123 4321\n")); got != 14 {
		t.Fatalf("want 14 runnable tasks, got %v", got)
	}
	if got := runnableTasks([]byte("2.11 1.69 2.33 invalid/123 4321\n")); got != 0 {
		t.Fatalf("invalid runnable count reported demand %v", got)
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
