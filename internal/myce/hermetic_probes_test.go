package myce

import (
	"context"
	"fmt"
	"os"
	"path/filepath"
	"runtime"
	"testing/fstest"

	"mycelium/internal/probeguard"
)

func syntheticProfileProbe() ProfileProbe {
	return ProfileProbe{Machine: MachineProbe{OS: runtime.GOOS, Arch: runtime.GOARCH, Files: fstest.MapFS{}, Command: func(_ context.Context, name string, _ ...string) ([]byte, error) {
		if name == "/usr/sbin/sysctl" {
			return []byte("137438953472"), nil
		}
		return nil, ErrNoGPU
	}}, ReadFile: func(string) ([]byte, error) { return []byte("MemTotal: 134217728 kB\n"), nil }, CPUs: func() int { return 20 }, Disk: func(string) (uint64, uint64, error) { return 1 << 40, 1 << 39, nil }}
}

func installSyntheticWorkerHost() {
	workerMountRoots = func(context.Context) ([]string, error) { return []string{"/"}, nil }
	workerCheckpointPrepare = func(j Job) (string, error) {
		dir := attemptCheckpoint(j)
		if !filepath.IsAbs(dir) {
			// Without a checkpoint root the path resolves against the package
			// directory; fail the test that caused it, not the whole binary.
			return "", fmt.Errorf("test worker has no checkpoint root: relative checkpoint %s", dir)
		}
		return dir, os.MkdirAll(dir, 0700)
	}
	extensionIdentityProbe = syntheticIdentityProbe
	workerDeviceFaultSource = func() DeviceFaultSource { return nil }
	workerFaultHost = func() (map[string]string, []string) { return nil, []string{"synthetic_host"} }
	workerSignalEvidence = func(SignalCapture) *SignalEvidence { return &SignalEvidence{CoreCapture: "unavailable"} }
	workerDiskProbe = func(string) (DiskReading, error) {
		return DiskReading{Volume: "synthetic", TotalBytes: 1 << 40, FreeBytes: 1 << 39}, nil
	}
	workerProfileProbe = syntheticProfileProbe
	workerHostMemorySource = func(reserve float64) (MemorySource, error) {
		return func(context.Context) (float64, error) { return max(0, 128-reserve), nil }, nil
	}
	queueHostMemorySource = workerHostMemorySource
	workerAwakeSource = nil
	workerOwnerSignals = func(context.Context) OwnerSignals { return OwnerSignals{Power: "desktop"} }
	workerProcessMemory = nil
	workerDevProcessMemory = func() *processMemoryProbe {
		return &processMemoryProbe{OwnedResident: func(map[int]string) (uint64, int, error) { return 0, 1, nil }}
	}
	workerMemoryRSS = nil
	workerLivenessCPU = nil
	workerResourceCPU = nil
	workerIOPressure = nil
	probeguard.Before = func() { panic("test invoked a real hardware probe; inject a fake") }
}

func syntheticIdentityProbe() MachineProbe {
	return MachineProbe{Files: fstest.MapFS{"proc/cpuinfo": {Data: []byte("model name : synthetic CPU\n")}}, Command: func(context.Context, string, ...string) ([]byte, error) {
		return []byte("synthetic hardware identity"), nil
	}}
}
