package myce

import (
	"context"
	"encoding/json"
	"errors"
	"io/fs"
	"runtime"
)

// A fingerprint part is one named component of a hardware/driver identity:
// literal bytes, or the output of a command. The fingerprint hashes every
// part's bytes in order; each part's own digest lets a change name what moved.
type fingerprintPart struct {
	name    string
	data    []byte
	command []string
}

// The names status may show; nothing else from a probe reaches it.
var fingerprintPartNames = []string{"platform", "os", "cpu", "kernel", "hardware", "card", "driver", "card or driver"}

func cpuFingerprint(_ context.Context, probe MachineProbe, _ string, base []byte, _ func(context.Context) ([]MachineDevice, error)) ([]fingerprintPart, error) {
	parts := []fingerprintPart{{name: "platform", data: base}}
	switch runtime.GOOS {
	case "darwin":
		return append(parts, fingerprintPart{name: "os", command: []string{"/usr/bin/sw_vers", "-productVersion"}},
			fingerprintPart{name: "cpu", command: []string{"/usr/sbin/sysctl", "-n", "machdep.cpu.brand_string"}}), nil
	case "linux":
		facts, err := fs.ReadFile(probe.Files, "proc/cpuinfo")
		if err != nil {
			return nil, errors.New("CPU identity unavailable")
		}
		return append(parts, fingerprintPart{name: "cpu", data: []byte(cpuIdentity(facts))},
			fingerprintPart{name: "kernel", command: []string{"uname", "-r"}}), nil
	}
	return nil, errors.New("CPU qualification requires Linux or macOS")
}
func fakeFingerprint(_ context.Context, _ MachineProbe, _ string, base []byte, _ func(context.Context) ([]MachineDevice, error)) ([]fingerprintPart, error) {
	return []fingerprintPart{{name: "platform", data: base}, {name: "card", data: []byte("/fake-v1")}}, nil
}
func metalFingerprint(_ context.Context, _ MachineProbe, _ string, base []byte, _ func(context.Context) ([]MachineDevice, error)) ([]fingerprintPart, error) {
	return []fingerprintPart{{name: "platform", data: base}, {name: "os", command: []string{"sw_vers", "-productVersion"}},
		{name: "hardware", command: []string{"system_profiler", "-json", "SPHardwareDataType", "SPDisplaysDataType"}}}, nil
}
func cudaFingerprint(_ context.Context, _ MachineProbe, _ string, base []byte, _ func(context.Context) ([]MachineDevice, error)) ([]fingerprintPart, error) {
	return []fingerprintPart{{name: "platform", data: base},
		{name: "card or driver", command: []string{"nvidia-smi", "--query-gpu=uuid,name,driver_version", "--format=csv,noheader"}},
		{name: "kernel", command: []string{"uname", "-r"}}}, nil
}
func xpuFingerprint(ctx context.Context, probe MachineProbe, device string, _ []byte, inventory func(context.Context) ([]MachineDevice, error)) ([]fingerprintPart, error) {
	// Runtime ordinals select a component; they are not its identity. Reuse
	// the shared PCI/Level Zero probe instead of hashing incidental OpenCL
	// enumeration (which can differ between a shell and the worker).
	if inventory == nil {
		inventory = probe.Accelerators
	}
	devices, err := inventory(ctx)
	var selected *MachineDevice
	for i := range devices {
		d := &devices[i]
		if d.Platform == "xpu" && d.ID == device && d.Reason == "" && d.Fingerprint != "" {
			selected = d
			break
		}
	}
	if selected == nil {
		return nil, errors.New("hardware/driver identity unavailable")
	}
	var partial *acceleratorProbeError
	if err != nil && (!errors.As(err, &partial) || partial.failed("xpu")) {
		return nil, errors.New("hardware/driver identity unavailable")
	}
	// The bytes are those of {"UUID":…,"Driver":…}, split at the field boundary.
	card, _ := json.Marshal(selected.Identity)
	driver, _ := json.Marshal(selected.Fingerprint)
	return []fingerprintPart{{name: "platform", data: []byte(runtime.GOOS + "/" + runtime.GOARCH + "/xpu/")},
		{name: "card", data: append(append([]byte(`{"UUID":`), card...), ',')},
		{name: "driver", data: append(append([]byte(`"Driver":`), driver...), '}')},
		{name: "kernel", command: []string{"uname", "-r"}}}, nil
}
