package myce

import (
	"context"
	"errors"
	"reflect"
	"testing"
)

func TestMachineDeviceSettingsMeasuredReserve(t *testing.T) {
	device := Detection{Platform: "cuda", MemoryMode: "dedicated", MemoryGB: 24, ReserveGB: 5}
	saved := ServiceConfig{Role: "worker", Detection: device, ReserveHostMemoryGB: 4, MachineDevices: []DeviceInstall{{Selector: "GPU-one", Detection: device}}}
	config := saved.MigrateUnifiedMemoryReserve()
	if !reflect.DeepEqual(config, saved) {
		t.Fatal("migration changed the discrete GPU reserve")
	}
	w := Worker{Machine: Machine{GPU: "cuda"}, DeviceSettings: config.MachineDevices, HostMemoryReserveGB: config.ReserveHostMemoryGB}
	probe := MachineProbe{OS: "linux", Arch: "amd64", Command: func(_ context.Context, name string, args ...string) ([]byte, error) {
		if name == "nvidia-smi" {
			switch args[0] {
			case "--query-gpu=uuid,driver_version,pci.bus_id":
				return []byte("GPU-one, driver\n"), nil
			case "--query-gpu=name,memory.total,pci.bus_id":
				return []byte("CUDA, 32768\n"), nil
			case "--query-gpu=memory.free":
				return []byte("32768\n"), nil
			}
		}
		return nil, errors.New("unexpected probe")
	}}
	probe = withCUDAFacts(probe, false, 1)
	d, err := w.localInventoryWithProbe(context.Background(), probe)
	if err != nil {
		t.Fatal(err)
	}
	if len(d) != 1 || d[0].ReserveMemoryGB != 5 || d[0].BudgetGB != 19 || d[0].MemoryMode != "dedicated" {
		t.Fatal("lost measured capacity mode/reserve", d)
	}
}
