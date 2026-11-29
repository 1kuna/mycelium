package myce

import (
	"context"
	"fmt"
	"testing"
)

func TestMacLaptopInventory(t *testing.T) {
	for _, tc := range []struct {
		name, power, model, family string
		laptop                     bool
	}{
		{name: "battery on AC", power: "Now drawing from 'AC Power'\n -InternalBattery-0", model: "Mac17,6", laptop: true},
		{name: "chassis", model: "MacBookPro18,2", laptop: true},
		{name: "generic identifier", model: "Mac17,6", family: "MacBook Pro", laptop: true},
		{name: "desktop UPS", power: "Now drawing from 'UPS Power'\n -UPS-0", model: "Macmini9,1", family: "Mac mini"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			probe := MachineProbe{OS: "darwin", ChassisCommand: func(_ context.Context, name string, _ ...string) ([]byte, error) {
				switch name {
				case "/usr/bin/pmset":
					return []byte(tc.power), nil
				case "/usr/sbin/sysctl":
					return []byte(tc.model), nil
				case "/usr/sbin/system_profiler":
					return []byte(fmt.Sprintf(`{"SPHardwareDataType":[{"machine_name":%q}]}`, tc.family)), nil
				default:
					return nil, fmt.Errorf("unexpected chassis probe %s", name)
				}
			}}
			if got := probe.IsLaptop(context.Background()); got != tc.laptop {
				t.Fatalf("IsLaptop = %t, want %t", got, tc.laptop)
			}
		})
	}
}
