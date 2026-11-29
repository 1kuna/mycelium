package myce

import (
	"context"
	"encoding/json"
	"path/filepath"
	"strconv"
	"strings"
)

// IsLaptop uses hardware evidence, independent of the current power source.
func (p MachineProbe) IsLaptop(ctx context.Context) bool {
	switch p.OS {
	case "darwin":
		if p.ChassisCommand == nil {
			return false
		}
		battery, _ := p.ChassisCommand(ctx, "/usr/bin/pmset", "-g", "batt")
		if strings.Contains(string(battery), "InternalBattery") {
			return true
		}
		model, _ := p.ChassisCommand(ctx, "/usr/sbin/sysctl", "-n", "hw.model")
		if strings.HasPrefix(strings.TrimSpace(string(model)), "MacBook") {
			return true
		}
		// Current Apple Silicon model identifiers can be generic "MacN,M".
		// Use the product family when the identifier cannot establish chassis.
		data, err := p.ChassisCommand(ctx, "/usr/sbin/system_profiler", "SPHardwareDataType", "-json")
		if err != nil {
			return false
		}
		var profile struct {
			Hardware []struct {
				Model string `json:"machine_name"`
			} `json:"SPHardwareDataType"`
		}
		return json.Unmarshal(data, &profile) == nil && len(profile.Hardware) == 1 &&
			strings.HasPrefix(profile.Hardware[0].Model, "MacBook")
	case "linux":
		p = p.withFilesystem()
		if p.ReadFile == nil {
			return false
		}
		chassis, _ := p.ReadFile("/sys/class/dmi/id/chassis_type")
		kind, _ := strconv.Atoi(strings.TrimSpace(string(chassis)))
		switch kind {
		case 8, 9, 10, 14, 30, 31, 32: // Portable, Laptop, Notebook, Sub Notebook, Tablet, Convertible, Detachable.
			return true
		}
		if p.Glob == nil {
			return false
		}
		supplies, _ := p.Glob("/sys/class/power_supply/*")
		for _, supply := range supplies {
			kind, _ := p.ReadFile(filepath.Join(supply, "type"))
			scope, _ := p.ReadFile(filepath.Join(supply, "scope"))
			if strings.TrimSpace(string(kind)) == "Battery" && strings.TrimSpace(string(scope)) != "Device" {
				return true
			}
		}
	}
	return false
}
