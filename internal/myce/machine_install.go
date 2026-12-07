package myce

import (
	"errors"
	"slices"
)

var ErrUnifiedMemoryReserve = errors.New("unified memory has one reserve; use myce install worker --reserve-host-memory-gb")

func (d Detection) unifiedMemory() bool {
	return backendFor(d.Platform).unifiedMemory || d.MemoryMode == "unified"
}

func (c ServiceConfig) HasUnifiedMemory() bool {
	return c.Detection.unifiedMemory() || slices.ContainsFunc(c.MachineDevices, func(d DeviceInstall) bool {
		return d.Detection.unifiedMemory()
	})
}

// MigrateUnifiedMemoryReserve preserves the largest reserve for the physical
// pool and leaves each discrete device's settings intact.
func (c ServiceConfig) MigrateUnifiedMemoryReserve() ServiceConfig {
	if c.Role != "worker" || !c.HasUnifiedMemory() {
		return c
	}
	migrate := func(d *Detection) {
		if d.unifiedMemory() && validMemoryValue(d.ReserveGB) {
			c.ReserveHostMemoryGB = max(c.ReserveHostMemoryGB, d.ReserveGB)
			d.ReserveGB = 0
		}
	}
	migrate(&c.Detection)
	c.MachineDevices = slices.Clone(c.MachineDevices)
	for i := range c.MachineDevices {
		migrate(&c.MachineDevices[i].Detection)
	}
	return c
}

// DeviceInstall stores each selected device's capacity contract.
type DeviceInstall struct {
	Selector  string    `json:"selector"`
	Detection Detection `json:"detection"`
}

func ValidateDeviceSettings(settings []DeviceInstall) error {
	seen := map[string]bool{}
	for _, s := range settings {
		d := s.Detection
		if s.Selector == "" || singleDeviceMask(s.Selector) != nil || seen[s.Selector] || !validGPU(d.Platform) || !validMemoryValue(d.MemoryGB) || !validMemoryValue(d.ReserveGB) || d.MemoryMode == "fixed" && d.MemoryGB <= d.ReserveGB {
			return migrationError("machine_migration_conflict", "invalid per-device settings")
		}
		if d.MemoryMode != "auto" && d.MemoryMode != "fixed" && d.MemoryMode != "unified" && d.MemoryMode != "dedicated" {
			return migrationError("machine_migration_conflict", "invalid device memory mode")
		}
		seen[s.Selector] = true
	}
	return nil
}

func migrationError(code, detail string) error {
	return &HTTPError{Status: 409, Code: code, Message: code + ": " + detail}
}
