package myce

import (
	"fmt"
)

// PortabilityHint is free admission room on one idle host. A port must still
// supply working software and fit that room with its actual resource needs.
type PortabilityHint struct {
	Target       ExecutionTarget `json:"target"`
	Change       string          `json:"change"`
	FreeCores    int             `json:"free_cores"`
	FreeHostGB   float64         `json:"free_host_gb"`
	FreeDeviceGB float64         `json:"free_device_gb,omitempty"`
	Accelerators string          `json:"host_accelerators,omitempty"`
}

func (h PortabilityHint) idlePlatform() string {
	platform := targetLabel(h.Target)
	if h.Target.Platform == "cpu" && h.Accelerators != "" {
		return platform + " (host accelerators: " + h.Accelerators + ")"
	}
	return platform
}

func (h PortabilityHint) room() string {
	room := fmt.Sprintf("%d free cores, %.1f GiB free host RAM", h.FreeCores, h.FreeHostGB)
	if h.Target.Platform != "cpu" {
		room += fmt.Sprintf(", %.1f GiB free accelerator memory", h.FreeDeviceGB)
	}
	return room
}

func (h PortabilityHint) text() string {
	return fmt.Sprintf("portability: idle %s has %s. Add and qualify a %s for %s to use that room", h.idlePlatform(), h.room(), h.Change, targetLabel(h.Target))
}
