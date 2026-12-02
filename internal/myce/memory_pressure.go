package myce

import "time"

const memoryPressureCause = "memory_pressure"

// MemoryPoolStop is the queue's decision-time comparison. The completion
// observation can show recovery after the victim released RAM.
type MemoryPoolStop struct {
	ObservedAt          time.Time `json:"observed_at"`
	AvailableGB         float64   `json:"available_gb"`
	ReserveGB           float64   `json:"reserve_gb"`
	GrowthRate          float64   `json:"growth_gb_per_second"`
	SustainedGrowthRate float64   `json:"sustained_growth_gb_per_second"`
	NextLossGB          float64   `json:"next_loss_gb"`
	GraceLossGB         float64   `json:"grace_loss_gb"`
	SampleSeconds       float64   `json:"sample_seconds"`
	GraceSeconds        float64   `json:"grace_seconds"`
	HostPressure        float64   `json:"host_pressure,omitempty"`
	Trigger             string    `json:"trigger"`
}

// DevicePoolStop records the discrete pool comparison that triggered a stop.
type DevicePoolStop struct {
	ObservedAt     time.Time `json:"observed_at"`
	BudgetGB       float64   `json:"budget_gb"`
	UsedGB         float64   `json:"used_gb"`
	FreeGB         float64   `json:"free_gb"`
	MemoryMeasured bool      `json:"memory_measured"`
	OverageGB      float64   `json:"overage_gb"`
	Trigger        string    `json:"trigger"`
}
