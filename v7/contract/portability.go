package contract

import "strings"

type JobPortabilityFunc func(Job, []Variant, *Extension, View) *JobPortability

// JobPortability describes actionable gaps in the job's coverage of the
// registered fleet available to its project under operator policy.
type JobPortability struct {
	Comparisons  []string `json:"comparisons,omitempty"`
	HostPeak     uint64   `json:"host_peak_bytes,omitempty"`
	DevicePeak   uint64   `json:"device_peak_bytes,omitempty"`
	MissingTools []string `json:"missing_tools,omitempty"` // confirmed missing on otherwise matching workers when none qualify

	FleetMachines    int                `json:"fleet_machines"`
	EligibleMachines int                `json:"eligible_machines"`
	Blocked          []PortabilityBlock `json:"blocked"`
}

type PortabilityBlock struct {
	Machine   string                 `json:"machine"`
	Cause     string                 `json:"cause"` // missing_variant or restrictive_pin
	Targets   []ExecutionTarget      `json:"targets"`
	Placement []PortabilityPlacement `json:"placement,omitempty"`
	Idle      bool                   `json:"idle,omitempty"` // corroborated by the latest plan
}

type PortabilityPlacement struct {
	Field      string `json:"field"`
	Unreasoned bool   `json:"unreasoned,omitempty"`
}

// HasPlacementReason recognizes both the keys produced by FoldAdvanced and
// the legacy selector names used by authored specs.
func (s Spec) HasPlacementReason(field string) bool {
	if strings.TrimSpace(s.RequirementReasons[field]) != "" {
		return true
	}
	switch field {
	case "allowed_machines", "excluded_machines":
		return strings.TrimSpace(s.RequirementReasons["host"]) != ""
	case "targets":
		return strings.TrimSpace(s.RequirementReasons["target"]) != ""
	default:
		return false
	}
}
