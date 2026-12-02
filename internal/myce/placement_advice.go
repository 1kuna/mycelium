package myce

import (
	"errors"
	"maps"
	"strings"
)

// Pin is the one hard placement pin (MY-27, MY-31, single-path item 9): one
// host, device or target, with an architecture or data-residency reason.
// Accepted backends stay in needs.platform. FoldAdvanced lowers a pin onto the
// stored fields the previous release already enforces as a reasoned pin, so a
// pinned job places exactly as that form did and a rolling upgrade reads it.
type Pin struct {
	Host   string `json:"host,omitempty" yaml:"host,omitempty"`
	Device string `json:"device,omitempty" yaml:"device,omitempty"`
	// Target is os/arch/platform; a trailing part may be omitted.
	Target string `json:"target,omitempty" yaml:"target,omitempty"`
	Reason string `json:"reason" yaml:"reason"`
}

const pinExample = `advanced.pin: {host: NAME, reason: "architecture: WHY"}`

func (s *Spec) lowerPin(p Pin) error {
	key, value := "", ""
	for k, v := range map[string]string{"host": p.Host, "device": p.Device, "target": p.Target} {
		if v != "" {
			if key != "" {
				return errors.New("advanced.pin names exactly one of host, device or target")
			}
			key, value = k, v
		}
	}
	switch {
	case key == "":
		return errors.New("advanced.pin names exactly one of host, device or target")
	case !hardPlacementReason(p.Reason):
		return errors.New(`advanced.pin.reason starts with "architecture:" or "data_residency:" and says why`)
	case s.RequirementReasons[key] != "" && s.RequirementReasons[key] != p.Reason:
		return errors.New("advanced.pin replaces requirement_reasons." + key + "; keep only the pin")
	}
	switch key {
	case "host":
		if len(s.AllowedMachines)+len(s.ExcludedMachines) > 0 {
			return errors.New("advanced.pin.host replaces allowed_machines and excluded_machines; keep only the pin")
		}
		s.AllowedMachines = []string{value}
	case "device":
		gpu := GPUSelection{}
		if s.Needs.GPU != nil {
			gpu = *s.Needs.GPU
		}
		if len(gpu.Devices) > 0 {
			return errors.New("advanced.pin.device replaces needs.gpu.devices; keep only the pin")
		}
		gpu.Devices = []string{value}
		s.Needs.GPU = &gpu
	case "target":
		if len(s.Targets) > 0 {
			return errors.New("advanced.pin.target replaces targets; keep only the pin")
		}
		parts := strings.Split(value, "/")
		if len(parts) > 3 || parts[0] == "" {
			return errors.New("advanced.pin.target is os/arch/platform, for example linux/amd64/cuda")
		}
		parts = append(parts, "", "")
		s.Targets = []ExecutionTarget{{OS: parts[0], Arch: parts[1], Platform: parts[2]}}
	}
	reasons := maps.Clone(s.RequirementReasons)
	if reasons == nil {
		reasons = map[string]string{}
	}
	reasons[key] = p.Reason
	s.RequirementReasons = reasons
	return nil
}

// DropPlacementPreferences is the submitter's half of the one-release window
// for host lists. The queue already places a job without a hard reason on any
// fitting machine (#2474), so an unreasoned host list only steers; the
// submitter drops it. Lists that bind today (a reason, a worker-local path, an
// exact-machine check) are sent unchanged. pin is the authored pin FoldAdvanced
// already lowered, so its own fields draw no note. Notes name the field, never
// machine names or reason text, because they can be copied into public reports.
func (s *Spec) DropPlacementPreferences(pin *Pin) []string {
	if pin == nil {
		pin = &Pin{}
	}
	if s.ExtensionCheck != nil {
		return nil // Qualification selects exact hardware.
	}
	var notes []string
	if len(s.AllowedMachines)+len(s.ExcludedMachines) > 0 && pin.Host == "" {
		switch {
		case !s.hardHostPin():
			s.AllowedMachines, s.ExcludedMachines = nil, nil
			notes = append(notes, "dropped allowed_machines and excluded_machines: without a reason a host list is only a preference, and Mycelium chooses the machine. To require one machine, set "+pinExample+".")
		case workerLocalPlacementPath(*s) != "":
			notes = append(notes, "a worker-local path holds this job to its listed machines. "+StagingFix+" Then remove allowed_machines.")
		default:
			notes = append(notes, "allowed_machines, excluded_machines and requirement_reasons.host are accepted for one release; write a hard host pin as "+pinExample+".")
		}
	}
	for _, key := range []string{"device", "target"} {
		pinned := key == "device" && pin.Device != "" || key == "target" && pin.Target != ""
		if !pinned && hardPlacementReason(s.RequirementReasons[key]) {
			notes = append(notes, "requirement_reasons."+key+" is accepted for one release; write it as advanced.pin: {"+key+": ..., reason: ...}.")
		}
	}
	return notes
}
