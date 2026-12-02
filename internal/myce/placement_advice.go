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

// pinLegacy names, per pin kind, the legacy fields a pin replaces.
var pinLegacy = map[string]string{"host": "allowed_machines, excluded_machines", "device": "needs.gpu.devices", "target": "targets"}

// pinRule is the one check of an authored pin, shared by submission and
// resolve and mirrored by the Python client: exactly one kind, a hard reason,
// no legacy list or requirement_reasons entry for the same kind (in the spec
// or sent beside it as extra), and a well-formed target. It returns the kind
// and value to lower.
func pinRule(p Pin, s *Spec, extra map[string]string) (key, value string, err error) {
	for _, kv := range [][2]string{{"host", p.Host}, {"device", p.Device}, {"target", p.Target}} {
		if kv[1] != "" {
			if key != "" {
				return "", "", errors.New("advanced.pin names exactly one of host, device or target")
			}
			key, value = kv[0], kv[1]
		}
	}
	if key == "" {
		return "", "", errors.New("advanced.pin names exactly one of host, device or target")
	}
	if !hardPlacementReason(p.Reason) {
		return "", "", errors.New(`advanced.pin.reason starts with "architecture:" or "data_residency:" and says why`)
	}
	_, inSpec := s.RequirementReasons[key]
	_, beside := extra[key]
	listed := key == "host" && len(s.AllowedMachines)+len(s.ExcludedMachines) > 0 ||
		key == "device" && s.Needs.GPU != nil && len(s.Needs.GPU.Devices) > 0 ||
		key == "target" && len(s.Targets) > 0
	if inSpec || beside || listed {
		return "", "", errors.New("advanced.pin." + key + " cannot be combined with " + pinLegacy[key] + " or requirement_reasons." + key + "; keep only the pin")
	}
	if parts := strings.Split(value, "/"); key == "target" && (len(parts) > 3 || parts[0] == "") {
		return "", "", errors.New("advanced.pin.target is os/arch/platform, for example linux/amd64/cuda")
	}
	return key, value, nil
}

func (s *Spec) lowerPin(p Pin, extra map[string]string) error {
	key, value, err := pinRule(p, s, extra)
	if err != nil {
		return err
	}
	switch key {
	case "host":
		s.AllowedMachines = []string{value}
	case "device":
		gpu := GPUSelection{}
		if s.Needs.GPU != nil {
			gpu = *s.Needs.GPU
		}
		gpu.Devices = []string{value}
		s.Needs.GPU = &gpu
	case "target":
		parts := append(strings.Split(value, "/"), "", "")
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

// PlacementNotes names the deprecated placement fields an authored spec
// still uses, with their advanced.pin replacement. It never changes the spec:
// for this release the submitter sends host lists exactly as main does, so a
// job's arguments, worker-local paths and default submission key are
// unchanged. Dropping unreasoned lists waits until consumers have moved
// (single-path item 9, stage 2). pin is the authored pin FoldAdvanced already
// lowered, so its own fields draw no note. Notes name fields, never machine
// names or reason text, because they can be copied into public reports.
func (s *Spec) PlacementNotes(pin *Pin) []string {
	if pin == nil {
		pin = &Pin{}
	}
	if s.ExtensionCheck != nil {
		return nil // Qualification selects exact hardware.
	}
	var notes []string
	if len(s.AllowedMachines)+len(s.ExcludedMachines) > 0 && pin.Host == "" {
		notes = append(notes, "allowed_machines and excluded_machines are deprecated. Without a reason they only steer placement, and Mycelium may choose another machine; to require one machine, set "+pinExample+".")
	}
	for _, key := range []string{"device", "target"} {
		pinned := key == "device" && pin.Device != "" || key == "target" && pin.Target != ""
		if !pinned && hardPlacementReason(s.RequirementReasons[key]) {
			notes = append(notes, "requirement_reasons."+key+" is deprecated; write it as advanced.pin: {"+key+": ..., reason: ...}.")
		}
	}
	return notes
}

// foldRequestPin lowers an authored pin in a read-only resolve or portability
// request with the same rule as submission. Reasons the caller sends beside
// the spec count as the spec's own: one for the pinned kind is refused.
func foldRequestPin(s *Spec, reasons map[string]string) (map[string]string, error) {
	if _, err := s.foldAdvanced(reasons); err != nil {
		return nil, specRejection(err)
	}
	if reasons == nil {
		return s.RequirementReasons, nil
	}
	merged := maps.Clone(reasons)
	for key, reason := range s.RequirementReasons {
		if _, ok := merged[key]; !ok {
			merged[key] = reason
		}
	}
	return merged, nil
}
