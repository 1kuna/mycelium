package author

import (
	"errors"
	"maps"
	"reflect"
	"strings"

	"mycelium/v7/contract"
)

func refuse(code, message string) error {
	return &contract.APIError{Status: 400, Code: code, Message: message}
}

// fold moves the authored advanced section onto the flat fields (MY-54) and
// lowers advanced.pin. A field set in both places with different values is
// refused. Folding twice is harmless.
func (s *spec) fold() error {
	a := s.Advanced
	s.Advanced = nil
	if a == nil {
		return nil
	}
	flat, nested := reflect.ValueOf(s).Elem(), reflect.ValueOf(a).Elem()
	t := nested.Type()
	for i := range t.NumField() {
		f := t.Field(i)
		if f.Name == "Pin" || f.Name == "Exclusive" {
			continue
		}
		value, dest := nested.Field(i), flat.FieldByName(f.Name)
		if value.IsZero() {
			continue
		}
		if !dest.IsZero() && !reflect.DeepEqual(dest.Interface(), value.Interface()) {
			key, _, _ := strings.Cut(f.Tag.Get("json"), ",")
			return refuse("job_spec_invalid", key+" is set at top level and under advanced with different values; keep only advanced."+key)
		}
		dest.Set(value)
	}
	switch a.Exclusive {
	case "":
	case "device":
		s.ExclusiveDevice = true
	default:
		return refuse("job_spec_invalid", "advanced.exclusive must be device")
	}
	if a.Pin != nil {
		if err := s.lowerPin(*a.Pin); err != nil {
			return &contract.APIError{Status: 400, Code: "job_placement_invalid", Message: err.Error()}
		}
	}
	return nil
}

// lowerPin applies the one reasoned hard placement (MY-27, MY-31, MY-69):
// exactly one of host, device or target, with an architecture or
// data-residency reason, and no legacy selector for the same kind.
func (s *spec) lowerPin(p pin) error {
	var key, value string
	for _, kv := range [][2]string{{"host", p.Host}, {"device", p.Device}, {"target", p.Target}} {
		if kv[1] == "" {
			continue
		}
		if key != "" {
			return errors.New("advanced.pin names exactly one of host, device or target")
		}
		key, value = kv[0], kv[1]
	}
	if key == "" {
		return errors.New("advanced.pin names exactly one of host, device or target")
	}
	if !HardReason(p.Reason) {
		return errors.New(`advanced.pin.reason starts with "architecture:" or "data_residency:" and says why`)
	}
	_, reasoned := s.RequirementReasons[key]
	listed := key == "host" && len(s.AllowedMachines)+len(s.ExcludedMachines) > 0 ||
		key == "device" && s.Needs.GPU != nil && len(s.Needs.GPU.Devices) > 0 ||
		key == "target" && len(s.Targets) > 0
	if reasoned || listed {
		legacy := map[string]string{"host": "allowed_machines, excluded_machines", "device": "needs.gpu.devices", "target": "targets"}[key]
		return errors.New("advanced.pin." + key + " cannot be combined with " + legacy + " or requirement_reasons." + key + "; keep only the pin")
	}
	switch key {
	case "host":
		s.AllowedMachines = []string{value}
	case "device":
		g := gpuSelection{}
		if s.Needs.GPU != nil {
			g = *s.Needs.GPU
		}
		g.Devices = []string{value}
		s.Needs.GPU = &g
	case "target":
		parts := strings.Split(value, "/")
		if len(parts) > 3 || parts[0] == "" {
			return errors.New("advanced.pin.target is os/arch/platform, for example linux/amd64/cuda")
		}
		parts = append(parts, "", "")
		s.Targets = []target{{OS: parts[0], Arch: parts[1], Platform: parts[2]}}
	}
	reasons := maps.Clone(s.RequirementReasons)
	if reasons == nil {
		reasons = map[string]string{}
	}
	reasons[key] = p.Reason
	s.RequirementReasons = reasons
	return nil
}

// HardReason reports a placement reason that makes a selector hard:
// "architecture: WHY" or "data_residency: WHY".
func HardReason(reason string) bool {
	category, detail, ok := strings.Cut(strings.TrimSpace(reason), ":")
	return ok && strings.TrimSpace(detail) != "" && (category == "architecture" || category == "data_residency")
}
