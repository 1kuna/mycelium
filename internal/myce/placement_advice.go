package myce

// PlacementAdvisories explains authored pins without changing frozen intent or
// claiming that a selector proves a hardware requirement. Never echo identifiers
// or free-form reasons: advice can be copied into public support reports.
func PlacementAdvisories(s Spec, reasons map[string]string, variants ...ExtensionVariant) []string {
	if s.ExtensionCheck != nil {
		return nil // Qualification intentionally selects exact hardware.
	}
	var advice []string
	if len(s.AllowedMachines) > 0 && !hardPlacementReason(reasons["host"]) {
		if workerLocalPlacementPath(s) != "" {
			advice = append(advice, "Host pin is held by a worker-local path. "+StagingFix+" Remove allowed_machines once the workload uses staged files.")
		} else {
			advice = append(advice, "Host pin is a placement preference. If the software only needs a platform, accelerator, memory or environment, omit allowed_machines and declare needs, compatible targets and environment coverage; Mycelium chooses the host, even if only one host currently fits. Use requirement_reasons.host with architecture: or data_residency: and an explanation for a hard pin. The project's machine-kind production approval is already enforced and needs no matching job pin.")
		}
	}
	devicePinned := s.Needs.GPU != nil && len(s.Needs.GPU.Devices) > 0
	for _, v := range variants {
		devicePinned = devicePinned || v.Needs.GPU != nil && len(v.Needs.GPU.Devices) > 0
	}
	if devicePinned && !hardPlacementReason(reasons["device"]) {
		advice = append(advice, "Device pin is a placement preference. If compatible accelerators suffice, omit needs.gpu.devices and declare the required backend and memory; Mycelium chooses devices. Consume MYCE_DEVICE and assigned visibility. To require that physical device, set requirement_reasons.device to architecture: followed by the explanation.")
	}
	return advice
}
