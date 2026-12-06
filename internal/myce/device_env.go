package myce

import (
	"errors"
	"slices"
	"strconv"
	"strings"
)

// deviceSelectionEnv is the per-process selector environment for one device;
// global environment is untouched.
func deviceSelectionEnv(platform, device string) (map[string]string, error) {
	if err := singleDeviceMask(device); err != nil {
		return nil, err
	}
	if platform == "cuda" && !canonicalDeviceID(device) {
		return nil, errors.New("CUDA device binding requires a verified PCI ordinal")
	}
	if device == "" && !backendFor(platform).selectWithoutDevice {
		return nil, nil
	}
	env := map[string]string{}
	// Select-none is explicit for every unselected accelerator family.
	for _, backend := range acceleratorBackends {
		if backend.visibleDevicesVariable != "" {
			env[backend.visibleDevicesVariable] = ""
			if backend.runtimeSelectorPrefix != "" {
				env[backend.visibleDevicesVariable] = "2147483647"
			}
		}
		if backend.runtimeSelectorPrefix != "" {
			env["ONEAPI_DEVICE_SELECTOR"] = "!*:*"
			env["ZE_ENABLE_PCI_ID_DEVICE_ORDER"] = "1"
		}
	}
	backend := backendFor(platform)
	if backend.platform == "" {
		return nil, errors.New("unknown device platform")
	}
	if backend.onlyDevice != "" && device != backend.onlyDevice {
		return nil, errors.New(backend.onlyDeviceError)
	}
	if backend.visibleDevicesVariable != "" {
		env[backend.visibleDevicesVariable] = device
	}
	if platform == "cuda" {
		env["CUDA_DEVICE_ORDER"] = "PCI_BUS_ID"
	}
	if backend.runtimeSelectorPrefix != "" {
		env["ONEAPI_DEVICE_SELECTOR"] = backend.runtimeSelectorPrefix + "0"
	}
	return env, nil
}

// Several cards are visible together and frameworks renumber them 0..N-1.
// Every other accelerator family stays select-none.
func cardsEnvironment(platform string, cards []MachineDevice) (map[string]string, error) {
	selectors, ordinals := []string{}, []string{}
	for i, d := range cards {
		selector := d.Selector
		if platform == "cuda" {
			selector = d.cudaOrdinal
		}
		if err := singleDeviceMask(selector); err != nil {
			return nil, err
		}
		selectors, ordinals = append(selectors, selector), append(ordinals, strconv.Itoa(i))
	}
	backend := backendFor(platform)
	if !backend.multipleDevices {
		return nil, errors.New("multi-card attempts need CUDA, XPU or fake cards")
	}
	env, err := deviceSelectionEnv(platform, selectors[0])
	if err != nil {
		return nil, err
	}
	if backend.visibleDevicesVariable != "" {
		env[backend.visibleDevicesVariable] = strings.Join(selectors, ",")
	}
	if backend.runtimeSelectorPrefix != "" {
		env["ONEAPI_DEVICE_SELECTOR"] = backend.runtimeSelectorPrefix + strings.Join(ordinals, ",")
	}
	return env, nil
}

// Rank CUDA cards in the device view the process will actually use. NVML
// indices, scheduler IDs, and NVIDIA device-node minors have their own orders.
func cudaPCIOrdinals(devices []MachineDevice) map[string]string {
	addresses := map[string]string{}
	selectors := []string{}
	for _, d := range devices {
		if d.Platform == "cuda" {
			addresses[d.Selector] = d.pciBusAddress()
			selectors = append(selectors, d.Selector)
		}
	}
	slices.SortFunc(selectors, func(a, b string) int {
		pa, pb := addresses[a], addresses[b]
		// Normalized domains have at least four hex digits and may be wider.
		if len(pa) != len(pb) {
			return len(pa) - len(pb)
		}
		return strings.Compare(pa, pb)
	})
	ordinals := make(map[string]string, len(selectors))
	for i, selector := range selectors {
		if len(selectors) > 1 && (addresses[selector] == "" || i > 0 && addresses[selector] == addresses[selectors[i-1]]) {
			return nil
		}
		ordinals[selector] = strconv.Itoa(i)
	}
	return ordinals
}
