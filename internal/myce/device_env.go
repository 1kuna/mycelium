package myce

import (
	"errors"
	"strconv"
	"strings"
)

// deviceSelectionEnv is the per-process selector environment for one device;
// global environment is untouched.
func deviceSelectionEnv(platform, device string) (map[string]string, error) {
	if err := singleDeviceMask(device); err != nil {
		return nil, err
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
	if backend.runtimeSelectorPrefix != "" {
		env["ONEAPI_DEVICE_SELECTOR"] = backend.runtimeSelectorPrefix + "0"
	}
	return env, nil
}

// Several cards are visible together and frameworks renumber them 0..N-1.
// Every other accelerator family stays select-none.
func cardsEnvironment(platform string, cards []MachineDevice) (map[string]string, error) {
	env, err := deviceSelectionEnv("cpu", "")
	if err != nil {
		return nil, err
	}
	selectors, ordinals := []string{}, []string{}
	for i, d := range cards {
		if err := singleDeviceMask(d.Selector); err != nil {
			return nil, err
		}
		selectors, ordinals = append(selectors, d.Selector), append(ordinals, strconv.Itoa(i))
	}
	backend := backendFor(platform)
	if !backend.multipleDevices {
		return nil, errors.New("multi-card attempts need CUDA, XPU or fake cards")
	}
	if backend.visibleDevicesVariable != "" {
		env[backend.visibleDevicesVariable] = strings.Join(selectors, ",")
	}
	if backend.runtimeSelectorPrefix != "" {
		env["ONEAPI_DEVICE_SELECTOR"] = backend.runtimeSelectorPrefix + strings.Join(ordinals, ",")
	}
	return env, nil
}
