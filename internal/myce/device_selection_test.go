package myce

func selectedDeviceEnv(platform, device string) map[string]string {
	if platform == "cuda" {
		return map[string]string{"CUDA_VISIBLE_DEVICES": device}
	}
	selector := "level_zero:0"
	if device == "0,1" {
		selector = "level_zero:0,1"
	}
	return map[string]string{"ZE_AFFINITY_MASK": device, "ONEAPI_DEVICE_SELECTOR": selector}
}
