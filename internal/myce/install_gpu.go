package myce

import (
	"fmt"
	"path/filepath"
	"sort"
	"strings"
)

// Only documented runtime controls: prefix matching could copy a credential.
// Jobs inherit the same controls from the service that loaded them (#219).
var gpuRuntimeVariables = strings.Fields("PATH LD_LIBRARY_PATH LIBRARY_PATH ZE_AFFINITY_MASK ZE_ENABLE_PCI_ID_DEVICE_ORDER ZE_FLAT_DEVICE_HIERARCHY ZE_ENABLE_VALIDATION_LAYER ZE_ENABLE_LOADER_DEBUG_TRACE ZE_DEBUG ONEAPI_DEVICE_SELECTOR ONEAPI_ROOT SYCL_DEVICE_FILTER SYCL_DEVICE_ALLOWLIST SYCL_DEVICE_WHITE_LIST SYCL_PI_TRACE SYCL_UR_TRACE SYCL_CACHE_PERSISTENT SYCL_CACHE_DIR SYCL_ENABLE_DEFAULT_CONTEXTS SYCL_ENABLE_PCI_ID_DEVICE_ORDER CUDA_VISIBLE_DEVICES CUDA_DEVICE_ORDER CUDA_HOME CUDA_PATH CUDA_MODULE_LOADING")

func gpuRuntimeEnvironment(environment []string) string {
	values := map[string]string{}
	for _, entry := range environment {
		key, value, _ := strings.Cut(entry, "=")
		for _, name := range gpuRuntimeVariables {
			if key == name && !strings.ContainsAny(value, "\x00\n\r") {
				if key == "PATH" && strings.ContainsAny(value, "\"\\") {
					continue
				}
				values[key] = value
			}
		}
	}
	keys := make([]string, 0, len(values))
	for key := range values {
		keys = append(keys, key)
	}
	sort.Strings(keys)
	var out strings.Builder
	for _, key := range keys {
		// EnvironmentFile uses shell-like double quoting, not Go escape syntax.
		value := strings.NewReplacer(`\`, `\\`, `"`, `\"`, `$`, `\$`).Replace(values[key])
		fmt.Fprintf(&out, "%s=\"%s\"\n", key, value)
	}
	return out.String()
}
func (c ServiceConfig) GPUEnvironmentFile() string {
	return filepath.Join(filepath.Dir(c.Config), "gpu.env")
}
