package myce

import (
	"errors"
	"strings"
)

const nativeIsolationSetup = "native_isolation"

// Setup errors report the worker check that refused before payload execution.
// Only fixed codes and filesystem error classes cross the worker boundary.
type nativeIsolationSetupError struct {
	boundary string
	cause    error
}

func (e *nativeIsolationSetupError) Error() string {
	return e.boundary + ": " + nativeIsolationRefusalMessage(e.boundary)
}
func (e *nativeIsolationSetupError) Unwrap() error { return e.cause }

var nativeIsolationRefusals = map[string]string{
	"native_isolation_work_root":                "could not resolve the managed workspace root",
	"native_isolation_workdir":                  "could not resolve the working directory",
	"native_isolation_home":                     "could not resolve the worker account home",
	"native_isolation_container_sockets":        "could not prepare the mount namespace that hides local container runtime sockets",
	"native_isolation_credentials":              "could not resolve the worker credential protection layout",
	"native_isolation_usage_file":               "could not create or resolve the managed usage file",
	"native_isolation_checkpoint_path":          "could not resolve the managed checkpoint path",
	"native_isolation_grant_invalid":            "a runtime grant must name an existing absolute literal file or directory",
	"native_isolation_grant_too_broad":          "a runtime grant encloses a protected filesystem, home, or storage root",
	"native_isolation_grant_overlap":            "a read-only root overlaps an executable or writable root",
	"native_isolation_runtime_overlap":          "a runtime read root overlaps protected worker storage",
	"native_isolation_runtime_path":             "could not resolve a runtime grant or protected worker path",
	"native_isolation_gpu_pci_mapping":          "the selected device has no verified PCI mapping",
	"native_isolation_gpu_minor_unavailable":    "could not read the selected NVIDIA device's kernel minor",
	"native_isolation_gpu_node_missing":         "the selected device node was not found",
	"native_isolation_exec_gate":                "native isolation requires the worker-owned exec gate",
	"native_isolation_launcher":                 "could not resolve the worker isolation executable",
	"native_isolation_launch_metadata":          "could not write the worker-owned isolation launch metadata",
	"native_isolation_launch_metadata_layout":   "worker isolation launch metadata requires a real directory",
	"native_isolation_policy":                   "could not encode the worker isolation policy",
	"native_isolation_mount_table":              "could not read the worker mount table for the CI isolation policy",
	"native_isolation_port_invalid":             "a native sidecar port is invalid",
	"native_isolation_control_port_invalid":     "a worker control port is invalid",
	"native_isolation_control_port_conflict":    "a native sidecar port conflicts with a control port",
	"native_network_unavailable":                "the worker has no qualified native outbound network transport",
	"native_isolation_landlock_abi6_required":   "the worker needs Landlock ABI 6",
	"native_isolation_confinement_probe_failed": "the worker's Landlock, seccomp, and exec probe failed",
	"native_isolation_namespace_tools_missing":  "the worker is missing a required namespace tool",
	"native_isolation_namespace_probe_timeout":  "the worker namespace probe timed out",
	"native_isolation_namespace_probe_failed":   "the worker namespace probe failed",
	"native_isolation_ephemeral_namespace":      "ephemeral worker data requires PID and mount namespaces",
}

var nativeIsolationIOClasses = map[string]string{
	"not_found":         "path or file missing",
	"permission_denied": "permission denied",
	"storage_full":      "no storage space available",
	diskLimitExceeded:   "disk quota exceeded",
	"timeout":           "operation timed out",
}

func nativeIsolationRefusalMessage(boundary string) string {
	code, class, hasClass := strings.Cut(boundary, ".")
	message := nativeIsolationRefusals[code]
	if !hasClass || message == "" {
		return message
	}
	if detail := nativeIsolationIOClasses[class]; detail != "" {
		return message + " (" + detail + ")"
	}
	return ""
}

func nativeIsolationRefusal(code string, err error) error {
	if err != nil {
		class := runtimeDiagnostic(runtimeErrorFor("launch", err)).Class
		if nativeIsolationIOClasses[class] != "" {
			code += "." + class
		}
	}
	return &nativeIsolationSetupError{boundary: code, cause: err}
}

func nativeIsolationRefusalBoundary(err error) string {
	var refusal *nativeIsolationSetupError
	if errors.As(err, &refusal) {
		return refusal.boundary
	}
	return ""
}

func confirmedNativeIsolationRefusal(j *Job, r Result) bool {
	c := r.ExecutionCause
	if j.StartedAt != nil || c == nil || c.Operation != "launch" || c.Class != launchRefused || c.Predicate != nativeIsolationSetup {
		return false
	}
	e := safeExecutionEvidence(r.ExecutionEvidence, r.Attempt)
	return e != nil && e.Main == executionNotStarted && provenPrelaunchRefusal(j, r)
}
