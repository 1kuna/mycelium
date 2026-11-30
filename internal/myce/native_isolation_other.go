//go:build !darwin && !linux

package myce

import "os/exec"

// Private paths and an environment allowlist cannot replace kernel isolation.
func (w Worker) isolateNativeCommand(cmd *exec.Cmd, spool, work string, env map[string]string, ports []string, network bool) error {
	return nativeIsolationRefusal("native_isolation_unavailable", nil)
}

func (w Worker) nativeIsolationCapabilities() []string {
	return []string{"native_isolation_unavailable"}
}
