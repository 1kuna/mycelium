package myce

import (
	"context"
	"encoding/json"
	"errors"
	"os"
	"path/filepath"
	"strings"
)

// ProbeEnrollmentCandidate checks storage writes and service hardware before
// explicit enrollment acquires a drain. Run it after the read-only install
// preflight. Storage validation leaves the required roots and fixed probe files
// for install to reuse. The manager detects with the candidate binary and a
// private config while the existing service and its files stay in place.
func ProbeEnrollmentCandidate(ctx context.Context, c ServiceConfig, previous *ServiceConfig, executable string, command func(context.Context, string, ...string) ([]byte, error)) (result error) {
	mode := installStorageWrite
	if previous != nil {
		mode = c.installStorageMode(mode, *previous)
	}
	if _, err := prepareInstallStorage(ctx, c, command, mode, nil); err != nil {
		return err
	}
	if c.AllowDeviceless {
		return nil
	}
	dir, err := os.MkdirTemp("", "myce-onboarding-preflight-")
	if err != nil {
		return err
	}
	defer func() {
		if result != nil && strings.Contains(result.Error(), "service_probe_cleanup_failed") {
			return // Keep the config while a transient manager job may still use it.
		}
		result = errors.Join(result, os.RemoveAll(dir))
	}()
	staged := c
	staged.Config, staged.Binary = filepath.Join(dir, "config.json"), executable
	data, err := json.Marshal(staged)
	if err != nil {
		return err
	}
	if err := os.WriteFile(staged.Config, data, 0600); err != nil {
		return err
	}
	if c.Detection.OS == "linux" {
		data, err := os.ReadFile(c.GPUEnvironmentFile())
		if errors.Is(err, os.ErrNotExist) {
			data, err = []byte(gpuRuntimeEnvironment(os.Environ())), nil
		}
		if err != nil {
			return err
		}
		if err := os.WriteFile(staged.GPUEnvironmentFile(), data, 0600); err != nil {
			return err
		}
	}
	return ValidateWorkerServiceEnvironment(ctx, staged, RealClock{}, command)
}
