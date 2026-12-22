package dev

import (
	"errors"
	"path/filepath"
	"testing"

	"mycelium/v7/contract"
	"mycelium/v7/runtime"
)

func TestDevVolumeProbeWithoutDeadline(t *testing.T) {
	root := t.TempDir()
	// Reaching installer staging proves the child mounted the build volume
	// without needing a caller deadline or downloading an installer.
	err := probeVolume(t.Context(), volumeProbe{
		Runner: runtime.Config{Disposable: true, EnvironmentCache: root}, UV: filepath.Join(root, "absent-uv"),
	})
	var fault *contract.CauseError
	if !errors.As(err, &fault) || fault.Cause.DetailCode != contract.BuildDiagnosticMissingTool {
		t.Fatalf("want missing installer from the mounted probe, got %v", err)
	}
}
