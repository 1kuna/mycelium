package scenario

import (
	"testing"

	"mycelium/v7/internal/testhost"
)

func TestWorkerCleanupPreservesMountedFiles(t *testing.T) {
	checkMountedCleanup(t, testhost.MountImage)
}
