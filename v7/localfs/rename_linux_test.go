package localfs

import (
	"errors"
	"syscall"
	"testing"
)

func TestSyncParentPropagatesFsyncFailure(t *testing.T) {
	// Linux procfs permits opening this directory but rejects fsync(2).
	// Checking the exact error distinguishes a sync failure from open.
	if err := SyncParent("/proc/self/status"); !errors.Is(err, syscall.EINVAL) {
		t.Fatalf("missing directory fsync failure: %v", err)
	}
}
