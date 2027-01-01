package localfs

import (
	"testing"

	"mycelium/v7/internal/testhost"
)

func attachLateRemovalMount(t *testing.T, target string) func() {
	t.Helper()
	return testhost.MountImage(t, target)
}
