package env

import (
	"strings"
	"testing"

	"mycelium/v7/contract"
)

type isolatedProbeRunner struct{ contract.Runner }

func (isolatedProbeRunner) IsolatesBuilds() bool { return true }

func TestIsolatedBuildStatusNamesMissingFuse2fs(t *testing.T) {
	t.Setenv("PATH", t.TempDir())
	c := &Cache{project: &Cache{}, run: isolatedProbeRunner{}}
	if reason := c.IsolatedBuildStatus(t.Context()); !strings.Contains(reason, "fuse2fs") {
		t.Fatalf("wanted the missing staging dependency in inventory, got %q", reason)
	}
}
