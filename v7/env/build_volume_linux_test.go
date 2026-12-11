package env

import (
	"errors"
	"io/fs"
	"os"
	"path/filepath"
	"strings"
	"testing"

	"mycelium/v7/contract"
)

func TestBuildVolumeAllowsGitPackCreation(t *testing.T) {
	if err := checkBuildVolumeDependencies(); err != nil {
		t.Skip(err)
	}
	stage := t.TempDir()
	t.Cleanup(func() {
		if err := removeBuildStage(stage); err != nil {
			t.Error(err)
		}
	})
	work, err := mountBuildVolume(t.Context(), stage, 96<<20)
	if err != nil {
		t.Fatal(err)
	}
	name := filepath.Join(work, "tmp_pack")
	f, err := os.OpenFile(name, os.O_CREATE|os.O_EXCL|os.O_RDWR, 0444)
	if err != nil {
		t.Fatal(err)
	}
	_, writeErr := f.WriteString("pack")
	if err := errors.Join(writeErr, f.Close()); err != nil {
		t.Fatal(err)
	}
	if f, err := os.OpenFile(name, os.O_WRONLY, 0); !errors.Is(err, fs.ErrPermission) {
		if err == nil {
			f.Close()
		}
		t.Fatalf("a new write open must respect the file mode: %v", err)
	}
}

type isolatedProbeRunner struct{ contract.Runner }

func (isolatedProbeRunner) IsolatesBuilds() bool { return true }

func TestIsolatedBuildStatusNamesMissingFuse2fs(t *testing.T) {
	t.Setenv("PATH", t.TempDir())
	c := &Cache{project: &Cache{}, run: isolatedProbeRunner{}}
	if reason := c.IsolatedBuildStatus(t.Context()); !strings.Contains(reason, "fuse2fs") {
		t.Fatalf("wanted the missing staging dependency in inventory, got %q", reason)
	}
}
