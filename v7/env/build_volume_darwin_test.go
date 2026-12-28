package env

import (
	"context"
	"os"
	"path/filepath"
	"strconv"
	"testing"
)

func TestBuildStageDetachesImageWithoutMountedVolume(t *testing.T) {
	stage := t.TempDir()
	work := filepath.Join(stage, "work")
	image := filepath.Join(stage, buildVolumeBacking)
	ctx := context.WithoutCancel(t.Context())
	if err := os.Mkdir(work, 0700); err != nil {
		t.Fatal(err)
	}
	if err := runHdiutil(ctx, "create", "-sectors", strconv.Itoa(probeBytes/512),
		"-type", "SPARSE", "-fs", "Case-sensitive APFS", image); err != nil {
		t.Fatal(err)
	}
	if err := runHdiutil(ctx, "attach", "-nomount", image); err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() {
		devices, err := attachedBuildDevices(ctx, image)
		if err != nil {
			t.Error(err)
		}
		for _, device := range devices {
			if err := runHdiutil(ctx, "detach", device); err != nil {
				t.Error(err)
			}
		}
	})
	if devices, err := attachedBuildDevices(ctx, image); err != nil || len(devices) != 1 {
		t.Fatalf("expected an attached image, got %v, %v", devices, err)
	}
	if mounted, err := mountedBuildVolume(stage, work); err != nil || mounted {
		t.Fatalf("expected a plain directory, got mounted=%t, %v", mounted, err)
	}
	canceled, cancel := context.WithCancel(ctx)
	cancel()
	if err := removeBuildStage(canceled, stage); err != nil {
		t.Fatal(err)
	}
	if devices, err := attachedBuildDevices(ctx, image); err != nil || len(devices) != 0 {
		t.Fatalf("cleanup left the image attached: %v, %v", devices, err)
	}
}
