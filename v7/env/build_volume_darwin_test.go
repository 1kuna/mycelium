package env

import (
	"context"
	"os"
	"path/filepath"
	"strconv"
	"strings"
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
		devices, err := attachedBuildDevices(ctx, image, "")
		if err != nil {
			t.Error(err)
		}
		for _, device := range devices {
			if err := runHdiutil(ctx, "detach", device); err != nil {
				t.Error(err)
			}
		}
	})
	if devices, err := attachedBuildDevices(ctx, image, ""); err != nil || len(devices) != 1 {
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
	if devices, err := attachedBuildDevices(ctx, image, ""); err != nil || len(devices) != 0 {
		t.Fatalf("cleanup left the image attached: %v, %v", devices, err)
	}
}

func TestDetachStoppedMacBuildVolumes(t *testing.T) {
	state := t.TempDir()
	root := filepath.Join(state, "cache", "environments")
	newMount := func(stage string) string {
		t.Helper()
		work, image := filepath.Join(stage, "work"), filepath.Join(stage, buildVolumeBacking)
		if err := os.MkdirAll(work, 0700); err != nil {
			t.Fatal(err)
		}
		t.Cleanup(func() {
			if err := detachBuildVolume(context.Background(), stage, unmountBuildVolume); err != nil {
				t.Error(err)
			}
		})
		v := buildVolume{image: image, work: work}
		if err := v.create(t.Context(), 2*probeBytes); err != nil {
			t.Fatal(err)
		}
		return work
	}
	ownedStage := filepath.Join(ProjectWheelCache(root), publicBuilds, buildVolumeProbeKey)
	owned := newMount(ownedStage)
	otherStage := filepath.Join(t.TempDir(), buildVolumeProbeKey)
	other := newMount(otherStage)
	if err := os.Symlink(otherStage, filepath.Join(ProjectWheelCache(root), publicBuilds, buildVolumeProbeKey+"-1")); err != nil {
		t.Fatal(err)
	}
	if err := DetachStoppedMacBuildVolumes(t.Context(), state); err != nil {
		t.Fatal(err)
	}
	if mounted, err := mountedBuildVolume(ownedStage, owned); err != nil || mounted {
		t.Fatalf("worker's build volume remains: mounted=%t, %v", mounted, err)
	}
	if mounted, err := mountedBuildVolume(otherStage, other); err != nil || !mounted {
		t.Fatalf("unrelated image was disturbed: mounted=%t, %v", mounted, err)
	}
	elsewhere := filepath.Join(t.TempDir(), "other-mount")
	if err := os.Mkdir(elsewhere, 0700); err != nil {
		t.Fatal(err)
	}
	// Reattach the same backing file outside the stage's work directory.
	if err := runHdiutil(t.Context(), "attach", "-nobrowse", "-mountpoint", elsewhere, filepath.Join(ownedStage, buildVolumeBacking)); err != nil {
		t.Fatal(err)
	}
	if err := DetachStoppedMacBuildVolumes(t.Context(), state); err == nil || !strings.Contains(err.Error(), "mounted outside") {
		t.Fatalf("expected uninstall to leave the relocated mount: %v", err)
	}
	if devices, err := attachedBuildDevices(t.Context(), filepath.Join(ownedStage, buildVolumeBacking), elsewhere); err != nil || len(devices) != 1 {
		t.Fatalf("relocated image was disturbed: %v, %v", devices, err)
	}
}
