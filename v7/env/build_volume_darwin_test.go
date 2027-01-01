package env

import (
	"context"
	"errors"
	"os"
	"path/filepath"
	"strconv"
	"strings"
	"syscall"
	"testing"
	"testing/synctest"
)

func TestBuildVolumeVerifiesStateAfterDetach(t *testing.T) {
	stage, err := os.MkdirTemp("", "myce-detach-")
	if err != nil {
		t.Fatal(err)
	}
	ctx := context.WithoutCancel(t.Context())
	t.Cleanup(func() {
		if err := removeBuildStage(ctx, stage); err != nil {
			t.Error(err)
		}
	})
	work := filepath.Join(stage, "work")
	if err := os.Mkdir(work, 0700); err != nil {
		t.Fatal(err)
	}
	v := buildVolume{image: filepath.Join(stage, buildVolumeBacking), work: work}
	if err := v.create(t.Context(), probeBytes); err != nil {
		t.Fatal(err)
	}
	// This device number cannot refer to a real Darwin disk.
	stale := []string{"/dev/disk4294967295"}
	if err := detachListedBuildDevices(ctx, work, stale); !errors.Is(err, syscall.EBUSY) ||
		!strings.Contains(err.Error(), "detach backing file") {
		t.Errorf("failed detach with a mounted image must keep the command error and retry: %v", err)
	}
	synctest.Test(t, func(t *testing.T) {
		calls := 0
		err := detachBuildVolume(t.Context(), stage, func(ctx context.Context, path string) error {
			calls++
			if calls == 1 {
				// Simulate a snapshot that omits the mounted image.
				return detachListedBuildDevices(ctx, work, nil)
			}
			return unmountBuildVolume(ctx, path)
		})
		if err != nil {
			t.Fatal(err)
		}
	})
	if err := detachListedBuildDevices(ctx, work, stale); err != nil {
		t.Fatalf("a stale device must not fail cleanup once the image is detached: %v", err)
	}
	loop := filepath.Join(stage, "loop")
	if err := os.Symlink("loop", loop); err != nil {
		t.Fatal(err)
	}
	if err := detachListedBuildDevices(ctx, loop, nil); !errors.Is(err, syscall.EBUSY) || !errors.Is(err, syscall.ELOOP) {
		t.Fatalf("unknown mount state must prevent cleanup and remain retryable: %v", err)
	}
}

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
	if err := detachListedBuildDevices(ctx, work, nil); !errors.Is(err, syscall.EBUSY) {
		t.Fatalf("attached backing file without a mount must report busy: %v", err)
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
	image := filepath.Join(ownedStage, buildVolumeBacking)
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
	assertDetached := func() {
		t.Helper()
		if devices, err := attachedBuildDevices(t.Context(), image, ""); err != nil || len(devices) != 0 {
			t.Fatalf("worker's backing image is still attached: %v, %v", devices, err)
		}
	}
	assertDetached()
	if err := DetachStoppedMacBuildVolumes(t.Context(), state); err != nil {
		t.Fatalf("retry with no attached image: %v", err)
	}
	if err := runHdiutil(t.Context(), "attach", "-nomount", image); err != nil {
		t.Fatal(err)
	}
	if devices, err := attachedBuildDevices(t.Context(), image, ""); err != nil || len(devices) != 1 {
		t.Fatalf("expected the backing image to be attached: %v, %v", devices, err)
	}
	if mounted, err := mountedBuildVolume(ownedStage, owned); err != nil || mounted {
		t.Fatalf("expected no stage mount: mounted=%t, %v", mounted, err)
	}
	if err := DetachStoppedMacBuildVolumes(t.Context(), state); err != nil {
		t.Fatalf("detach attached-only build image: %v", err)
	}
	assertDetached()
	elsewhere := filepath.Join(t.TempDir(), "other-mount")
	if err := os.Mkdir(elsewhere, 0700); err != nil {
		t.Fatal(err)
	}
	// Reattach the same backing file outside the stage's work directory.
	if err := runHdiutil(t.Context(), "attach", "-nobrowse", "-mountpoint", elsewhere, image); err != nil {
		t.Fatal(err)
	}
	if err := DetachStoppedMacBuildVolumes(t.Context(), state); err == nil || !strings.Contains(err.Error(), "mounted outside") {
		t.Fatalf("expected uninstall to leave the relocated mount: %v", err)
	}
	if devices, err := attachedBuildDevices(t.Context(), image, elsewhere); err != nil || len(devices) != 1 {
		t.Fatalf("relocated image was disturbed: %v, %v", devices, err)
	}
}
