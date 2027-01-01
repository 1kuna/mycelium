package env

import (
	"context"
	"errors"
	"os"
	"os/exec"
	"path/filepath"
	"syscall"
	"testing"
	"testing/synctest"
	"time"

	"golang.org/x/sys/unix"
)

func newMacDetachTestVolume(t *testing.T, stage string) *buildVolume {
	t.Helper()
	v := &buildVolume{image: filepath.Join(stage, buildVolumeBacking), work: filepath.Join(stage, "work")}
	if err := os.MkdirAll(v.work, 0700); err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() {
		if err := removeBuildStage(context.WithoutCancel(t.Context()), stage); err != nil {
			t.Error(err)
		}
	})
	if err := v.create(t.Context(), probeBytes); err != nil {
		t.Fatal(err)
	}
	return v
}

func TestMacDetachIgnoresReusedDeviceForDetachedImage(t *testing.T) {
	oldRoot, err := os.MkdirTemp("", "myce-old-image-")
	if err != nil {
		t.Fatal(err)
	}
	old := newMacDetachTestVolume(t, oldRoot)
	mountSource := func(path string) string {
		t.Helper()
		var st unix.Statfs_t
		if err := unix.Statfs(path, &st); err != nil {
			t.Fatal(err)
		}
		return unix.ByteSliceToString(st.Mntfromname[:])
	}
	oldSource := mountSource(old.work)
	if err := detachBuildVolume(t.Context(), oldRoot, unmountBuildVolume); err != nil {
		t.Fatal(err)
	}

	otherRoot, err := os.MkdirTemp("", "myce-other-image-")
	if err != nil {
		t.Fatal(err)
	}
	other := newMacDetachTestVolume(t, otherRoot)
	otherSource := mountSource(other.work)
	t.Logf("kernel reused the old APFS device: %t", oldSource == otherSource)

	// A stale snapshot for the detached image would identify the other disk.
	err = detachBuildVolumeByMount(t.Context(), old.work, func(context.Context, string, string) (string, error) {
		t.Error("consulted a stale device listing for a detached image")
		return otherSource, nil
	})
	if err != nil {
		t.Fatal(err)
	}
	mounted, locked, err := macBuildVolumeState(otherRoot, other.work, other.image)
	if err != nil || !mounted || !locked {
		t.Fatalf("the other image must stay attached: mounted=%t locked=%t err=%v", mounted, locked, err)
	}

	// Even with a live mount, the inventory must match the kernel's source.
	err = detachBuildVolumeByMount(t.Context(), other.work, func(context.Context, string, string) (string, error) {
		return "/dev/nonmatching-source", nil
	})
	if !errors.Is(err, syscall.EBUSY) {
		t.Fatalf("a mismatched source must prevent eject: %v", err)
	}
	if mounted, locked, err := macBuildVolumeState(otherRoot, other.work, other.image); err != nil || !mounted || !locked {
		t.Fatalf("unverified mount was disturbed: mounted=%t locked=%t err=%v", mounted, locked, err)
	}
}

func TestMacDetachDoesNotRetryUnreadableBacking(t *testing.T) {
	if os.Geteuid() == 0 {
		t.Skip("root can open the unreadable file")
	}
	stage := t.TempDir()
	if err := os.WriteFile(filepath.Join(stage, buildVolumeBacking), nil, 0); err != nil {
		t.Fatal(err)
	}
	synctest.Test(t, func(t *testing.T) {
		start := time.Now()
		err := detachBuildVolume(t.Context(), stage, unmountBuildVolume)
		if !errors.Is(err, syscall.EACCES) || time.Since(start) != 0 {
			t.Fatalf("unreadable backing must fail immediately: %s, %v", time.Since(start), err)
		}
	})
}

func TestBuildStageRecoversImageWithoutMountedVolume(t *testing.T) {
	stage, err := os.MkdirTemp("", "myce-unmounted-image-")
	if err != nil {
		t.Fatal(err)
	}
	v := newMacDetachTestVolume(t, stage)
	t.Cleanup(func() {
		// Give the normal cleanup a mount path even if recovery regresses.
		ctx := context.WithoutCancel(t.Context())
		mounted, locked, err := macBuildVolumeState(stage, v.work, v.image)
		if err != nil {
			t.Error(err)
			return
		}
		if mounted || !locked {
			return
		}
		if err := os.MkdirAll(v.work, 0700); err != nil {
			t.Error(err)
			return
		}
		if err := runHdiutil(ctx, "attach", "-nobrowse", "-mountpoint", v.work, v.image); err != nil {
			t.Error(err)
		}
	})
	// Reproduce the state left by an eject that unmounts successfully
	// but cannot finish its detach.
	if out, err := exec.CommandContext(t.Context(), "/usr/sbin/diskutil", "unmount", v.work).CombinedOutput(); err != nil {
		t.Fatalf("unmount the test image: %v: %s", err, out)
	}
	if mounted, locked, err := macBuildVolumeState(stage, v.work, v.image); err != nil || mounted || !locked {
		t.Fatalf("expected an attached-only image: mounted=%t locked=%t err=%v", mounted, locked, err)
	}
	ctx, cancel := context.WithCancel(t.Context())
	defer cancel()
	err = detachBuildVolumeByMount(ctx, v.work, func(context.Context, string, string) (string, error) {
		cancel()
		return "", nil
	})
	if !errors.Is(err, context.Canceled) {
		t.Fatalf("cancellation before remount returned %v", err)
	}
	if mounted, locked, err := macBuildVolumeState(stage, v.work, v.image); err != nil || mounted || !locked {
		t.Fatalf("canceled detach changed the image: mounted=%t locked=%t err=%v", mounted, locked, err)
	}
	synctest.Test(t, func(t *testing.T) {
		attempts := 0
		err := retryBuildVolumeDetach(0, func() error {
			attempts++
			if attempts < 5 {
				return syscall.EBUSY
			}
			return unmountBuildVolume(t.Context(), v.work)
		}, func() (bool, error) { return true, nil })
		if err != nil || attempts != 5 {
			t.Fatalf("detach on the last attempt: attempts=%d err=%v", attempts, err)
		}
	})
	if mounted, locked, err := macBuildVolumeState(stage, v.work, v.image); err != nil || mounted || locked {
		t.Fatalf("expected the image to be detached: mounted=%t locked=%t err=%v", mounted, locked, err)
	}
}

func TestDetachStoppedMacBuildVolumes(t *testing.T) {
	state, err := os.MkdirTemp("", "myce-detach-state-")
	if err != nil {
		t.Fatal(err)
	}
	// The volume cleanups below run first. Only remove the empty parents
	// afterward, so a failed detach leaves the stage in place.
	root := filepath.Join(state, "cache", "environments")
	builds := filepath.Join(ProjectWheelCache(root), publicBuilds)
	t.Cleanup(func() {
		os.Remove(filepath.Join(builds, buildVolumeProbeKey+"-1"))
		for dir := builds; dir != filepath.Dir(state); dir = filepath.Dir(dir) {
			if err := os.Remove(dir); err != nil && !errors.Is(err, os.ErrNotExist) {
				t.Error(err)
				break
			}
		}
	})
	ownedStage := filepath.Join(builds, buildVolumeProbeKey)
	owned := newMacDetachTestVolume(t, ownedStage)
	otherStage, err := os.MkdirTemp("", "myce-detach-other-")
	if err != nil {
		t.Fatal(err)
	}
	other := newMacDetachTestVolume(t, otherStage)
	if err := os.Symlink(otherStage, filepath.Join(builds, buildVolumeProbeKey+"-1")); err != nil {
		t.Fatal(err)
	}
	ctx := context.WithoutCancel(t.Context())
	if err := DetachStoppedMacBuildVolumes(ctx, state); err != nil {
		t.Fatal(err)
	}
	if mounted, locked, err := macBuildVolumeState(ownedStage, owned.work, owned.image); err != nil || mounted || locked {
		t.Fatalf("worker's image remains: mounted=%t locked=%t err=%v", mounted, locked, err)
	}
	if mounted, locked, err := macBuildVolumeState(otherStage, other.work, other.image); err != nil || !mounted || !locked {
		t.Fatalf("unrelated image was disturbed: mounted=%t locked=%t err=%v", mounted, locked, err)
	}
	if err := DetachStoppedMacBuildVolumes(ctx, state); err != nil {
		t.Fatalf("retry with no attached image: %v", err)
	}

	relocated := filepath.Join(ownedStage, "relocated")
	if err := os.Mkdir(relocated, 0700); err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() {
		if err := detachBuildVolume(ctx, ownedStage, func(ctx context.Context, _ string) error {
			return unmountBuildVolume(ctx, relocated)
		}); err != nil {
			t.Error(err)
		}
	})
	if err := runHdiutil(t.Context(), "attach", "-nobrowse", "-mountpoint", relocated, owned.image); err != nil {
		t.Fatal(err)
	}
	synctest.Test(t, func(t *testing.T) {
		if err := DetachStoppedMacBuildVolumes(t.Context(), state); !errors.Is(err, syscall.EBUSY) {
			t.Fatalf("uninstall must retain a relocated image: %v", err)
		}
		if err := removeBuildStage(t.Context(), ownedStage); !errors.Is(err, syscall.EBUSY) {
			t.Fatalf("cleanup must retain a relocated image: %v", err)
		}
	})
	if _, err := os.Stat(owned.image); err != nil {
		t.Fatalf("failed cleanup removed the backing file: %v", err)
	}
	if mounted, locked, err := macBuildVolumeState(ownedStage, relocated, owned.image); err != nil || !mounted || !locked {
		t.Fatalf("relocated image was disturbed: mounted=%t locked=%t err=%v", mounted, locked, err)
	}
}
