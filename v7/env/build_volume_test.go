//go:build darwin || linux

package env

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"runtime"
	"syscall"
	"testing"
	"testing/synctest"
	"time"

	"golang.org/x/sys/unix"

	"mycelium/v7/procenv"
)

// A Linux job can see /dev/fuse and the tools, but NoNewPrivs prevents
// fusermount from acquiring the privileges it needs. Native CI requires
// real mounts and treats any missing prerequisite as a failure.
func requireBuildVolume(t *testing.T) {
	t.Helper()
	reason := buildVolumeDependencyProblem()
	if runtime.GOOS == "linux" {
		status, err := os.ReadFile("/proc/self/status")
		if err != nil {
			t.Fatal(err)
		}
		if bytes.Contains(status, []byte("NoNewPrivs:\t1\n")) {
			reason = "NoNewPrivs prevents setuid fusermount from mounting the build volume"
		}
	}
	if reason == "" {
		return
	}
	if os.Getenv("MYCE_TEST_REQUIRE_FUSE") == "1" {
		t.Fatal(reason)
	}
	t.Skip(reason)
}

// Re-exec the same way as the volume formatter, mount and detach tools.
func TestSharedBuildHelperPriority(t *testing.T) {
	if os.Getenv("MYCE_TEST_BUILD_HELPER") == "1" {
		which := unix.PRIO_PROCESS
		if runtime.GOOS == "darwin" {
			which = 4
		} // PRIO_DARWIN_PROCESS
		// Linux getpriority returns 20 - nice. Darwin reports the background bit.
		if got, err := unix.Getpriority(which, 0); err != nil || got != 1 {
			t.Fatalf("priority %d: %v", got, err)
		}
		return
	}
	self, err := os.Executable()
	if err != nil {
		t.Fatal(err)
	}
	if cmd := procenv.CommandContext(t.Context(), self); cmd.Path != self {
		t.Fatal("ordinary helper priority changed")
	}
	ctx, cancel := context.WithCancel(procenv.WithBackground(t.Context(), true))
	cancel()
	cmd := procenv.CommandContext(context.WithoutCancel(ctx), self, "-test.run=^TestSharedBuildHelperPriority$")
	cmd.Env = append(os.Environ(), "MYCE_TEST_BUILD_HELPER=1")
	if output, err := cmd.CombinedOutput(); err != nil {
		t.Fatalf("detached helper: %v: %s", err, output)
	}
}

func TestIsolatedStagingCannotExceedDiskBudget(t *testing.T) {
	requireBuildVolume(t)
	stage := t.TempDir()
	volume, err := (&Cache{}).mountBuildVolume(t.Context(), stage, 96<<20, nil, 0)
	t.Cleanup(func() {
		if err := removeBuildStage(t.Context(), stage); err != nil {
			t.Error(err)
		}
	})
	if err != nil {
		t.Fatal(err)
	}
	// Several files cross the budget in one burst, with no intervening disk sample.
	block := make([]byte, 1<<20)
	var total int
	var full bool
	for i := range 128 {
		err = os.WriteFile(filepath.Join(volume.work, fmt.Sprint(i)), block, 0600)
		if errors.Is(err, syscall.ENOSPC) {
			full = true
			break
		}
		if err != nil {
			t.Fatal(err)
		}
		total += len(block)
	}
	if !full || total == 0 || total > 96<<20 {
		t.Fatalf("bounded volume accepted %d bytes, disk full=%v", total, full)
	}
	// A full volume takes more room and keeps what it holds.
	if err := volume.grow(t.Context(), 384<<20); err != nil {
		t.Fatal(err)
	}
	for i := range total>>20 + 128 {
		if name := filepath.Join(volume.work, fmt.Sprint(i)); i < total>>20 {
			if info, err := os.Stat(name); err != nil || info.Size() != 1<<20 {
				t.Fatalf("growing lost file %d: %v", i, err)
			}
		} else if err := os.WriteFile(name, block, 0600); err != nil {
			t.Fatalf("grown volume refused file %d: %v", i, err)
		}
	}
	if info, err := os.Stat(volume.image); err != nil || info.Size() > 384<<20 {
		t.Fatalf("grown volume outgrew its budget: %v, %v", info, err)
	}
}

func TestIsolatedBuildVolumeWaitsForBusyDetach(t *testing.T) {
	requireBuildVolume(t)
	stage := t.TempDir()
	volume, err := (&Cache{}).mountBuildVolume(t.Context(), stage, probeBytes, nil, 0)
	t.Cleanup(func() {
		if err := removeBuildStage(t.Context(), stage); err != nil {
			t.Error(err)
		}
	})
	if err != nil {
		t.Fatal(err)
	}
	synctest.Test(t, func(t *testing.T) {
		ctx, cancel := context.WithCancel(t.Context())
		err := detachBuildVolume(ctx, stage, func(context.Context, string) error {
			return syscall.EBUSY
		})
		if !errors.Is(err, syscall.EBUSY) {
			t.Fatalf("persistent busy detach returned %v", err)
		}
		if mounted, err := mountedBuildVolume(stage, volume.work); err != nil || !mounted {
			t.Fatalf("busy stage did not stay mounted: mounted %v, err %v", mounted, err)
		}
		calls := 0
		if err := detachBuildVolume(ctx, stage, func(ctx context.Context, path string) error {
			calls++
			if calls == 1 {
				cancel()
				return buildVolumeError("detach backing file", syscall.EBUSY)
			}
			if ctx.Err() != nil {
				t.Fatalf("detach retried with a canceled context: %v", ctx.Err())
			}
			time.Sleep(31 * time.Second)
			return unmountBuildVolume(ctx, path)
		}); err != nil {
			t.Fatal(err)
		}
	})
	if mounted, err := mountedBuildVolume(stage, volume.work); err != nil || mounted {
		t.Fatalf("detach returned before unmount: mounted %v, err %v", mounted, err)
	}
}

func TestIsolatedPublishChargesSparseFilesAtLogicalSize(t *testing.T) {
	image := t.TempDir()
	name := filepath.Join(image, "sparse")
	if err := os.WriteFile(name, nil, 0600); err != nil {
		t.Fatal(err)
	}
	const logical = 20 << 30
	if err := os.Truncate(name, logical); err != nil {
		t.Fatal(err)
	}
	// The copy writes every byte, so admission must charge the logical size.
	reservation, payload, err := isolatedPublishBytes(t.Context(), image, nil)
	if err != nil || reservation < logical || payload != logical {
		t.Fatalf("sparse copy reserved %d for %d bytes, error %v", reservation, payload, err)
	}
	// The marker counts only file contents, while the reservation includes
	// metadata and rounds the final relocated file up to a block.
	changes := map[string][]byte{"sparse": []byte("new")}
	resized, payload, err := isolatedPublishBytes(t.Context(), image, changes)
	if err != nil || resized != reservation-logical+(16<<10) || payload != 3 {
		t.Fatalf("relocated copy reserved %d for %d bytes, error %v", resized, payload, err)
	}
}
