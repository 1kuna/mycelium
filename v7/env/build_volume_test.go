//go:build darwin || linux

package env

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"io"
	"math"
	"os"
	"path/filepath"
	"runtime"
	"syscall"
	"testing"
	"testing/synctest"
	"time"

	"golang.org/x/sys/unix"

	"mycelium/v7/contract"
	"mycelium/v7/files"
	"mycelium/v7/localfs"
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

// fuse2fs took four times as long for each file once volumes were sized by the
// machine's free disk instead of the build.
func TestBuildCapacityFollowsTheBuild(t *testing.T) {
	disk := t.TempDir()
	c := &Cache{root: filepath.Join(disk, "private")} // nothing has created it yet
	least := uint64(math.MaxUint64)
	if runtime.GOOS == "darwin" {
		free, total, err := localfs.Usage(disk)
		if err != nil {
			t.Fatal(err)
		}
		least = (free - min(free, files.Floor(total))) / 4
	}
	for staging, want := range map[uint64]uint64{1 << 30: smallCapacity, 12 << 30: 24 << 30, 1 << 50: 2 << 50} {
		if got, err := c.buildCapacity(staging); err != nil || got > want || got < min(want, least) {
			t.Errorf("a %d-byte build gets a %d-byte volume: %v", staging, got, err)
		}
	}
}

// A volume that was too small, on a machine with room, must not creep up to
// the size its build needs one failed install at a time.
func TestBuildThatFilledItsVolumeRetriesMuchLarger(t *testing.T) {
	requireBuildVolume(t)
	fixturePinnedUV(t, "#!/bin/sh\nexit 0\n")
	r := sourceLockFixture(t, "registry")
	selectIsolatedRecipe(&r, "fixture")
	r = r.SelectImage()
	runner := &stepRunner{fail: true, install: func(spec contract.ProcessSpec) error {
		f, err := os.Create(filepath.Join(spec.Workdir, "unpacked"))
		if err != nil {
			return err
		}
		defer f.Close()
		for err == nil {
			_, err = f.Write(make([]byte, 1<<20))
		}
		_, err = fmt.Fprintln(spec.Logs, err)
		return err
	}}
	const staging, lent = 96 << 20, 400 << 20
	for name, tc := range map[string]struct{ lent, least, most uint64 }{
		"roomy": {0, 4 * staging, 5 * staging},
		// A larger next size would never fit, and the build would wait for good.
		"small machine": {lent, staging * 5 / 4, lent / 2},
	} {
		t.Run(name, func(t *testing.T) {
			c := newCacheAt(isolatedBuildTestDir(t), files.NewSweeper(tc.lent), runner, contract.SystemClock{})
			t.Cleanup(func() { waitForTestBuildCleanup(t, c) })
			c.fixedStaging = staging
			_, err := c.buildIsolated(t.Context(), contract.EnvRequest{Recipe: r}, io.Discard)
			var failure *contract.CauseError
			if !errors.As(err, &failure) || !failure.Cause.BuildDiskReservationGrew() {
				t.Fatal(err)
			}
			if next := c.measuredBytes(r.Key); next < tc.least || next > tc.most {
				t.Errorf("the next try starts at %d MiB", next>>20)
			}
		})
	}
}

// A volume could hold far more than its grant, and must still refuse a burst
// past it with no disk sample in between. Growing it needs no remount.
func TestIsolatedStagingCannotExceedDiskBudget(t *testing.T) {
	requireBuildVolume(t)
	stage := t.TempDir()
	hold, err := files.NewSweeper(0).Reserve(t.Context(), contract.DiskWrite{Path: filepath.Join(stage, buildVolumeBacking), Bytes: 384 << 20})
	if err != nil {
		t.Fatal(err)
	}
	defer hold.Release()
	volume, err := (&Cache{}).mountBuildVolume(t.Context(), stage, 192<<20, 8<<30, hold, 0)
	t.Cleanup(func() {
		if err := removeBuildStage(t.Context(), stage); err != nil {
			t.Error(err)
		}
	})
	if err != nil {
		t.Fatal(err)
	}
	open, err := os.Create(filepath.Join(volume.work, "installer"))
	if err != nil {
		t.Fatal(err)
	}
	defer open.Close()
	block := make([]byte, 1<<20)
	fill := func() uint64 {
		for i := range 1024 {
			if _, err := open.Write(block); errors.Is(err, syscall.ENOSPC) {
				break
			} else if err != nil {
				t.Fatal(err)
			} else if i == 1023 {
				t.Fatal("volume accepted 1 GiB")
			}
		}
		if err := open.Sync(); err != nil {
			t.Fatal(err)
		}
		used, err := allocatedBytes(volume.image)
		if err != nil || used > volume.bytes+volumeUnit {
			t.Fatalf("volume wrote %d bytes to the disk with %d granted: %v", used, volume.bytes, err)
		}
		if err := volume.charge(); err != nil || volume.written > volume.bytes {
			t.Fatalf("charged %d of %d bytes: %v", volume.written, volume.bytes, err)
		}
		info, err := open.Stat()
		if err != nil {
			t.Fatal(err)
		}
		return uint64(info.Size())
	}
	first := fill()
	more := volume.releasable(160 << 20)
	if first == 0 || first > 192<<20 || more < 64<<20 || more > 160<<20 {
		t.Fatalf("wrote %d bytes, can release %d", first, more)
	}
	if err := volume.grow(more); err != nil {
		t.Fatal(err)
	}
	if second := fill(); second < first+more*3/4 || second > first+more+volumeUnit {
		t.Fatalf("a %d-byte release took the open file from %d to %d bytes", more, first, second)
	}
}

func TestIsolatedBuildVolumeWaitsForBusyDetach(t *testing.T) {
	requireBuildVolume(t)
	stage := t.TempDir()
	volume, err := (&Cache{}).mountBuildVolume(t.Context(), stage, probeBytes, 0, nil, 0)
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
			return unmountBuildVolume(ctx, path)
		}); err != nil {
			t.Fatal(err)
		}
	})
	if mounted, err := mountedBuildVolume(stage, volume.work); err != nil || mounted {
		t.Fatalf("detach returned before unmount: mounted %v, err %v", mounted, err)
	}
}

func TestBuildVolumeDetachWaitsForTransientBusyDevice(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		started := time.Now()
		var calls int
		err := retryBuildVolumeDetach(darwinDetachGrace, func() error {
			calls++
			if time.Since(started) < 10*time.Second {
				return buildVolumeError("detach backing file", syscall.EBUSY)
			}
			return nil
		}, func() (bool, error) { return true, nil })
		if err != nil {
			t.Fatalf("detach stopped after %d calls in %s: %v", calls, time.Since(started), err)
		}
	})
}

func TestBuildVolumeDetachGivesUpWhenDeviceStaysBusy(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		started := time.Now()
		err := retryBuildVolumeDetach(darwinDetachGrace, func() error {
			return buildVolumeError("detach backing file", syscall.EBUSY)
		}, func() (bool, error) { return true, nil })
		if !errors.Is(err, syscall.EBUSY) || time.Since(started) != darwinDetachGrace {
			t.Fatalf("persistent busy detach returned %v after %s", err, time.Since(started))
		}
	})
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
